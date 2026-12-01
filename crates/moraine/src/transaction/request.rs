//! Replayable commit requests: an owned description of one client
//! transaction, replayed through the verb path against the batch premise
//! and refused when a commit after the caller's baseline conflicts with it.

use std::{collections::HashMap, sync::Mutex};

use crate::{
    Error, Result,
    catalog::{
        ColumnAlteration, ColumnDef, ColumnId, ColumnStats, DataFile, DataFileId, DeleteFile,
        DeleteFileId, FlushedDataFile, InlineChunk, MacroId, MacroImplementationDef, OptionScope,
        PartitionColumnDef, SchemaId, SnapshotId, SortKeyDef, Store, TableId, TagTarget, ViewId,
        projection::ProjectionCache,
    },
    transaction::{
        commit::{self, Batch, StageOnto, Staging},
        demand::Transaction,
        operations::ChangeSet,
    },
};

/// A caller-chosen id for an object the request creates, so later
/// operations can reference it before the commit allocates its real id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Placeholder(u64);

impl Placeholder {
    /// Wraps a raw placeholder id.
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// The raw placeholder id.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// An object a request operation refers to: one the catalog already holds,
/// or one an earlier operation of the same request creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectRef<Id> {
    /// An object committed before the request.
    Existing(Id),
    /// An object created earlier in the request.
    Created(Placeholder),
}

/// A column a request operation refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnRef {
    /// A column committed before the request.
    Existing(ColumnId),
    /// A column an earlier `AddColumn` operation created.
    Added(Placeholder),
    /// The `index`th column, in definition order, of a table an earlier
    /// `CreateTable` operation created.
    Defined {
        /// The created table.
        table: Placeholder,
        /// Position among the table's columns as `columns_of` lists them.
        index: u64,
    },
}

/// One operation of a [`CommitRequest`], mirroring a [`Transaction`] verb.
/// Variants carry the verb's arguments, with placeholders where the verb
/// takes an id the request itself creates.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub enum RequestOperation {
    CreateSchema {
        placeholder: Placeholder,
        name: String,
    },
    DropSchema {
        schema: SchemaId,
    },
    CreateTable {
        placeholder: Placeholder,
        schema: ObjectRef<SchemaId>,
        name: String,
        columns: Vec<ColumnDef>,
    },
    RenameTable {
        table: TableId,
        new_name: String,
    },
    SetTableSchema {
        table: TableId,
        schema: ObjectRef<SchemaId>,
    },
    DropTable {
        table: TableId,
    },
    AddColumn {
        placeholder: Placeholder,
        table: ObjectRef<TableId>,
        def: ColumnDef,
    },
    RenameColumn {
        table: ObjectRef<TableId>,
        column: ColumnRef,
        new_name: String,
    },
    AlterColumn {
        table: ObjectRef<TableId>,
        column: ColumnRef,
        alteration: ColumnAlteration,
    },
    DropColumn {
        table: ObjectRef<TableId>,
        column: ColumnRef,
    },
    /// `columns` pairs each partition column with its transform.
    SetPartitioning {
        table: ObjectRef<TableId>,
        columns: Vec<(ColumnRef, String)>,
    },
    ClearPartitioning {
        table: ObjectRef<TableId>,
    },
    SetSorting {
        table: ObjectRef<TableId>,
        keys: Vec<SortKeyDef>,
    },
    ClearSorting {
        table: ObjectRef<TableId>,
    },
    CreateView {
        placeholder: Placeholder,
        schema: ObjectRef<SchemaId>,
        name: String,
        dialect: String,
        sql: String,
    },
    AlterView {
        view: ViewId,
        dialect: String,
        sql: String,
    },
    DropView {
        view: ViewId,
    },
    CreateMacro {
        placeholder: Placeholder,
        schema: ObjectRef<SchemaId>,
        name: String,
        implementations: Vec<MacroImplementationDef>,
    },
    DropMacro {
        macro_id: MacroId,
    },
    RegisterDataFile {
        placeholder: Placeholder,
        table: ObjectRef<TableId>,
        file: DataFile,
    },
    ExpireDataFile {
        table: TableId,
        file: DataFileId,
    },
    /// `data_file` overrides `file.data_file_id`, so a delete file can
    /// target a data file the same request registers.
    RegisterDeleteFile {
        placeholder: Placeholder,
        table: ObjectRef<TableId>,
        data_file: ObjectRef<DataFileId>,
        file: DeleteFile,
    },
    ExpireDeleteFile {
        table: TableId,
        file: DeleteFileId,
    },
    UpdateTableStats {
        table: ObjectRef<TableId>,
        record_count: u64,
        file_size_bytes: u64,
    },
    UpdateColumnStats {
        table: ObjectRef<TableId>,
        column: ColumnRef,
        stats: ColumnStats,
    },
    SetTag {
        target: TagTarget,
        key: String,
        value: String,
    },
    RemoveTag {
        target: TagTarget,
        key: String,
    },
    SetOption {
        scope: OptionScope,
        key: String,
        value: String,
    },
    UnsetOption {
        scope: OptionScope,
        key: String,
    },
    /// `row_id_start` keeps the rows' ids as [`Transaction::inline_insert_at`]
    /// does; absent, ids are allocated.
    InlineInsert {
        table: ObjectRef<TableId>,
        chunk: InlineChunk,
        row_id_start: Option<u64>,
    },
    InlineFileDelete {
        table: ObjectRef<TableId>,
        data_file: ObjectRef<DataFileId>,
        row_ids: Vec<u64>,
    },
    InlineDelete {
        table: ObjectRef<TableId>,
        row_id: u64,
    },
    FlushInlinedData {
        table: TableId,
        schema_version: u64,
        flushed: Vec<FlushedDataFile>,
    },
    SetCommitInfo {
        author: Option<String>,
        commit_message: Option<String>,
        commit_extra_info: Option<String>,
    },
}

/// One client transaction as an owned, replayable description. The
/// `baseline` is the snapshot the client validated its changes against;
/// a commit above it that conflicts with the request refuses the request.
#[derive(Debug, Clone, PartialEq)]
pub struct CommitRequest {
    /// The snapshot the client read and checked conflicts against.
    pub baseline: SnapshotId,
    /// The operations, in the order the client performed them.
    pub operations: Vec<RequestOperation>,
}

/// The id a placeholder resolved to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreatedId {
    /// A created schema.
    Schema(SchemaId),
    /// A created table and its columns in definition order.
    Table {
        /// The table.
        id: TableId,
        /// Its columns as `columns_of` lists them.
        columns: Vec<ColumnId>,
    },
    /// An added column.
    Column(ColumnId),
    /// A created view.
    View(ViewId),
    /// A created macro.
    Macro(MacroId),
    /// A registered data file.
    DataFile(DataFileId),
    /// A registered delete file.
    DeleteFile(DeleteFileId),
}

/// What a committed request produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReceipt {
    /// The minted snapshot; `None` for an options-only request.
    pub snapshot: Option<SnapshotId>,
    /// Every placeholder and the id it resolved to.
    pub created: Vec<(Placeholder, CreatedId)>,
}

/// Placeholder resolutions accumulated while replaying one attempt.
#[derive(Default)]
struct Resolved {
    created: Vec<(Placeholder, CreatedId)>,
    by_placeholder: HashMap<Placeholder, usize>,
}

impl Resolved {
    fn record(&mut self, placeholder: Placeholder, id: CreatedId) -> Result<()> {
        if self.by_placeholder.contains_key(&placeholder) {
            return Err(Error::Constraint(format!(
                "commit request reuses placeholder {}",
                placeholder.get()
            )));
        }
        self.by_placeholder.insert(placeholder, self.created.len());
        self.created.push((placeholder, id));
        Ok(())
    }

    fn lookup(&self, placeholder: Placeholder) -> Result<&CreatedId> {
        self.by_placeholder
            .get(&placeholder)
            .map(|index| &self.created[*index].1)
            .ok_or_else(|| {
                Error::Constraint(format!(
                    "commit request references placeholder {} before creating it",
                    placeholder.get()
                ))
            })
    }

    fn mismatch(placeholder: Placeholder, expected: &str) -> Error {
        Error::Constraint(format!(
            "commit request placeholder {} is not a {expected}",
            placeholder.get()
        ))
    }

    fn schema(&self, schema: ObjectRef<SchemaId>) -> Result<SchemaId> {
        match schema {
            ObjectRef::Existing(id) => Ok(id),
            ObjectRef::Created(placeholder) => match self.lookup(placeholder)? {
                CreatedId::Schema(id) => Ok(*id),
                _ => Err(Self::mismatch(placeholder, "schema")),
            },
        }
    }

    fn table(&self, table: ObjectRef<TableId>) -> Result<TableId> {
        match table {
            ObjectRef::Existing(id) => Ok(id),
            ObjectRef::Created(placeholder) => match self.lookup(placeholder)? {
                CreatedId::Table { id, .. } => Ok(*id),
                _ => Err(Self::mismatch(placeholder, "table")),
            },
        }
    }

    fn data_file(&self, file: ObjectRef<DataFileId>) -> Result<DataFileId> {
        match file {
            ObjectRef::Existing(id) => Ok(id),
            ObjectRef::Created(placeholder) => match self.lookup(placeholder)? {
                CreatedId::DataFile(id) => Ok(*id),
                _ => Err(Self::mismatch(placeholder, "data file")),
            },
        }
    }

    fn column(&self, column: ColumnRef) -> Result<ColumnId> {
        match column {
            ColumnRef::Existing(id) => Ok(id),
            ColumnRef::Added(placeholder) => match self.lookup(placeholder)? {
                CreatedId::Column(id) => Ok(*id),
                _ => Err(Self::mismatch(placeholder, "column")),
            },
            ColumnRef::Defined { table, index } => match self.lookup(table)? {
                CreatedId::Table { columns, .. } => usize::try_from(index)
                    .ok()
                    .and_then(|index| columns.get(index))
                    .copied()
                    .ok_or_else(|| {
                        Error::Constraint(format!(
                            "commit request names column {index} of placeholder table {}, which \
                             defines {} columns",
                            table.get(),
                            columns.len()
                        ))
                    }),
                _ => Err(Self::mismatch(table, "table")),
            },
        }
    }
}

/// Replays `request` onto `tx` in order, resolving placeholders as it goes.
async fn replay(
    request: &CommitRequest,
    tx: &mut Transaction,
    resolved: &mut Resolved,
) -> Result<()> {
    for operation in &request.operations {
        if !replay_definition(operation, tx, resolved).await?
            && !replay_table_shape(operation, tx, resolved).await?
            && !replay_inline(operation, tx, resolved).await?
        {
            replay_data(operation, tx, resolved).await?;
        }
    }
    Ok(())
}

/// Replays a schema, table, view, or macro operation; false when
/// `operation` is none of those.
async fn replay_definition(
    operation: &RequestOperation,
    tx: &mut Transaction,
    resolved: &mut Resolved,
) -> Result<bool> {
    use RequestOperation as Op;
    match operation {
        Op::CreateSchema { placeholder, name } => {
            let id = tx.create_schema(name).await?;
            resolved.record(*placeholder, CreatedId::Schema(id))?;
        }
        Op::DropSchema { schema } => tx.drop_schema(*schema).await?,
        Op::CreateTable {
            placeholder,
            schema,
            name,
            columns,
        } => {
            let schema = resolved.schema(*schema)?;
            let id = tx.create_table(schema, name, columns).await?;
            let columns = tx
                .columns_of(id)
                .await?
                .into_iter()
                .map(|column| column.id)
                .collect();
            resolved.record(*placeholder, CreatedId::Table { id, columns })?;
        }
        Op::RenameTable { table, new_name } => tx.rename_table(*table, new_name).await?,
        Op::SetTableSchema { table, schema } => {
            tx.set_table_schema(*table, resolved.schema(*schema)?)
                .await?;
        }
        Op::DropTable { table } => tx.drop_table(*table).await?,
        Op::CreateView {
            placeholder,
            schema,
            name,
            dialect,
            sql,
        } => {
            let id = tx
                .create_view(resolved.schema(*schema)?, name, dialect, sql)
                .await?;
            resolved.record(*placeholder, CreatedId::View(id))?;
        }
        Op::AlterView { view, dialect, sql } => tx.alter_view(*view, dialect, sql).await?,
        Op::DropView { view } => tx.drop_view(*view).await?,
        Op::CreateMacro {
            placeholder,
            schema,
            name,
            implementations,
        } => {
            let id = tx
                .create_macro(resolved.schema(*schema)?, name, implementations)
                .await?;
            resolved.record(*placeholder, CreatedId::Macro(id))?;
        }
        Op::DropMacro { macro_id } => tx.drop_macro(*macro_id).await?,
        _ => return Ok(false),
    }
    Ok(true)
}

/// Replays a column, partitioning, or sorting operation; false when
/// `operation` is none of those.
async fn replay_table_shape(
    operation: &RequestOperation,
    tx: &mut Transaction,
    resolved: &mut Resolved,
) -> Result<bool> {
    use RequestOperation as Op;
    match operation {
        Op::AddColumn {
            placeholder,
            table,
            def,
        } => {
            let id = tx.add_column(resolved.table(*table)?, def).await?;
            resolved.record(*placeholder, CreatedId::Column(id))?;
        }
        Op::RenameColumn {
            table,
            column,
            new_name,
        } => {
            tx.rename_column(resolved.table(*table)?, resolved.column(*column)?, new_name)
                .await?;
        }
        Op::AlterColumn {
            table,
            column,
            alteration,
        } => {
            tx.alter_column(
                resolved.table(*table)?,
                resolved.column(*column)?,
                alteration.clone(),
            )
            .await?;
        }
        Op::DropColumn { table, column } => {
            tx.drop_column(resolved.table(*table)?, resolved.column(*column)?)
                .await?;
        }
        Op::SetPartitioning { table, columns } => {
            let columns = columns
                .iter()
                .map(|(column, transform)| {
                    Ok(PartitionColumnDef {
                        column: resolved.column(*column)?,
                        transform: transform.clone(),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            tx.set_partitioning(resolved.table(*table)?, &columns)
                .await?;
        }
        Op::ClearPartitioning { table } => {
            tx.clear_partitioning(resolved.table(*table)?).await?;
        }
        Op::SetSorting { table, keys } => {
            tx.set_sorting(resolved.table(*table)?, keys).await?;
        }
        Op::ClearSorting { table } => tx.clear_sorting(resolved.table(*table)?).await?,
        _ => return Ok(false),
    }
    Ok(true)
}

/// Replays an inlined-data or commit-record operation; false when
/// `operation` is none of those.
async fn replay_inline(
    operation: &RequestOperation,
    tx: &mut Transaction,
    resolved: &mut Resolved,
) -> Result<bool> {
    use RequestOperation as Op;
    match operation {
        Op::InlineInsert {
            table,
            chunk,
            row_id_start,
        } => {
            let table = resolved.table(*table)?;
            match row_id_start {
                Some(start) => tx.inline_insert_at(table, chunk, *start, &[]).await?,
                None => tx.inline_insert(table, chunk, &[]).await?,
            };
        }
        Op::InlineFileDelete {
            table,
            data_file,
            row_ids,
        } => {
            tx.inline_file_delete(
                resolved.table(*table)?,
                resolved.data_file(*data_file)?,
                row_ids,
                &[],
            )
            .await?;
        }
        Op::SetCommitInfo {
            author,
            commit_message,
            commit_extra_info,
        } => tx.set_commit_info(
            author.as_deref(),
            commit_message.as_deref(),
            commit_extra_info.as_deref(),
        ),
        Op::InlineDelete { table, row_id } => {
            tx.inline_delete(resolved.table(*table)?, *row_id, &[])
                .await?;
        }
        Op::FlushInlinedData {
            table,
            schema_version,
            flushed,
        } => {
            tx.flush_inlined_data(*table, *schema_version, flushed)
                .await?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Replays a file, statistics, tag, or option operation.
async fn replay_data(
    operation: &RequestOperation,
    tx: &mut Transaction,
    resolved: &mut Resolved,
) -> Result<()> {
    use RequestOperation as Op;
    match operation {
        Op::RegisterDataFile {
            placeholder,
            table,
            file,
        } => {
            let id = tx
                .register_data_file(resolved.table(*table)?, file.clone(), &[])
                .await?;
            resolved.record(*placeholder, CreatedId::DataFile(id))?;
        }
        Op::ExpireDataFile { table, file } => tx.expire_data_file(*table, *file).await?,
        Op::RegisterDeleteFile {
            placeholder,
            table,
            data_file,
            file,
        } => {
            let mut file = file.clone();
            file.data_file_id = resolved.data_file(*data_file)?;
            let id = tx
                .register_delete_file(resolved.table(*table)?, file, &[])
                .await?;
            resolved.record(*placeholder, CreatedId::DeleteFile(id))?;
        }
        Op::ExpireDeleteFile { table, file } => tx.expire_delete_file(*table, *file).await?,
        Op::UpdateTableStats {
            table,
            record_count,
            file_size_bytes,
        } => {
            tx.update_table_stats(resolved.table(*table)?, *record_count, *file_size_bytes)
                .await?;
        }
        Op::UpdateColumnStats {
            table,
            column,
            stats,
        } => {
            tx.update_column_stats(
                resolved.table(*table)?,
                resolved.column(*column)?,
                stats.clone(),
            )
            .await?;
        }
        Op::SetTag { target, key, value } => tx.set_tag(*target, key, value).await?,
        Op::RemoveTag { target, key } => tx.remove_tag(*target, key).await?,
        Op::SetOption { scope, key, value } => tx.set_option(*scope, key, value).await?,
        Op::UnsetOption { scope, key } => tx.unset_option(*scope, key).await?,
        _ => {
            return Err(Error::Constraint(
                "commit request operation is not a data operation".into(),
            ));
        }
    }
    Ok(())
}

/// A [`CommitRequest`] as a commit-cycle member: replays the request onto
/// each attempt's premise and declines when a commit between the baseline
/// and that premise conflicts with what the replay changed.
pub(crate) struct RequestMember<'a> {
    request: &'a CommitRequest,
    receipt: Mutex<Option<CommitReceipt>>,
}

impl<'a> RequestMember<'a> {
    pub(crate) fn new(request: &'a CommitRequest) -> Self {
        Self {
            request,
            receipt: Mutex::new(None),
        }
    }

    /// The receipt of the attempt that landed.
    pub(crate) fn into_receipt(self) -> Result<CommitReceipt> {
        self.receipt
            .into_inner()
            .map_err(|_| Error::Constraint("commit request receipt lock poisoned".into()))?
            .ok_or_else(|| Error::Corruption("commit request landed without a receipt".into()))
    }
}

impl StageOnto for RequestMember<'_> {
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        db: &Store,
        projections: &std::sync::RwLock<ProjectionCache>,
    ) -> Result<Staging> {
        let head_before = batch.head_before();
        let baseline = self.request.baseline.get();
        if baseline > head_before {
            return Err(Error::Constraint(format!(
                "commit request baseline {baseline} is ahead of the catalog head {head_before}"
            )));
        }

        let (mut transaction, observed) = batch.begin_demand().await?;
        let mut resolved = Resolved::default();
        let result = replay(self.request, &mut transaction, &mut resolved).await;
        if result.is_ok() && baseline < head_before {
            let ours = ChangeSet::from_operations(transaction.inner.operations());
            if !ours.is_empty()
                && let Some(winner) =
                    commit::conflicting_change_between(db, baseline, head_before, &ours).await?
            {
                return Ok(Staging::Declined(Error::CommitConflict(format!(
                    "commit conflict: snapshot {winner} changed state this request read or wrote"
                ))));
            }
        }

        let staging = batch
            .finish_demand(transaction, observed, result, projections)
            .await?;
        if let Staging::Staged { ids, .. } = &staging {
            let snapshot = ids.first().copied().filter(|id| id.get() > head_before);
            let receipt = CommitReceipt {
                snapshot,
                created: resolved.created,
            };
            *self
                .receipt
                .lock()
                .map_err(|_| Error::Constraint("commit request receipt lock poisoned".into()))? =
                Some(receipt);
        }
        Ok(staging)
    }
}

#[cfg(test)]
mod tests;
