//! The row-form commit path: the expiry planner authors its cascade as
//! rows of the `ducklake_*` tables, and this module turns the accumulated
//! rows into one atomic store write. No client stages rows.
//!
//! Every value a row supplies is stored **verbatim**; one commit is one
//! atomic batch, reusing [`super::commit::diff_writes`]; and the commit is
//! head-preserving: it mints no snapshot, so a lost head race is re-driven
//! here against the head it finds, up to [`MAX_HEAD_PRESERVING_ATTEMPTS`].
//! The error after the last attempt carries the substring `conflict` (via
//! [`Error::CommitConflict`]'s `Display`).
//!
//! Translation applies every staged row to a cloned working
//! [`CatalogSnapshot`], then diffs it against the unmodified base exactly
//! as a verb-path commit diffs its closure's output.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

#[cfg(test)]
use slatedb::DbTransaction;
use tracing::{debug, warn};

use crate::{
    catalog::{
        CatalogSnapshot, ColumnInfo, IndexInfo, SnapshotId, Store, TableId,
        inline::materialize_inline_rows, projection::ProjectionCache,
    },
    data_file::{self, DataStore},
    error::{Error, Result},
    store::{
        StagedBytes,
        handle::ReadHandle,
        inline as store_inline,
        key::{EntityKey, InlineKey, InlineOperation, Key},
        proto, read, value,
    },
    transaction::{
        commit,
        index_maintenance::{StagedEntries, StagedIndexEntry, stage_index_entry_stream},
        session::CommitSession,
    },
};

mod apply;
mod decode;
pub(crate) mod dependencies;
mod expiry;
pub(crate) mod index_upkeep;
pub(crate) mod inline;
mod memory;
mod overlay;

#[cfg(test)]
mod tests;

use apply::{apply_op, collect_hard_deletes, is_inline_op};
use decode::Cursor;
use inline::translate_inline;

use crate::telemetry::{milliseconds, reporting_phase};

fn next_diagnostic_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
struct CommitPhases {
    head_view: Duration,
    inline: Duration,
    translate: Duration,
    stage: Duration,
    land: Duration,
}

/// Which `ducklake_*` table a staged row targets. `Snapshot`,
/// `SnapshotChanges`, and `SchemaVersions` all fold into one moraine
/// `snapshot` record; every other kind maps to one `EntityKey` variant or one
/// of the three unversioned statistics kinds.
// The discriminants are the staged-write wire protocol (the ABI's
// `table_kind` values): declaration order is load-bearing, pinned by
// `ALL` and its order test. Insert new kinds at the end only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum TableKind {
    /// `ducklake_snapshot`.
    Snapshot,
    /// `ducklake_snapshot_changes`.
    SnapshotChanges,
    /// `ducklake_schema`.
    Schema,
    /// `ducklake_table`.
    Table,
    /// `ducklake_view`.
    View,
    /// `ducklake_column`.
    Column,
    /// `ducklake_data_file`.
    DataFile,
    /// `ducklake_delete_file`.
    DeleteFile,
    /// `ducklake_table_stats`.
    TableStats,
    /// `ducklake_table_column_stats`.
    TableColumnStats,
    /// `ducklake_file_column_stats`.
    FileColumnStats,
    /// `ducklake_schema_versions`: one `(begin_snapshot, schema_version,
    /// table_id)` row per created-or-schema-altered table per commit. The
    /// first two must equal the batch's `ducklake_snapshot` values; each
    /// row lands as a `schema_version` record of its own.
    SchemaVersions,
    /// `ducklake_partition_info`.
    PartitionInfo,
    /// `ducklake_partition_column` — folded into its spec's record.
    PartitionColumn,
    /// `ducklake_file_partition_value` — folded into its file's record.
    FilePartitionValue,
    /// `ducklake_sort_info`.
    SortInfo,
    /// `ducklake_sort_expression` — folded into its spec's record.
    SortExpression,
    /// `ducklake_tag` — an entry in its object's container record.
    Tag,
    /// `ducklake_column_tag` — an entry embedded in its column's record.
    ColumnTag,
    /// `ducklake_files_scheduled_for_deletion` — the physical-deletion
    /// schedule, keyed by the scheduled file's id.
    FilesScheduledForDeletion,
    /// `ducklake_macro`.
    Macro,
    /// `ducklake_macro_impl` — folded into its macro's record.
    MacroImpl,
    /// `ducklake_macro_parameters` — folded into its macro's record.
    MacroParameters,
    /// `ducklake_column_mapping`.
    ColumnMapping,
    /// `ducklake_name_mapping` — folded into its mapping's record.
    NameMapping,
    /// `ducklake_metadata`: catalog options, keyed by `(key, scope,
    /// scope_id)`. Outside the snapshot protocol: rows overwrite the
    /// scope's option record in place, last write wins.
    Metadata,
    /// `ducklake_view_column_tag` — an entry embedded in its view's
    /// record, keyed within it by column name. Catalog version 1.1
    /// adds it, so it is last: a kind's position is its wire
    /// discriminant.
    ViewColumnTag,
    /// `ducklake_file_variant_stats` — entries folded into the
    /// `ducklake_file_column_stats` record of the column they describe.
    FileVariantStats,
}

impl TableKind {
    /// Every kind, in wire-discriminant order (`ALL[i] as i32 == i`).
    pub const ALL: [Self; 28] = [
        Self::Snapshot,
        Self::SnapshotChanges,
        Self::Schema,
        Self::Table,
        Self::View,
        Self::Column,
        Self::DataFile,
        Self::DeleteFile,
        Self::TableStats,
        Self::TableColumnStats,
        Self::FileColumnStats,
        Self::SchemaVersions,
        Self::PartitionInfo,
        Self::PartitionColumn,
        Self::FilePartitionValue,
        Self::SortInfo,
        Self::SortExpression,
        Self::Tag,
        Self::ColumnTag,
        Self::FilesScheduledForDeletion,
        Self::Macro,
        Self::MacroImpl,
        Self::MacroParameters,
        Self::ColumnMapping,
        Self::NameMapping,
        Self::Metadata,
        Self::ViewColumnTag,
        Self::FileVariantStats,
    ];
}

impl TryFrom<i32> for TableKind {
    type Error = i32;

    /// Decodes a wire discriminant; the unrecognized value comes back as
    /// the error.
    fn try_from(value: i32) -> std::result::Result<Self, i32> {
        usize::try_from(value)
            .ok()
            .and_then(|index| Self::ALL.get(index).copied())
            .ok_or(value)
    }
}

/// One column value in a staged row, typed to the small set of primitive
/// kinds every `ducklake_*` column uses. Decoding into the right proto
/// shape happens here, table-kind by table-kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    /// SQL `NULL`.
    Null,
    /// An unsigned integer column (every id, counter, and count).
    U64(u64),
    /// A signed integer column (currently only `snapshot_time`, a
    /// `TIMESTAMPTZ` carried as microseconds since the epoch).
    I64(i64),
    /// A boolean column.
    Bool(bool),
    /// A text column (also used for `UUID`, carried as its text form).
    Str(String),
}

/// One staged row mutation. `cells` are positional, in the exact
/// `ducklake_*` column order pinned in
/// `crates/moraine-duckdb/cpp/metadata_tables.cpp`.
#[derive(Debug, Clone)]
pub enum RowOperation {
    /// A new row: becomes a live `current` record (versioned kinds) or
    /// overwrites the current record in place (unversioned statistics
    /// kinds).
    Insert {
        /// The row's table.
        table: TableKind,
        /// The row's column values, in table order.
        cells: Vec<Cell>,
    },
    /// A row removed with no history mirror: the unversioned statistics
    /// kinds and the deletion schedule, plus the hard prunes maintenance
    /// issues — snapshot records, dead entity versions (`current` or
    /// `history`, named by their `end_snapshot`), and dead tag entries.
    Delete {
        /// The row's table.
        table: TableKind,
        /// The removed row's key columns, in table order (id columns
        /// only — see [`Self::Insert`]'s `cells` for the full row shape).
        cells: Vec<Cell>,
    },
    /// Removes every `inline/file_delete` record for `table_id` and the
    /// existence marker with them, so `ducklake_inlined_delete_<table_id>`
    /// stops resolving. Staged by that table's drop.
    InlineFileDeleteTableDrop {
        /// Owning table.
        table_id: u64,
    },
    /// Removes exactly the named inline row versions, preserving other
    /// rows in their chunks. Repeated identities are removed once.
    InlineRowsDelete {
        /// Owning table.
        table_id: u64,
        /// Schema version containing the rows.
        schema_version: u64,
        /// Selected `(row_id, begin_snapshot)` identities.
        rows: Vec<(u64, u64)>,
    },
    /// Removes only the `inline/schema` record for one `(table_id,
    /// schema_version)`, leaving other schema versions' `inline/*` records
    /// untouched.
    InlineSchemaDrop {
        /// Owning table.
        table_id: u64,
        /// The schema version deregistered.
        schema_version: u64,
    },
}

/// A malformed staged row: wrong cell count or a cell of the wrong kind
/// for its column.
fn corrupt_row(table: TableKind, detail: impl std::fmt::Display) -> Error {
    Error::Corruption(format!("staged row for {table:?}: {detail}"))
}

/// A row-form transaction: one SlateDB transaction opened by `begin`,
/// accumulating [`RowOperation`]s via [`stage`](Self::stage) until
/// [`commit`](Self::commit) translates and lands them all in one atomic
/// batch, or [`rollback`](Self::rollback) discards them.
pub struct StagedTransaction {
    diagnostic_id: u64,
    db_tx: Arc<CommitSession>,
    ops: Vec<RowOperation>,
    staging: memory::StagingMemory,
    projections: Arc<std::sync::RwLock<ProjectionCache>>,
    /// The open store, so a lost head race can re-drive on a fresh
    /// session. Absent only in tests that drive a transaction without a
    /// catalog, where a lost race is final.
    store: Option<Arc<Store>>,
    memory: Arc<crate::store::cache::CacheCounters>,
}

impl StagedTransaction {
    /// Opens a fresh transaction at the current head. Nothing is staged
    /// yet; [`stage`](Self::stage) accumulates rows in memory only. A
    /// successful commit folds its batch into `projections` (a catalog's
    /// shared maintained-projection state).
    pub(crate) fn begin(
        db_tx: CommitSession,
        projections: Arc<std::sync::RwLock<ProjectionCache>>,
        store: Option<Arc<Store>>,
        memory: Arc<crate::store::cache::CacheCounters>,
    ) -> Self {
        Self {
            diagnostic_id: next_diagnostic_id(),
            db_tx: Arc::new(db_tx),
            ops: Vec::new(),
            staging: memory::StagingMemory::default(),
            projections,
            store,
            memory,
        }
    }

    /// Opens a transaction at `catalog`'s head.
    pub(crate) async fn begin_at_head(catalog: &crate::Catalog) -> Result<Self> {
        Ok(Self::begin(
            catalog.begin_commit_session().await?,
            Arc::clone(catalog.projections()),
            Some(catalog.store()),
            catalog.cache_counters(),
        ))
    }

    /// As [`begin`](Self::begin), but with a throwaway, never-served
    /// projection state — for tests that drive a `StagedTransaction`
    /// directly without a `Catalog`.
    #[cfg(test)]
    pub(crate) fn begin_detached(catalog: &crate::Catalog, db_tx: DbTransaction) -> Self {
        Self::begin(
            CommitSession::folder(db_tx),
            Arc::new(std::sync::RwLock::new(ProjectionCache::empty())),
            Some(catalog.store()),
            Arc::default(),
        )
    }

    /// As [`begin_detached`](Self::begin_detached), but sharing `catalog`'s
    /// projections — for tests that commit here and then read back through
    /// the handle.
    #[cfg(test)]
    pub(crate) fn begin_detached_on(catalog: &crate::Catalog, db_tx: DbTransaction) -> Self {
        Self::begin(
            CommitSession::folder(db_tx),
            Arc::clone(catalog.projections()),
            Some(catalog.store()),
            catalog.cache_counters(),
        )
    }

    /// Accumulates one row mutation. Nothing touches the store until
    /// [`commit`](Self::commit). A memory refusal is retained for commit; use
    /// [`try_stage`](Self::try_stage) to receive it immediately.
    pub fn stage(&mut self, op: RowOperation) {
        let _ = self.try_stage(op);
    }

    /// Stages a row within the transaction's memory allowance. A refusal
    /// releases its authored rows and makes the transaction uncommittable.
    ///
    /// # Errors
    ///
    /// Returns a constraint error on exhausted staging memory or an earlier
    /// refusal.
    pub fn try_stage(&mut self, op: RowOperation) -> Result<()> {
        self.staging.push(&mut self.ops, op)
    }

    /// Discards every staged row without writing anything.
    pub fn rollback(self) {
        commit::rollback(self.db_tx);
    }

    /// Snapshot records as this transaction sees them: the committed
    /// rows at its read point, minus the snapshot deletes staged so far.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged snapshot-delete row
    /// is malformed.
    pub async fn visible_snapshots(&self) -> Result<Vec<proto::SnapshotValue>> {
        let committed = read::scan_snapshots(self.read_handle()).await?;
        debug!(
            transaction_id = self.diagnostic_id,
            records = committed.len(),
            "scanned committed snapshots for staged transaction"
        );

        let mut deleted = BTreeSet::new();
        for op in &self.ops {
            if let RowOperation::Delete {
                table: TableKind::Snapshot,
                cells,
            } = op
            {
                let mut c = Cursor::new(TableKind::Snapshot, cells);
                deleted.insert(c.u64()?);
                c.finish()?;
            }
        }

        Ok(committed
            .iter()
            .filter(|s| !deleted.contains(&s.snapshot_id))
            .cloned()
            .collect())
    }

    fn read_handle(&self) -> ReadHandle<'_> {
        self.db_tx.handle()
    }

    /// The versions a reader keeping only rows live at `filter_snapshot`
    /// needs, resolved against this transaction's own read point.
    async fn versions_for(&self, filter_snapshot: Option<u64>) -> Result<read::Versions> {
        if filter_snapshot.is_none() {
            return Ok(read::Versions::LiveAndEnded);
        }
        let head = read::read_head(self.read_handle())
            .await?
            .map(|head| head.snapshot_id);

        Ok(read::versions_for(filter_snapshot, head))
    }

    /// Reads one operation's committed rows without retaining decoded records.
    async fn committed_rows<T>(
        &self,
        kind: read::EntityRecordKind,
        versions: read::Versions,
        scope: Option<u64>,
        extract: impl Fn(&read::EntityRecord) -> Option<T>,
    ) -> Result<Vec<T>> {
        let handle = self.read_handle();
        read::consistent(handle, || async {
            let mut cursor = read::EntityCursor::open(
                handle,
                kind,
                versions,
                scope,
                crate::read_policy::CacheAdmission::Retain,
            )
            .await?;
            let mut rows = Vec::new();
            let mut memory = crate::MemoryReservation::reserve(0)?;
            let mut current_records = 0_usize;
            let mut history_records = 0_usize;
            while let Some(record_owner) = cursor.next().await? {
                let record = record_owner.value().clone();
                if record.lifecycle().is_some_and(|(_, end)| end.is_some()) {
                    history_records += 1;
                } else {
                    current_records += 1;
                }
                if let Some(row) = extract(&record) {
                    memory.resize(memory.bytes().saturating_add(record.estimated_bytes()))?;
                    rows.push(row);
                }
            }
            debug!(
                transaction_id = self.diagnostic_id,
                ?kind,
                ?versions,
                scope,
                current_records,
                history_records,
                records = rows.len(),
                "scanned committed entities for staged transaction"
            );
            Ok(rows)
        })
        .await
    }

    /// `T`'s rows as this transaction sees them: the committed rows at its
    /// read point with its own staged rows over them. A caller keeping only
    /// rows live at `filter_snapshot` reads the ended half only while that
    /// bound lies behind the read point; the rows are the same either way.
    async fn visible_versioned<T: overlay::Versioned>(
        &self,
        filter_snapshot: Option<u64>,
    ) -> Result<Vec<T>> {
        let versions = self.versions_for(filter_snapshot).await?;
        let committed = self
            .committed_rows(T::RECORD, versions, None, T::from_record)
            .await?;
        overlay::overlay_versioned(&self.ops, committed)
    }

    /// `T`'s rows as this transaction sees them: the committed rows at its
    /// read point with its own staged rows over them.
    async fn visible_unversioned<T: overlay::Unversioned>(&self) -> Result<Vec<T>> {
        let committed = self
            .committed_rows(
                T::RECORD,
                read::Versions::LiveAndEnded,
                None,
                T::from_record,
            )
            .await?;
        overlay::overlay_unversioned(&self.ops, committed)
    }

    /// As [`visible_unversioned`](Self::visible_unversioned), narrowed to
    /// one table as [`visible_versioned_of`](Self::visible_versioned_of) is.
    async fn visible_unversioned_of<T: overlay::Unversioned + overlay::TableScoped>(
        &self,
        table_id: u64,
    ) -> Result<Vec<T>> {
        let committed = self
            .committed_rows(
                T::RECORD,
                read::Versions::LiveAndEnded,
                Some(table_id),
                T::from_record,
            )
            .await?;
        let mut rows = overlay::overlay_unversioned(&self.ops, committed)?;
        rows.retain(|row| row.table_id() == table_id);
        Ok(rows)
    }

    /// `ducklake_data_file` rows as this transaction sees them: committed
    /// rows at its read point with its own staged rows over them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_data_files(&self) -> Result<Vec<proto::DataFileValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_delete_file` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_delete_files(&self) -> Result<Vec<proto::DeleteFileValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_column` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_columns(&self) -> Result<Vec<proto::ColumnValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_table` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_tables(&self) -> Result<Vec<proto::TableValue>> {
        self.visible_versioned(None).await
    }

    /// As [`visible_file_column_stats`](Self::visible_file_column_stats),
    /// narrowed to one table, as
    /// [`visible_data_files_of`](Self::visible_data_files_of).
    ///
    /// # Errors
    ///
    /// As [`visible_file_column_stats`](Self::visible_file_column_stats).
    pub async fn visible_file_column_stats_of(
        &self,
        table_id: u64,
    ) -> Result<Vec<proto::FileColumnStatsValue>> {
        self.visible_unversioned_of(table_id).await
    }

    /// `ducklake_schema` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_schemas(&self) -> Result<Vec<proto::SchemaValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_view` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_views(&self) -> Result<Vec<proto::ViewValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_partition_info` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_partition_info(&self) -> Result<Vec<proto::PartitionValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_sort_info` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_sort_info(&self) -> Result<Vec<proto::SortValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_macro` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_macros(&self) -> Result<Vec<proto::MacroValue>> {
        self.visible_versioned(None).await
    }

    /// `ducklake_table_column_stats` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_table_column_stats(&self) -> Result<Vec<proto::TableColumnStatsValue>> {
        self.visible_unversioned().await
    }

    /// `ducklake_column_mapping` rows as this transaction sees them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_mappings(&self) -> Result<Vec<proto::MappingValue>> {
        self.visible_unversioned().await
    }

    /// The `ducklake_tag` container records as this transaction sees them,
    /// with its staged tag rows folded into the containers.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_tag_containers(&self) -> Result<Vec<proto::TagValue>> {
        let committed = self
            .committed_rows(
                read::EntityRecordKind::Tag,
                read::Versions::LiveAndEnded,
                None,
                |r| match r {
                    read::EntityRecord::Tag(v) => Some((**v).clone()),
                    _ => None,
                },
            )
            .await?;
        overlay::overlay_tag_containers(&self.ops, committed)
    }

    /// The option-scope records as this transaction sees them, as
    /// `(scope_kind, scope_id, options)` triples — the shape the
    /// `ducklake_metadata` projection flattens.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_option_scopes(&self) -> Result<Vec<(u64, u64, proto::OptionScopeValue)>> {
        let committed = self
            .committed_rows(
                read::EntityRecordKind::Option,
                read::Versions::LiveAndEnded,
                None,
                |r| match r {
                    read::EntityRecord::Option {
                        scope_kind,
                        scope_id,
                        value,
                    } => Some((*scope_kind, *scope_id, (**value).clone())),
                    _ => None,
                },
            )
            .await?;
        overlay::overlay_option_scopes(&self.ops, committed)
    }

    /// The view-column tags visible to this transaction, with each view's id.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_view_column_tags(&self) -> Result<Vec<(u64, proto::ViewColumnTag)>> {
        let views = self.visible_views().await?;
        let rows = crate::ffi_support::view_column_tag_rows_from(
            views.iter().map(crate::ffi_support::ViewColumnTags::from),
        )
        .into_iter()
        .map(|row| {
            (
                row.view_id,
                proto::ViewColumnTag {
                    column_name: row.column_name,
                    key: row.key,
                    value: row.value,
                    begin_snapshot: row.begin_snapshot,
                    end_snapshot: row.end_snapshot,
                },
            )
        })
        .collect();
        overlay::overlay_view_column_tags(&self.ops, rows)
    }

    /// The `schema_version` records as this transaction sees them, as
    /// `(table_id, begin_snapshot, schema_version)` triples: the committed
    /// records with the transaction's own inserts and deletes over them.
    ///
    /// # Errors
    ///
    /// Returns an error if the scan fails or a staged row is malformed.
    pub async fn visible_schema_version_records(&self) -> Result<Vec<(u64, u64, u64)>> {
        let mut records = read::scan_schema_versions(self.read_handle()).await?;
        debug!(
            transaction_id = self.diagnostic_id,
            records = records.len(),
            "scanned committed schema versions for staged transaction"
        );

        // A staged delete removes committed records and any staged insert
        // before it; a staged insert after the delete survives.
        let mut deleted = HashSet::new();
        let mut inserted = Vec::new();
        for op in &self.ops {
            match op {
                RowOperation::Insert { table, cells } if *table == TableKind::SchemaVersions => {
                    inserted.push(decode::decode_schema_version_row(cells)?);
                }
                RowOperation::Delete { table, cells } if *table == TableKind::SchemaVersions => {
                    let (table_id, begin_snapshot, _) = decode::decode_schema_version_row(cells)?;
                    deleted.insert((table_id, begin_snapshot));
                    inserted.retain(|(t, b, _)| !(*t == table_id && *b == begin_snapshot));
                }
                _ => {}
            }
        }
        records.retain(|(t, b, _)| !deleted.contains(&(*t, *b)));
        records.extend(inserted);

        Ok(records)
    }

    /// Translates every staged row and lands them in one atomic batch,
    /// head-preserving: no new snapshot record, and `sys/head` keeps its
    /// snapshot id while its batch count advances. Returns that id.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Constraint`] or [`Error::Corruption`] if the
    /// staged rows are malformed, insert or update a versioned entity, or
    /// expire the head snapshot. Returns [`Error::CommitConflict`] when
    /// the head race is lost on every one of [`MAX_HEAD_PRESERVING_ATTEMPTS`];
    /// the store is left unchanged by the loser. An unacknowledged
    /// submission returns [`Error::CommitOutcomeUnknown`]; retain external
    /// files and reconcile the operation before resubmitting.
    pub async fn commit(self) -> Result<SnapshotId> {
        // Boxed: the reporting commit's future is large enough that keeping
        // it inline grows every caller's own.
        Box::pin(self.commit_reporting())
            .await
            .map(|report| report.snapshot_id)
    }

    /// As [`commit`](Self::commit), also reporting what the batch weighed.
    ///
    /// # Errors
    ///
    /// As [`commit`](Self::commit).
    pub async fn commit_reporting(self) -> Result<CommitReport> {
        if let Err(error) = self.staging.check() {
            commit::rollback(self.db_tx);
            return Err(error);
        }
        let started = Instant::now();
        let Self {
            diagnostic_id,
            db_tx,
            ops,
            staging: _,
            projections,
            store,
            memory,
        } = self;
        let staged_cost = match admit_staged_cost(&ops) {
            Ok(cost) => cost,
            Err(error) => {
                commit::rollback(db_tx);
                return Err(error);
            }
        };

        let mut phases = CommitPhases::default();
        let phase_started = Instant::now();
        let base = reporting_phase(
            "write-dependencies",
            dependencies::load(db_tx.handle(), &ops),
        )
        .await;
        let base = match base {
            Ok(base) => Arc::new(base),
            Err(err) => {
                commit::rollback(db_tx);
                return Err(err);
            }
        };
        phases.head_view = phase_started.elapsed();

        let landing = Landing {
            diagnostic_id,
            projections,
            store,
            memory,
            size: StagedSize {
                rows: ops.len(),
                cost: staged_cost,
                bytes: StagedBytes::default(),
            },
            started,
        };
        landing.drive(db_tx, base, &ops, phases).await
    }
}

/// Refuses a batch over [`MAX_STAGED_COST_PER_COMMIT`] unless its shape is
/// exempt, returning the cost it was measured at.
fn admit_staged_cost(ops: &[RowOperation]) -> Result<usize> {
    let staged_cost = staged_cost(ops);
    if staged_cost > MAX_STAGED_COST_PER_COMMIT {
        if !exempt_from_staged_cost(ops) {
            return Err(oversized_staged_cost(staged_cost));
        }
        // Reported rather than passed silently: the ceiling is there
        // because a batch is held whole in memory and leaves as one
        // PUT, and a flush over it pays that cost like any other.
        warn!(
            staged_cost,
            limit = MAX_STAGED_COST_PER_COMMIT,
            "a flush staged more than a commit's ceiling and was let through"
        );
    }
    Ok(staged_cost)
}

/// What landing a staged commit needs beside its rows and its session.
struct Landing {
    diagnostic_id: u64,
    projections: Arc<std::sync::RwLock<ProjectionCache>>,
    /// The open store, for a fresh session when the head race is lost.
    store: Option<Arc<Store>>,
    memory: Arc<crate::store::cache::CacheCounters>,
    size: StagedSize,
    started: Instant,
}

impl Landing {
    /// Stages `ops` against `base` and lands them, re-driving a lost head
    /// race against the head it finds up to [`MAX_HEAD_PRESERVING_ATTEMPTS`].
    async fn drive(
        self,
        mut db_tx: Arc<CommitSession>,
        mut base: Arc<CatalogSnapshot>,
        ops: &[RowOperation],
        mut phases: CommitPhases,
    ) -> Result<CommitReport> {
        let durability = self
            .store
            .as_deref()
            .map(Store::commit_durability)
            .unwrap_or_default();
        let commit_log = self.store.as_deref().and_then(Store::commit_log).cloned();
        let mut attempt = 0_usize;
        loop {
            let staged = match stage_rows(&db_tx, &base, ops, &self.projections, &mut phases).await
            {
                Ok(staged) => staged,
                Err(err) => {
                    commit::rollback(db_tx);
                    return Err(err);
                }
            };
            let RowsStaged {
                result_id,
                writes,
                staged_bytes,
            } = staged;

            // Landed off-task: the write cannot be retracted once issued, so a
            // host interrupt races the wait, not the write.
            let phase_started = Instant::now();
            let landed = reporting_phase(
                "commit-batch",
                commit::commit_batch_off_task(
                    db_tx,
                    commit::HeadTransition {
                        before: base.snapshot.snapshot_id,
                        after: result_id,
                    },
                    writes,
                    staged_bytes,
                    commit::OwnedLanding {
                        projections: Arc::clone(&self.projections),
                        log: commit_log.clone(),
                    },
                    durability.clone(),
                ),
            )
            .await?;
            phases.land = phase_started.elapsed();
            match landed {
                commit::Landed::Committed(commit_timings) => {
                    self.memory.record_commit(0, staged_bytes.0);
                    let size = StagedSize {
                        bytes: staged_bytes,
                        ..self.size
                    };
                    staged_landed(
                        self.diagnostic_id,
                        result_id,
                        size,
                        &phases,
                        commit_timings,
                        self.started,
                    );
                    return Ok(CommitReport {
                        snapshot_id: SnapshotId::new(result_id),
                        staged_bytes: staged_bytes.0,
                    });
                }
                commit::Landed::LostRace => {
                    // The commit derives nothing from the head: its rows are
                    // as good against the head it finds now, so the race is
                    // moraine's own to re-drive.
                    let Some(store) = self
                        .store
                        .as_deref()
                        .filter(|_| attempt < MAX_HEAD_PRESERVING_ATTEMPTS)
                    else {
                        return Err(staged_lost_race(result_id, self.size.rows));
                    };
                    attempt += 1;
                    tokio::time::sleep(commit::retry_backoff(attempt)).await;
                    db_tx = Arc::new(store.begin_commit_session().await?);
                    base = reporting_phase("head-view", dependencies::load(db_tx.handle(), ops))
                        .await
                        .map(Arc::new)?;
                    debug!(
                        transaction_id = self.diagnostic_id,
                        attempt,
                        head = base.snapshot.snapshot_id,
                        "head-preserving commit lost the head race; re-driving"
                    );
                }
            }
        }
    }
}

/// One commit's rows translated and staged onto a transaction.
struct RowsStaged {
    result_id: u64,
    writes: Vec<commit::StagedWrite>,
    staged_bytes: StagedBytes,
}

/// Translates `ops` against `base` and stages the result onto `db_tx`: the
/// inline translation, then the entity diff, the head stamp, and the
/// batch. Nothing is rolled back on an error; the transaction is the
/// caller's.
async fn stage_rows(
    db_tx: &Arc<CommitSession>,
    base: &CatalogSnapshot,
    ops: &[RowOperation],
    projections: &std::sync::RwLock<ProjectionCache>,
    phases: &mut CommitPhases,
) -> Result<RowsStaged> {
    db_tx.reserve_translation(memory::authored_bytes(ops).saturating_mul(4))?;

    let phase_started = Instant::now();
    let inline_writes = reporting_phase(
        "translate-inline",
        translate_inline(db_tx, projections, ops),
    )
    .await?;
    phases.inline = phase_started.elapsed();

    let phase_started = Instant::now();
    let result_id = base.snapshot.snapshot_id;
    let mut writes = translate_maintenance(base, ops)?;
    phases.translate = phase_started.elapsed();

    let phase_started = Instant::now();
    // A maintenance batch stamps the head too, reusing the standing
    // snapshot id.
    writes.push(commit::head_stamp(result_id, base.batch_seq));
    let staged_bytes = stage_batch(db_tx, &mut writes, inline_writes).await?;
    phases.stage = phase_started.elapsed();

    Ok(RowsStaged {
        result_id,
        writes,
        staged_bytes,
    })
}

/// What a landed commit produced.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CommitReport {
    /// The snapshot the commit's rows are visible at.
    pub snapshot_id: SnapshotId,
    /// Encoded key and value bytes in the committed store batch.
    pub staged_bytes: u64,
}

/// Folds in the inline writes and stages the whole batch onto `db_tx`,
/// returning what the batch weighs. The caller has already stamped the head.
async fn stage_batch(
    db_tx: &CommitSession,
    writes: &mut Vec<commit::StagedWrite>,
    inline_writes: Vec<commit::StagedWrite>,
) -> Result<StagedBytes> {
    writes.extend(inline_writes);
    commit::stage_writes_on(db_tx, writes).await
}

/// One landed staged commit's summary event.
/// What one commit staged, the three ways the summary measures it.
#[derive(Clone, Copy)]
struct StagedSize {
    /// Staged row operations.
    rows: usize,
    /// Those operations against [`MAX_STAGED_COST_PER_COMMIT`].
    cost: usize,
    /// Their encoded size.
    bytes: StagedBytes,
}

fn staged_landed(
    transaction_id: u64,
    result_id: u64,
    staged: StagedSize,
    phases: &CommitPhases,
    commit_timings: commit::CommitTimings,
    started: Instant,
) {
    debug!(
        transaction_id,
        snapshot = result_id,
        staged_rows = staged.rows,
        staged_cost = staged.cost,
        staged_bytes = staged.bytes.0,
        head_view_ms = milliseconds(phases.head_view),
        inline_ms = milliseconds(phases.inline),
        translate_ms = milliseconds(phases.translate),
        stage_ms = milliseconds(phases.stage),
        land_ms = milliseconds(phases.land),
        durable_ms = milliseconds(commit_timings.durable),
        projection_ms = milliseconds(commit_timings.projection),
        elapsed_ms = milliseconds(started.elapsed()),
        "staged commit landed"
    );
}

/// The most a single commit may stage, counted as inserts plus twice the
/// updates plus deletes. A batch is held whole in memory and leaves as one
/// object-store PUT, so an oversized one is refused up front rather than
/// discovered as a slow commit.
const MAX_STAGED_COST_PER_COMMIT: usize = 100_000;

/// How many times a head-preserving commit re-drives a lost head race
/// before giving up: a session committing without pause moves the head
/// every few milliseconds, and the commit must land between two of them.
const MAX_HEAD_PRESERVING_ATTEMPTS: usize = 10;

/// Whether `ops` may exceed [`MAX_STAGED_COST_PER_COMMIT`].
///
/// A flush arrives as one DuckLake transaction and its caller cannot split
/// it, so refusing an oversized one strands what it was going to move and
/// leaves every later flush larger than the one refused. Its own
/// operations are table-scoped and few, so this does not fire in practice;
/// it is here so that a change making a flush expensive again degrades to
/// a slow commit rather than to a backlog nothing can drain. An
/// inlined-delete table's drop is unsplittable the same way: the table
/// sets how many records go, not the caller's snapshot batch.
fn exempt_from_staged_cost(ops: &[RowOperation]) -> bool {
    ops.iter()
        .any(|op| matches!(op, RowOperation::InlineFileDeleteTableDrop { .. }))
}

/// What `ops` costs against [`MAX_STAGED_COST_PER_COMMIT`]: one per row.
fn staged_cost(ops: &[RowOperation]) -> usize {
    ops.len()
}

/// The refusal for an oversized batch. Its text must avoid DuckLake's
/// retry substrings (`conflict`, `concurrent`, `unique`, `primary key`),
/// which would re-drive a commit that can only fail the same way.
fn oversized_staged_cost(staged: usize) -> Error {
    Error::Constraint(format!(
        "commit stages {staged} operations, counted as inserts plus twice the updates \
         plus deletes, above the {MAX_STAGED_COST_PER_COMMIT} a single commit allows. \
         Split the work into several smaller commits."
    ))
}

/// The lost-race error for a staged commit that exhausted its re-drives,
/// logged as it is built. Its text must contain `conflict`: DuckLake's
/// retry loop scans for it.
fn staged_lost_race(result_id: u64, staged_rows: usize) -> Error {
    debug!(
        attempted_snapshot = result_id,
        staged_rows, "staged commit lost the head race on every attempt; DuckLake re-drives"
    );
    Error::CommitConflict(format!(
        "a concurrent commit changed state this one read or wrote \
         (attempted snapshot {result_id}); the commit lost the head race \
         {MAX_HEAD_PRESERVING_ATTEMPTS} times"
    ))
}

/// Translates a head-preserving maintenance commit: the head snapshot id
/// is retained and no snapshot record is written. Only raw deletes,
/// schedule inserts, option writes, and inline ops are legal; anything
/// versioned is a constraint violation.
fn translate_maintenance(
    base: &CatalogSnapshot,
    ops: &[RowOperation],
) -> Result<Vec<commit::StagedWrite>> {
    let head = base.snapshot.snapshot_id;

    let mut state = base.clone();
    state.admit(memory::metadata_bytes(ops).saturating_mul(4))?;
    let mut direct = Vec::new();
    let hard_deleted = collect_hard_deletes(ops)?;
    let mut touched = commit::Touched::default();
    for op in ops {
        let allowed = matches!(
            op,
            RowOperation::Delete { .. }
                | RowOperation::Insert {
                    table: TableKind::FilesScheduledForDeletion | TableKind::Metadata,
                    ..
                }
        ) || is_inline_op(op);
        if !allowed {
            return Err(Error::Constraint(
                "a staged commit may only maintain unversioned state (maintenance \
                 deletes, deletion-schedule inserts, and ducklake_metadata writes)"
                    .to_string(),
            ));
        }
        apply_op(&mut state, op, &mut direct, &hard_deleted, &mut touched)?;
    }

    let mut writes = commit::diff_touched(base, &state, head, &touched);
    writes.extend(direct);
    Ok(writes)
}
