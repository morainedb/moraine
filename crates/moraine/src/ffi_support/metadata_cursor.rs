//! Bounded, operation-owned pages of committed metadata.

use std::{any::Any, sync::Arc};

use super::{
    ColumnRecord, DataFileRecord, DeleteFileRecord, FileColumnStatsRecord, GcFileRecord,
    MacroRecord, MappingRecord, PartitionRecord, SchemaRecord, SortRecord, TableColumnStatsRecord,
    TableKind, TableRecord, TableStatsRecord, ViewRecord,
};
use crate::{
    Error, MemoryReservation, ReadOnlyCatalog, Result, TableId,
    cache::shared::Shared,
    catalog::{
        FileRecords, ReadPoint,
        file_bounds::{BoundSide, column_keys_bounds, encode_bound},
        holds_decoded_list,
        index_policy::ducklake_base_type,
    },
    store::{
        handle::OwnedReadHandle,
        read::{
            self, ColumnScope, EntityRecord, EntityRecordKind, OwnedEntityCursor,
            OwnedSnapshotCursor,
            file_bounds::{ColumnBounds, PrunedFiles, pruned_files},
        },
    },
};

mod file_changes;
pub use file_changes::{FileChange, FileChangeCursor, FileChangeKind};
mod schema_versions;
mod snapshot;
pub use snapshot::SnapshotSelection;

const PAGE_RECORDS: usize = 64;
// Stop after the parent crossing this allowance; one parent is indivisible.
const PAGE_BYTES: u64 = 1024 * 1024;

/// One metadata page and its working-memory allowance.
pub struct MetadataPage<T> {
    /// Decoded records in deterministic cursor order.
    pub records: Vec<T>,
    memory: Vec<Arc<MemoryReservation>>,
}

impl<T> MetadataPage<T> {
    /// Working-memory reservations the page holds until it is dropped, one per
    /// decoded parent record.
    #[must_use]
    pub fn retained_memory(&self) -> &[Arc<MemoryReservation>] {
        &self.memory
    }
}

/// One column's inclusive range as a scan pushes it down, each side in the
/// text DuckLake writes its statistics with. An absent side is unbounded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRange {
    /// The column the range applies to.
    pub column_id: u64,
    /// The type the scan read the column as. A range whose type is not the
    /// one the catalog records excludes nothing: its bounds are in an
    /// order the recorded entries are not keyed in.
    pub column_type: String,
    /// Lowest value the scan can match.
    pub lower: Option<String>,
    /// Highest value the scan can match.
    pub upper: Option<String>,
}

/// A metadata scan retaining one immutable read point, without a decoded cache.
pub struct MetadataCursor {
    table: TableKind,
    scope: ReadOnlyCatalog,
    table_id: Option<u64>,
    pruned: Option<Shared<PrunedFiles>>,
    live_bound: Option<u64>,
    selected_snapshot: Option<u64>,
    base_finished: bool,
    columns: ColumnScope,
    /// Whether the source drops the columns outside [`Self::columns`] by
    /// key. A scan that holds what it reads drops them above the source,
    /// so the list it holds is every column's.
    source_scoped: bool,
    source: MetadataSource,
    pending: Option<Box<dyn Any + Send>>,
    filling: Option<Fill>,
}

impl ColumnRange {
    /// The canonical bounds of this range on a column of `column_type`. A
    /// side the type cannot encode is dropped, which only widens the scan.
    fn canonical(&self, column_type: &str) -> ColumnBounds {
        let encode = |text: &Option<String>, side| {
            text.as_deref()
                .and_then(|text| encode_bound(column_type, side, text, Some(true)).ordered())
        };
        ColumnBounds {
            column_id: self.column_id,
            lower: encode(&self.lower, BoundSide::Low),
            upper: encode(&self.upper, BoundSide::High),
        }
    }
}

/// Whether `bounds` holds the value a file predating the column reads, so
/// such a file may match a range that no entry places it in. A default that
/// no canonical key encodes is treated as held, since it cannot be ruled
/// out.
fn admits_the_default(default: Option<&str>, column_type: &str, bounds: &ColumnBounds) -> bool {
    let Some(default) = default else {
        // No default reads as NULL, which no comparison range matches.
        return false;
    };
    let Some(value) = encode_bound(column_type, BoundSide::Low, default, Some(true)).ordered()
    else {
        return true;
    };
    bounds.lower.as_ref().is_none_or(|lower| value >= *lower)
        && bounds.upper.as_ref().is_none_or(|upper| value <= *upper)
}

/// The files of `table_id` the ranges admit, or `None` when they narrow
/// nothing and every record is read.
async fn admitted_files(
    scope: &ReadOnlyCatalog,
    revision: u64,
    table_id: u64,
    ranges: &[ColumnRange],
) -> Result<Option<Shared<PrunedFiles>>> {
    let handle = scope.owned_read_handle();
    let mut columns = Vec::with_capacity(ranges.len());
    for range in ranges {
        // A column with no current record has no type its bound text
        // encodes under, so it narrows nothing.
        let Some(column) = read::files::column(handle.borrow(), table_id, range.column_id).await?
        else {
            continue;
        };
        // A column whose type keys no bound has no entry to read, and an
        // empty range read as the files that can match would skip them all.
        // The range's own bounds encode under the same type and so place no
        // side either; this states the requirement rather than resting on
        // the two agreeing.
        if !column_keys_bounds(&column.column_type) {
            continue;
        }
        // The entries are keyed in the recorded type's order, so a range
        // the scan read at another type compares in an order they are not
        // keyed in.
        if ducklake_base_type(&column.column_type) != ducklake_base_type(&range.column_type) {
            continue;
        }
        let bounds = range.canonical(&column.column_type);
        // A file written before this column existed has no statistics row to
        // key from, and every row of it reads the column's default. A range
        // holding that default admits files no entry names, and since they
        // cannot be named the column narrows nothing.
        if admits_the_default(
            column.initial_default.as_deref(),
            &column.column_type,
            &bounds,
        ) {
            continue;
        }
        columns.push(bounds);
    }
    // The two scans of one table read share a range, and a repeated query
    // shares it with them, so the entries behind it are read once.
    let probe = Arc::new(columns);
    let table = crate::catalog::TableId::new(table_id);
    let pruned = if let Some(held) = scope.held_pruning(revision, table, &probe) {
        held
    } else {
        let pruned = pruned_files(handle.borrow(), table_id, &probe).await?;
        #[cfg(test)]
        scope.tally_bound_index_scan();
        // A predicate that narrowed nothing read no bound entry to narrow
        // from, so an entry holding that finding would cost the cache a
        // slot for an answer the next scan reaches without a read.
        if !pruned.prunes() {
            return Ok(None);
        }
        scope.install_pruning(revision, table, probe, pruned)
    };
    scope.record_files_admitted(u64::try_from(pruned.admitted()).unwrap_or(u64::MAX));
    Ok(Some(pruned))
}

enum MetadataSource {
    Entities(OwnedEntityCursor),
    Snapshots(OwnedSnapshotCursor),
    SchemaVersions(Box<schema_versions::Cursor>),
    /// A list the catalog held, replayed without a store read. `slices`
    /// are the stretches left to yield, the first being the one in
    /// progress: a scan reads the columns it names rather than the whole.
    Replayed {
        records: Shared<FileRecords>,
        slices: std::collections::VecDeque<std::ops::Range<usize>>,
    },
}

/// Records a scan is reading toward a list it holds once it reaches the
/// end, and the working memory they occupy until then.
struct Fill {
    table: TableId,
    kind: EntityRecordKind,
    built_at: ReadPoint,
    allowance: u64,
    bytes: u64,
    memory: MemoryReservation,
    records: Vec<EntityRecord>,
}

impl MetadataSource {
    /// Skips the records of excluded files; sources holding no file record
    /// are unaffected. A replayed list carries file records but filters on
    /// replay instead, against the set the cursor holds.
    fn prune_to(self, files: Shared<PrunedFiles>) -> Self {
        match self {
            Self::Entities(cursor) => Self::Entities(cursor.pruned_to(files)),
            other => other,
        }
    }

    async fn open(
        handle: crate::store::handle::OwnedReadHandle,
        table: TableKind,
        table_id: Option<u64>,
        live_bound: Option<u64>,
        columns: &ColumnScope,
    ) -> Result<Self> {
        if table == TableKind::SchemaVersions {
            return Ok(Self::SchemaVersions(Box::new(
                schema_versions::Cursor::open(handle, table_id).await?,
            )));
        }
        if matches!(table, TableKind::Snapshot | TableKind::SnapshotChanges) {
            if table_id.is_some() {
                return Err(Error::Constraint(
                    "snapshot cursors do not support a table scope".into(),
                ));
            }
            return Ok(Self::Snapshots(
                OwnedSnapshotCursor::open(handle, live_bound).await?,
            ));
        }
        let kind = entity_kind(table)?;
        if matches!(table, TableKind::ColumnTag | TableKind::ViewColumnTag) {
            if table_id.is_some() {
                return Err(Error::Constraint(
                    "parent tags do not support a table scope".into(),
                ));
            }
            return Ok(Self::Entities(
                OwnedEntityCursor::open_latest(handle, kind).await?,
            ));
        }
        let head = crate::transaction::commit::read_head_value(handle.borrow()).await?;
        let versions = read::versions_for(live_bound, Some(head.snapshot_id));
        if let (TableKind::Table, Some(table_id)) = (table, table_id) {
            return Ok(Self::Entities(
                OwnedEntityCursor::open_entity(
                    handle,
                    crate::store::key::EntityKey::Table { table_id },
                    versions,
                )
                .await?,
            ));
        }
        // A table-scoped cursor is a plan reading one table's records, the set
        // later plans read again; an unscoped one walks the catalog whole.
        let admission = if table_id.is_some() {
            crate::read_policy::CacheAdmission::Retain
        } else {
            crate::read_policy::CacheAdmission::ReuseOnly
        };
        Ok(Self::Entities(
            OwnedEntityCursor::open(handle, kind, versions, table_id, admission)
                .await?
                .for_columns(kind, table_id, columns.clone())
                .await?,
        ))
    }
}

/// The record kind a metadata scan of `table` reads.
fn entity_kind(table: TableKind) -> Result<EntityRecordKind> {
    Ok(match table {
        TableKind::Schema => EntityRecordKind::Schema,
        TableKind::Table => EntityRecordKind::Table,
        TableKind::View | TableKind::ViewColumnTag => EntityRecordKind::View,
        TableKind::Column | TableKind::ColumnTag => EntityRecordKind::Column,
        TableKind::DataFile | TableKind::FilePartitionValue => EntityRecordKind::File,
        TableKind::DeleteFile => EntityRecordKind::DeleteFile,
        TableKind::FileColumnStats | TableKind::FileVariantStats => {
            EntityRecordKind::FileColumnStats
        }
        TableKind::TableStats => EntityRecordKind::TableStats,
        TableKind::TableColumnStats => EntityRecordKind::TableColumnStats,
        TableKind::PartitionInfo | TableKind::PartitionColumn => EntityRecordKind::Partition,
        TableKind::SortInfo | TableKind::SortExpression => EntityRecordKind::Sort,
        TableKind::Macro | TableKind::MacroImpl | TableKind::MacroParameters => {
            EntityRecordKind::Macro
        }
        TableKind::ColumnMapping | TableKind::NameMapping => EntityRecordKind::Mapping,
        TableKind::FilesScheduledForDeletion => EntityRecordKind::GcFile,
        TableKind::Tag => EntityRecordKind::Tag,
        TableKind::Metadata => EntityRecordKind::Option,
        _ => {
            return Err(Error::Constraint(format!(
                "{table:?} does not have an entity cursor"
            )));
        }
    })
}

/// The source a scan reads from, and the state to fill a list with when
/// it reads the store.
async fn open_source(
    scope: &ReadOnlyCatalog,
    handle: OwnedReadHandle,
    table: TableKind,
    table_id: Option<u64>,
    live_bound: Option<u64>,
    columns: &ColumnScope,
) -> Result<(MetadataSource, Option<Fill>)> {
    let as_named = |handle| async move {
        MetadataSource::open(handle, table, table_id, live_bound, columns).await
    };
    let Some((held_table, kind)) = held_list_scope(table, table_id, live_bound) else {
        return Ok((as_named(handle).await?, None));
    };

    let head =
        ReadPoint::from(&crate::transaction::commit::read_head_value(handle.borrow()).await?);
    if let Some(records) = scope
        .file_records(handle.borrow(), held_table, kind, head)
        .await?
    {
        if records.records().is_some() {
            let slices = records.slices(columns.named());
            return Ok((MetadataSource::Replayed { records, slices }, None));
        }
        // Known to outgrow the allowance, so read the store out and
        // collect nothing.
        return Ok((as_named(handle).await?, None));
    }

    let fill = MemoryReservation::reserve(0).ok().map(|memory| Fill {
        table: held_table,
        kind,
        built_at: head,
        allowance: scope.file_records_allowance(),
        bytes: 0,
        memory,
        records: Vec::new(),
    });

    // A scan that fills a list reads every column: the list answers a later
    // scan whichever columns that one names, so a scope narrows what this
    // scan hands back rather than what it reads.
    let source = if fill.is_some() {
        MetadataSource::open(handle, table, table_id, live_bound, &ColumnScope::new(&[])).await?
    } else {
        as_named(handle).await?
    };
    Ok((source, fill))
}

/// The table and record kind a scan would hold a list for. A bounded
/// scan holds none, stopping before it has every record.
fn held_list_scope(
    table: TableKind,
    table_id: Option<u64>,
    live_bound: Option<u64>,
) -> Option<(TableId, EntityRecordKind)> {
    let table_id = table_id?;
    if live_bound.is_some() {
        return None;
    }
    let kind = entity_kind(table).ok()?;
    holds_decoded_list(kind).then(|| (TableId::new(table_id), kind))
}

fn visible_at(snapshot: Option<u64>, begin: u64, end: Option<u64>) -> bool {
    snapshot.is_none_or(|snapshot| begin <= snapshot && end.is_none_or(|end| snapshot < end))
}

struct PendingRows<T> {
    records: std::vec::IntoIter<T>,
    memory: Arc<MemoryReservation>,
}

impl MetadataCursor {
    /// Opens the current and, when needed, ended records for one metadata kind.
    /// `live_bound` skips ended versions only when it reaches the pinned head;
    /// for the snapshot kinds it is the first snapshot id read.
    ///
    /// # Errors
    /// Returns an error for unsupported kinds or an unavailable read scope.
    pub async fn open(
        catalog: &ReadOnlyCatalog,
        table: TableKind,
        table_id: Option<u64>,
        live_bound: Option<u64>,
    ) -> Result<Self> {
        Self::open_narrowed(
            catalog,
            table,
            table_id,
            live_bound,
            None,
            ColumnScope::default(),
        )
        .await
    }

    /// As [`open`](Self::open), skipping the data files whose recorded column
    /// bounds put them outside `ranges` and yielding the statistics of
    /// `columns` only. Only the file-keyed kinds prune, and a file whose
    /// bound was never recorded is always read, so a range drops no record
    /// a scan would have matched. An empty `columns` reads every column;
    /// any other scope is refused for a kind whose records carry no column.
    ///
    /// # Errors
    /// Returns an error for unsupported kinds or an unavailable read scope.
    pub async fn open_pruned(
        catalog: &ReadOnlyCatalog,
        table: TableKind,
        table_id: Option<u64>,
        live_bound: Option<u64>,
        ranges: &[ColumnRange],
        columns: &[u64],
    ) -> Result<Self> {
        let opened = catalog.index_read_scope().await?;
        let revision = opened.identity().revision();
        let scope = opened.reads().clone();
        let pruned = match table_id {
            Some(table_id) if !ranges.is_empty() => {
                admitted_files(&scope, revision, table_id, ranges).await?
            }
            _ => None,
        };
        Self::open_narrowed(
            &scope,
            table,
            table_id,
            live_bound,
            pruned,
            ColumnScope::new(columns),
        )
        .await
    }

    async fn open_narrowed(
        catalog: &ReadOnlyCatalog,
        table: TableKind,
        table_id: Option<u64>,
        live_bound: Option<u64>,
        pruned: Option<Shared<PrunedFiles>>,
        columns: ColumnScope,
    ) -> Result<Self> {
        if !columns.is_empty()
            && !matches!(
                table,
                TableKind::FileColumnStats | TableKind::FileVariantStats
            )
        {
            return Err(Error::Constraint(format!(
                "{table:?} does not have a column scope"
            )));
        }
        let scope = catalog.index_read_scope().await?.reads().clone();
        let (mut source, filling) = open_source(
            &scope,
            scope.owned_read_handle(),
            table,
            table_id,
            live_bound,
            &columns,
        )
        .await?;
        // A fill reads every column of every file, so what it hands back is
        // narrowed above the source: the list it leaves answers a later scan
        // whatever that one names or rules out. Every other source is
        // narrowed already: a store read by key, a replay by the stretches it
        // was given.
        let source_scoped = filling.is_none();
        if let (Some(pruned), true) = (&pruned, source_scoped) {
            source = source.prune_to(pruned.clone());
        }
        Ok(Self {
            source_scoped,
            table,
            scope,
            table_id,
            pruned,
            live_bound,
            selected_snapshot: None,
            base_finished: false,
            columns,
            source,
            pending: None,
            filling,
        })
    }

    /// Restarts this scan at its original read point.
    ///
    /// # Errors
    /// Returns an error if the retained read point can no longer be read.
    pub async fn fork(&self) -> Result<Self> {
        let mut cursor = Self::open_narrowed(
            &self.scope,
            self.table,
            self.table_id,
            self.live_bound,
            self.pruned.clone(),
            self.columns.clone(),
        )
        .await?;
        cursor.selected_snapshot = self.selected_snapshot;
        Ok(cursor)
    }

    /// Restarts an entity cursor with only records visible at a retained
    /// snapshot. The pinned store revision remains unchanged.
    ///
    /// # Errors
    /// Returns an error for an expired/future snapshot or a non-entity cursor.
    pub async fn at_snapshot(self, snapshot: u64) -> Result<Self> {
        crate::transaction::commit::resolve_read_snapshot(
            self.scope.owned_read_handle().borrow(),
            Some(snapshot),
        )
        .await?;
        self.select_entity_snapshot(snapshot).await
    }

    /// Selects schema metadata needed to decode surviving files, even after
    /// the original snapshot expires. File and row cursors cannot use this.
    ///
    /// # Errors
    /// Returns an error for a future snapshot, non-schema kind, or failed read.
    pub async fn at_schema_snapshot(self, snapshot: u64) -> Result<Self> {
        if !matches!(
            self.table,
            TableKind::Schema
                | TableKind::Table
                | TableKind::Column
                | TableKind::View
                | TableKind::Tag
                | TableKind::ColumnTag
                | TableKind::ViewColumnTag
                | TableKind::Macro
                | TableKind::MacroImpl
                | TableKind::MacroParameters
                | TableKind::PartitionInfo
                | TableKind::PartitionColumn
                | TableKind::SortInfo
                | TableKind::SortExpression
        ) {
            return Err(Error::Constraint(
                "schema history requires a catalog definition cursor".into(),
            ));
        }
        let head =
            crate::transaction::commit::read_head_value(self.scope.owned_read_handle().borrow())
                .await?;
        if snapshot > head.snapshot_id {
            return Err(Error::NotFound(format!(
                "snapshot {snapshot} (head is {})",
                head.snapshot_id
            )));
        }
        self.select_entity_snapshot(snapshot).await
    }

    async fn select_entity_snapshot(self, snapshot: u64) -> Result<Self> {
        if !matches!(
            self.source,
            MetadataSource::Entities(_) | MetadataSource::Replayed { .. }
        ) {
            return Err(Error::Constraint(
                "snapshot selection requires an entity cursor".into(),
            ));
        }
        let mut cursor = Self::open_narrowed(
            &self.scope,
            self.table,
            self.table_id,
            Some(snapshot),
            self.pruned.clone(),
            self.columns.clone(),
        )
        .await?;
        cursor.selected_snapshot = Some(snapshot);
        Ok(cursor)
    }

    async fn next_entity(&mut self) -> Result<Option<(EntityRecord, MemoryReservation)>> {
        while let Some((record, memory)) = self.next_unfiltered_entity().await? {
            // Tags carry independent lifecycles in the authoritative parent.
            if matches!(self.table, TableKind::ColumnTag | TableKind::ViewColumnTag)
                || record
                    .lifecycle()
                    .is_none_or(|(begin, end)| visible_at(self.selected_snapshot, begin, end))
            {
                return Ok(Some((record, memory)));
            }
        }
        Ok(None)
    }

    async fn next_unfiltered_entity(
        &mut self,
    ) -> Result<Option<(EntityRecord, MemoryReservation)>> {
        loop {
            let Some((record, memory)) = self.next_source_entity().await? else {
                self.publish();
                return Ok(None);
            };
            self.collect(&record, memory.bytes());
            // The list being filled takes the record before the scope or the
            // pushed-down ranges drop it, so what is held is every column of
            // every file.
            if !self.source_scoped && self.drops_above_the_source(&record) {
                continue;
            }
            return Ok(Some((record, memory)));
        }
    }

    /// Whether `record` names a column outside this scan's scope or a file
    /// its ranges do not admit. Only a scan filling a list reads either; for
    /// every other the source dropped them by key.
    fn drops_above_the_source(&self, record: &EntityRecord) -> bool {
        if record
            .column()
            .is_some_and(|column_id| self.columns.drops_column(column_id))
        {
            return true;
        }
        record.data_file().is_some_and(|data_file_id| {
            self.pruned
                .as_deref()
                .is_some_and(|pruned| pruned.skips(data_file_id))
        })
    }

    /// The next record a held list or the store yields, before the fill
    /// and visibility filtering above it.
    async fn next_source_entity(&mut self) -> Result<Option<(EntityRecord, MemoryReservation)>> {
        if self.base_finished {
            return Ok(None);
        }

        let pruned = self.pruned.as_deref();
        // A replay drops the files a store read drops by key; the set names
        // files, so a replay without one drops nothing.
        let drops = |record: &EntityRecord| {
            record
                .data_file()
                .is_some_and(|data_file_id| pruned.is_some_and(|set| set.skips(data_file_id)))
        };

        let next = match &mut self.source {
            MetadataSource::Replayed { records, slices } => loop {
                let Some(slice) = slices.front_mut() else {
                    break None;
                };
                let Some(index) = slice.next() else {
                    slices.pop_front();
                    continue;
                };
                let Some(record) = records.records().and_then(|held| held.get(index)) else {
                    break None;
                };
                if drops(record) {
                    continue;
                }
                // A page shares a replayed record rather than copying it,
                // but eviction can leave the page its only owner, so it
                // charges as a store read does.
                let memory = MemoryReservation::reserve(record.estimated_bytes())?;
                break Some((record.clone(), memory));
            },
            MetadataSource::Entities(cursor) => cursor
                .next()
                .await?
                .map(crate::memory::Reserved::into_parts),
            _ => {
                return Err(Error::Constraint(
                    "entity page requested from a different cursor".into(),
                ));
            }
        };
        if next.is_none() {
            self.base_finished = true;
        }
        Ok(next)
    }

    /// Keeps `record`, which its reader measured at `bytes`, toward the
    /// list being filled. Outgrowing the allowance is remembered, so a
    /// later scan does not collect the table again; working memory
    /// running short is not, saying nothing about the table.
    fn collect(&mut self, record: &EntityRecord, bytes: u64) {
        let Some(fill) = &mut self.filling else {
            return;
        };
        fill.bytes = fill.bytes.saturating_add(bytes);
        if fill.bytes > fill.allowance {
            let (table, kind, built_at) = (fill.table, fill.kind, fill.built_at);
            self.filling = None;
            self.scope.install_file_records(
                table,
                kind,
                FileRecords::outgrew_the_allowance(built_at),
            );
            return;
        }
        if fill.memory.resize(fill.bytes).is_err() {
            self.filling = None;
            return;
        }
        fill.records.push(record.clone());
    }

    /// Holds what the scan read as its table's list, the scan having now
    /// read every record of the kind.
    fn publish(&mut self) {
        let Some(fill) = self.filling.take() else {
            return;
        };
        self.scope.install_file_records(
            fill.table,
            fill.kind,
            FileRecords::new(fill.built_at, fill.bytes, fill.records),
        );
    }

    /// Reads a bounded page for snapshot headers or their change descriptions.
    ///
    /// # Errors
    /// Returns an error if this is not a snapshot cursor or a record is
    /// invalid.
    pub async fn snapshots(&mut self) -> Result<MetadataPage<super::SnapshotRecord>> {
        let MetadataSource::Snapshots(cursor) = &mut self.source else {
            return Err(Error::Constraint(
                "snapshot page requested from entity cursor".into(),
            ));
        };
        let mut records = Vec::new();
        let mut memory = Vec::new();
        let mut bytes = 0_u64;
        while records.len() < PAGE_RECORDS {
            let Some((record, allowance)) = cursor.next().await? else {
                break;
            };
            records.push(record);
            bytes = bytes.saturating_add(allowance.bytes());
            memory.push(Arc::new(allowance));
            if bytes >= PAGE_BYTES {
                break;
            }
        }
        Ok(MetadataPage { records, memory })
    }

    /// Reads stored and legacy schema versions followed by file floor rows.
    ///
    /// # Errors
    /// Returns an error for the wrong cursor kind or an invalid stored record.
    pub async fn schema_versions(&mut self) -> Result<MetadataPage<super::SchemaVersionRow>> {
        let MetadataSource::SchemaVersions(cursor) = &mut self.source else {
            return Err(Error::Constraint(
                "schema-version page requested from another cursor".into(),
            ));
        };
        let mut records = Vec::new();
        let mut memory = Vec::new();
        for _ in 0..PAGE_RECORDS {
            let Some((row, allowance)) = cursor.next().await? else {
                break;
            };
            records.push(row);
            memory.push(Arc::new(allowance));
        }
        Ok(MetadataPage { records, memory })
    }

    async fn page<T: Send + 'static>(
        &mut self,
        table: TableKind,
        project: impl Fn(EntityRecord) -> Result<Vec<T>>,
    ) -> Result<MetadataPage<T>> {
        if self.table != table {
            return Err(Error::Constraint(
                "metadata cursor called with the wrong row kind".into(),
            ));
        }
        let mut records = Vec::new();
        let mut memory = Vec::new();
        // Embedded children may produce no rows. Only EOF returns an empty page.
        while records.is_empty() {
            let mut bytes = 0_u64;
            for _ in 0..PAGE_RECORDS {
                let mut pending = if let Some(pending) = self.pending.take() {
                    *pending.downcast::<PendingRows<T>>().map_err(|_| {
                        Error::Corruption("metadata cursor changed its output type".into())
                    })?
                } else {
                    let Some((record, allowance)) = self.next_entity().await? else {
                        return Ok(MetadataPage { records, memory });
                    };
                    PendingRows {
                        records: project(record)?.into_iter(),
                        memory: Arc::new(allowance),
                    }
                };
                if pending.records.len() == 0 {
                    continue;
                }
                records.extend(pending.records.by_ref().take(PAGE_RECORDS - records.len()));
                bytes = bytes.saturating_add(pending.memory.bytes());
                memory.push(pending.memory.clone());
                if pending.records.len() != 0 {
                    self.pending = Some(Box::new(pending));
                }
                if records.len() == PAGE_RECORDS || bytes >= PAGE_BYTES {
                    break;
                }
            }
        }
        Ok(MetadataPage { records, memory })
    }
}

macro_rules! pages {
    ($($method:ident, $table:ident, $variant:ident, $record:ty;)+) => {
        impl MetadataCursor {
            $(
                #[doc = concat!("Reads the next bounded page of `", stringify!($table), "` records.")]
                ///
                /// Records are shared, not copied: a page hands out what the
                /// store decoded, which the catalog cache may also be holding.
                ///
                /// # Errors
                /// Returns an error if the store read or record decoding fails.
                pub async fn $method(&mut self) -> Result<MetadataPage<Arc<$record>>> {
                    self.page(TableKind::$table, |record| match record {
                        EntityRecord::$variant(value) => Ok(vec![value]),
                        _ => Err(Error::Corruption("metadata cursor returned an unexpected record".into())),
                    }).await
                }
            )+
        }
    };
}

pages! {
    schemas, Schema, Schema, SchemaRecord;
    tables, Table, Table, TableRecord;
    views, View, View, ViewRecord;
    columns, Column, Column, ColumnRecord;
    data_files, DataFile, File, DataFileRecord;
    delete_files, DeleteFile, DeleteFile, DeleteFileRecord;
    file_column_stats, FileColumnStats, FileColumnStats, FileColumnStatsRecord;
    table_stats, TableStats, TableStats, TableStatsRecord;
    table_column_stats, TableColumnStats, TableColumnStats, TableColumnStatsRecord;
    partitions, PartitionInfo, Partition, PartitionRecord;
    sorts, SortInfo, Sort, SortRecord;
    macros, Macro, Macro, MacroRecord;
    mappings, ColumnMapping, Mapping, MappingRecord;
    scheduled_deletions, FilesScheduledForDeletion, GcFile, GcFileRecord;
}

impl MetadataCursor {
    /// Reads tags from each column's authoritative parent only.
    ///
    /// # Errors
    /// Returns an error for an invalid record or unavailable read point.
    pub async fn column_tags(&mut self) -> Result<MetadataPage<super::ColumnTagRow>> {
        let snapshot = self.selected_snapshot;
        self.page(TableKind::ColumnTag, |record| match record {
            EntityRecord::Column(value) => {
                Ok(
                    super::column_tag_rows_from([super::ColumnTags::from(value.as_ref())])
                        .into_iter()
                        .filter(|tag| visible_at(snapshot, tag.begin_snapshot, tag.end_snapshot))
                        .collect(),
                )
            }
            _ => Err(Error::Corruption(
                "column tag cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }

    /// Reads column tags from each view's authoritative parent only.
    ///
    /// # Errors
    /// Returns an error for an invalid record or unavailable read point.
    pub async fn view_column_tags(&mut self) -> Result<MetadataPage<super::ViewColumnTagRow>> {
        let snapshot = self.selected_snapshot;
        self.page(TableKind::ViewColumnTag, |record| match record {
            EntityRecord::View(value) => {
                Ok(
                    super::view_column_tag_rows_from([super::ViewColumnTags::from(value.as_ref())])
                        .into_iter()
                        .filter(|tag| visible_at(snapshot, tag.begin_snapshot, tag.end_snapshot))
                        .collect(),
                )
            }
            _ => Err(Error::Corruption(
                "view column tag cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }

    /// Reads a page of `Tag` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn tags(&mut self) -> Result<MetadataPage<super::TagRow>> {
        let snapshot = self.selected_snapshot;
        self.page(TableKind::Tag, |record| match record {
            EntityRecord::Tag(value) => Ok(super::tag_rows_from(vec![(*value).clone()])
                .into_iter()
                .filter(|tag| visible_at(snapshot, tag.begin_snapshot, tag.end_snapshot))
                .collect()),
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `PartitionColumn` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn partition_columns(&mut self) -> Result<MetadataPage<super::PartitionColumnRow>> {
        self.page(TableKind::PartitionColumn, |record| match record {
            EntityRecord::Partition(value) => {
                Ok(super::partition_column_rows_from(vec![(*value).clone()]))
            }
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `SortExpression` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn sort_expressions(&mut self) -> Result<MetadataPage<super::SortExpressionRow>> {
        self.page(TableKind::SortExpression, |record| match record {
            EntityRecord::Sort(value) => {
                Ok(super::sort_expression_rows_from(vec![(*value).clone()]))
            }
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `FilePartitionValue` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn file_partition_values(
        &mut self,
    ) -> Result<MetadataPage<super::FilePartitionValueRow>> {
        self.page(TableKind::FilePartitionValue, |record| match record {
            EntityRecord::File(value) => Ok(super::file_partition_value_rows_from(vec![
                (*value).clone(),
            ])),
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `FileVariantStats` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn file_variant_stats(&mut self) -> Result<MetadataPage<super::FileVariantStatsRow>> {
        self.page(TableKind::FileVariantStats, |record| match record {
            EntityRecord::FileColumnStats(value) => {
                Ok(super::file_variant_stats_rows_from(vec![(*value).clone()]))
            }
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `MacroImpl` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn macro_impls(&mut self) -> Result<MetadataPage<super::MacroImplRow>> {
        self.page(TableKind::MacroImpl, |record| match record {
            EntityRecord::Macro(value) => Ok(super::macro_impl_rows_from(vec![(*value).clone()])),
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `MacroParameters` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn macro_parameters(&mut self) -> Result<MetadataPage<super::MacroParameterRow>> {
        self.page(TableKind::MacroParameters, |record| match record {
            EntityRecord::Macro(value) => {
                Ok(super::macro_parameter_rows_from(vec![(*value).clone()]))
            }
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `NameMapping` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn name_mappings(&mut self) -> Result<MetadataPage<super::NameMappingRow>> {
        self.page(TableKind::NameMapping, |record| match record {
            EntityRecord::Mapping(value) => {
                Ok(super::name_mapping_rows_from(vec![(*value).clone()]))
            }
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
    /// Reads a page of `Metadata` rows from their parent records.
    ///
    /// # Errors
    /// Returns an error if the cursor kind or a stored record is invalid.
    pub async fn options(&mut self) -> Result<MetadataPage<super::OptionRow>> {
        self.page(TableKind::Metadata, |record| match record {
            EntityRecord::Option {
                scope_kind,
                scope_id,
                value,
            } => Ok(super::option_rows_from(vec![(
                scope_kind,
                scope_id,
                (*value).clone(),
            )])),
            _ => Err(Error::Corruption(
                "metadata cursor returned an unexpected parent".into(),
            )),
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        Catalog, CatalogOptions,
        store::key::{EntityKey, Key},
    };

    async fn has_schema(cursor: &mut MetadataCursor, name: &str) -> bool {
        loop {
            let page = cursor.schemas().await.unwrap();
            if page.records.is_empty() {
                return false;
            }
            if page.records.iter().any(|row| row.schema_name == name) {
                return true;
            }
        }
    }

    /// A pruned cursor reads neither the data files a predicate's range
    /// excludes nor their statistics, and reads every file it may match.
    #[tokio::test]
    async fn a_pruned_cursor_skips_the_files_outside_its_range() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, files) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;
        let ranges = [ColumnRange {
            column_id: column.get(),
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        }];

        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &ranges,
            &[],
        )
        .await
        .unwrap();
        let mut read = Vec::new();
        loop {
            let page = cursor.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(page.records.iter().map(|row| row.data_file_id));
        }
        assert_eq!(read, vec![files[1].get()]);

        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::FileColumnStats,
            Some(table.get()),
            None,
            &ranges,
            &[],
        )
        .await
        .unwrap();
        let mut read = Vec::new();
        loop {
            let page = cursor.file_column_stats().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(page.records.iter().map(|row| row.data_file_id));
        }
        assert_eq!(read, vec![files[1].get()]);
    }

    /// A pruned scan counts the files its ranges excluded, so a query can
    /// see that the bound index pruned rather than that the scan was fast.
    #[tokio::test]
    async fn a_pruned_scan_counts_the_files_it_admitted() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, _) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;
        let before = catalog.cache_tally().files_admitted;

        MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &[ColumnRange {
                column_id: column.get(),
                column_type: "BIGINT".into(),
                lower: Some("20".into()),
                upper: Some("25".into()),
            }],
            &[],
        )
        .await
        .unwrap();
        // Only the 20..29 file meets 20..25.
        assert_eq!(catalog.cache_tally().files_admitted, before + 1);

        // A range nothing falls outside admits every file.
        MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &[ColumnRange {
                column_id: column.get(),
                column_type: "BIGINT".into(),
                lower: Some("0".into()),
                upper: Some("29".into()),
            }],
            &[],
        )
        .await
        .unwrap();
        assert_eq!(catalog.cache_tally().files_admitted, before + 3);
        catalog.close().await.unwrap();
    }

    /// Reading one table's file list opens a scan for the records and one
    /// for the statistics; the ranges they share are resolved against the
    /// bound entries once, and each scan still counts what it admitted.
    #[tokio::test]
    async fn two_scans_sharing_one_range_read_the_bound_entries_once() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, _) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;
        let ranges = [ColumnRange {
            column_id: column.get(),
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        }];

        let scans = catalog.bound_index_scans();
        let admitted = catalog.cache_tally().files_admitted;
        for kind in [TableKind::DataFile, TableKind::FileColumnStats] {
            MetadataCursor::open_pruned(&catalog, kind, Some(table.get()), None, &ranges, &[])
                .await
                .unwrap();
        }

        assert_eq!(catalog.bound_index_scans(), scans + 1);
        assert_eq!(catalog.cache_tally().files_admitted, admitted + 2);
        catalog.close().await.unwrap();
    }

    /// A held pruning is charged for the probe keying it, not for the file
    /// set alone: a long bound holds bytes the set does not measure.
    #[tokio::test]
    async fn a_held_pruning_is_charged_for_the_probe_keying_it() {
        /// Under the canonical key limit, which refuses a longer bound and
        /// leaves that side unbounded.
        const BOUND_BYTES: usize = 512;

        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, file) = seed_typed_column(&catalog, "VARCHAR", "a", "z").await;
        let range = |lower: String| ColumnRange {
            column_id: column,
            column_type: "VARCHAR".into(),
            lower: Some(lower),
            upper: Some("c".into()),
        };

        // Both scans admit the one file, so the sets they hold weigh the
        // same and the difference is the probe.
        assert_eq!(files_read(&catalog, table, range("b".into())).await, [file]);
        let short = catalog.projection_bytes();
        assert_eq!(
            files_read(&catalog, table, range("b".repeat(BOUND_BYTES))).await,
            [file]
        );

        assert!(
            catalog.projection_bytes() >= short + BOUND_BYTES as u64,
            "a probe's bounds are charged to the entry they key"
        );
        catalog.close().await.unwrap();
    }

    /// A predicate that narrows nothing is held nowhere: it read no bound
    /// entry to narrow from, and a later scan reaches the same finding
    /// without one.
    #[tokio::test]
    async fn a_predicate_that_narrows_nothing_is_not_held() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, _) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;
        // No record keys this column, so the range it names narrows nothing.
        let range = ColumnRange {
            column_id: column.get() + 100,
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        };

        // Fill the table's list first, so the pruned scan replays it and
        // what it holds afterwards is the pruning alone.
        drain_files(&catalog, table).await;
        let retained = catalog.projection_bytes();
        assert_eq!(files_read(&catalog, table, range).await.len(), 2);

        assert_eq!(
            catalog.projection_bytes(),
            retained,
            "a predicate admitting every file left an entry behind"
        );
        catalog.close().await.unwrap();
    }

    /// Reads one table's data file records out to the end, which is what
    /// fills the list a later scan replays.
    async fn drain_files(catalog: &Catalog, table: crate::catalog::TableId) {
        let mut cursor =
            MetadataCursor::open(catalog, TableKind::DataFile, Some(table.get()), None)
                .await
                .unwrap();
        while !cursor.data_files().await.unwrap().records.is_empty() {}
    }

    /// A replay drops the files its own ranges rule out, so a second pruned
    /// scan reads what its predicate admits from the list the first left.
    #[tokio::test]
    async fn a_pruned_replay_reads_the_files_its_own_range_admits() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, files) = crate::transaction::fixtures::seed_column_ranges(
            &catalog,
            &[(0, 9), (20, 29), (40, 49)],
        )
        .await;
        let range = |lower: &str, upper: &str| ColumnRange {
            column_id: column.get(),
            column_type: "BIGINT".into(),
            lower: Some(lower.to_owned()),
            upper: Some(upper.to_owned()),
        };

        assert_eq!(
            files_read(&catalog, table, range("20", "25")).await,
            [files[1].get()]
        );
        let hits = catalog.cache_tally().file_list_hits;
        assert_eq!(
            files_read(&catalog, table, range("40", "45")).await,
            [files[2].get()]
        );
        assert!(
            catalog.cache_tally().file_list_hits > hits,
            "the second scan read the store rather than the list the first left"
        );
        catalog.close().await.unwrap();
    }

    /// Seeds table `t` with one column of `column_type` and one file whose
    /// bounds are `low`..`high` as DuckLake would write them.
    async fn seed_typed_column(
        catalog: &Catalog,
        column_type: &str,
        low: &str,
        high: &str,
    ) -> (crate::catalog::TableId, u64, u64) {
        use crate::transaction::fixtures::{ParquetSize, parquet_file};

        let seeded = std::sync::Mutex::new(None);
        catalog
            .commit(async |tx| {
                let table = tx
                    .create_table(
                        crate::catalog::SchemaId::new(0),
                        "t",
                        &[crate::catalog::ColumnDef {
                            name: "a".into(),
                            column_type: column_type.to_owned(),
                            nulls_allowed: true,
                            ..Default::default()
                        }],
                    )
                    .await?;
                let column = tx.columns_of(table).await?[0].id;
                let mut file = parquet_file("data.parquet", 10, ParquetSize::recorded(1024, 64));
                file.column_stats.push(crate::catalog::FileColumnStats {
                    column_id: column,
                    column_size_bytes: 64,
                    value_count: Some(10),
                    null_count: Some(0),
                    min_value: Some(low.to_owned()),
                    max_value: Some(high.to_owned()),
                    contains_nan: None,
                    extra_stats: None,
                    min_is_exact: None,
                    max_is_exact: None,
                    variant_stats: Vec::new(),
                });
                let file = tx.register_data_file(table, file).await?;
                *seeded.lock().unwrap() = Some((table, column.get(), file.get()));
                Ok(())
            })
            .await
            .unwrap();
        seeded.into_inner().unwrap().unwrap()
    }

    /// The data files one range reads of a table.
    async fn files_read(
        catalog: &Catalog,
        table: crate::catalog::TableId,
        range: ColumnRange,
    ) -> Vec<u64> {
        let mut cursor = MetadataCursor::open_pruned(
            catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &[range],
            &[],
        )
        .await
        .unwrap();
        let mut seen = Vec::new();
        loop {
            let page = cursor.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            seen.extend(page.records.iter().map(|row| row.data_file_id));
        }
        seen
    }

    /// A bound no order can place keys the unkeyed entry rather than
    /// nothing, so a range on the column still reads the file. A float whose
    /// statistics do not rule NaN out has no placeable bound.
    #[tokio::test]
    async fn a_file_whose_bound_has_no_order_is_read_by_every_range() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, file) = seed_typed_column(&catalog, "DOUBLE", "1.0", "9.0").await;

        // 1.0..9.0 falls well outside 100..200, and the file is read anyway:
        // NaN is not ruled out, so neither bound is keyed in order.
        let read = files_read(
            &catalog,
            table,
            ColumnRange {
                column_id: column,
                column_type: "DOUBLE".into(),
                lower: Some("100".into()),
                upper: Some("200".into()),
            },
        )
        .await;
        assert_eq!(read, vec![file]);
        catalog.close().await.unwrap();
    }

    /// A column whose type no canonical key encodes carries no entry, and a
    /// range on it narrows nothing: an empty range read as the files that
    /// can match would pass over every one of them.
    #[tokio::test]
    async fn a_range_on_a_column_the_encoding_omits_reads_every_file() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, file) =
            seed_typed_column(&catalog, "DECIMAL(18,4)", "1.0000", "9.0000").await;

        let read = files_read(
            &catalog,
            table,
            ColumnRange {
                column_id: column,
                column_type: "DECIMAL(18,4)".into(),
                lower: Some("100.0000".into()),
                upper: Some("200.0000".into()),
            },
        )
        .await;
        assert_eq!(read, vec![file]);
        catalog.close().await.unwrap();
    }

    /// A file written before a column existed has no statistics row to key
    /// an entry from, and every row of it reads the column's default. A
    /// range holding that default therefore prunes on the column not at
    /// all, and one ruling it out prunes as usual.
    #[tokio::test]
    async fn a_range_holding_an_added_columns_default_reads_the_files_predating_it() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, _, files) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;

        let added = std::sync::Mutex::new(None);
        catalog
            .commit(async |tx| {
                let column = tx
                    .add_column(
                        table,
                        &crate::catalog::ColumnDef {
                            name: "later".into(),
                            column_type: "BIGINT".into(),
                            nulls_allowed: true,
                            initial_default: Some("7".into()),
                            ..Default::default()
                        },
                    )
                    .await?;
                *added.lock().unwrap() = Some(column);
                Ok(())
            })
            .await
            .unwrap();
        let added = added.lock().unwrap().unwrap().get();

        let read = async |lower: &str, upper: &str| {
            let mut cursor = MetadataCursor::open_pruned(
                &catalog,
                TableKind::DataFile,
                Some(table.get()),
                None,
                &[ColumnRange {
                    column_id: added,
                    column_type: "BIGINT".into(),
                    lower: Some(lower.to_owned()),
                    upper: Some(upper.to_owned()),
                }],
                &[],
            )
            .await
            .unwrap();
            let mut seen = Vec::new();
            loop {
                let page = cursor.data_files().await.unwrap();
                if page.records.is_empty() {
                    break;
                }
                seen.extend(page.records.iter().map(|row| row.data_file_id));
            }
            seen
        };

        let every = files.iter().map(|file| file.get()).collect::<Vec<_>>();
        assert_eq!(read("5", "9").await, every, "5..9 holds the default 7");
        assert_eq!(
            read("100", "200").await,
            Vec::<u64>::new(),
            "100..200 rules the default out"
        );
        catalog.close().await.unwrap();
    }

    /// A range names the type its bounds are ordered in, and excludes
    /// nothing where the catalog records the column as another: the entries
    /// are keyed in the recorded type's order, not the range's.
    #[tokio::test]
    async fn a_range_of_another_type_than_the_column_excludes_nothing() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, files) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;

        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &[ColumnRange {
                column_id: column.get(),
                column_type: "VARCHAR".into(),
                lower: Some("20".into()),
                upper: Some("25".into()),
            }],
            &[],
        )
        .await
        .unwrap();
        let mut read = Vec::new();
        loop {
            let page = cursor.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(page.records.iter().map(|row| row.data_file_id));
        }
        assert_eq!(
            read,
            files.iter().map(|file| file.get()).collect::<Vec<_>>()
        );
        catalog.close().await.unwrap();
    }

    /// One scan narrows both ways at once: its ranges drop the files they
    /// exclude and its scope yields the statistics of the named columns.
    #[tokio::test]
    async fn a_pruned_scan_also_narrows_to_the_columns_it_names() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, columns, files) = seed_two_column_ranges(&catalog).await;
        let ranges = [ColumnRange {
            column_id: columns[0],
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        }];

        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::FileColumnStats,
            Some(table.get()),
            Some(0),
            &ranges,
            &[columns[1]],
        )
        .await
        .unwrap();
        let mut read = Vec::new();
        loop {
            let page = cursor.file_column_stats().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(
                page.records
                    .iter()
                    .map(|row| (row.data_file_id, row.column_id)),
            );
        }
        assert_eq!(read, vec![(files[1], columns[1])]);
        catalog.close().await.unwrap();
    }

    /// Table `t` with two `BIGINT` columns, and two files whose first
    /// column ranges over `0..=9` and `20..=29`. Returns the table, its
    /// column ids, and its file ids.
    async fn seed_two_column_ranges(
        catalog: &Catalog,
    ) -> (crate::catalog::TableId, [u64; 2], [u64; 2]) {
        use crate::transaction::fixtures::{ParquetSize, bigint_column, parquet_file};

        let seeded = std::sync::Mutex::new(None);
        catalog
            .commit(async |tx| {
                let table = tx
                    .create_table(
                        crate::catalog::SchemaId::new(0),
                        "t",
                        &[bigint_column("a"), bigint_column("b")],
                    )
                    .await?;
                let columns = tx.columns_of(table).await?;
                let (first, second) = (columns[0].id, columns[1].id);
                let mut files = Vec::new();
                for (index, (low, high)) in [(0, 9), (20, 29)].into_iter().enumerate() {
                    let mut file = parquet_file(
                        &format!("data{index}.parquet"),
                        10,
                        ParquetSize::recorded(1024, 64),
                    );
                    for (column_id, (low, high)) in [(first, (low, high)), (second, (100, 200))] {
                        file.column_stats.push(crate::catalog::FileColumnStats {
                            column_id,
                            column_size_bytes: 64,
                            value_count: Some(10),
                            null_count: Some(0),
                            min_value: Some(low.to_string()),
                            max_value: Some(high.to_string()),
                            contains_nan: None,
                            extra_stats: None,
                            min_is_exact: None,
                            max_is_exact: None,
                            variant_stats: Vec::new(),
                        });
                    }
                    files.push(tx.register_data_file(table, file).await?);
                }
                *seeded.lock().unwrap() = Some((
                    table,
                    [first.get(), second.get()],
                    [files[0].get(), files[1].get()],
                ));
                Ok(())
            })
            .await
            .unwrap();
        seeded.into_inner().unwrap().unwrap()
    }

    /// A pruned scan served from a held list drops the files a store read
    /// would drop: the list carries every file record, so the exclusion is
    /// applied on replay rather than by the cursor it replaces.
    #[tokio::test]
    async fn a_replayed_pruned_cursor_skips_the_files_outside_its_range() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, files) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;

        // Only a table-scoped scan that reads to the end at the head fills
        // a list, so read one out before the pruned scan replays it.
        let mut warm = MetadataCursor::open(&catalog, TableKind::DataFile, Some(table.get()), None)
            .await
            .unwrap();
        loop {
            if warm.data_files().await.unwrap().records.is_empty() {
                break;
            }
        }

        let ranges = [ColumnRange {
            column_id: column.get(),
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        }];
        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &ranges,
            &[],
        )
        .await
        .unwrap();
        assert!(
            matches!(cursor.source, MetadataSource::Replayed { .. }),
            "the warmed list should serve the pruned scan"
        );
        let mut read = Vec::new();
        loop {
            let page = cursor.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(page.records.iter().map(|row| row.data_file_id));
        }
        assert_eq!(read, vec![files[1].get()]);
    }

    /// A pruned scan fills its table's whole list, its ranges dropping files
    /// above the fill, so a later full scan replays every file.
    #[tokio::test]
    async fn a_full_scan_replays_the_whole_list_a_pruned_scan_left() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let (table, column, files) =
            crate::transaction::fixtures::seed_column_ranges(&catalog, &[(0, 9), (20, 29)]).await;
        let ranges = [ColumnRange {
            column_id: column.get(),
            column_type: "BIGINT".into(),
            lower: Some("20".into()),
            upper: Some("25".into()),
        }];

        let mut pruned = MetadataCursor::open_pruned(
            &catalog,
            TableKind::DataFile,
            Some(table.get()),
            None,
            &ranges,
            &[],
        )
        .await
        .unwrap();
        assert!(
            matches!(pruned.source, MetadataSource::Entities(_)),
            "a cold pruned scan reads the store"
        );
        loop {
            if pruned.data_files().await.unwrap().records.is_empty() {
                break;
            }
        }

        let hits = catalog.cache_tally().file_list_hits;
        let mut every =
            MetadataCursor::open(&catalog, TableKind::DataFile, Some(table.get()), None)
                .await
                .unwrap();
        assert!(
            catalog.cache_tally().file_list_hits > hits,
            "the full scan read the store rather than the list the pruned scan left"
        );
        let mut read = Vec::new();
        loop {
            let page = every.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(page.records.iter().map(|row| row.data_file_id));
        }
        assert_eq!(
            read,
            files.iter().map(|file| file.get()).collect::<Vec<_>>(),
            "every file is read after a pruned scan"
        );
    }

    #[tokio::test]
    async fn table_scope_reads_current_and_ended_versions_only() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for (table_id, end_snapshot) in [(1, None), (1, Some(3)), (2, None), (2, Some(3))] {
            let entity = EntityKey::Table { table_id };
            let key =
                end_snapshot.map_or_else(|| Key::current(entity), |end| Key::history(entity, end));
            let bytes = if table_id == 1 {
                crate::store::value::encode_value(&TableRecord {
                    table_id,
                    begin_snapshot: if end_snapshot.is_some() { 1 } else { 3 },
                    end_snapshot,
                    ..Default::default()
                })
            } else {
                vec![0xff]
            };
            write.put(key.encode(), bytes).unwrap();
        }
        catalog.commit_write_tx(write).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::Table, Some(1), None)
            .await
            .unwrap();
        let rows = cursor.tables().await.unwrap().records;
        assert_eq!(
            rows.iter()
                .map(|row| row.begin_snapshot)
                .collect::<Vec<_>>(),
            [3, 1]
        );
        assert!(cursor.tables().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn selected_snapshot_keeps_ended_schemas_and_the_pinned_revision() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        catalog
            .commit(async |tx| tx.create_schema("old").await.map(|_| ()))
            .await
            .unwrap();
        let old = catalog
            .read_scope()
            .await
            .unwrap()
            .schema_by_name("old")
            .await
            .unwrap()
            .unwrap()
            .id;
        let cursor = MetadataCursor::open(&catalog, TableKind::Schema, None, None)
            .await
            .unwrap();
        catalog
            .commit(async |tx| tx.drop_schema(old).await)
            .await
            .unwrap();
        let mut pinned = cursor.at_snapshot(1).await.unwrap();
        let mut historical = MetadataCursor::open(&catalog, TableKind::Schema, None, None)
            .await
            .unwrap()
            .at_snapshot(1)
            .await
            .unwrap();
        let mut current = MetadataCursor::open(&catalog, TableKind::Schema, None, None)
            .await
            .unwrap()
            .at_snapshot(2)
            .await
            .unwrap();
        assert!(has_schema(&mut pinned, "old").await);
        assert!(has_schema(&mut historical, "old").await);
        assert!(!has_schema(&mut current, "old").await);
        assert!(has_schema(&mut pinned.fork().await.unwrap(), "old").await);
        assert!(
            MetadataCursor::open(&catalog, TableKind::Schema, None, None)
                .await
                .unwrap()
                .at_snapshot(99)
                .await
                .is_err()
        );
        let write = catalog.begin_write_tx().unwrap();
        write
            .delete(Key::Snapshot { snapshot_id: 1 }.encode())
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        let expired = MetadataCursor::open(&catalog, TableKind::Schema, None, None)
            .await
            .unwrap();
        assert!(matches!(
            expired.fork().await.unwrap().at_snapshot(1).await,
            Err(Error::SnapshotExpired(_))
        ));
        let mut schema_history = expired.at_schema_snapshot(1).await.unwrap();
        assert!(has_schema(&mut schema_history, "old").await);
        assert!(
            MetadataCursor::open(&catalog, TableKind::DataFile, None, None)
                .await
                .unwrap()
                .at_schema_snapshot(1)
                .await
                .is_err()
        );
        catalog.close().await.unwrap();
    }

    /// A bounded column-scoped scan drops the columns it does not name on
    /// their keys, never reaching their values.
    #[tokio::test]
    async fn a_column_scoped_stats_cursor_reads_only_the_columns_it_names() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for table_id in 1..=2 {
            for data_file_id in 1..=2 {
                for column_id in 1..=4 {
                    write
                        .put(
                            Key::current(EntityKey::FileColumnStats {
                                table_id,
                                data_file_id,
                                column_id,
                            })
                            .encode(),
                            crate::store::value::encode_value(&FileColumnStatsRecord {
                                table_id,
                                data_file_id,
                                column_id,
                                ..Default::default()
                            }),
                        )
                        .unwrap();
                }
            }
        }
        catalog.commit_write_tx(write).await.unwrap();

        let write = catalog.begin_write_tx().unwrap();
        write
            .put(
                Key::current(EntityKey::FileColumnStats {
                    table_id: 2,
                    data_file_id: 1,
                    column_id: 3,
                })
                .encode(),
                [0xff],
            )
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();

        let reads = &catalog;
        // A scan that would hold a list reads every column to hold one, so
        // the scope reaches the keys only on a scan that holds none.
        let scoped = |table_id: u64, columns: &'static [u64]| async move {
            let mut cursor = MetadataCursor::open_pruned(
                reads,
                TableKind::FileColumnStats,
                Some(table_id),
                Some(0),
                &[],
                columns,
            )
            .await
            .unwrap();
            let mut seen = Vec::new();
            loop {
                let page = cursor.file_column_stats().await.unwrap();
                if page.records.is_empty() {
                    return (seen, cursor);
                }
                seen.extend(
                    page.records
                        .iter()
                        .map(|row| (row.data_file_id, row.column_id)),
                );
            }
        };

        // An undecodable value outside the scope is never decoded: the scan
        // drops the record on its key, where the scan naming every column
        // reads it out and fails.
        let (named, _) = scoped(2, &[2, 4]).await;
        assert_eq!(named, vec![(1, 2), (2, 2), (1, 4), (2, 4)]);
        assert!(matches!(
            MetadataCursor::open(&catalog, TableKind::FileColumnStats, Some(2), Some(0))
                .await
                .unwrap()
                .file_column_stats()
                .await,
            Err(Error::Corruption(_))
        ));

        let (named, cursor) = scoped(1, &[4, 2, 2]).await;
        assert_eq!(named, vec![(1, 2), (2, 2), (1, 4), (2, 4)]);
        let (every, _) = scoped(1, &[]).await;
        assert_eq!(every.len(), 8);

        let mut forked = cursor.fork().await.unwrap();
        let page = forked.file_column_stats().await.unwrap();
        assert_eq!(
            page.records
                .iter()
                .map(|row| row.column_id)
                .collect::<Vec<_>>(),
            vec![2, 2, 4, 4],
            "a fork keeps the scope it was opened with"
        );

        assert!(matches!(
            MetadataCursor::open_pruned(&catalog, TableKind::DataFile, Some(1), None, &[], &[2])
                .await,
            Err(Error::Constraint(_))
        ));
        catalog.close().await.unwrap();
    }

    /// A wide table's statistics list is held like any other: width alone
    /// does not outgrow the allowance, so a scoped scan over a wide table
    /// replays its columns' stretches rather than reading the store.
    #[tokio::test]
    async fn a_wide_table_holds_its_statistics_list() {
        const COLUMNS: u64 = 64;
        const FILES: u64 = 32;

        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for column_id in 1..=COLUMNS {
            for data_file_id in 1..=FILES {
                write
                    .put(
                        Key::current(EntityKey::FileColumnStats {
                            table_id: 1,
                            column_id,
                            data_file_id,
                        })
                        .encode(),
                        crate::store::value::encode_value(&FileColumnStatsRecord {
                            table_id: 1,
                            column_id,
                            data_file_id,
                            min_value: Some("0".into()),
                            max_value: Some("1000".into()),
                            ..Default::default()
                        }),
                    )
                    .unwrap();
            }
        }
        catalog.commit_write_tx(write).await.unwrap();

        let count = |columns: &'static [u64]| async {
            let mut cursor = MetadataCursor::open_pruned(
                &catalog,
                TableKind::FileColumnStats,
                Some(1),
                None,
                &[],
                columns,
            )
            .await
            .unwrap();
            let mut seen = 0_u64;
            let mut named = std::collections::BTreeSet::new();
            loop {
                let page = cursor.file_column_stats().await.unwrap();
                if page.records.is_empty() {
                    return (seen, named);
                }
                seen += u64::try_from(page.records.len()).unwrap();
                named.extend(page.records.iter().map(|row| row.column_id));
            }
        };

        let before = catalog.cache_tally();
        assert_eq!(
            count(&[7]).await,
            (FILES, std::collections::BTreeSet::from([7]))
        );
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);

        let before = catalog.cache_tally();
        assert_eq!(
            count(&[3, 61]).await,
            (2 * FILES, std::collections::BTreeSet::from([3, 61]))
        );
        assert_eq!(catalog.cache_tally().since(before).file_list_hits, 1);
        catalog.close().await.unwrap();
    }

    /// A bounded column-scoped scan reads one range per column it names,
    /// so a key in a column outside the scope is never read at all.
    #[tokio::test]
    async fn a_column_scoped_stats_scan_reads_a_range_per_column() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for data_file_id in 1..=2 {
            for column_id in 1..=4 {
                write
                    .put(
                        Key::current(EntityKey::FileColumnStats {
                            table_id: 1,
                            column_id,
                            data_file_id,
                        })
                        .encode(),
                        crate::store::value::encode_value(&FileColumnStatsRecord {
                            table_id: 1,
                            column_id,
                            data_file_id,
                            ..Default::default()
                        }),
                    )
                    .unwrap();
            }
        }
        // A key no decoder accepts, inside the range of column 3.
        let mut undecodable = crate::store::key::current_stats_column_prefix(1, 3);
        undecodable.push(0xff);
        write.put(undecodable, []).unwrap();
        catalog.commit_write_tx(write).await.unwrap();

        let reads = &catalog;
        let scoped = |columns: &'static [u64]| async move {
            let mut cursor = MetadataCursor::open_pruned(
                reads,
                TableKind::FileColumnStats,
                Some(1),
                Some(0),
                &[],
                columns,
            )
            .await
            .unwrap();
            let mut seen = Vec::new();
            loop {
                let page = cursor.file_column_stats().await?;
                if page.records.is_empty() {
                    return Ok::<_, Error>(seen);
                }
                seen.extend(
                    page.records
                        .iter()
                        .map(|row| (row.data_file_id, row.column_id)),
                );
            }
        };

        assert_eq!(
            scoped(&[2, 4]).await.unwrap(),
            vec![(1, 2), (2, 2), (1, 4), (2, 4)]
        );
        assert!(matches!(scoped(&[3]).await, Err(Error::Corruption(_))));
        assert!(matches!(
            MetadataCursor::open(&catalog, TableKind::FileColumnStats, Some(1), Some(0))
                .await
                .unwrap()
                .file_column_stats()
                .await,
            Err(Error::Corruption(_))
        ));
        catalog.close().await.unwrap();
    }

    /// A column-scoped scan holds a list of every column, so a later scan
    /// naming others replays it rather than reading the store again.
    #[tokio::test]
    async fn a_column_scoped_scan_holds_a_list_of_every_column() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for data_file_id in 1..=2 {
            for column_id in 1..=4 {
                write
                    .put(
                        Key::current(EntityKey::FileColumnStats {
                            table_id: 1,
                            data_file_id,
                            column_id,
                        })
                        .encode(),
                        crate::store::value::encode_value(&FileColumnStatsRecord {
                            table_id: 1,
                            data_file_id,
                            column_id,
                            ..Default::default()
                        }),
                    )
                    .unwrap();
            }
        }
        catalog.commit_write_tx(write).await.unwrap();

        let named = |columns: &'static [u64]| async {
            let mut cursor = MetadataCursor::open_pruned(
                &catalog,
                TableKind::FileColumnStats,
                Some(1),
                None,
                &[],
                columns,
            )
            .await
            .unwrap();
            let mut seen = Vec::new();
            loop {
                let page = cursor.file_column_stats().await.unwrap();
                if page.records.is_empty() {
                    return seen;
                }
                seen.extend(
                    page.records
                        .iter()
                        .map(|row| (row.data_file_id, row.column_id)),
                );
            }
        };

        let before = catalog.cache_tally();
        assert_eq!(named(&[2]).await, vec![(1, 2), (2, 2)]);
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);

        let before = catalog.cache_tally();
        assert_eq!(named(&[4]).await, vec![(1, 4), (2, 4)]);
        assert_eq!(catalog.cache_tally().since(before).file_list_hits, 1);
        catalog.close().await.unwrap();
    }

    /// A column-scoped scan served from a held list yields the columns it
    /// names only: the list carries every column, so the scope is applied on
    /// replay rather than by the cursor it replaces.
    #[tokio::test]
    async fn a_replayed_column_scoped_cursor_reads_only_the_columns_it_names() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for data_file_id in 1..=2 {
            for column_id in 1..=4 {
                write
                    .put(
                        Key::current(EntityKey::FileColumnStats {
                            table_id: 1,
                            data_file_id,
                            column_id,
                        })
                        .encode(),
                        crate::store::value::encode_value(&FileColumnStatsRecord {
                            table_id: 1,
                            data_file_id,
                            column_id,
                            ..Default::default()
                        }),
                    )
                    .unwrap();
            }
        }
        catalog.commit_write_tx(write).await.unwrap();

        // Only a scan that reads to the end at the head fills a list, so read
        // one out before the scoped scan replays it.
        let mut warm = MetadataCursor::open(&catalog, TableKind::FileColumnStats, Some(1), None)
            .await
            .unwrap();
        loop {
            if warm.file_column_stats().await.unwrap().records.is_empty() {
                break;
            }
        }

        let mut cursor = MetadataCursor::open_pruned(
            &catalog,
            TableKind::FileColumnStats,
            Some(1),
            None,
            &[],
            &[2, 4],
        )
        .await
        .unwrap();
        assert!(
            matches!(cursor.source, MetadataSource::Replayed { .. }),
            "the warmed list should serve the scoped scan"
        );
        let mut read = Vec::new();
        loop {
            let page = cursor.file_column_stats().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            read.extend(
                page.records
                    .iter()
                    .map(|row| (row.data_file_id, row.column_id)),
            );
        }
        assert_eq!(read, vec![(1, 2), (2, 2), (1, 4), (2, 4)]);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn large_records_bound_page_bytes_without_losing_rows() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for id in 1..=20 {
            let payload = "x".repeat(128 * 1024);
            write
                .put(
                    Key::current(EntityKey::File {
                        table_id: 1,
                        data_file_id: id,
                    })
                    .encode(),
                    crate::store::value::encode_value(&DataFileRecord {
                        table_id: 1,
                        data_file_id: id,
                        path: payload.clone(),
                        ..Default::default()
                    }),
                )
                .unwrap();
            write
                .put(
                    Key::Snapshot { snapshot_id: id }.encode(),
                    crate::store::value::encode_value(&super::super::SnapshotRecord {
                        snapshot_id: id,
                        changes_made: payload,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(write).await.unwrap();
        for table in [TableKind::DataFile, TableKind::SnapshotChanges] {
            let mut cursor = MetadataCursor::open(&catalog, table, None, None)
                .await
                .unwrap();
            for fork in [false, true] {
                if fork {
                    cursor = cursor.fork().await.unwrap();
                }
                let mut ids = Vec::new();
                loop {
                    let (page_ids, memory) = if table == TableKind::DataFile {
                        let page = cursor.data_files().await.unwrap();
                        (
                            page.records
                                .iter()
                                .map(|row| row.data_file_id)
                                .collect::<Vec<_>>(),
                            page.retained_memory().to_vec(),
                        )
                    } else {
                        let page = cursor.snapshots().await.unwrap();
                        (
                            page.records
                                .iter()
                                .map(|row| row.snapshot_id)
                                .collect::<Vec<_>>(),
                            page.retained_memory().to_vec(),
                        )
                    };
                    if page_ids.is_empty() {
                        break;
                    }
                    let bytes: u64 = memory.iter().map(|reservation| reservation.bytes()).sum();
                    let largest = memory
                        .iter()
                        .map(|reservation| reservation.bytes())
                        .max()
                        .unwrap();
                    assert!(
                        bytes <= 1024 * 1024 + largest,
                        "page retained {bytes} bytes"
                    );
                    ids.extend(page_ids);
                }
                let first = u64::from(table == TableKind::DataFile);
                assert_eq!(ids, (first..=20).collect::<Vec<_>>());
            }
        }
        catalog.close().await.unwrap();
    }

    /// A table-scoped cursor admits the blocks it reads, so the next one
    /// over the same table misses nothing; an unscoped walk admits none.
    /// The segment outgrows what an open brings in whole, so the open
    /// leaves the blocks for the cursors to admit.
    #[tokio::test]
    async fn table_scoped_cursors_admit_what_they_read_and_unscoped_ones_do_not() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let options = CatalogOptions {
            cache_puts: false,
            ..Default::default()
        };
        let writer = Catalog::open(objects.clone(), options.clone())
            .await
            .unwrap();
        let write = writer.begin_write_tx().unwrap();
        for table_id in 1..=2 {
            for id in 1..=16384 {
                write
                    .put(
                        Key::current(EntityKey::File {
                            table_id,
                            data_file_id: id,
                        })
                        .encode(),
                        crate::store::value::encode_value(&DataFileRecord {
                            table_id,
                            data_file_id: id,
                            path: format!("{table_id}/{id}.parquet"),
                            ..Default::default()
                        }),
                    )
                    .unwrap();
            }
        }
        writer.commit_write_tx(write).await.unwrap();
        writer.close().await.unwrap();

        let reader = Catalog::open_read_only(objects, options).await.unwrap();
        let reader = &reader;
        let read_all = |table_id: Option<u64>| async move {
            let mut cursor = MetadataCursor::open(reader, TableKind::DataFile, table_id, None)
                .await
                .unwrap();
            let mut rows = 0;
            loop {
                let page = cursor.data_files().await.unwrap();
                if page.records.is_empty() {
                    break rows;
                }
                rows += page.records.len();
            }
        };
        for (pass, (table_id, rows)) in [
            (None, 32768),
            (None, 32768),
            (Some(1), 16384),
            (Some(1), 16384),
        ]
        .into_iter()
        .enumerate()
        {
            let before = reader.cache_tally();
            assert_eq!(read_all(table_id).await, rows);
            let reads = reader.cache_tally().since(before);
            if pass == 3 {
                assert!(reads.block_hits > 0, "{reads:?}");
                assert_eq!(reads.block_misses, 0, "{reads:?}");
            } else {
                assert!(reads.block_misses > 0, "{reads:?}");
            }
        }
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_pages_keep_the_original_read_point() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for snapshot_id in 1..130 {
            write
                .put(
                    Key::Snapshot { snapshot_id }.encode(),
                    crate::store::value::encode_value(&super::super::SnapshotRecord {
                        snapshot_id,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(write).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::Snapshot, None, None)
            .await
            .unwrap();
        assert_eq!(cursor.snapshots().await.unwrap().records.len(), 64);
        let write = catalog.begin_write_tx().unwrap();
        write
            .delete(Key::Snapshot { snapshot_id: 129 }.encode())
            .unwrap();
        write
            .put(Key::Snapshot { snapshot_id: 130 }.encode(), [0xff])
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        assert_eq!(cursor.snapshots().await.unwrap().records.len(), 64);
        let last = cursor.snapshots().await.unwrap();
        assert_eq!(
            last.records
                .iter()
                .map(|row| row.snapshot_id)
                .collect::<Vec<_>>(),
            [128, 129]
        );
        assert!(cursor.snapshots().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    async fn tagged_parent_catalog() -> Catalog {
        use crate::store::{
            proto::{ColumnTag, ColumnValue, ViewColumnTag, ViewValue},
            value::encode_value,
        };
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for id in 1..4 {
            for end_snapshot in [Some(2), Some(3), None] {
                if id == 2 && end_snapshot.is_none() {
                    continue;
                }
                let column = ColumnValue {
                    table_id: 1,
                    column_id: id,
                    end_snapshot,
                    tags: (0..70)
                        .map(|tag| ColumnTag {
                            key: tag.to_string(),
                            value: format!("{end_snapshot:?}"),
                            begin_snapshot: 1,
                            end_snapshot: None,
                        })
                        .collect(),
                    ..Default::default()
                };
                let view = ViewValue {
                    view_id: id,
                    end_snapshot,
                    column_tags: (0..70)
                        .map(|tag| ViewColumnTag {
                            column_name: "c".into(),
                            key: tag.to_string(),
                            value: format!("{end_snapshot:?}"),
                            begin_snapshot: 1,
                            end_snapshot: None,
                        })
                        .collect(),
                    ..Default::default()
                };
                for (entity, value) in [
                    (
                        EntityKey::Column {
                            table_id: 1,
                            column_id: id,
                        },
                        encode_value(&column),
                    ),
                    (EntityKey::View { view_id: id }, encode_value(&view)),
                ] {
                    let key = end_snapshot
                        .map_or_else(|| Key::current(entity), |end| Key::history(entity, end));
                    write.put(key.encode(), value).unwrap();
                }
            }
        }
        catalog.commit_write_tx(write).await.unwrap();
        catalog
    }

    #[tokio::test]
    async fn tag_pages_use_only_the_authoritative_parent_version() {
        let catalog = tagged_parent_catalog().await;
        let mut columns = MetadataCursor::open(&catalog, TableKind::ColumnTag, None, None)
            .await
            .unwrap();
        let mut actual = Vec::new();
        loop {
            let page = columns.column_tags().await.unwrap();
            assert!(page.records.len() <= 64);
            if page.records.is_empty() {
                break;
            }
            actual.extend(page.records);
        }
        actual.sort_by_key(|row| (row.table_id, row.column_id, row.key.clone()));
        let mut expected = super::super::dump_column_tags(&catalog).await.unwrap();
        expected.sort_by_key(|row| (row.table_id, row.column_id, row.key.clone()));
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 210);
        let mut views = MetadataCursor::open(&catalog, TableKind::ViewColumnTag, None, None)
            .await
            .unwrap();
        let mut actual = Vec::new();
        loop {
            let page = views.view_column_tags().await.unwrap();
            assert!(page.records.len() <= 64);
            if page.records.is_empty() {
                break;
            }
            actual.extend(page.records);
        }
        actual.sort_by_key(|row| (row.view_id, row.key.clone()));
        let mut expected = super::super::dump_view_column_tags(&catalog).await.unwrap();
        expected.sort_by_key(|row| (row.view_id, row.key.clone()));
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 210);
        let write = catalog.begin_write_tx().unwrap();
        for id in 1..4 {
            for entity in [
                EntityKey::Column {
                    table_id: 1,
                    column_id: id,
                },
                EntityKey::View { view_id: id },
            ] {
                write.put(Key::history(entity, 2).encode(), [0xff]).unwrap();
            }
        }
        catalog.commit_write_tx(write).await.unwrap();
        let mut columns = MetadataCursor::open(&catalog, TableKind::ColumnTag, None, None)
            .await
            .unwrap();
        let mut count = 0;
        loop {
            let page = columns.column_tags().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            count += page.records.len();
        }
        assert_eq!(count, 210);
        let mut views = MetadataCursor::open(&catalog, TableKind::ViewColumnTag, None, None)
            .await
            .unwrap();
        let mut count = 0;
        loop {
            let page = views.view_column_tags().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            count += page.records.len();
        }
        assert_eq!(count, 210);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_pages_decode_only_requested_rows() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for snapshot_id in 1..130 {
            write
                .put(
                    Key::Snapshot { snapshot_id }.encode(),
                    crate::store::value::encode_value(&super::super::SnapshotRecord {
                        snapshot_id,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        write
            .put(Key::Snapshot { snapshot_id: 130 }.encode(), [0xff])
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        for kind in [TableKind::Snapshot, TableKind::SnapshotChanges] {
            let mut cursor = MetadataCursor::open(&catalog, kind, None, None)
                .await
                .unwrap();
            assert_eq!(cursor.snapshots().await.unwrap().records.len(), 64);
            assert_eq!(cursor.snapshots().await.unwrap().records.len(), 64);
            assert!(matches!(
                cursor.snapshots().await,
                Err(Error::Corruption(_))
            ));
        }
        catalog.close().await.unwrap();
    }

    async fn catalog_with_snapshots(through: u64) -> Catalog {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for snapshot_id in 1..=through {
            write
                .put(
                    Key::Snapshot { snapshot_id }.encode(),
                    crate::store::value::encode_value(&super::super::SnapshotRecord {
                        snapshot_id,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(write).await.unwrap();
        catalog
    }

    #[tokio::test]
    async fn snapshot_cursors_start_at_the_bound() {
        let catalog = catalog_with_snapshots(200).await;
        for kind in [TableKind::Snapshot, TableKind::SnapshotChanges] {
            let mut cursor = MetadataCursor::open(&catalog, kind, None, Some(150))
                .await
                .unwrap();
            let page = cursor.snapshots().await.unwrap();
            assert_eq!(
                page.records
                    .iter()
                    .map(|record| record.snapshot_id)
                    .collect::<Vec<_>>(),
                (150..=200).collect::<Vec<_>>()
            );
            assert!(cursor.snapshots().await.unwrap().records.is_empty());
        }
        let mut cursor = MetadataCursor::open(&catalog, TableKind::Snapshot, None, Some(201))
            .await
            .unwrap();
        assert!(cursor.snapshots().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn one_parent_can_span_multiple_output_pages() {
        let catalog = crate::Catalog::open(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        write
            .put(
                Key::current(EntityKey::Tag { object_id: 1 }).encode(),
                crate::store::value::encode_value(&crate::store::proto::TagValue {
                    object_id: 1,
                    entries: (0..130)
                        .map(|id| crate::store::proto::TagEntry {
                            key: id.to_string(),
                            value: "tag".into(),
                            ..Default::default()
                        })
                        .collect(),
                }),
            )
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::Tag, None, None)
            .await
            .unwrap();
        assert_eq!(cursor.tags().await.unwrap().records.len(), 64);
        let second = cursor.tags().await.unwrap();
        assert_eq!(second.records.len(), 64);
        assert_eq!(second.records[0].key, "64");
        assert_eq!(cursor.tags().await.unwrap().records.len(), 2);
        assert!(cursor.tags().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn embedded_pages_skip_empty_parents_and_preserve_rows() {
        let catalog = crate::Catalog::open(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        let transaction = catalog.begin_write_tx().unwrap();
        for data_file_id in 0..200 {
            let values = if data_file_id >= 190 {
                vec![crate::store::proto::FilePartitionValue {
                    partition_key_index: 0,
                    partition_value: data_file_id.to_string(),
                }]
            } else {
                Vec::new()
            };
            transaction
                .put(
                    Key::current(EntityKey::File {
                        table_id: 1,
                        data_file_id,
                    })
                    .encode(),
                    crate::store::value::encode_value(&DataFileRecord {
                        table_id: 1,
                        data_file_id,
                        partition_values: values,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(transaction).await.unwrap();
        let mut cursor =
            MetadataCursor::open(&catalog, TableKind::FilePartitionValue, Some(1), None)
                .await
                .unwrap();
        let first = cursor.file_partition_values().await.unwrap();
        assert_eq!(first.records.len(), 2);
        let retained_parents = first.retained_memory().len();
        assert_eq!(retained_parents, 2);
        assert_eq!(first.records[0].partition_value, "190");
        let second = cursor.file_partition_values().await.unwrap();
        assert_eq!(second.records.len(), 8);
        assert!(
            cursor
                .file_partition_values()
                .await
                .unwrap()
                .records
                .is_empty()
        );
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn embedded_metadata_kinds_open_without_materializing_parents() {
        let catalog = crate::Catalog::open(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        for kind in [
            TableKind::Tag,
            TableKind::Metadata,
            TableKind::PartitionColumn,
            TableKind::SortExpression,
            TableKind::FilePartitionValue,
            TableKind::FileVariantStats,
            TableKind::MacroImpl,
            TableKind::MacroParameters,
            TableKind::NameMapping,
        ] {
            MetadataCursor::open(&catalog, kind, None, None)
                .await
                .unwrap();
        }
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn pages_are_bounded_and_keep_their_original_read_point() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let transaction = catalog.begin_write_tx().unwrap();
        for data_file_id in 0..130 {
            transaction
                .put(
                    Key::current(EntityKey::File {
                        table_id: 1,
                        data_file_id,
                    })
                    .encode(),
                    crate::store::value::encode_value(&DataFileRecord {
                        table_id: 1,
                        data_file_id,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(transaction).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::DataFile, Some(1), None)
            .await
            .unwrap();
        assert_eq!(cursor.data_files().await.unwrap().records.len(), 64);
        let transaction = catalog.begin_write_tx().unwrap();
        transaction
            .delete(
                Key::current(EntityKey::File {
                    table_id: 1,
                    data_file_id: 100,
                })
                .encode(),
            )
            .unwrap();
        catalog.commit_write_tx(transaction).await.unwrap();
        assert_eq!(cursor.data_files().await.unwrap().records.len(), 64);
        assert_eq!(cursor.data_files().await.unwrap().records.len(), 2);
        assert!(cursor.data_files().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    /// A nullable column, enough to create a table with.
    fn column(name: &str) -> crate::ColumnDef {
        crate::ColumnDef {
            name: name.into(),
            column_type: "BIGINT".into(),
            nulls_allowed: true,
            ..Default::default()
        }
    }

    async fn register(catalog: &Catalog, table: crate::TableId, rows: u64) {
        catalog
            .commit(async move |tx| {
                tx.register_data_file(
                    table,
                    crate::DataFile {
                        path: format!("{}-{rows}.parquet", table.get()),
                        path_is_relative: true,
                        file_format: "parquet".into(),
                        record_count: rows,
                        file_size_bytes: rows * 10,
                        footer_size: 4,
                        embedded_row_ids: None,
                        encryption_key: None,
                        partition_values: Vec::new(),
                        column_stats: Vec::new(),
                    },
                )
                .await
                .map(|_| ())
            })
            .await
            .unwrap();
    }

    async fn file_paths(catalog: &Catalog, table: crate::TableId) -> Vec<String> {
        let mut cursor =
            MetadataCursor::open(catalog, TableKind::DataFile, Some(table.get()), None)
                .await
                .unwrap();
        let mut paths = Vec::new();
        loop {
            let page = cursor.data_files().await.unwrap();
            if page.records.is_empty() {
                return paths;
            }
            paths.extend(page.records.iter().map(|row| row.path.clone()));
        }
    }

    /// A catalog holding tables `a` and `b` in schema `s`.
    async fn seeded() -> (Catalog, crate::TableId, crate::TableId) {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        catalog
            .commit(async |tx| {
                let schema = tx.create_schema("s").await?;
                tx.create_table(schema, "a", &[column("x")]).await?;
                tx.create_table(schema, "b", &[column("x")]).await?;
                Ok(())
            })
            .await
            .unwrap();
        let (first, second) = {
            let scope = catalog.read_scope().await.unwrap();
            let schema = scope.schema_by_name("s").await.unwrap().unwrap().id;
            (
                scope.table_by_name(schema, "a").await.unwrap().unwrap().id,
                scope.table_by_name(schema, "b").await.unwrap().unwrap().id,
            )
        };
        (catalog, first, second)
    }

    /// A table-scoped scan read to the end is replayed by the next scan
    /// over the same table, stands through a commit to another table, and
    /// is rebuilt by one to its own.
    #[tokio::test]
    async fn a_finished_table_scan_is_replayed_until_its_own_table_commits() {
        let (catalog, first, second) = seeded().await;
        register(&catalog, first, 10).await;
        register(&catalog, first, 20).await;

        let before = catalog.cache_tally();
        let cold = file_paths(&catalog, first).await;
        assert_eq!(cold.len(), 2);
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);

        let before = catalog.cache_tally();
        assert_eq!(file_paths(&catalog, first).await, cold);
        assert_eq!(catalog.cache_tally().since(before).file_list_hits, 1);

        register(&catalog, second, 30).await;
        let before = catalog.cache_tally();
        assert_eq!(file_paths(&catalog, first).await, cold);
        assert_eq!(catalog.cache_tally().since(before).file_list_hits, 1);

        register(&catalog, first, 40).await;
        let before = catalog.cache_tally();
        let warm = file_paths(&catalog, first).await;
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);
        assert_eq!(warm.len(), 3);
        assert!(warm.starts_with(&cold));
        catalog.close().await.unwrap();
    }

    /// Maintenance mints no snapshot, so the snapshots a reader walks
    /// cannot show it; the batch count it moves can, and the list whose
    /// ended records it may have taken goes.
    #[tokio::test]
    async fn a_maintenance_batch_retires_a_held_list() {
        use crate::{
            SnapshotId,
            transaction::{CommitRequest, RequestOperation},
        };

        let (catalog, first, _second) = seeded().await;
        register(&catalog, first, 10).await;
        let listed = file_paths(&catalog, first).await;
        assert_eq!(listed.len(), 1);

        let head = catalog.read_scope().await.unwrap().current_snapshot().id;
        catalog
            .commit_request(&CommitRequest {
                baseline: head,
                operations: vec![RequestOperation::ExpireSnapshots {
                    snapshots: vec![SnapshotId::new(1)],
                }],
            })
            .await
            .unwrap();
        assert_eq!(
            catalog.read_scope().await.unwrap().current_snapshot().id,
            head,
            "maintenance mints no snapshot"
        );

        let before = catalog.cache_tally();
        assert_eq!(file_paths(&catalog, first).await, listed);
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);
        catalog.close().await.unwrap();
    }

    /// Every page of one kind a table-scoped cursor yields, replaying a
    /// held list when one stands.
    async fn scanned<T: Send + 'static>(
        catalog: &Catalog,
        table: TableKind,
        table_id: u64,
        mut page: impl AsyncFnMut(&mut MetadataCursor) -> Result<MetadataPage<T>>,
    ) -> Vec<T> {
        let mut cursor = MetadataCursor::open(catalog, table, Some(table_id), None)
            .await
            .unwrap();
        let mut records = Vec::new();
        loop {
            let next = page(&mut cursor).await.unwrap().records;
            if next.is_empty() {
                return records;
            }
            records.extend(next);
        }
    }

    fn owned<T: Clone>(records: &[Arc<T>]) -> Vec<T> {
        records.iter().map(|record| (**record).clone()).collect()
    }

    /// Each held kind, as the cursor yields it and as a read off the store
    /// finds it, for both tables.
    async fn agrees_with_the_store(catalog: &Catalog, tables: [crate::TableId; 2]) {
        for table in tables {
            let id = table.get();
            assert_eq!(
                owned(
                    &scanned(
                        catalog,
                        TableKind::DataFile,
                        id,
                        async |cursor: &mut MetadataCursor| { cursor.data_files().await }
                    )
                    .await
                ),
                super::super::dump_data_files_of(catalog, id).await.unwrap(),
                "data files of table {id}"
            );
            assert_eq!(
                owned(
                    &scanned(
                        catalog,
                        TableKind::DeleteFile,
                        id,
                        async |cursor: &mut MetadataCursor| { cursor.delete_files().await }
                    )
                    .await
                ),
                super::super::dump_delete_files_of(catalog, id)
                    .await
                    .unwrap(),
                "delete files of table {id}"
            );
            assert_eq!(
                owned(
                    &scanned(
                        catalog,
                        TableKind::FileColumnStats,
                        id,
                        async |cursor: &mut MetadataCursor| { cursor.file_column_stats().await }
                    )
                    .await
                ),
                super::super::dump_file_column_stats_of(catalog, id)
                    .await
                    .unwrap(),
                "file column stats of table {id}"
            );
        }
    }

    /// A scan replaying a held list yields exactly the records the store
    /// holds, through a history of inserts, deletes, expiries, schema
    /// changes, and maintenance.
    #[tokio::test]
    async fn a_replayed_scan_yields_what_the_store_holds() {
        use crate::{
            DeleteFile, SnapshotId,
            transaction::{CommitRequest, RequestOperation},
        };

        let (catalog, first, second) = seeded().await;
        let tables = [first, second];
        agrees_with_the_store(&catalog, tables).await;

        for rows in [10, 20, 30] {
            register(&catalog, first, rows).await;
            register(&catalog, second, rows).await;
            agrees_with_the_store(&catalog, tables).await;
        }

        // A delete file ends nothing but adds a kind of its own.
        let file = catalog
            .read_scope()
            .await
            .unwrap()
            .data_files_of(first)
            .await
            .unwrap()[0]
            .id;
        catalog
            .commit(async move |tx| {
                tx.register_delete_file(
                    first,
                    DeleteFile {
                        data_file_id: file,
                        path: "d.parquet".into(),
                        path_is_relative: true,
                        format: "parquet".into(),
                        delete_count: 1,
                        file_size_bytes: 10,
                        footer_size: 4,
                        encryption_key: None,
                    },
                )
                .await
                .map(|_| ())
            })
            .await
            .unwrap();
        agrees_with_the_store(&catalog, tables).await;

        // Expiring a file ends its record, so the list gains history.
        catalog
            .commit(async move |tx| tx.expire_data_file(first, file).await)
            .await
            .unwrap();
        agrees_with_the_store(&catalog, tables).await;

        // A schema change moves no file, and takes the list regardless.
        catalog
            .commit(async move |tx| tx.add_column(first, &column("y")).await.map(|_| ()))
            .await
            .unwrap();
        agrees_with_the_store(&catalog, tables).await;

        // Maintenance lands without minting a snapshot.
        let head = catalog.read_scope().await.unwrap().current_snapshot().id;
        catalog
            .commit_request(&CommitRequest {
                baseline: head,
                operations: vec![RequestOperation::ExpireSnapshots {
                    snapshots: vec![SnapshotId::new(1), SnapshotId::new(2)],
                }],
            })
            .await
            .unwrap();
        agrees_with_the_store(&catalog, tables).await;
        catalog.close().await.unwrap();
    }

    /// A list the cache could not hold is not held; the refusal is, so a
    /// later scan reads the store out without collecting it again, and is
    /// never served the refusal as an empty list.
    #[tokio::test]
    async fn a_list_too_heavy_to_hold_is_scanned_every_time() {
        let (catalog, first, _second) = seeded().await;
        for rows in [10, 20, 30] {
            register(&catalog, first, rows).await;
        }
        let stored = super::super::dump_data_files_of(&catalog, first.get())
            .await
            .unwrap();
        assert_eq!(stored.len(), 3);

        catalog.hold_lookups_within(64);
        for _ in 0..2 {
            let before = catalog.cache_tally();
            assert_eq!(
                owned(
                    &scanned(
                        &catalog,
                        TableKind::DataFile,
                        first.get(),
                        async |cursor: &mut MetadataCursor| { cursor.data_files().await }
                    )
                    .await
                ),
                stored
            );
            let reads = catalog.cache_tally().since(before);
            assert_eq!((reads.file_list_hits, reads.file_list_misses), (0, 1));
        }
        assert!(
            catalog.projection_bytes() > 0,
            "the refusal is remembered, so the next scan collects nothing"
        );

        // A commit to the table retires the refusal with the rest, so a
        // table that has shrunk is measured again rather than refused
        // forever.
        register(&catalog, first, 40).await;
        let before = catalog.cache_tally();
        assert_eq!(
            scanned(
                &catalog,
                TableKind::DataFile,
                first.get(),
                async |cursor: &mut MetadataCursor| { cursor.data_files().await }
            )
            .await
            .len(),
            4
        );
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);
        catalog.close().await.unwrap();
    }

    /// Time travel over a table whose list is held reads the snapshot it
    /// asked for, the held list standing for the head alone.
    #[tokio::test]
    async fn time_travel_past_a_held_list_reads_its_own_snapshot() {
        let (catalog, first, _second) = seeded().await;
        register(&catalog, first, 10).await;
        let one_file = catalog.read_scope().await.unwrap().current_snapshot().id;
        register(&catalog, first, 20).await;

        // Hold the head's list, so the time-travelling cursor opens over one.
        assert_eq!(file_paths(&catalog, first).await.len(), 2);

        let mut past = MetadataCursor::open(&catalog, TableKind::DataFile, Some(first.get()), None)
            .await
            .unwrap()
            .at_snapshot(one_file.get())
            .await
            .unwrap();
        let mut records = Vec::new();
        loop {
            let page = past.data_files().await.unwrap();
            if page.records.is_empty() {
                break;
            }
            records.extend(page.records);
        }
        assert_eq!(
            records
                .iter()
                .map(|row| row.data_file_id)
                .collect::<Vec<_>>(),
            vec![0],
            "only the file registered by that snapshot"
        );
        assert_eq!(file_paths(&catalog, first).await.len(), 2);
        catalog.close().await.unwrap();
    }

    /// A replayed page charges working memory for the records it hands
    /// over, as a page read off the store does, so a caller accumulating
    /// pages stays bounded whether or not the cache outlives them.
    #[tokio::test]
    async fn a_replayed_page_charges_for_what_it_hands_over() {
        let (catalog, first, _second) = seeded().await;
        for rows in [10, 20, 30] {
            register(&catalog, first, rows).await;
        }

        let page = async || {
            let mut cursor =
                MetadataCursor::open(&catalog, TableKind::DataFile, Some(first.get()), None)
                    .await
                    .unwrap();
            let page = cursor.data_files().await.unwrap();
            assert_eq!(page.records.len(), 3);
            page.retained_memory()
                .iter()
                .map(|reservation| reservation.bytes())
                .sum::<u64>()
        };

        let before = catalog.cache_tally();
        let walked = page().await;
        assert_eq!(catalog.cache_tally().since(before).file_list_misses, 1);

        let before = catalog.cache_tally();
        let replayed = page().await;
        assert_eq!(catalog.cache_tally().since(before).file_list_hits, 1);

        assert!(walked > 0, "a walked page charges for its records");
        // The two estimators differ by design: a store read charges twice
        // the key and value it read, a replay the decoded estimate the
        // cache weighed the record at. Both charge per record, which is
        // what bounds a caller accumulating pages.
        assert!(
            replayed * 4 >= walked * 3,
            "a replayed page charged {replayed} where a walked one charged {walked}"
        );
        catalog.close().await.unwrap();
    }
}
