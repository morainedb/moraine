//! File membership through verified dense intervals and conservative sparse
//! probes.

use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::RandomState},
    hash::BuildHasher,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU32, Ordering},
    },
};

use imbl::OrdMap;
use tracing::{debug, warn};

use super::{FileDirectory, Intervals};
use crate::{
    cache::shared::Shared,
    catalog::{
        CatalogSnapshot, DataFileId, DataFileInfo, ReadOnlyCatalog, TableId,
        snapshot::data_file_info,
    },
    data_file::{DataStore, FileSummary},
    error::Result,
    store::proto::{DataFileValue, FileColumnStatsValue},
};

mod paging;

type Placements = HashMap<u64, Vec<DataFileId>>;

/// Lookups a failed summary waits before it is read again, doubling with
/// each retry that fails.
const FIRST_RETRY_SKIP: u32 = 16;

/// The longest that wait grows to.
const MAX_RETRY_SKIP: u32 = 4096;

/// The lookups to wait after `retries` consecutive failures.
fn skip_for(retries: u32) -> u32 {
    FIRST_RETRY_SKIP
        .checked_shl(retries)
        .unwrap_or(MAX_RETRY_SKIP)
        .min(MAX_RETRY_SKIP)
}

/// Non-overlapping row ranges keyed by first row, `start -> (last, file)`,
/// with each file's start for removal. A range that would overlap a live
/// one is refused.
#[derive(Clone, Default)]
pub(super) struct DenseRanges {
    by_start: OrdMap<u64, (u64, u64)>,
    starts: OrdMap<u64, u64>,
}

impl DenseRanges {
    /// Admits `file` holding `start..=end`; `false` when a live range
    /// overlaps it.
    fn insert(&mut self, start: u64, end: u64, file: u64) -> bool {
        let overlaps = self
            .by_start
            .get_prev(&end)
            .is_some_and(|(_, (last, _))| *last >= start);
        if overlaps {
            return false;
        }

        self.by_start.insert(start, (end, file));
        self.starts.insert(file, start);
        true
    }

    fn remove(&mut self, file: u64) {
        if let Some(start) = self.starts.remove(&file) {
            self.by_start.remove(&start);
        }
    }

    /// The file whose range holds `row`, if any.
    fn file_holding(&self, row: u64) -> Option<u64> {
        self.by_start
            .get_prev(&row)
            .and_then(|(_, (end, file))| (row <= *end).then_some(*file))
    }

    pub(super) fn estimated_bytes(&self) -> u64 {
        // Two entries per file: `(start, end, file)` and `(file, start)`.
        u64::try_from(self.by_start.len().saturating_mul(40)).unwrap_or(u64::MAX)
    }
}

/// What a directory resolves files against; a directory built under a
/// different scope is not reused.
struct DirectoryScope<'a> {
    store: &'a DataStore,
    data_prefix: &'a str,
    table_prefix: &'a str,
    table: TableId,
    stats: Option<&'a OrdMap<(u64, u64), Arc<FileColumnStatsValue>>>,
}

/// The files of `selected` a lookup for `row_ids` has to read, plus any the
/// previous directory deferred whose bounds now hold a requested id.
fn narrow_to_wanted(
    mut selected: BTreeMap<u64, DataFileInfo>,
    deferred: &mut OrdMap<u64, (u64, u64)>,
    previous: &FileDirectory,
    scope: &DirectoryScope<'_>,
    files: &OrdMap<u64, Arc<DataFileValue>>,
    row_ids: &[u64],
) -> BTreeMap<u64, DataFileInfo> {
    for file in previous.deferred_for(row_ids) {
        if let Some(value) = files.get(&file) {
            selected
                .entry(file)
                .or_insert_with(|| data_file_info(value));
        }
    }
    selected.retain(|file, _| {
        let Some((low, high)) = row_id_bounds(scope.stats, *file) else {
            deferred.remove(file);
            return true;
        };
        let wanted = row_ids.iter().any(|row| *row >= low && *row <= high);
        if wanted {
            deferred.remove(file);
        } else {
            deferred.insert(*file, (low, high));
        }
        wanted
    });
    selected
}

/// The row-id bounds recorded for `file`, when both are present and parse.
/// A file without them cannot be excluded and is always summarized.
fn row_id_bounds(
    stats: Option<&OrdMap<(u64, u64), Arc<FileColumnStatsValue>>>,
    file: u64,
) -> Option<(u64, u64)> {
    let recorded = stats?.get(&(file, crate::data_file::ROW_ID_FIELD_ID))?;
    let parse = |value: &Option<String>| -> Option<u64> {
        u64::try_from(value.as_ref()?.parse::<i64>().ok()?).ok()
    };
    let (low, high) = (parse(&recorded.min_value)?, parse(&recorded.max_value)?);

    (low <= high).then_some((low, high))
}

impl FileDirectory {
    fn estimated_bytes(&self) -> u64 {
        let metadata_bytes = size_of::<Self>()
            .saturating_add(self.data_prefix.capacity())
            .saturating_add(self.table_prefix.capacity())
            .saturating_add(
                self.deferred
                    .len()
                    .saturating_mul(size_of::<(u64, (u64, u64))>()),
            );
        let summary_bytes = self.summaries.values().fold(0_u64, |bytes, summary| {
            bytes
                .saturating_add(summary.estimated_bytes())
                .saturating_add(16)
        });
        self.ranges
            .estimated_bytes()
            .saturating_add(self.spans.estimated_bytes())
            .saturating_add(summary_bytes)
            .saturating_add(self.spanned.len() as u64 * 16)
            .saturating_add(
                u64::try_from(self.failed.capacity().saturating_mul(8)).unwrap_or(u64::MAX),
            )
            .saturating_add((self.files.len() * size_of::<(u64, [u64; 2])>()) as u64)
            .saturating_add(u64::try_from(metadata_bytes).unwrap_or(u64::MAX))
    }

    fn retained_summary(
        &self,
        scope: &DirectoryScope<'_>,
        file: &DataFileInfo,
    ) -> Option<FileSummary> {
        if !self.built_under(scope) || *self.files.get(&file.id.get())? != source_signature(file) {
            return None;
        }
        let mut summary = self.summaries.get(&file.id.get())?.clone();
        summary.built = false;
        Some(summary)
    }

    fn empty(scope: &DirectoryScope<'_>) -> Self {
        Self {
            identity: scope.store.cache_identity(),
            data_prefix: scope.data_prefix.into(),
            table_prefix: scope.table_prefix.into(),
            files: OrdMap::new(),
            summaries: OrdMap::new(),
            ranges: DenseRanges::default(),
            spanned: OrdMap::new(),
            deferred: OrdMap::new(),
            spans: Arc::new(Intervals::new([])),
            failed: Vec::new(),
            failed_retries: 0,
            retry_skip: AtomicU32::new(0),
            bytes: 0,
        }
    }

    fn built_under(&self, scope: &DirectoryScope<'_>) -> bool {
        self.identity == scope.store.cache_identity()
            && self.data_prefix == scope.data_prefix
            && self.table_prefix == scope.table_prefix
    }

    /// This directory carried onto `files`: everything it already holds,
    /// with the failures it is not retrying and that survive the change.
    fn advanced(
        &self,
        scope: &DirectoryScope<'_>,
        files: &OrdMap<u64, Arc<DataFileValue>>,
        removed: &HashSet<u64>,
        retry_failed: bool,
    ) -> FileDirectory {
        FileDirectory {
            identity: scope.store.cache_identity(),
            data_prefix: scope.data_prefix.into(),
            table_prefix: scope.table_prefix.into(),
            files: files
                .iter()
                .map(|(id, value)| (*id, source_signature(&data_file_info(value))))
                .collect(),
            summaries: self.summaries.clone(),
            ranges: self.ranges.clone(),
            spanned: self.spanned.clone(),
            spans: self.spans.clone(),
            failed: if retry_failed {
                Vec::new()
            } else {
                self.failed
                    .iter()
                    .copied()
                    .filter(|file| !removed.contains(file) && files.contains_key(file))
                    .collect()
            },
            failed_retries: self.failed_retries,
            retry_skip: AtomicU32::new(self.retry_skip.load(Ordering::Relaxed)),
            deferred: self.deferred.clone(),
            bytes: 0,
        }
    }

    /// Whether this directory already describes `files` with no summary
    /// read due.
    fn describes(&self, files: &OrdMap<u64, Arc<DataFileValue>>) -> bool {
        !self.retry_due()
            && self.files.len() == files.len()
            && files.iter().all(|(id, value)| {
                self.files.get(id) == Some(&source_signature(&data_file_info(value)))
            })
    }

    /// Whether every deferred file's bounds exclude every one of `row_ids`,
    /// so placing them against this directory omits no file that holds one.
    fn covers(&self, row_ids: &[u64]) -> bool {
        !self
            .deferred
            .iter()
            .any(|(_, (low, high))| row_ids.iter().any(|row| row >= low && row <= high))
    }

    /// The deferred files whose bounds hold one of `row_ids`.
    fn deferred_for(&self, row_ids: &[u64]) -> Vec<u64> {
        self.deferred
            .iter()
            .filter(|(_, (low, high))| row_ids.iter().any(|row| row >= low && row <= high))
            .map(|(file, _)| *file)
            .collect()
    }

    /// Whether the files that failed to summarize have waited out their
    /// skip and are to be read again.
    fn retry_due(&self) -> bool {
        !self.failed.is_empty() && self.retry_skip.load(Ordering::Relaxed) == 0
    }

    /// Counts one lookup against the wait before the next retry.
    fn note_lookup(&self) {
        let _ = self
            .retry_skip
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |skip| {
                skip.checked_sub(1)
            });
    }

    /// Keeps nonempty summaries for the span index built on refresh.
    fn admit_summary(&mut self, file: u64, summary: FileSummary) {
        if summary.bounds().is_some() {
            self.spanned.insert(file, summary);
        }
    }

    fn forget(&mut self, file: u64) {
        self.summaries.remove(&file);
        self.ranges.remove(file);
        self.spanned.remove(&file);
        self.deferred.remove(&file);
    }

    /// The files that hold, or may hold, each of `row_ids`, and how many
    /// summaries were probed to say so.
    fn place(&self, row_ids: &[u64]) -> (Placements, usize) {
        let mut placements = Placements::new();
        let mut probes = 0;
        for &row in row_ids {
            if let Some(file) = self.ranges.file_holding(row) {
                placements
                    .entry(row)
                    .or_default()
                    .push(DataFileId::new(file));
            }
            self.spans.visit(row, |&file| {
                probes += 1;
                if self
                    .spanned
                    .get(&file)
                    .is_some_and(|summary| summary.contains(row))
                {
                    placements
                        .entry(row)
                        .or_default()
                        .push(DataFileId::new(file));
                }
            });
        }

        for file in &self.failed {
            for &row in row_ids {
                placements
                    .entry(row)
                    .or_default()
                    .push(DataFileId::new(*file));
            }
        }

        (placements, probes)
    }
}

/// What advancing a directory to a new file map selects: files to summarize,
/// files to drop, and the encoded size of the new map.
struct FileChanges {
    selected: BTreeMap<u64, DataFileInfo>,
    removed: HashSet<u64>,
}

impl FileDirectory {
    /// The changes from this directory's file map to `files`. When
    /// `retry_failed`, every failed file still present is selected again.
    fn changes_to(
        &self,
        files: &OrdMap<u64, Arc<DataFileValue>>,
        retry_failed: bool,
    ) -> FileChanges {
        let mut changes = FileChanges {
            selected: BTreeMap::new(),
            removed: HashSet::new(),
        };
        for (id, value) in files {
            let info = data_file_info(value);
            let signature = source_signature(&info);
            if self.files.get(id) != Some(&signature) {
                if self.files.contains_key(id) {
                    changes.removed.insert(*id);
                }
                changes.selected.insert(*id, info);
            }
        }
        changes.removed.extend(
            self.files
                .keys()
                .filter(|id| !files.contains_key(*id))
                .copied(),
        );

        if retry_failed {
            for id in &self.failed {
                if !changes.removed.contains(id)
                    && let Some(value) = files.get(id)
                {
                    changes
                        .selected
                        .entry(*id)
                        .or_insert_with(|| data_file_info(value));
                }
            }
        }

        changes
    }
}

/// Process-local source signatures validate retained data summaries without
/// retaining decoded catalog file records.
fn source_signature(file: &DataFileInfo) -> [u64; 2] {
    static HASHERS: LazyLock<[RandomState; 2]> =
        LazyLock::new(|| [RandomState::new(), RandomState::new()]);
    [HASHERS[0].hash_one(file), HASHERS[1].hash_one(file)]
}

impl ReadOnlyCatalog {
    pub(in crate::catalog::handle) fn retained_file_summary(
        &self,
        store: &DataStore,
        data_prefix: &str,
        table_prefix: &str,
        table: TableId,
        file: &DataFileInfo,
    ) -> Option<FileSummary> {
        let scope = DirectoryScope {
            store,
            data_prefix,
            table_prefix,
            table,
            stats: None,
        };
        self.file_directory(table)?.retained_summary(&scope, file)
    }

    pub(in crate::catalog::handle) async fn locate_files(
        &self,
        store: &DataStore,
        data_prefix: &str,
        snapshot: &CatalogSnapshot,
        table: TableId,
        row_ids: &[u64],
    ) -> Result<Placements> {
        let table_prefix = snapshot.table_data_prefix(table)?;
        let Some(files) = snapshot.data_files.get(&table.get()) else {
            return Ok(HashMap::new());
        };
        let scope = DirectoryScope {
            store,
            data_prefix,
            table_prefix: &table_prefix,
            table,
            stats: snapshot.file_column_stats.get(&table.get()),
        };

        let held = self
            .file_directory(table)
            .filter(|directory| directory.built_under(&scope));
        if let Some(directory) = &held {
            directory.note_lookup();
        }
        let directory = match held {
            // A directory that describes these files still has to cover the
            // ids asked for: one deferred file's bounds holding a requested
            // id means the answer is not yet in hand.
            Some(directory) if directory.describes(files) && directory.covers(row_ids) => directory,
            held => {
                let previous = held.unwrap_or_else(|| Shared::new(FileDirectory::empty(&scope)));
                let directory = Shared::new(
                    self.refresh_directory(&scope, &previous, files, row_ids)
                        .await,
                );
                drop(previous);
                self.install_file_directory(table, directory.clone());
                directory
            }
        };

        let (placements, probes) = directory.place(row_ids);
        self.row_lookups.note_summary_probes(probes);
        Ok(placements)
    }

    /// `previous` advanced to `files`: only files it has not summarized,
    /// and those it failed to, are read.
    async fn refresh_directory(
        &self,
        scope: &DirectoryScope<'_>,
        previous: &FileDirectory,
        files: &OrdMap<u64, Arc<DataFileValue>>,
        row_ids: &[u64],
    ) -> FileDirectory {
        let retry_failed = previous.retry_due();
        let FileChanges { selected, removed } = previous.changes_to(files, retry_failed);

        let mut directory = previous.advanced(scope, files, &removed, retry_failed);
        for file in &removed {
            directory.forget(*file);
        }

        let selected = narrow_to_wanted(
            selected,
            &mut directory.deferred,
            previous,
            scope,
            files,
            row_ids,
        );

        self.row_lookups.note_summarized(selected.len());
        if !selected.is_empty() {
            debug!(
                table_id = scope.table.get(),
                files = selected.len(),
                retrying_failed = retry_failed,
                "reading data file row summaries"
            );
        }
        let summaries = self
            .file_summaries(
                scope.store,
                scope.data_prefix,
                scope.table_prefix,
                scope.table,
                selected.into_values().collect(),
                crate::data_file::Want::Membership,
            )
            .await;
        for (file, summary) in summaries {
            if let Ok(summary) = &summary {
                directory.summaries.insert(file.get(), summary.clone());
            }
            match summary {
                Ok(summary) => match summary.dense_range() {
                    Some(range) => {
                        // An empty range is a file holding no rows.
                        if let Some(end) =
                            range.end.checked_sub(1).filter(|end| *end >= range.start)
                            && !directory.ranges.insert(range.start, end, file.get())
                        {
                            directory.admit_summary(file.get(), summary);
                        }
                    }
                    None => directory.admit_summary(file.get(), summary),
                },
                Err(error) => {
                    warn!(table_id = scope.table.get(), data_file_id = file.get(), %error,
                        "row location fell back to every requested row for this file");
                    directory.failed.push(file.get());
                }
            }
        }
        if !directory.spanned.ptr_eq(&previous.spanned) {
            directory.spans = Arc::new(Intervals::new(directory.spanned.iter().filter_map(
                |(&file, summary)| summary.bounds().map(|(first, last)| (first, last, file)),
            )));
        }
        directory.failed.sort_unstable();
        directory.failed.dedup();
        if directory.failed.is_empty() {
            directory.failed_retries = 0;
            directory.retry_skip.store(0, Ordering::Relaxed);
        } else if retry_failed || previous.failed.is_empty() {
            if retry_failed {
                directory.failed_retries = previous.failed_retries.saturating_add(1);
            }
            directory
                .retry_skip
                .store(skip_for(directory.failed_retries), Ordering::Relaxed);
        }

        directory.bytes = directory.estimated_bytes();

        directory
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc};

    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use proptest::prelude::*;

    use super::{DenseRanges, FIRST_RETRY_SKIP};
    use crate::{Catalog, CatalogOptions, ColumnDef, DataFile, DataFileId, DataStore, TableId};

    #[test]
    fn retained_size_includes_deferred_files_and_paths() {
        let store = DataStore::new(Arc::new(InMemory::new()));
        let scope = super::DirectoryScope {
            store: &store,
            data_prefix: "",
            table_prefix: "",
            table: TableId::new(1),
            stats: None,
        };
        let mut directory = super::FileDirectory::empty(&scope);
        let empty = directory.estimated_bytes();
        directory.deferred.insert(1, (0, 100));
        directory.data_prefix = "prefix".repeat(100);
        directory.table_prefix = "table".repeat(100);
        let added = size_of::<(u64, (u64, u64))>()
            + directory.data_prefix.capacity()
            + directory.table_prefix.capacity();
        assert!(directory.estimated_bytes() >= empty + added as u64);
    }

    /// Writes `rows` values with no row-id column to `path`, returning the
    /// file and footer sizes the catalog records.
    async fn write_dense_file(store: &InMemory, path: &str, rows: u64) -> (u64, u64) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let values: Vec<i64> = (0..i64::try_from(rows).unwrap()).collect();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap();

        let mut buffer = Vec::new();
        {
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let footer_offset = buffer.len() - 8;
        let footer_size = u64::from(u32::from_le_bytes(
            buffer[footer_offset..footer_offset + 4].try_into().unwrap(),
        ));
        let file_size = u64::try_from(buffer.len()).unwrap();
        store.put(&Path::from(path), buffer.into()).await.unwrap();

        (file_size, footer_size)
    }

    /// A dense file of `rows` rows named by `ordinal`, written under the
    /// `main/t/` table directory.
    async fn dense_file(data: &InMemory, ordinal: u64, rows: u64) -> DataFile {
        let name = format!("data-{ordinal}.parquet");
        let (file_size_bytes, footer_size) =
            write_dense_file(data, &format!("main/t/{name}"), rows).await;

        DataFile {
            path: name,
            path_is_relative: true,
            file_format: "parquet".into(),
            record_count: rows,
            file_size_bytes,
            footer_size,
            embedded_row_ids: None,
            encryption_key: None,
            partition_values: vec![],
            column_stats: vec![],
        }
    }

    /// Creates table `t` holding `files`, returning their ids in registration
    /// order.
    async fn table_with(catalog: &Catalog, files: Vec<DataFile>) -> (TableId, Vec<DataFileId>) {
        let created = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let table = tx.create_table(
                    schema,
                    "t",
                    &[ColumnDef {
                        name: "a".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                let mut ids = Vec::new();
                for file in files.clone() {
                    ids.push(tx.register_data_file_fixture(table, file, &[])?);
                }
                created.set(Some((table, ids)));
                Ok(())
            })
            .await
            .unwrap();

        created.take().unwrap()
    }

    /// A warm table of four dense files of three rows each, and the one data
    /// store its directory was built against.
    struct WarmTable {
        catalog: Catalog,
        data: Arc<InMemory>,
        store: DataStore,
        table: TableId,
        ids: Vec<DataFileId>,
    }

    impl WarmTable {
        async fn locate(&self, row_ids: Vec<u64>) -> Vec<crate::catalog::FileRowCandidate> {
            self.catalog
                .locate_row_ids(Some(self.store.clone()), "", self.table, row_ids)
                .await
                .unwrap()
        }
    }

    async fn warm_table() -> WarmTable {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let data = Arc::new(InMemory::new());
        let mut files = Vec::new();
        for ordinal in 0..4 {
            files.push(dense_file(&data, ordinal, 3).await);
        }
        let (table, ids) = table_with(&catalog, files).await;
        let warm = WarmTable {
            store: DataStore::new(data.clone()),
            catalog,
            data,
            table,
            ids,
        };

        let found = warm.locate(vec![4]).await;
        assert_eq!(found[0].data_file_id, Some(warm.ids[1]));
        assert_eq!(warm.catalog.row_lookups.summarized_files(), 4);

        warm
    }

    #[tokio::test]
    async fn file_lookups_remain_correct_without_directory_retention() {
        let warm = warm_table().await;
        let expected = warm.locate(vec![4, 10, 50]).await;
        let held = warm.catalog.file_directory(warm.table).unwrap();
        warm.catalog.stop_retaining_directories();

        assert_eq!(warm.locate(vec![4, 10, 50]).await, expected);
        assert!(warm.catalog.file_directory(warm.table).is_none());
        assert_eq!(held.place(&[4]).0[&4], vec![warm.ids[1]]);
        warm.catalog.close().await.unwrap();
    }

    /// Positioning reuses verified summaries only for the same immutable file
    /// and scope.
    #[tokio::test]
    async fn retained_summaries_preserve_positions_and_validate_the_source() {
        let warm = warm_table().await;
        let directory = warm.catalog.file_directory(warm.table).unwrap();
        let file = warm
            .catalog
            .materialized()
            .await
            .unwrap()
            .data_files_of(warm.table)
            .into_iter()
            .find(|file| file.id == warm.ids[1])
            .unwrap();
        let scope = super::DirectoryScope {
            stats: None,
            store: &warm.store,
            data_prefix: "",
            table_prefix: &directory.table_prefix,
            table: warm.table,
        };
        let summary = directory.retained_summary(&scope, &file).unwrap();
        assert_eq!(
            summary.positions_of(&[3, 4, 5, 6]),
            [Some(0), Some(1), Some(2), None]
        );
        assert!(!summary.built);

        let mut changed = file.clone();
        changed.path = "replacement.parquet".into();
        assert!(directory.retained_summary(&scope, &changed).is_none());
        changed = file.clone();
        changed.row_id_start = Some(100);
        assert!(directory.retained_summary(&scope, &changed).is_none());
        let other = DataStore::new(warm.data.clone());
        assert!(
            directory
                .retained_summary(
                    &super::DirectoryScope {
                        store: &other,
                        ..scope
                    },
                    &file
                )
                .is_none()
        );
        warm.catalog.close().await.unwrap();
    }

    /// Parquet eviction does not make positioning decode a retained summary
    /// again.
    #[tokio::test]
    async fn retained_permuted_summaries_survive_parquet_eviction() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let data = Arc::new(InMemory::new());
        let row_ids: Vec<_> = (0..100_000).rev().map(|id| id * 2).collect();
        let (file_size_bytes, footer_size) =
            write_ids_file(&data, "main/t/permuted.parquet", &row_ids).await;
        let (table, ids) = table_with(
            &catalog,
            vec![DataFile {
                path: "permuted.parquet".into(),
                path_is_relative: true,
                file_format: "parquet".into(),
                record_count: row_ids.len() as u64,
                file_size_bytes,
                footer_size,
                embedded_row_ids: None,
                encryption_key: None,
                partition_values: vec![],
                column_stats: vec![],
            }],
        )
        .await;
        let store = DataStore::new(data);
        catalog
            .locate_row_ids(Some(store.clone()), "", table, vec![0, 198])
            .await
            .unwrap();
        let directory = catalog.file_directory(table).unwrap();
        let file = catalog
            .materialized()
            .await
            .unwrap()
            .data_files_of(table)
            .into_iter()
            .find(|file| file.id == ids[0])
            .unwrap();
        crate::data_file::evict_summary(
            &store,
            table.get(),
            ids[0].get(),
            "main/t/permuted.parquet",
            file_size_bytes,
        );
        let start = std::time::Instant::now();
        let summaries = catalog
            .file_summaries(
                &store,
                "",
                &directory.table_prefix,
                table,
                vec![file],
                crate::data_file::Want::Positions,
            )
            .await;
        let summary = summaries[0].1.as_ref().unwrap();
        assert!(
            !summary.built,
            "positioning decoded the row-id column again"
        );
        assert_eq!(
            summary.positions_of(&[0, 198, 1]),
            [Some(99_999), Some(99_900), None]
        );
        eprintln!(
            "100,000 permuted row IDs, positioning after Parquet-cache eviction: {:?}, no summary rebuild",
            start.elapsed()
        );
        catalog.close().await.unwrap();
    }

    /// A file registered against a warm table is the only one summarized.
    #[tokio::test]
    async fn a_registered_file_is_the_only_one_a_warm_directory_summarizes() {
        let warm = warm_table().await;
        let added = Cell::new(None);
        let file = dense_file(&warm.data, 4, 3).await;
        let table = warm.table;
        warm.catalog
            .commit_materialized(|tx| {
                added.set(Some(tx.register_data_file_fixture(
                    table,
                    file.clone(),
                    &[],
                )?));
                Ok(())
            })
            .await
            .unwrap();

        let found = warm.locate(vec![13, 4]).await;
        assert_eq!(found[0].data_file_id, added.get());
        assert!(found[1].data_file_id.is_some());
        assert_eq!(warm.catalog.row_lookups.summarized_files(), 5);
        warm.catalog.close().await.unwrap();
    }

    /// An expired file leaves a warm directory without any file being
    /// summarized again.
    #[tokio::test]
    async fn an_expired_file_leaves_a_warm_directory_without_a_rebuild() {
        let warm = warm_table().await;
        let (table, expired) = (warm.table, warm.ids[2]);
        warm.catalog
            .commit_materialized(|tx| tx.expire_data_file(table, expired))
            .await
            .unwrap();

        let found = warm.locate(vec![7, 4]).await;
        assert_eq!(
            found[0].data_file_id, None,
            "the expired file still located a row"
        );
        assert_eq!(found[1].data_file_id, Some(warm.ids[1]));
        assert_eq!(warm.catalog.row_lookups.summarized_files(), 4);
        warm.catalog.close().await.unwrap();
    }

    /// Writes a file whose rows carry the ids in `row_ids` in DuckLake's
    /// tagged row-id column, returning the file and footer sizes.
    async fn write_ids_file(store: &InMemory, path: &str, row_ids: &[u64]) -> (u64, u64) {
        let row_id_field = Field::new("_ducklake_internal_row_id", DataType::Int64, false)
            .with_metadata(std::collections::HashMap::from([(
                parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                "2147483540".to_string(),
            )]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            row_id_field,
        ]));
        let ids: Vec<i64> = row_ids
            .iter()
            .map(|id| i64::try_from(*id).unwrap())
            .collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .unwrap();

        let mut buffer = Vec::new();
        {
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let footer_offset = buffer.len() - 8;
        let footer_size = u64::from(u32::from_le_bytes(
            buffer[footer_offset..footer_offset + 4].try_into().unwrap(),
        ));
        let file_size = u64::try_from(buffer.len()).unwrap();
        store.put(&Path::from(path), buffer.into()).await.unwrap();

        (file_size, footer_size)
    }

    /// Files holding sparse ids over disjoint spans are each probed only for
    /// rows inside their span.
    #[tokio::test]
    async fn sparse_files_with_disjoint_spans_are_probed_only_within_their_span() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let data = Arc::new(InMemory::new());
        let mut files = Vec::new();
        for (ordinal, ids) in [vec![0, 2, 4, 6], vec![10, 12, 14], vec![20, 22]]
            .iter()
            .enumerate()
        {
            let name = format!("sparse-{ordinal}.parquet");
            let (file_size_bytes, footer_size) =
                write_ids_file(&data, &format!("main/t/{name}"), ids).await;
            files.push(DataFile {
                path: name,
                path_is_relative: true,
                file_format: "parquet".into(),
                record_count: u64::try_from(ids.len()).unwrap(),
                file_size_bytes,
                footer_size,
                embedded_row_ids: None,
                encryption_key: None,
                partition_values: vec![],
                column_stats: vec![],
            });
        }
        let (table, ids) = table_with(&catalog, files).await;
        let store = DataStore::new(data);

        let found = catalog
            .locate_row_ids(Some(store), "", table, vec![2, 12, 22, 5, 30])
            .await
            .unwrap();
        let located: Vec<_> = found.iter().map(|row| row.data_file_id).collect();
        assert_eq!(
            located,
            vec![Some(ids[0]), Some(ids[1]), Some(ids[2]), None, None]
        );
        assert_eq!(catalog.row_lookups.summarized_files(), 3);
        assert_eq!(
            catalog.row_lookups.summary_probes(),
            4,
            "rows outside every span were probed"
        );
        catalog.close().await.unwrap();
    }

    /// Overlapping summaries are probed only when their spans cover a requested
    /// row.
    #[tokio::test]
    async fn overlapping_summary_spans_only_probe_files_covering_the_requested_rows() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let data = Arc::new(InMemory::new());
        let mut files = Vec::new();
        for ordinal in 0..64_u64 {
            let first = ordinal / 2 * 100 + ordinal % 2;
            let name = format!("overlap-{ordinal}.parquet");
            let (file_size_bytes, footer_size) = write_ids_file(
                &data,
                &format!("main/t/{name}"),
                &[first, first + 2, first + 4],
            )
            .await;
            files.push(DataFile {
                path: name,
                path_is_relative: true,
                file_format: "parquet".into(),
                record_count: 3,
                file_size_bytes,
                footer_size,
                embedded_row_ids: None,
                encryption_key: None,
                partition_values: vec![],
                column_stats: vec![],
            });
        }
        let (table, ids) = table_with(&catalog, files).await;
        let store = DataStore::new(data);
        for lookup in 1..=2 {
            let found = catalog
                .locate_row_ids(Some(store.clone()), "", table, vec![2, 103, 10000])
                .await
                .unwrap();
            assert_eq!(
                found.iter().map(|row| row.data_file_id).collect::<Vec<_>>(),
                vec![Some(ids[0]), Some(ids[3]), None]
            );
            assert_eq!(catalog.row_lookups.summary_probes(), lookup * 4);
            assert_eq!(catalog.row_lookups.summarized_files(), 64);
        }
        catalog
            .commit_materialized(|tx| tx.expire_data_file(table, ids[0]))
            .await
            .unwrap();
        let found = catalog
            .locate_row_ids(Some(store), "", table, vec![2, 103])
            .await
            .unwrap();
        assert_eq!(
            found.iter().map(|row| row.data_file_id).collect::<Vec<_>>(),
            vec![None, Some(ids[3])]
        );
        assert_eq!(
            catalog.row_lookups.summarized_files(),
            64,
            "expiry rebuilt unchanged summaries"
        );
        assert_eq!(catalog.row_lookups.summary_probes(), 11);
        catalog.close().await.unwrap();
    }

    /// A row is placed by the dense range starting at or before it; a range
    /// overlapping a live one is refused until that one leaves.
    #[test]
    fn dense_ranges_place_by_range_and_refuse_overlap() {
        let mut ranges = DenseRanges::default();
        assert!(ranges.insert(0, 2, 1));
        assert!(ranges.insert(3, 5, 2));
        assert!(ranges.insert(u64::MAX, u64::MAX, 3));
        assert!(!ranges.insert(5, 7, 4), "an overlapping range was admitted");
        assert!(!ranges.insert(1, 1, 5), "a nested range was admitted");

        assert_eq!(ranges.file_holding(2), Some(1));
        assert_eq!(ranges.file_holding(3), Some(2));
        assert_eq!(ranges.file_holding(6), None);
        assert_eq!(ranges.file_holding(u64::MAX), Some(3));

        ranges.remove(2);
        assert_eq!(ranges.file_holding(3), None);
        assert!(ranges.insert(5, 7, 4));
        assert_eq!(ranges.file_holding(5), Some(4));
    }

    proptest! {
        /// Placement after any inserts and removes matches exhaustive
        /// membership over the ranges that were admitted.
        #[test]
        fn dense_range_placement_matches_exhaustive_membership(
            ranges in prop::collection::vec((any::<u64>(), 0u64..64), 0..64),
            removed in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
            probe in any::<prop::sample::Index>(),
            row in any::<u64>(),
        ) {
            let mut live: Vec<(u64, u64, u64)> = Vec::new();
            let mut index = DenseRanges::default();
            for (file, (start, length)) in ranges.into_iter().enumerate() {
                let end = start.saturating_add(length);
                let file = u64::try_from(file).unwrap();
                let overlaps = live.iter().any(|&(s, e, _)| s <= end && start <= e);
                prop_assert_eq!(index.insert(start, end, file), !overlaps);
                if !overlaps {
                    live.push((start, end, file));
                }
            }
            for pick in removed {
                if live.is_empty() {
                    break;
                }
                let (_, _, file) = live.remove(pick.index(live.len()));
                index.remove(file);
            }

            let mut rows = vec![row];
            if !live.is_empty() {
                let (start, end, _) = live[probe.index(live.len())];
                rows.push(start + (row % (end - start + 1)));
            }
            for row in rows {
                let expected = live
                    .iter()
                    .find(|&&(s, e, _)| s <= row && row <= e)
                    .map(|&(_, _, f)| f);
                prop_assert_eq!(index.file_holding(row), expected);
            }
        }
    }

    /// A record for a file the data store does not hold, so summarizing it
    /// fails.
    fn missing_file(ordinal: u64) -> DataFile {
        DataFile {
            path: format!("missing-{ordinal}.parquet"),
            path_is_relative: true,
            file_format: "parquet".into(),
            record_count: 3,
            file_size_bytes: 1024,
            footer_size: 8,
            embedded_row_ids: None,
            encryption_key: None,
            partition_values: vec![],
            column_stats: vec![],
        }
    }

    /// Registers a file that cannot be summarized against a warm table,
    /// returning its id and the summary count once its read has failed once.
    async fn warm_table_with_unreadable_file() -> (WarmTable, DataFileId, u64) {
        let warm = Box::pin(warm_table()).await;
        let table = warm.table;
        let added = Cell::new(None);
        warm.catalog
            .commit_materialized(|tx| {
                added.set(Some(tx.register_data_file_fixture(
                    table,
                    missing_file(9),
                    &[],
                )?));
                Ok(())
            })
            .await
            .unwrap();

        let unreadable = added.get().unwrap();
        let found = warm.locate(vec![4]).await;
        assert!(
            found
                .iter()
                .any(|candidate| candidate.data_file_id == Some(unreadable)),
            "a file with no summary must stay a candidate for every row"
        );
        let summarized = warm.catalog.row_lookups.summarized_files();
        assert_eq!(summarized, 5);

        (warm, unreadable, summarized)
    }

    /// A file that cannot be summarized is not read again on every lookup.
    #[tokio::test]
    async fn an_unreadable_file_waits_before_it_is_read_again() {
        let (warm, unreadable, summarized) = warm_table_with_unreadable_file().await;

        for _ in 0..FIRST_RETRY_SKIP / 2 {
            let found = warm.locate(vec![4]).await;
            assert!(
                found
                    .iter()
                    .any(|candidate| candidate.data_file_id == Some(unreadable))
            );
        }

        assert_eq!(
            warm.catalog.row_lookups.summarized_files(),
            summarized,
            "an unreadable file was read again before its wait ended"
        );
        warm.catalog.close().await.unwrap();
    }

    /// The wait ends, so a failure that was only transient still heals.
    #[tokio::test]
    async fn an_unreadable_file_is_read_again_once_its_wait_ends() {
        let (warm, _, summarized) = warm_table_with_unreadable_file().await;

        for _ in 0..FIRST_RETRY_SKIP {
            warm.locate(vec![4]).await;
        }

        assert_eq!(
            warm.catalog.row_lookups.summarized_files(),
            summarized + 1,
            "an unreadable file was never read again"
        );
        warm.catalog.close().await.unwrap();
    }

    /// A readable file registered while another is failing is summarized
    /// without the failing one being read again.
    #[tokio::test]
    async fn a_new_file_is_summarized_without_retrying_a_failing_one() {
        let (warm, _, summarized) = warm_table_with_unreadable_file().await;
        let table = warm.table;
        let file = dense_file(&warm.data, 5, 3).await;
        warm.catalog
            .commit_materialized(|tx| {
                tx.register_data_file_fixture(table, file.clone(), &[])
                    .map(|_| ())
            })
            .await
            .unwrap();

        warm.locate(vec![4]).await;
        assert_eq!(
            warm.catalog.row_lookups.summarized_files(),
            summarized + 1,
            "the failing file was read again alongside the new one"
        );
        warm.catalog.close().await.unwrap();
    }

    /// File-list churn cannot postpone retries of a failed summary
    /// indefinitely.
    #[tokio::test]
    async fn registering_files_does_not_restart_the_failed_summary_wait() {
        let (warm, _, summarized) = warm_table_with_unreadable_file().await;
        for ordinal in 0..FIRST_RETRY_SKIP {
            let file = dense_file(&warm.data, 100 + u64::from(ordinal), 3).await;
            warm.catalog
                .commit_materialized(|tx| {
                    tx.register_data_file_fixture(warm.table, file.clone(), &[])
                        .map(|_| ())
                })
                .await
                .unwrap();
            warm.locate(vec![4]).await;
        }
        assert_eq!(
            warm.catalog.row_lookups.summarized_files(),
            summarized + u64::from(FIRST_RETRY_SKIP) + 1
        );
        warm.catalog.close().await.unwrap();
    }

    /// A restored immutable object clears its failed summary after the retry
    /// wait.
    #[tokio::test]
    async fn a_transient_summary_failure_recovers() {
        let warm = warm_table().await;
        let file = dense_file(&warm.data, 100, 3).await;
        let path = Path::from("main/t/data-100.parquet");
        let bytes = warm.data.get(&path).await.unwrap().bytes().await.unwrap();
        warm.data.delete(&path).await.unwrap();
        let added = Cell::new(None);
        warm.catalog
            .commit_materialized(|tx| {
                added.set(Some(tx.register_data_file_fixture(
                    warm.table,
                    file.clone(),
                    &[],
                )?));
                Ok(())
            })
            .await
            .unwrap();
        let failed = added.get().unwrap();
        assert!(
            warm.locate(vec![4])
                .await
                .iter()
                .any(|row| row.data_file_id == Some(failed))
        );
        warm.data.put(&path, bytes.into()).await.unwrap();
        for _ in 0..FIRST_RETRY_SKIP {
            warm.locate(vec![4]).await;
        }
        assert!(
            !warm
                .locate(vec![4])
                .await
                .iter()
                .any(|row| row.data_file_id == Some(failed))
        );
        assert!(
            warm.locate(vec![12])
                .await
                .iter()
                .any(|row| row.data_file_id == Some(failed))
        );
        warm.catalog.close().await.unwrap();
    }

    /// Row-id bounds are read only when both are present and parse to a
    /// non-inverted range. Anything else excludes no file.
    #[test]
    fn only_a_complete_parsable_range_bounds_a_file() {
        use crate::store::proto::FileColumnStatsValue;

        let stat = |min: Option<&str>, max: Option<&str>| FileColumnStatsValue {
            min_value: min.map(str::to_string),
            max_value: max.map(str::to_string),
            ..FileColumnStatsValue::default()
        };
        let row_id = crate::data_file::ROW_ID_FIELD_ID;
        let stats: imbl::OrdMap<(u64, u64), Arc<FileColumnStatsValue>> = [
            ((1, row_id), Arc::new(stat(Some("10"), Some("20")))),
            ((2, row_id), Arc::new(stat(Some("10"), None))),
            ((3, row_id), Arc::new(stat(None, Some("20")))),
            ((4, row_id), Arc::new(stat(Some("20"), Some("10")))),
            ((5, row_id), Arc::new(stat(Some("nonsense"), Some("20")))),
            ((6, row_id), Arc::new(stat(Some("-1"), Some("20")))),
            ((7, 1), Arc::new(stat(Some("10"), Some("20")))),
        ]
        .into_iter()
        .collect();

        assert_eq!(super::row_id_bounds(Some(&stats), 1), Some((10, 20)));
        for file in [2, 3, 4, 5, 6, 7, 99] {
            assert_eq!(
                super::row_id_bounds(Some(&stats), file),
                None,
                "file {file} was bounded on incomplete statistics"
            );
        }
        assert_eq!(super::row_id_bounds(None, 1), None);
    }

    /// Selection keeps a file whose recorded bounds hold a requested id or
    /// whose bounds are unknown, defers one whose bounds exclude every
    /// requested id, and takes a deferred file back once a lookup falls
    /// inside it. A file is never dropped for want of statistics.
    #[tokio::test]
    async fn selection_defers_only_files_whose_bounds_exclude_every_requested_id() {
        use std::collections::BTreeMap;

        use imbl::OrdMap;

        use crate::store::proto::{DataFileValue, FileColumnStatsValue};

        let warm = warm_table().await;
        let scope_store = DataStore::new(Arc::new(InMemory::new()));
        let row_id = crate::data_file::ROW_ID_FIELD_ID;

        let bounded = |min: u64, max: u64| {
            Arc::new(FileColumnStatsValue {
                min_value: Some(min.to_string()),
                max_value: Some(max.to_string()),
                ..FileColumnStatsValue::default()
            })
        };
        // File 1 holds 0..=9, file 2 holds 100..=109, file 3 records nothing.
        let stats: OrdMap<(u64, u64), Arc<FileColumnStatsValue>> = [
            ((1, row_id), bounded(0, 9)),
            ((2, row_id), bounded(100, 109)),
        ]
        .into_iter()
        .collect();

        let scope = super::DirectoryScope {
            store: &scope_store,
            data_prefix: "",
            table_prefix: "",
            table: warm.table,
            stats: Some(&stats),
        };
        let value = |id: u64| {
            Arc::new(DataFileValue {
                data_file_id: id,
                table_id: warm.table.get(),
                path: format!("f{id}.parquet"),
                record_count: 10,
                ..DataFileValue::default()
            })
        };
        let files: OrdMap<u64, Arc<DataFileValue>> = (1..=3).map(|id| (id, value(id))).collect();
        let selected = || -> BTreeMap<u64, crate::catalog::DataFileInfo> {
            files
                .iter()
                .map(|(id, v)| (*id, crate::catalog::snapshot::data_file_info(v)))
                .collect()
        };

        let previous = super::FileDirectory::empty(&scope);
        let mut deferred = OrdMap::new();
        let kept =
            super::narrow_to_wanted(selected(), &mut deferred, &previous, &scope, &files, &[5]);

        assert_eq!(
            kept.keys().copied().collect::<Vec<_>>(),
            vec![1, 3],
            "the bounded miss was read, or the file with no statistics was dropped"
        );
        assert_eq!(deferred.get(&2), Some(&(100, 109)));

        // The deferred file's bounds are remembered, so a later lookup inside
        // them takes it back rather than losing the rows it holds.
        let mut carried = super::FileDirectory::empty(&scope);
        carried.deferred = deferred.clone();
        let mut next = deferred;
        let kept =
            super::narrow_to_wanted(BTreeMap::new(), &mut next, &carried, &scope, &files, &[105]);
        assert_eq!(kept.keys().copied().collect::<Vec<_>>(), vec![2]);
        assert!(next.is_empty(), "a file read back is no longer deferred");

        warm.catalog.close().await.unwrap();
    }

    #[test]
    fn source_signatures_change_with_file_metadata() {
        let value = super::DataFileValue {
            path: "file.parquet".into(),
            ..Default::default()
        };
        let before = crate::catalog::snapshot::data_file_info(&value);
        let mut after = before.clone();
        assert_eq!(
            super::source_signature(&before),
            super::source_signature(&after)
        );
        after.row_id_start = Some(42);
        assert_ne!(
            super::source_signature(&before),
            super::source_signature(&after)
        );
        after = before.clone();
        after.path = "other.parquet".into();
        assert_ne!(
            super::source_signature(&before),
            super::source_signature(&after)
        );
    }

    #[tokio::test]
    async fn row_candidates_page_the_file_inventory() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let data = Arc::new(InMemory::new());
        let mut files = Vec::new();
        for ordinal in 0..300 {
            files.push(dense_file(&data, ordinal, 3).await);
        }
        let (table, ids) = table_with(&catalog, files).await;
        let found = catalog
            .locate_row_ids(Some(DataStore::new(data)), "", table, vec![0, 450, 899])
            .await
            .unwrap();
        assert_eq!(
            found.iter().map(|row| row.data_file_id).collect::<Vec<_>>(),
            vec![Some(ids[0]), Some(ids[150]), Some(ids[299])]
        );
        let retained = catalog.file_directory(table).unwrap();
        assert!(
            retained.files.len() <= 128,
            "retained {} file descriptors",
            retained.files.len()
        );
        drop(retained);
        catalog.close().await.unwrap();
    }
}
