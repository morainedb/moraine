//! Equality-index upkeep across registered files, inline chunks, and
//! deletions.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
    path::Path,
};

use super::*;
use crate::{
    catalog::{
        Catalog, ColumnId, DataFileId, FlushedDataFile, IndexDef, InlineChunk, MergedSource,
        RewrittenFile, SchemaId, SnapshotId,
    },
    data_file::inline_batch::{inline_batch_decode_count, inline_schema_decode_count},
    transaction::{
        CommitReceipt, CommitRequest, CreatedId, ObjectRef, Placeholder, RequestOperation,
        fixtures::*, inline::writes::chunk_range_key,
    },
};

#[test]
fn owned_inline_body_keeps_its_allocation() {
    let body = vec![1, 2, 3, 4];
    let pointer = body.as_ptr();

    let bytes = InlineBody::Owned(Bytes::from(body)).into_bytes();

    assert_eq!(bytes.as_ptr(), pointer);
}

/// A prefetch that names a version with no schema record does not fail;
/// only the chunk that decodes against it does, while the recorded
/// versions it fetched are served without another store read.
#[tokio::test]
async fn prefetch_leaves_missing_schema_errors_to_the_chunk_that_needs_them() {
    use object_store::memory::InMemory;
    use slatedb::IsolationLevel;

    use crate::store::{
        key::{InlineKey, Key},
        open::StoreBuilder,
        value,
    };

    let (db, _) = StoreBuilder::new("t", Arc::new(InMemory::new()))
        .open_writer()
        .await
        .unwrap();
    let schema = arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
        "id",
        arrow::datatypes::DataType::Int64,
        false,
    )]);
    let schema_ipc = crate::transaction::fixtures::inline_schema_ipc(&schema);
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    tx.put(
        Key::Inline(InlineKey::Schema {
            table_id: 7,
            schema_version: 1,
        })
        .encode(),
        value::encode_value(&proto::InlineSchemaValue {
            same_as_version: None,
            arrow_schema: schema_ipc.into(),
        }),
    )
    .unwrap();
    tx.commit().await.unwrap();

    let pending = HashMap::new();
    let cache = InlineSchemaCache::new(&pending);
    let tx = CommitSession::folder(db.begin(IsolationLevel::Snapshot).unwrap());
    cache.prefetch(&tx, [(7, 1), (7, 2)]).await;

    let decoded = cache.get(&tx, 7, 1).await.unwrap();
    assert_eq!(decoded.fields().len(), 1);
    assert!(matches!(
        cache.get(&tx, 7, 2).await,
        Err(Error::Corruption(_))
    ));

    tx.rollback();
    db.close().await.unwrap();
}

/// Deleting an inlined row removes its unique index entry, so the value
/// is free to be inserted again — entries are live-only.
#[tokio::test]
async fn inline_row_delete_removes_its_unique_index_entry() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, 0, &[7]).await;
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the insert lands one entry"
    );

    inline_row_delete(&catalog, 0).await.unwrap();
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        0,
        "the delete removes the entry it killed"
    );
}

/// The first indexed delete that encounters chunks written before the
/// row-range directory existed repairs every live chunk it had to scan.
/// Later deletes can then resolve their owning chunk directly.
#[tokio::test]
async fn indexed_delete_lazily_repairs_legacy_inline_chunk_locators() {
    const FIRST_ROW: u64 = 9_100_000_000;
    const SECOND_ROW: u64 = FIRST_ROW + 1;

    let (catalog, _) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, FIRST_ROW, &[7]).await;
    inline_insert(&catalog, SECOND_ROW, &[8]).await;

    let tx = catalog.begin_write_tx().unwrap();
    for (row_id_end, operation) in store_inline::scan_inline_chunk_ranges(ReadHandle::Tx(&tx), 1)
        .await
        .unwrap()
    {
        tx.delete(chunk_range_key(1, row_id_end, operation).unwrap())
            .unwrap();
    }
    catalog.commit_write_tx(tx).await.unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    assert!(
        store_inline::scan_inline_chunk_ranges(ReadHandle::Tx(&tx), 1)
            .await
            .unwrap()
            .is_empty()
    );
    tx.rollback();

    let first_decodes = inline_batch_decode_count(FIRST_ROW);
    let second_decodes = inline_batch_decode_count(SECOND_ROW);
    inline_row_delete(&catalog, FIRST_ROW).await.unwrap();

    assert_eq!(
        inline_batch_decode_count(FIRST_ROW) - first_decodes,
        1,
        "the chunk holding the deleted row is decoded"
    );
    assert_eq!(
        inline_batch_decode_count(SECOND_ROW) - second_decodes,
        0,
        "an unrelated legacy chunk is not decoded"
    );

    let tx = catalog.begin_write_tx().unwrap();
    assert_eq!(
        store_inline::scan_inline_chunk_ranges(ReadHandle::Tx(&tx), 1)
            .await
            .unwrap()
            .into_iter()
            .map(|(row_id_end, _)| row_id_end)
            .collect::<Vec<_>>(),
        vec![FIRST_ROW, SECOND_ROW]
    );
    tx.rollback();
}

/// The replace pattern a writer depends on: delete a row, then insert
/// the same unique value again in a later commit.
#[tokio::test]
async fn inline_delete_then_reinsert_admits_the_same_unique_value() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, 0, &[7]).await;
    inline_row_delete(&catalog, 0).await.unwrap();
    inline_insert(&catalog, 1, &[7]).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the value is indexed again, held by the new row"
    );
}

/// Delete and reinsert of one unique value inside a single commit: the
/// removal is staged before the put, so the value reads as absent.
#[tokio::test]
async fn inline_delete_and_reinsert_in_one_commit_admits_the_same_unique_value() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, 0, &[7]).await;

    let chunk = bigint_chunk(&[7]);
    catalog
        .commit(async |tx| {
            tx.inline_delete(TableId::new(1), 0).await?;
            tx.inline_insert_at(TableId::new(1), &chunk, 1).await?;
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the reinserted value holds exactly one entry"
    );
}

/// The removal derived from an UPDATE's own staged re-insert names the
/// new value, which another live row may hold; that row keeps its entry
/// and the update fails the constraint.
#[tokio::test]
async fn an_inlined_update_cannot_take_a_unique_value_another_row_holds() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, 0, &[5, 7]).await;

    let err = inline_update(&catalog, 0, 7).await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        2,
        "both rows keep their entries"
    );
}

/// A row an UPDATE re-inlined is covered by two chunks. Its later delete
/// derives from both, and the superseded version's value may by then be
/// held by another row, whose entry must survive.
#[tokio::test]
async fn deleting_an_updated_inline_row_keeps_a_value_another_row_took() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    inline_insert(&catalog, 0, &[5]).await;
    inline_update(&catalog, 0, 6).await.unwrap();
    inline_insert(&catalog, 1, &[5]).await;
    inline_row_delete(&catalog, 0).await.unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the entry for the value row 0 gave up is still held by row 1"
    );
}

/// A non-unique index leaks differently: a stale entry does not block
/// writes, it makes a lookup resolve a row id that no longer exists.
#[tokio::test]
async fn inline_row_delete_removes_its_non_unique_index_entry() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;

    inline_insert(&catalog, 0, &[7, 7]).await;
    assert_eq!(
        index_entry_count(&catalog, false, index_id).await,
        2,
        "both rows share the value under a non-unique index"
    );

    inline_row_delete(&catalog, 0).await.unwrap();
    assert_eq!(
        index_entry_count(&catalog, false, index_id).await,
        1,
        "only the surviving row is still indexed"
    );
}

/// Every index consumes a different slice of one decoded Arrow batch. Each
/// chunk is parsed once, while chunks of one table version share one decoded
/// schema for the whole commit.
#[tokio::test]
async fn inline_chunks_share_one_schema_and_decode_once_each() {
    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };

    const ROW_ID_START: u64 = 9_000_000_004;

    let (catalog, first_index_id) = catalog_with_indexed_inline_table(false).await;
    let second_index_id = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let id = tx
                .create_index(
                    TableId::new(1),
                    &IndexDef {
                        name: "also_by_a".into(),
                        columns: vec![crate::catalog::ColumnId::new(1)],
                        unique: false,
                    },
                )
                .await?;
            *second_index_id.lock().unwrap() = Some(id);
            Ok(())
        })
        .await
        .unwrap();
    let second_index_id = second_index_id.into_inner().unwrap().unwrap().get();

    // A distinct field name gives this test a schema fingerprint no other
    // concurrently running inline test can increment.
    let schema = Schema::new(vec![Field::new(
        "schema_cache_test_a",
        DataType::Int64,
        true,
    )]);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    let chunk = InlineChunk {
        schema_version: 0,
        arrow_schema: inline_schema_ipc(&schema),
        arrow_body: inline_body(&batch),
        row_count: 1,
    };
    let before_schema = inline_schema_decode_count(&chunk.arrow_schema);
    let before_first = inline_batch_decode_count(ROW_ID_START);
    let before_second = inline_batch_decode_count(ROW_ID_START + 1);

    catalog
        .commit(async |tx| {
            for row_id_start in [ROW_ID_START, ROW_ID_START + 1] {
                tx.inline_insert_at(TableId::new(1), &chunk, row_id_start)
                    .await?;
            }
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        inline_schema_decode_count(&chunk.arrow_schema) - before_schema,
        1,
        "the shared schema is decoded once"
    );
    assert_eq!(
        inline_batch_decode_count(ROW_ID_START) - before_first,
        1,
        "the first Arrow chunk is decoded once"
    );
    assert_eq!(
        inline_batch_decode_count(ROW_ID_START + 1) - before_second,
        1,
        "the second Arrow chunk is decoded once"
    );
    assert_eq!(index_entry_count(&catalog, false, first_index_id).await, 2);
    assert_eq!(index_entry_count(&catalog, false, second_index_id).await, 2);
}

#[tokio::test]
async fn commit_reports_the_deferred_indexes_it_leaves_maintaining() {
    use crate::catalog::IndexId;

    let (catalog, index_id) = catalog_with_deferred_indexed_table().await;
    let store = Arc::new(InMemory::new());
    let (_, batch) = bigint_batch(&[1, 2, 3]);
    let size = write_parquet(&store, "main/t/data.parquet", &batch).await;

    let receipt = request_with_store(
        &catalog,
        DataStore::new(store),
        vec![RequestOperation::RegisterDataFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(TableId::new(1)),
            file: parquet_file("data.parquet", 3, size),
            mapping: None,
            column_refs: Vec::new(),
        }],
    )
    .await
    .unwrap();

    assert_eq!(receipt.snapshot, Some(SnapshotId::new(3)));
    assert_eq!(receipt.deferred_indexes, vec![IndexId::new(index_id)]);
    let snapshot = catalog.materialized().await.unwrap();
    assert_eq!(
        snapshot.indexes_of(crate::catalog::TableId::new(1))[0].state,
        crate::catalog::IndexState::Maintaining
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn commit_touching_no_deferred_index_reports_none() {
    let (catalog, _) = catalog_with_deferred_indexed_table().await;

    let baseline = catalog.materialized().await.unwrap().current_snapshot().id;
    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![RequestOperation::CreateTable {
                placeholder: Placeholder::new(1),
                schema: ObjectRef::Existing(SchemaId::new(0)),
                name: "u".to_string(),
                columns: vec![bigint_column("v")],
                identity: None,
            }],
        })
        .await
        .unwrap();

    assert_eq!(receipt.snapshot, Some(SnapshotId::new(3)));
    assert!(receipt.deferred_indexes.is_empty());
    catalog.close().await.unwrap();
}

/// Wraps an [`InMemory`] store, recording the most reads it ever held in
/// flight at once. Every read suspends before it is served, so a caller
/// that issues its reads concurrently holds all of them at once, while one
/// that awaits them in turn never holds more than a single read.
#[derive(Debug)]
struct InFlightStore {
    inner: InMemory,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    reads: AtomicUsize,
    read_delay: std::time::Duration,
    path_delays: Mutex<BTreeMap<String, std::time::Duration>>,
    active_paths: Mutex<BTreeMap<String, usize>>,
    overlapping_paths: Mutex<BTreeSet<(String, String)>>,
}

impl InFlightStore {
    fn new() -> Self {
        Self::with_read_delay(std::time::Duration::ZERO)
    }

    fn with_read_delay(read_delay: std::time::Duration) -> Self {
        Self {
            inner: InMemory::new(),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            read_delay,
            path_delays: Mutex::new(BTreeMap::new()),
            active_paths: Mutex::new(BTreeMap::new()),
            overlapping_paths: Mutex::new(BTreeSet::new()),
        }
    }

    fn peak_in_flight(&self) -> usize {
        self.peak_in_flight.load(Ordering::Relaxed)
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    fn paths_overlapped(&self, first: &str, second: &str) -> bool {
        let pair = if first <= second {
            (first.to_owned(), second.to_owned())
        } else {
            (second.to_owned(), first.to_owned())
        };
        self.overlapping_paths.lock().unwrap().contains(&pair)
    }

    fn set_path_delay(&self, path: &str, delay: std::time::Duration) {
        self.path_delays
            .lock()
            .unwrap()
            .insert(path.to_owned(), delay);
    }

    /// Forgets the reads a fixture's own setup issued, so a measurement
    /// covers only the commit under test.
    fn reset(&self) {
        self.peak_in_flight.store(0, Ordering::Relaxed);
        self.reads.store(0, Ordering::Relaxed);
        self.active_paths.lock().unwrap().clear();
        self.overlapping_paths.lock().unwrap().clear();
    }
}

impl std::fmt::Display for InFlightStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InFlightStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for InFlightStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // A `head` probe carries no payload and is not a read.
        if options.head {
            return self.inner.get_opts(location, options).await;
        }

        self.reads.fetch_add(1, Ordering::Relaxed);
        let held = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_in_flight.fetch_max(held, Ordering::AcqRel);
        let path = location.to_string();
        let read_delay = self
            .path_delays
            .lock()
            .unwrap()
            .get(&path)
            .copied()
            .unwrap_or(self.read_delay);
        {
            let mut active = self.active_paths.lock().unwrap();
            let mut overlaps = self.overlapping_paths.lock().unwrap();
            for other in active.keys() {
                let pair = if other <= &path {
                    (other.clone(), path.clone())
                } else {
                    (path.clone(), other.clone())
                };
                overlaps.insert(pair);
            }
            *active.entry(path.clone()).or_default() += 1;
        }
        // The suspension point a real store's round trip would have: a
        // concurrent caller reaches it on every read before any completes.
        if read_delay.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(read_delay).await;
        }
        let result = self.inner.get_opts(location, options).await;
        let mut active = self.active_paths.lock().unwrap();
        if let Some(count) = active.get_mut(&path) {
            *count -= 1;
            if *count == 0 {
                active.remove(&path);
            }
        }
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

const CONTROLLED_READ_DELAY: std::time::Duration = std::time::Duration::from_millis(25);

/// Registers `files` Parquet data files of `rows_per_file` rows each on
/// the indexed table in one commit, returning their ids in file order.
/// Values are distinct throughout, so a unique index admits every row, and
/// each file carries a dense row-id range of its own — file `n` is
/// `f<n>.parquet`, holding row ids from `n * rows_per_file`.
async fn register_indexed_data_files(
    catalog: &Catalog,
    store: &Arc<InFlightStore>,
    files: usize,
    rows_per_file: usize,
) -> Vec<DataFileId> {
    let mut operations = Vec::with_capacity(files);
    for file in 0..files {
        let first = file * rows_per_file;
        let values: Vec<i64> = (first..first + rows_per_file)
            .map(|value| i64::try_from(value).unwrap())
            .collect();
        let (_, batch) = bigint_batch(&values);
        let name = format!("f{file}.parquet");
        let size = write_parquet(&store.inner, &format!("main/t/{name}"), &batch).await;

        operations.push(data_file_operation(
            u64::try_from(file).unwrap() + 1,
            &name,
            u64::try_from(rows_per_file).unwrap(),
            size,
        ));
    }
    let receipt = request_with_store(catalog, DataStore::new(store.clone()), operations)
        .await
        .unwrap();

    let ids = created_data_files(&receipt);
    assert_eq!(ids.len(), files, "one data file per placeholder");
    ids
}

/// A DuckLake delete file naming `positions` in `target`.
async fn write_delete_file(
    store: &InMemory,
    name: &str,
    target: &str,
    positions: &[usize],
) -> ParquetSize {
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec![target; positions.len()])),
            Arc::new(Int64Array::from(
                positions
                    .iter()
                    .map(|position| i64::try_from(*position).unwrap())
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    write_parquet(store, &format!("main/t/{name}"), &batch).await
}

/// A commit registering several data files scoped-reads them concurrently.
/// Each read is an independent fetch of an independent file, so a commit
/// that awaited them in turn would cost one round trip of store latency
/// per file — the peak reads in flight is that difference made visible.
#[tokio::test]
async fn registering_many_data_files_reads_them_concurrently() {
    const FILES: usize = 8;
    const ROWS_PER_FILE: usize = 3;

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::new());
    register_indexed_data_files(&catalog, &store, FILES, ROWS_PER_FILE).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        FILES * ROWS_PER_FILE,
        "every registered file's rows are indexed"
    );
    assert_eq!(
        store.peak_in_flight(),
        FILES,
        "every file's scoped read is in flight at once"
    );
}

/// A commit registering several delete files reads them concurrently too:
/// collecting the positions they kill is one independent fetch apiece.
///
/// A data file carries one live delete file, so each delete file names its
/// own target; resolving the killed positions to their values reads every
/// target beside the delete files rather than after them.
#[tokio::test]
async fn registering_many_delete_files_reads_them_concurrently() {
    const DELETES: usize = 8;

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let targets = register_indexed_data_files(&catalog, &store, DELETES, 1).await;
    store.reset();

    let mut deletes = Vec::with_capacity(DELETES);
    for (file, target) in targets.into_iter().enumerate() {
        let name = format!("d{file}.parquet");
        let size = write_delete_file(&store.inner, &name, &format!("f{file}.parquet"), &[0]).await;
        deletes.push(delete_file_operation(
            u64::try_from(file).unwrap() + 1,
            &name,
            target,
            1,
            size,
        ));
    }
    request_with_store(&catalog, DataStore::new(store.clone()), deletes)
        .await
        .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        0,
        "every file's only row is killed, so no entry survives"
    );
    assert_eq!(
        store.peak_in_flight(),
        DELETES * 2,
        "every delete file's read and its target's own are in flight at once"
    );
}

/// Deletes landing on several already-committed data files scoped-read
/// those files concurrently: each target is read to resolve its killed
/// positions to the values their entries are keyed by, and no target
/// depends on another.
///
/// Inlined file-deletes carry their target and position outright, so
/// collecting them reads nothing — leaving the targets' own reads as the
/// only ones that can overlap.
#[tokio::test]
async fn deletes_against_many_data_files_read_them_concurrently() {
    const FILES: usize = 8;

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::new());
    let targets = register_indexed_data_files(&catalog, &store, FILES, 1).await;
    store.reset();

    let deletes = targets
        .into_iter()
        .map(|target| RequestOperation::InlineFileDelete {
            table: ObjectRef::Existing(TableId::new(1)),
            data_file: ObjectRef::Existing(target),
            row_ids: vec![0],
        })
        .collect();
    request_with_store(&catalog, DataStore::new(store.clone()), deletes)
        .await
        .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        0,
        "each file's only row is killed, so no entry survives"
    );
    assert_eq!(
        store.peak_in_flight(),
        FILES,
        "every target file's scoped read is in flight at once"
    );
}

/// Each committed target waits only for its own delete files. A fast target
/// begins its scoped removal read while another target's slow delete-file
/// discovery is still in flight.
#[tokio::test]
async fn target_removal_does_not_wait_for_unrelated_delete_discovery() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let targets = register_indexed_data_files(&catalog, &store, 2, 1).await;
    store.reset();

    let first_size = write_delete_file(&store.inner, "d0.parquet", "f0.parquet", &[0]).await;
    let second_size = write_delete_file(&store.inner, "d1.parquet", "f1.parquet", &[0]).await;
    store.set_path_delay("main/t/d1.parquet", CONTROLLED_READ_DELAY.saturating_mul(4));

    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![
            delete_file_operation(1, "d0.parquet", targets[0], 1, first_size),
            delete_file_operation(2, "d1.parquet", targets[1], 1, second_size),
        ],
    )
    .await
    .unwrap();

    assert!(
        store.paths_overlapped("main/t/f0.parquet", "main/t/d1.parquet"),
        "the first target starts as soon as its own delete positions resolve"
    );
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 0);
}

/// An append of a small file fetches it whole: its footer and projected
/// columns come out of one read.
#[tokio::test]
async fn append_only_index_maintenance_is_one_whole_object_read() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));

    register_indexed_data_files(&catalog, &store, 1, 3).await;

    assert_eq!(store.reads(), 1, "the small file is fetched whole");
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 3);
    catalog.close().await.unwrap();
}

/// A delete file and its small target are each fetched whole, and the
/// target's read does not wait for the delete file's positions.
#[tokio::test]
async fn delete_only_index_maintenance_reads_both_small_objects_at_once() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let target = register_indexed_data_files(&catalog, &store, 1, 3).await[0];
    store.reset();

    let size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![delete_file_operation(1, "delete.parquet", target, 1, size)],
    )
    .await
    .unwrap();

    assert_eq!(
        store.reads(),
        2,
        "the delete file and its target are each fetched whole"
    );
    assert!(
        store.paths_overlapped("main/t/f0.parquet", "main/t/delete.parquet"),
        "the target's read starts before its delete file's positions resolve"
    );
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 2);
    catalog.close().await.unwrap();
}

/// A delete against a target too large to fetch whole reads the target's
/// footer and page index beside its delete file, then the selected pages.
#[tokio::test]
async fn a_delete_reads_a_large_targets_footer_beside_its_delete_file() {
    const ROWS: usize = 160_000;

    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let target = register_indexed_data_files(&catalog, &store, 1, ROWS).await[0];
    store.reset();

    let size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![delete_file_operation(1, "delete.parquet", target, 1, size)],
    )
    .await
    .unwrap();

    assert_eq!(
        store.reads(),
        4,
        "the delete file whole; the target's footer, page index, and selected pages"
    );
    assert!(
        store.paths_overlapped("main/t/f0.parquet", "main/t/delete.parquet"),
        "the target's footer read starts before its delete file's positions resolve"
    );
    assert_eq!(index_entry_count(&catalog, false, index_id).await, ROWS - 1);
    catalog.close().await.unwrap();
}

/// A cumulative delete file removes only the entries of the rows it newly
/// kills, leaving a value re-inserted elsewhere findable.
///
/// DuckLake rewrites a data file's delete file whole, so every rewrite
/// names every position dead so far. A unique entry's key is the value
/// alone, so re-deriving an already-dead row's entry deletes whichever row
/// now holds that value — here a live row in another file.
#[tokio::test]
async fn a_cumulative_delete_file_keeps_a_value_reinserted_elsewhere() {
    use crate::{
        IndexKeyValue, IntWidth,
        catalog::{IndexId, ReplacedDeleteFile},
    };

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    // f0 holds 0, 1, 2 at row ids 0, 1, 2.
    let target = register_indexed_data_files(&catalog, &store, 1, 3).await[0];
    let table = TableId::new(1);

    // Kill row 0 (value 0). Its unique entry goes with it.
    let first = write_delete_file(&store.inner, "d0.parquet", "f0.parquet", &[0]).await;
    let killed = request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::RegisterDeleteFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(table),
            data_file: ObjectRef::Existing(target),
            file: parquet_delete_file("d0.parquet", target, 1, first),
            replacing: None,
        }],
    )
    .await
    .unwrap();
    let CreatedId::DeleteFile(first_delete) = killed.created[0].1 else {
        panic!(
            "delete file placeholder resolved to {:?}",
            killed.created[0].1
        );
    };
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

    // Re-insert value 0 in a new file, at row 3. The value is claimed again,
    // now by a row the first file never held.
    let (_, reinserted) = bigint_batch(&[0]);
    let size = write_parquet(&store.inner, "main/t/f1.parquet", &reinserted).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::RegisterDataFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(table),
            file: parquet_file("f1.parquet", 1, size),
            mapping: None,
            column_refs: Vec::new(),
        }],
    )
    .await
    .unwrap();
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    // Kill row 1 (value 1) from f0. The rewritten delete file carries row
    // 0's position too, exactly as DuckLake writes it.
    let second = write_delete_file(&store.inner, "d1.parquet", "f0.parquet", &[0, 1]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::RegisterDeleteFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(table),
            data_file: ObjectRef::Existing(target),
            file: parquet_delete_file("d1.parquet", target, 2, second),
            replacing: Some(ReplacedDeleteFile {
                id: first_delete,
                deletes_since: None,
                path: "d0.parquet".to_string(),
                path_is_relative: true,
            }),
        }],
    )
    .await
    .unwrap();

    assert_eq!(
        catalog
            .index_lookup(
                table,
                IndexId::new(index_id),
                &[IndexKeyValue::Int {
                    value: 0,
                    width: IntWidth::I64,
                }],
            )
            .await
            .unwrap(),
        vec![3],
        "the live row holding the re-inserted value stays findable"
    );
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        2,
        "only row 1's entry goes: rows 2 and 3 keep theirs"
    );

    catalog.close().await.unwrap();
}

/// A file-backed replacement reads the new file, the delete file, and the
/// old target's object together: only the target's row selection waits
/// for the positions, and its bytes are resident by then.
#[tokio::test]
async fn replace_index_maintenance_overlaps_adds_and_removals() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let target = register_indexed_data_files(&catalog, &store, 1, 3).await[0];
    store.reset();

    let (_, replacement) = bigint_batch(&[10]);
    let replacement_size =
        write_parquet(&store.inner, "main/t/replacement.parquet", &replacement).await;
    let delete_size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;

    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![
            delete_file_operation(1, "delete.parquet", target, 1, delete_size),
            data_file_operation(2, "replacement.parquet", 1, replacement_size),
        ],
    )
    .await
    .unwrap();

    assert_eq!(
        store.reads(),
        3,
        "the replacement, the delete file, and the target are each fetched whole"
    );
    assert_eq!(
        store.peak_in_flight(),
        3,
        "three independent paths are read together"
    );
    assert!(
        store.paths_overlapped("main/t/delete.parquet", "main/t/replacement.parquet"),
        "the replacement read starts without waiting for delete discovery"
    );
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 3);
    catalog.close().await.unwrap();
}

/// A pure compaction preserves row ids and values, so it stages no index
/// entries and reads only its output's footer, for the bounds it records.
#[tokio::test]
async fn compaction_only_index_maintenance_reads_only_the_footer() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    let source = register_indexed_data_files(&catalog, &store, 1, 3).await[0];
    let before = index_entry_keys(&catalog, false, index_id).await;
    let (_, batch) = bigint_batch(&[0, 1, 2]);
    let size = write_parquet(&store.inner, "main/t/merged.parquet", &batch).await;
    store.reset();

    let begin_snapshot =
        catalog.materialized().await.unwrap().data_files[&1][&source.get()].begin_snapshot;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::MergeDataFiles {
            table: TableId::new(1),
            sources: vec![MergedSource {
                id: source,
                path: "f0.parquet".to_string(),
                path_is_relative: true,
            }],
            outputs: vec![FlushedDataFile {
                file: parquet_file("merged.parquet", 3, size),
                row_id_start: 0,
                begin_snapshot: SnapshotId::new(begin_snapshot),
                partial_max: None,
            }],
        }],
    )
    .await
    .unwrap();

    assert_eq!(
        store.reads(),
        1,
        "a compaction reads only its output's footer, for the row ids it must keep"
    );
    assert_eq!(index_entry_keys(&catalog, false, index_id).await, before);
    catalog.close().await.unwrap();
}

/// Flushing inline rows into data and delete files only moves their physical
/// representation. Their equality-index entries already name stable row ids,
/// so the flush leaves those entries in place and reads only its output's
/// footer, for the row-id bounds it records.
#[tokio::test]
async fn inline_flush_index_maintenance_reads_no_data() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::new());
    let table = TableId::new(1);

    let inlined = inline_insert(&catalog, 0, &[0, 1, 2, 3, 4]).await;
    let tombstoned = catalog
        .commit(async |tx| {
            for row_id in [1, 3] {
                tx.inline_delete(table, row_id).await?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let before = index_entry_keys(&catalog, false, index_id).await;
    assert_eq!(before.len(), 3, "the tombstoned entries are already gone");

    let file_size = write_parquet_with_row_ids(
        &store.inner,
        "main/t/flushed.parquet",
        &[0, 1, 2, 3, 4],
        &[0, 1, 2, 3, 4],
    )
    .await;
    let delete_size = write_delete_file(
        &store.inner,
        "flushed-delete.parquet",
        "flushed.parquet",
        &[1, 3],
    )
    .await;

    store.reset();

    let flushed = Placeholder::new(1);
    let receipt = request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![
            RequestOperation::FlushInlinedData {
                table,
                schema_version: 0,
                flush_snapshot: tombstoned,
                flushed: vec![FlushedDataFile {
                    file: parquet_file("flushed.parquet", 5, file_size),
                    row_id_start: 0,
                    begin_snapshot: inlined,
                    partial_max: None,
                }],
                placeholders: vec![flushed],
            },
            RequestOperation::RegisterDeleteFile {
                placeholder: Placeholder::new(2),
                table: ObjectRef::Existing(table),
                data_file: ObjectRef::Created(flushed),
                file: parquet_delete_file(
                    "flushed-delete.parquet",
                    DataFileId::new(0),
                    2,
                    delete_size,
                ),
                replacing: None,
            },
        ],
    )
    .await
    .unwrap();
    let (_, output) = receipt.registered_files[0];

    assert_eq!(
        store.reads(),
        1,
        "a flush reads only its output's footer, for the row ids it must keep"
    );
    assert_eq!(index_entry_keys(&catalog, false, index_id).await, before);
    assert_eq!(
        row_id_bounds_of(&catalog, output.get()).await,
        Some(("0".to_owned(), "4".to_owned())),
        "the flushed file's bounds come from the row ids it holds"
    );
    catalog.close().await.unwrap();
}

/// The recorded row-id bounds of `data_file_id`, as `(min, max)` text.
async fn row_id_bounds_of(catalog: &Catalog, data_file_id: u64) -> Option<(String, String)> {
    crate::ffi_support::dump_file_column_stats_of(catalog, 1)
        .await
        .unwrap()
        .into_iter()
        .find(|stats| {
            stats.data_file_id == data_file_id
                && stats.column_id == crate::data_file::ROW_ID_FIELD_ID
        })
        .map(|stats| (stats.min_value.unwrap(), stats.max_value.unwrap()))
}

/// A dense file registered on an indexed table records the row ids it
/// holds without the commit reading more than its footer.
#[tokio::test]
async fn registering_a_file_on_an_indexed_table_records_its_row_id_bounds() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    let (_, data_file) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    assert_eq!(
        row_id_bounds_of(&catalog, data_file.get()).await,
        Some(("0".to_owned(), "2".to_owned()))
    );
    catalog.close().await.unwrap();
}

/// Writes a two-column Parquet of `values` beside their preserved
/// `row_ids`, the trailing row-id column tagged with DuckDB's reserved
/// field id — the shape DuckLake's rewrite and flush writers emit.
async fn write_parquet_with_row_ids(
    store: &InMemory,
    path: &str,
    values: &[i64],
    row_ids: &[i64],
) -> ParquetSize {
    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };

    let row_id_field = Field::new("_ducklake_internal_row_id", DataType::Int64, false)
        .with_metadata(std::collections::HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            "2147483540".to_string(),
        )]));
    let schema = Schema::new(vec![Field::new("a", DataType::Int64, true), row_id_field]);
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(values.to_vec())),
            Arc::new(Int64Array::from(row_ids.to_vec())),
        ],
    )
    .unwrap();
    write_parquet(store, path, &batch).await
}

/// Replaces `source`, a file of rows 10, 20, 30 at ids 0, 1, 2, with
/// `merged.parquet`, which holds those rows under their ids: a merge
/// keeping the dense range from `row_id_start`, or a rewrite carrying
/// per-row ids when it is `None`.
async fn commit_compaction(
    catalog: &Catalog,
    store: &Arc<InMemory>,
    source: DataFileId,
    row_id_start: Option<u64>,
) -> Result<CommitReceipt> {
    let size = if row_id_start.is_some() {
        let (_, batch) = bigint_batch(&[10, 20, 30]);
        write_parquet(store, "main/t/merged.parquet", &batch).await
    } else {
        write_parquet_with_row_ids(store, "main/t/merged.parquet", &[10, 20, 30], &[0, 1, 2]).await
    };
    let table = TableId::new(1);
    let file = parquet_file("merged.parquet", 3, size);

    let operation = match row_id_start {
        Some(row_id_start) => {
            let begin_snapshot =
                catalog.materialized().await?.data_files[&1][&source.get()].begin_snapshot;
            RequestOperation::MergeDataFiles {
                table,
                sources: vec![MergedSource {
                    id: source,
                    path: "data.parquet".to_string(),
                    path_is_relative: true,
                }],
                outputs: vec![FlushedDataFile {
                    file,
                    row_id_start,
                    begin_snapshot: SnapshotId::new(begin_snapshot),
                    partial_max: None,
                }],
            }
        }
        None => RequestOperation::RewriteDataFiles {
            table,
            sources: vec![source],
            outputs: vec![RewrittenFile {
                file,
                row_id_start: None,
            }],
        },
    };
    request_with_store(catalog, DataStore::new(store.clone()), vec![operation]).await
}

/// Compaction re-homes rows without renumbering or rewriting them, so
/// every entry it would derive is already stored under the same key.
/// The commit stages no index work at all and records the output's row-id
/// bounds from its footer, which is what keeps a merge of a large indexed
/// table under the per-commit entry limit.
#[tokio::test]
async fn compaction_registration_stages_no_index_work() {
    for (kind, row_id_start) in [
        // A merge of adjacent ranges keeps the dense range it merged.
        ("a merge", Some(0)),
        // A rewrite carries the ids it preserved per row.
        ("a rewrite", None),
    ] {
        let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
        let (store, source) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
        let before = index_entry_keys(&catalog, true, index_id).await;
        assert_eq!(before.len(), 3);

        let receipt = commit_compaction(&catalog, &store, source, row_id_start)
            .await
            .unwrap_or_else(|err| panic!("{kind} must not derive from the file: {err}"));

        assert_eq!(
            index_entry_keys(&catalog, true, index_id).await,
            before,
            "{kind} leaves the index range untouched"
        );
        let (_, output) = receipt.registered_files[0];
        assert_eq!(
            row_id_bounds_of(&catalog, output.get()).await,
            Some(("0".to_owned(), "2".to_owned())),
            "{kind} records its output's row-id bounds"
        );
        catalog.close().await.unwrap();
    }
}

/// An UPDATE-shaped per-row-id file carries changed values under
/// preserved ids; its entries land as adds.
#[tokio::test]
async fn update_shaped_registration_adds_changed_value_entries() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let (store, _) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // Row 1's value changes 20 -> 99; its id is preserved.
    let size = write_parquet_with_row_ids(&store, "main/t/update.parquet", &[99], &[1]).await;
    register_data_file_request(&catalog, store, "update.parquet", 1, size).await;

    assert_eq!(
        index_entry_count(&catalog, false, index_id).await,
        4,
        "the changed value's entry is added under the preserved id"
    );
}

/// A file recording a dense start while carrying embedded ids with a gap
/// (the flushed shape) derives entries under the embedded ids.
#[tokio::test]
async fn embedded_ids_win_over_a_recorded_dense_start() {
    use crate::store::key::{IndexKind, index_index_prefix};

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    // Ids 100 and 102 — the gap at 101 is a row deleted before the flush.
    // Registration records the dense start the table allocates, 0.
    let store = Arc::new(InMemory::new());
    let size =
        write_parquet_with_row_ids(&store, "main/t/flushed.parquet", &[10, 30], &[100, 102]).await;
    register_data_file_request(&catalog, store, "flushed.parquet", 2, size).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

    // The unique entries hold ids 100 and 102 — not 0 and 1.
    let tx = catalog.begin_write_tx().unwrap();
    let mut iter = ReadHandle::Tx(&tx)
        .scan_prefix(
            index_index_prefix(IndexKind::Unique, index_id),
            ..,
            crate::store::handle::ScanShape::wide().reuse_only(),
        )
        .await
        .unwrap();
    let mut row_ids = Vec::new();
    while let Some(entry) = iter.next().await.unwrap() {
        row_ids.push(u64::from_be_bytes(entry.value.as_ref().try_into().unwrap()));
    }
    tx.rollback();
    row_ids.sort_unstable();
    assert_eq!(row_ids, vec![100, 102]);
}

/// Registers values 10,20,30 in a per-row-id file (embedded ids 5,9,12)
/// on the indexed table, returning the store it lives on and its id.
async fn register_per_row_id_file(catalog: &Catalog) -> (Arc<InMemory>, DataFileId) {
    let store = Arc::new(InMemory::new());
    let size =
        write_parquet_with_row_ids(&store, "main/t/rewrite.parquet", &[10, 20, 30], &[5, 9, 12])
            .await;
    let data_file =
        register_data_file_request(catalog, store.clone(), "rewrite.parquet", 3, size).await;
    (store, data_file)
}

/// A delete file targeting a per-row-id file removes exactly the named
/// positions' entries, resolved through the embedded ids.
#[tokio::test]
async fn delete_file_against_per_row_id_target_removes_named_positions() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_per_row_id_file(&catalog).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    // Kill position 1 (value 20, embedded id 9): a DuckLake delete file
    // is a `file_path`/`pos` Parquet naming positions within the target.
    let delete_size = write_delete_file(&store, "deletes.parquet", "rewrite.parquet", &[1]).await;
    request_with_store(
        &catalog,
        DataStore::new(store),
        vec![delete_file_operation(
            1,
            "deletes.parquet",
            target,
            1,
            delete_size,
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        2,
        "exactly the killed position's entry is gone"
    );
}

/// An inlined file-delete names a physical position; against a per-row-id
/// target the scoped read resolves it to the row it holds, not any dense
/// range.
#[tokio::test]
async fn inline_file_delete_against_per_row_id_target_removes_the_row() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_per_row_id_file(&catalog).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    // Position 1 holds value 20 (embedded id 9); the delete names the
    // position, and its entry resolves out of the file.
    inline_file_delete_request(&catalog, store, target, 1).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        2,
        "the named row's entry is gone"
    );
}

/// Expires every snapshot but the genesis and the head, pruning whatever
/// only those snapshots saw.
async fn expire_history(catalog: &Catalog) {
    let head = catalog.materialized().await.unwrap().current_snapshot().id;
    let snapshots = crate::ffi_support::dump_snapshots(catalog)
        .await
        .unwrap()
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .filter(|&snapshot_id| snapshot_id != 0 && snapshot_id != head.get())
        .map(SnapshotId::new)
        .collect();
    catalog
        .commit_request(&CommitRequest {
            baseline: head,
            operations: vec![RequestOperation::ExpireSnapshots { snapshots }],
        })
        .await
        .unwrap();
}

/// Hard-deleting a data file's catalog row drops the inlined deletions
/// targeting it.
///
/// Expiry prunes an ended file no surviving snapshot sees, current and
/// history alike — so nothing can ever read that file again, and an
/// inlined deletion against it is unreachable. Left behind, it would be
/// served by `ducklake_inlined_delete_<t>` until a flush tried to
/// materialize it into a delete file naming a data file that no longer
/// exists. Deletions against a different file are untouched.
#[tokio::test]
async fn hard_deleting_a_data_file_drops_the_inlined_deletions_against_it() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let pruned = register_file(&catalog, table, "a.parquet").await;
    let kept = register_file(&catalog, table, "b.parquet").await;
    catalog
        .commit(async |tx| {
            tx.inline_file_delete(table, pruned, &[0, 1]).await?;
            tx.inline_file_delete(table, kept, &[0]).await?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(inlined_file_deletes(&catalog, table).await.len(), 3);

    // Ending the first file and expiring every snapshot that saw it prunes
    // its row.
    catalog
        .commit(async |tx| tx.expire_data_file(table, pruned).await)
        .await
        .unwrap();
    expire_history(&catalog).await;

    assert_eq!(
        inlined_file_deletes(&catalog, table).await,
        vec![(kept.get(), 0)],
        "only the pruned file's deletions go; the other file's stays"
    );

    // The table still exists: an emptied inlined-deletion table is not a
    // missing one, and the cascade must not take the marker with it.
    assert!(inlined_delete_table_exists(&catalog, table).await);
    catalog.close().await.unwrap();
}

/// Ending a data file into history — what a rewrite does to its source —
/// leaves the inlined deletions against it alone.
///
/// A rewrite materializes deletes, so its output holds fewer rows than the
/// source and a reader below the rewrite must still see the deleted ones.
/// The source is ended rather than pruned for exactly that reason, and the
/// deletions that make those rows dead have to stay readable with it.
#[tokio::test]
async fn ending_a_data_file_keeps_the_inlined_deletions_against_it() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let file = register_file(&catalog, table, "data.parquet").await;
    catalog
        .commit(async |tx| tx.inline_file_delete(table, file, &[0]).await)
        .await
        .unwrap();

    catalog
        .commit(async |tx| tx.expire_data_file(table, file).await)
        .await
        .unwrap();

    assert_eq!(
        inlined_file_deletes(&catalog, table).await.len(),
        1,
        "the ended file is still readable below the end, and so is its deletion"
    );
    catalog.close().await.unwrap();
}

/// `ducklake_inlined_delete_<t>` exists from its first inlined deletion
/// until the table's inline records are dropped — including after a flush
/// has cleared every deletion it held.
///
/// The "including" is the whole point. DuckLake caches the table's
/// existence for the life of the catalog and never re-probes, so an
/// existence derived from whether any deletion is currently recorded
/// vanishes under it the moment a flush empties the table, and every
/// later query in that session fails to bind. An emptied SQL table still
/// exists; so does this one.
#[tokio::test]
async fn the_inlined_deletion_table_exists_from_its_first_deletion_until_the_drop() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let file = register_file(&catalog, table, "data.parquet").await;
    assert!(
        !inlined_delete_table_exists(&catalog, table).await,
        "a table with no inlined deletion has no such table to bind"
    );

    let deleted = catalog
        .commit(async |tx| tx.inline_file_delete(table, file, &[3]).await)
        .await
        .unwrap();
    assert!(inlined_delete_table_exists(&catalog, table).await);

    catalog
        .commit(async |tx| tx.flush_inline_file_deletes_at(table, deleted).await)
        .await
        .unwrap();
    assert!(
        inlined_file_deletes(&catalog, table).await.is_empty(),
        "the flush cleared every deletion"
    );
    assert!(
        inlined_delete_table_exists(&catalog, table).await,
        "an emptied inlined-deletion table still exists"
    );

    catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();
    expire_history(&catalog).await;
    assert!(
        !inlined_delete_table_exists(&catalog, table).await,
        "expiring the dropped table takes its inlined-deletion table with it"
    );
    catalog.close().await.unwrap();
}

/// Backfill over a table holding a per-row-id file derives its entries
/// under the embedded ids.
#[tokio::test]
async fn backfill_derives_per_row_id_file_entries_under_embedded_ids() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    let (store, _) = register_per_row_id_file(&catalog).await;

    let entries = catalog
        .scoped_backfill_entries(
            DataStore::new(store),
            "",
            TableId::new(1),
            &[ColumnId::new(1)],
        )
        .await
        .unwrap();
    let mut row_ids: Vec<u64> = entries.iter().map(|e| e.row_id).collect();
    row_ids.sort_unstable();
    assert_eq!(row_ids, vec![5, 9, 12], "ids come from the embedded column");
}

/// An immediate backfill overlaps immutable file reads without opening the
/// whole table at once. The returned entry vector is the atomic commit's
/// unavoidable payload; decoded batches behind it stay within the read cap.
#[tokio::test]
async fn immediate_backfill_overlaps_a_bounded_number_of_files() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    register_indexed_data_files(&catalog, &store, 12, 1).await;
    // Files that answer instantly hand their window slot back while the slow
    // files still hold theirs, so the builder reaches for the next file with
    // reads outstanding — the schedule that unmasks an unbounded window.
    for file in 4..12 {
        store.set_path_delay(
            &format!("main/t/f{file}.parquet"),
            std::time::Duration::ZERO,
        );
    }
    store.reset();

    let entries = catalog
        .scoped_backfill_entries(
            DataStore::new(store.clone()),
            "",
            TableId::new(1),
            &[ColumnId::new(1)],
        )
        .await
        .unwrap();

    assert_eq!(entries.len(), 12);
    assert!(
        store.peak_in_flight() > 1,
        "independent files should overlap"
    );
    assert!(
        store.peak_in_flight() <= crate::catalog::BACKFILL_FILE_READ_CONCURRENCY,
        "the immediate builder must retain a bounded file window: peak {}",
        store.peak_in_flight()
    );
}

/// Creating an index over a table with pre-existing **inline** rows backfills
/// them — including NULL rows, which become collision-exempt entries `IS NULL`
/// can find. Regression: inline chunks were previously skipped at create.
#[tokio::test]
async fn create_index_backfills_inline_null_rows() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;

    // Inline-insert three rows before any index exists: 10, NULL, 30.
    let (schema, batch) = nullable_bigint_batch(&[Some(10), None, Some(30)]);
    let chunk = InlineChunk {
        schema_version: 0,
        arrow_schema: inline_schema_ipc(&schema),
        arrow_body: inline_body(&batch),
        row_count: 3,
    };
    catalog
        .commit(async |tx| tx.inline_insert(table, &chunk).await.map(|_| ()))
        .await
        .unwrap();

    // Backfill sees all three inline rows, with a `None` for the NULL row.
    let backfill = catalog
        .inline_backfill_entries(table, &[ColumnId::new(1)])
        .await
        .unwrap();
    assert_eq!(backfill.len(), 3, "every live inline row is backfilled");
    assert!(
        backfill
            .iter()
            .any(|entry| entry.row_id == 1 && entry.values == vec![None]),
        "the NULL row backfills as a None value"
    );

    // Create a unique index with that backfill; IS NULL finds the NULL row.
    let index = std::cell::Cell::new(None);
    catalog
        .commit_materialized(|tx| {
            let id = tx.create_index(
                table,
                &IndexDef {
                    name: "by_a".into(),
                    columns: vec![ColumnId::new(1)],
                    unique: true,
                },
                &backfill,
            )?;
            index.set(Some(id));
            Ok(())
        })
        .await
        .unwrap();
    let index = index.get().unwrap();

    let nulls = catalog
        .index_nulls(table, index, vec![None], false)
        .await
        .unwrap();
    assert_eq!(
        nulls,
        vec![1],
        "IS NULL finds the pre-existing inline NULL row"
    );
}

/// A data-file row already dead (by a delete file) when the index is built
/// must not be backfilled — otherwise a unique index keeps a zombie entry
/// that manufactures a false `Constraint` when the freed value is
/// re-inserted. Regression.
#[tokio::test]
async fn scoped_backfill_excludes_delete_file_rows() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    // A data file with values 10, 20, 30 at positions/rows 0, 1, 2.
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // A delete file killing position 1 (value 20) of that data file.
    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[1]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![delete_file_operation(
            1,
            "deletes.parquet",
            target,
            1,
            delete_size,
        )],
    )
    .await
    .unwrap();

    // Backfill must exclude the dead row 1 (value 20).
    let entries = catalog
        .scoped_backfill_entries(
            DataStore::new(store),
            "",
            TableId::new(1),
            &[ColumnId::new(1)],
        )
        .await
        .unwrap();
    let mut row_ids: Vec<u64> = entries.iter().map(|entry| entry.row_id).collect();
    row_ids.sort_unstable();
    assert_eq!(
        row_ids,
        vec![0, 2],
        "the delete-file row is excluded from backfill"
    );
}

/// An inlined file-delete names a physical position, so a backfill must
/// resolve it against each row's ordinal — not its row id. On a file
/// carrying embedded ids the two spaces are disjoint, and reading the
/// record as a row id excludes nothing. Regression.
#[tokio::test]
async fn scoped_backfill_excludes_inline_file_deleted_rows_of_a_per_row_id_file() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    // Values 10, 20, 30 at positions 0, 1, 2 with embedded ids 5, 9, 12.
    let (store, target) = register_per_row_id_file(&catalog).await;

    // Kill position 1 (value 20, embedded id 9).
    inline_file_delete_request(&catalog, store.clone(), target, 1).await;

    let entries = catalog
        .scoped_backfill_entries(
            DataStore::new(store),
            "",
            TableId::new(1),
            &[ColumnId::new(1)],
        )
        .await
        .unwrap();
    let mut row_ids: Vec<u64> = entries.iter().map(|entry| entry.row_id).collect();
    row_ids.sort_unstable();
    assert_eq!(
        row_ids,
        vec![5, 12],
        "the inline-file-deleted position is excluded from backfill"
    );
}

/// Inlines a deletion of `position` in `data_file` of table 1, reading the
/// file from `store` for the entry it removes.
async fn inline_file_delete_request(
    catalog: &Catalog,
    store: Arc<InMemory>,
    data_file: DataFileId,
    position: u64,
) {
    request_with_store(
        catalog,
        DataStore::new(store),
        vec![RequestOperation::InlineFileDelete {
            table: ObjectRef::Existing(TableId::new(1)),
            data_file: ObjectRef::Existing(data_file),
            row_ids: vec![position],
        }],
    )
    .await
    .unwrap();
}

/// An inlined delete against a Parquet-file row removes that row's
/// entry, read back out of the target file.
#[tokio::test]
async fn inlined_file_delete_removes_the_killed_rows_index_entry() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        3,
        "the registered file lands one entry per row"
    );

    inline_file_delete_request(&catalog, store, target, 1).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        2,
        "the deleted row's entry is gone, the other two remain"
    );
}

/// A registered delete file names positions in its target; the commit
/// reads those positions' values and removes exactly their entries.
#[tokio::test]
async fn registered_delete_file_removes_the_killed_rows_index_entries() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // A DuckLake delete file: `file_path` plus the killed positions.
    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[0, 2]).await;
    request_with_store(
        &catalog,
        DataStore::new(store),
        vec![delete_file_operation(
            1,
            "deletes.parquet",
            target,
            2,
            delete_size,
        )],
    )
    .await
    .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "positions 0 and 2 are unindexed; only row 1 survives"
    );
}

/// Drops `data_file` of table 1, reading it from `store` for the entries
/// its surviving rows lose.
async fn drop_data_file_request(catalog: &Catalog, store: Arc<InMemory>, data_file: DataFileId) {
    request_with_store(
        catalog,
        DataStore::new(store),
        vec![RequestOperation::DropDataFile {
            table: TableId::new(1),
            file: data_file,
        }],
    )
    .await
    .unwrap();
}

/// A delete covering a data file entirely drops the file instead of
/// writing a delete file, so the rows die with no `pos` list naming them.
/// Every row the file still held loses its entry.
#[tokio::test]
async fn dropping_a_data_file_removes_its_live_rows_index_entries() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    drop_data_file_request(&catalog, store, target).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        0,
        "the dropped file held every indexed row"
    );
}

/// A dropped file's already-dead positions lost their entries when their
/// delete file was registered. The drop derives removals for the
/// survivors alone, so a value re-inserted between the two commits keeps
/// the entry it owns.
#[tokio::test]
async fn dropping_a_partly_deleted_data_file_removes_only_the_surviving_entries() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[0, 2]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![delete_file_operation(
            1,
            "deletes.parquet",
            target,
            2,
            delete_size,
        )],
    )
    .await
    .unwrap();
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 1);

    // Row 0's value, live again under a row the dropped file never held.
    inline_insert(&catalog, 100, &[10]).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

    drop_data_file_request(&catalog, store, target).await;

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the survivor's entry goes; the re-inserted value's stays"
    );
}

/// A delete file may target a data file its own commit registers, which
/// is the shape a flush of partly-tombstoned inlined rows takes: DuckLake
/// writes every inlined row — live and tombstoned alike — into one Parquet
/// file, then writes a delete file naming the tombstoned rows' positions
/// in it. Index upkeep must resolve the target through this commit's own
/// inserts, not the committed head alone, and the killed rows must end up
/// unindexed even though the same commit indexed the whole file.
#[tokio::test]
async fn delete_file_may_target_a_data_file_its_own_commit_registers() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    let store = Arc::new(InMemory::new());
    let (_, batch) = bigint_batch(&[10, 20, 30]);
    let file_size = write_parquet(&store, "main/t/data.parquet", &batch).await;
    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[0, 2]).await;

    let registered = Placeholder::new(1);
    request_with_store(
        &catalog,
        DataStore::new(store),
        vec![
            data_file_operation(1, "data.parquet", 3, file_size),
            RequestOperation::RegisterDeleteFile {
                placeholder: Placeholder::new(2),
                table: ObjectRef::Existing(TableId::new(1)),
                data_file: ObjectRef::Created(registered),
                file: parquet_delete_file("deletes.parquet", DataFileId::new(0), 2, delete_size),
                replacing: None,
            },
        ],
    )
    .await
    .unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "the file's three rows are indexed and the two the delete file \
         kills are removed, in the one commit that did both"
    );
}

/// The same shape against a non-unique index, where the killed row and
/// the survivor share a value and their entries differ only by row id.
///
/// The killed row must never be indexed rather than be indexed and then
/// removed. Removals stage before adds, so a removal beside the add would
/// leave the entry standing — and it could not simply be cancelled
/// against the add either: an entry's key carries no file, so that pair is
/// indistinguishable from an UPDATE's, which rewrites a row into a new
/// file under its preserved row id and must keep its entry.
#[tokio::test]
async fn a_row_deleted_out_of_the_file_its_own_commit_registers_is_never_indexed() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;

    let store = Arc::new(InMemory::new());
    // Both rows share one value, so the killed row's entry and the
    // survivor's differ only in the row id embedded in the key.
    let (_, batch) = bigint_batch(&[7, 7]);
    let file_size = write_parquet(&store, "main/t/data.parquet", &batch).await;
    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[0]).await;

    let registered = Placeholder::new(1);
    request_with_store(
        &catalog,
        DataStore::new(store),
        vec![
            data_file_operation(1, "data.parquet", 2, file_size),
            RequestOperation::RegisterDeleteFile {
                placeholder: Placeholder::new(2),
                table: ObjectRef::Existing(TableId::new(1)),
                data_file: ObjectRef::Created(registered),
                file: parquet_delete_file("deletes.parquet", DataFileId::new(0), 1, delete_size),
                replacing: None,
            },
        ],
    )
    .await
    .unwrap();

    assert_eq!(
        index_entry_count(&catalog, false, index_id).await,
        1,
        "row 0's entry is removed and row 1's survives"
    );
}

/// A delete file naming a position past the target file's row count could
/// never match a scoped entry; rather than silently orphan index rows, the
/// commit is refused.
#[tokio::test]
async fn registered_delete_file_naming_an_out_of_range_position_is_refused() {
    let (catalog, _index_id) = catalog_with_indexed_inline_table(true).await;
    let (store, target) = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // The target holds 3 rows (positions 0..=2); position 5 names none.
    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[5]).await;
    let err = request_with_store(
        &catalog,
        DataStore::new(store),
        vec![delete_file_operation(
            1,
            "deletes.parquet",
            target,
            1,
            delete_size,
        )],
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
}

/// Commits `operations` as one request against the head, reading the files
/// they name from `store` under the bucket-relative `prefix`.
async fn request_under_prefix(
    catalog: &Catalog,
    store: &Arc<InMemory>,
    prefix: &str,
    operations: Vec<RequestOperation>,
) -> CommitReceipt {
    let baseline = catalog.materialized().await.unwrap().current_snapshot().id;
    catalog
        .commit_request_with_data_store(
            &CommitRequest {
                baseline,
                operations,
            },
            DataStore::new(store.clone()),
            prefix,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn indexed_files_and_deletes_resolve_trailing_data_prefixes() {
    for prefix in ["org-123", "org-123/", "org-123///"] {
        let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
        let table = TableId::new(1);
        let store = Arc::new(InMemory::new());
        let (_, batch) = bigint_batch(&[10, 20, 30]);
        let size = write_parquet(&store, "org-123/main/t/data.parquet", &batch).await;
        let registered = request_under_prefix(
            &catalog,
            &store,
            prefix,
            vec![RequestOperation::RegisterDataFile {
                placeholder: Placeholder::new(1),
                table: ObjectRef::Existing(table),
                file: parquet_file("data.parquet", 3, size),
                mapping: None,
                column_refs: Vec::new(),
            }],
        )
        .await;
        let CreatedId::DataFile(data_file) = registered.created[0].1 else {
            panic!("a data file was registered: {registered:?}");
        };
        assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

        let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[1]).await;
        store
            .rename(
                &Path::from("main/t/deletes.parquet"),
                &Path::from("org-123/main/t/deletes.parquet"),
            )
            .await
            .unwrap();
        request_under_prefix(
            &catalog,
            &store,
            prefix,
            vec![RequestOperation::RegisterDeleteFile {
                placeholder: Placeholder::new(1),
                table: ObjectRef::Existing(table),
                data_file: ObjectRef::Existing(data_file),
                file: parquet_delete_file("deletes.parquet", data_file, 1, delete_size),
                replacing: None,
            }],
        )
        .await;
        assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

        let entries = catalog
            .scoped_backfill_entries(DataStore::new(store), prefix, table, &[ColumnId::new(1)])
            .await
            .unwrap();
        let mut rows: Vec<_> = entries.iter().map(|entry| entry.row_id).collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![0, 2]);
        catalog.close().await.unwrap();
    }
}

/// The upkeep event names the commit it derived for: it shares a
/// transaction id with that commit's staged event, which names the
/// snapshot.
#[test]
fn an_upkeep_event_shares_its_commits_transaction_id() {
    use std::sync::Mutex;

    use tracing::field::{Field, Visit};
    use tracing_subscriber::{Layer, layer::SubscriberExt};

    #[derive(Debug, Default)]
    struct CommitEvent {
        message: String,
        transaction_id: Option<u64>,
        snapshot: Option<u64>,
    }

    impl Visit for CommitEvent {
        fn record_u64(&mut self, field: &Field, value: u64) {
            match field.name() {
                "transaction_id" => self.transaction_id = Some(value),
                "snapshot" => self.snapshot = Some(value),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.message = format!("{value:?}");
            }
        }
    }

    struct Capture(Arc<Mutex<Vec<CommitEvent>>>);

    impl<S: tracing::Subscriber> Layer<S> for Capture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut record = CommitEvent::default();
            event.record(&mut record);
            if record.message == "index upkeep derived" || record.message == "commit staged" {
                self.0.lock().unwrap().push(record);
            }
        }
    }

    let records = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Capture(Arc::clone(&records)));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // A second registered dispatcher keeps another test's subscriber-less
    // thread from fixing these callsites as uninteresting.
    let _second_dispatcher = tracing::Dispatch::new(tracing_subscriber::registry());
    let landed = tracing::subscriber::with_default(subscriber, || {
        tracing::callsite::rebuild_interest_cache();
        runtime.block_on(async {
            let (catalog, _) = catalog_with_indexed_inline_table(false).await;
            register_indexed_data_file(&catalog, &[1, 2, 3]).await;
            catalog.materialized().await.unwrap().current_snapshot().id
        })
    });

    let records = records.lock().unwrap();
    let upkeep: Vec<&CommitEvent> = records
        .iter()
        .filter(|record| record.message == "index upkeep derived")
        .collect();
    assert_eq!(upkeep.len(), 1, "{records:?}");
    let transaction_id = upkeep[0]
        .transaction_id
        .expect("the upkeep event names its transaction");
    let staged: Vec<&CommitEvent> = records
        .iter()
        .filter(|record| {
            record.message == "commit staged" && record.transaction_id == Some(transaction_id)
        })
        .collect();
    assert_eq!(staged.len(), 1, "{records:?}");
    assert_eq!(staged[0].snapshot, Some(landed.get()));
}
