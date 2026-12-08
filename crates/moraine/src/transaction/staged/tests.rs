use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory, path::Path,
};
use tracing::{Event, Subscriber, field::Visit};
use tracing_subscriber::{layer::Context, prelude::*};

use super::{inline::inline_schema_collapse_target, *};
use crate::{
    catalog::{
        Catalog, CatalogOptions, ColumnDef, DataFile, DataFileId, DeleteFile, FlushedDataFile,
        IndexDef, InlineChunk, MergedSource, RewrittenFile, SchemaId, inline::InlineScanKind,
    },
    transaction::{
        CommitReceipt, CommitRequest, CreatedId, ObjectRef, Placeholder, RequestOperation,
    },
};

mod data_path;
mod head_race;
mod inline_history;
mod inline_pruning;
mod located_inline_update;
mod rows;

use rows::*;

async fn open() -> Catalog {
    Box::pin(Catalog::open(
        Arc::new(InMemory::new()),
        CatalogOptions::default(),
    ))
    .await
    .unwrap()
}

/// A read narrowed to one table never decodes another table's records.
#[tokio::test]
async fn a_scoped_live_read_does_not_materialize_other_tables() {
    let catalog = open().await;
    let transaction = catalog.begin_write_tx().unwrap();
    transaction
        .put(
            Key::current(EntityKey::FileColumnStats {
                table_id: 99,
                data_file_id: 1,
                column_id: 1,
            })
            .encode(),
            [0xff],
        )
        .unwrap();
    let staged = StagedTransaction::begin_detached(&catalog, transaction);
    assert!(
        staged
            .visible_file_column_stats_of(1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(staged.visible_file_column_stats_of(99).await.is_err());
    staged.rollback();
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn a_staged_option_write_does_not_materialize_other_tables() {
    let catalog = open().await;
    let transaction = catalog.begin_write_tx().unwrap();
    transaction
        .put(
            Key::current(EntityKey::File {
                table_id: 99,
                data_file_id: 1,
            })
            .encode(),
            [0xff],
        )
        .unwrap();
    let mut staged = StagedTransaction::begin_detached(&catalog, transaction);
    staged.stage(RowOperation::Insert {
        table: TableKind::Metadata,
        cells: vec![
            Cell::Str("probe".into()),
            Cell::Str("set".into()),
            Cell::Null,
            Cell::Null,
        ],
    });
    staged.commit().await.unwrap();
    assert_eq!(
        crate::ffi_support::catalog_read::global_option(&catalog, "probe")
            .await
            .unwrap()
            .as_deref(),
        Some("set")
    );
    catalog.close().await.unwrap();
}

#[derive(Clone, Default)]
struct CapturedCommitEvents(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl<S> tracing_subscriber::Layer<S> for CapturedCommitEvents
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        #[derive(Default)]
        struct Fields(BTreeMap<String, String>);

        impl Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().to_owned(), format!("{value:?}"));
            }

            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                self.0.insert(field.name().to_owned(), value.to_string());
            }
        }

        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            message == "scanned committed entities for staged transaction"
                || message == "served committed entities from the head view"
                || message == "scanned committed snapshots for staged transaction"
                || message == "scanned committed schema versions for staged transaction"
                || message == "staged commit landed"
                || message == "index upkeep landed"
        }) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(fields.0);
        }
    }
}

impl CapturedCommitEvents {
    fn one(&self, message: &str, transaction_id: &str) -> BTreeMap<String, String> {
        let matching = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|fields| {
                fields.get("message").is_some_and(|value| value == message)
                    && fields
                        .get("transaction_id")
                        .is_some_and(|value| value == transaction_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(matching.len(), 1, "events for {message}: {matching:?}");
        matching.into_iter().next().unwrap()
    }

    fn count(&self, message: &str, transaction_id: &str) -> usize {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|fields| {
                fields.get("message").is_some_and(|value| value == message)
                    && fields
                        .get("transaction_id")
                        .is_some_and(|value| value == transaction_id)
            })
            .count()
    }
}

fn captured_commit_events() -> &'static CapturedCommitEvents {
    static EVENTS: OnceLock<CapturedCommitEvents> = OnceLock::new();
    EVENTS.get_or_init(|| {
        let events = CapturedCommitEvents::default();
        let subscriber = tracing_subscriber::registry().with(events.clone());
        assert!(
            tracing::subscriber::set_global_default(subscriber).is_ok(),
            "the unit test process installs only this tracing subscriber"
        );
        events
    })
}

/// One identifier joins the pre-commit entity scan to the eventual commit,
/// and the commit event exposes every phase needed to account for wall time.
#[tokio::test]
async fn staged_commit_diagnostics_join_scan_counts_and_commit_phases() {
    let events = captured_commit_events();

    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    let transaction_id = tx.diagnostic_id.to_string();
    tx.visible_tables().await.unwrap();
    tx.stage(RowOperation::Insert {
        table: TableKind::Metadata,
        cells: vec![
            Cell::Str("probe".into()),
            Cell::Str("set".into()),
            Cell::Null,
            Cell::Null,
        ],
    });
    tx.commit().await.unwrap();

    let scan = events.one(
        "scanned committed entities for staged transaction",
        &transaction_id,
    );
    assert_eq!(scan.get("kind").map(String::as_str), Some("Table"));
    assert!(scan.contains_key("current_records"));
    assert!(scan.contains_key("history_records"));
    assert!(scan.contains_key("records"));

    let commit = events.one("staged commit landed", &transaction_id);
    assert_eq!(scan.get("transaction_id"), commit.get("transaction_id"));
    for phase in [
        "head_view_ms",
        "inline_ms",
        "translate_ms",
        "stage_ms",
        "land_ms",
        "durable_ms",
        "projection_ms",
    ] {
        let value = commit
            .get(phase)
            .unwrap_or_else(|| panic!("missing {phase}: {commit:?}"));
        assert!(
            value.parse::<u64>().is_ok(),
            "{phase} is not integer ms: {value}"
        );
    }

    catalog.close().await.unwrap();
}

/// Repeated projections read their fixed scope again without retaining decoded
/// rows.
#[tokio::test]
async fn repeated_snapshot_projections_decode_per_operation() {
    let events = captured_commit_events();

    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    let transaction_id = tx.diagnostic_id.to_string();

    // Cells arrive in DuckLake's declared order: begin_snapshot, then
    // schema_version, then table_id.
    tx.stage(insert_row(
        TableKind::SchemaVersions,
        vec![Cell::U64(1), Cell::U64(1), Cell::U64(5)],
    ));

    // Repeated reads agree while each owns its decoded result.
    let snapshots = tx.visible_snapshots().await.unwrap();
    for _ in 0..3 {
        assert_eq!(tx.visible_snapshots().await.unwrap(), snapshots);
        assert_eq!(
            tx.visible_schema_version_records().await.unwrap(),
            vec![(5, 1, 1)]
        );
    }

    assert_eq!(
        events.count(
            "scanned committed snapshots for staged transaction",
            &transaction_id
        ),
        4
    );
    assert_eq!(
        events.count(
            "scanned committed schema versions for staged transaction",
            &transaction_id
        ),
        3
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// An overlaid row is removed and re-appended, so a key restaged after
/// another one follows it — the order a projection is served in.
#[tokio::test]
async fn restaging_a_key_moves_it_behind_the_keys_staged_since() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    for column_id in [10, 11, 12] {
        tx.stage(insert_row(
            TableKind::TableColumnStats,
            table_column_stats_row(1, column_id, "a"),
        ));
    }
    let ids = |rows: &[proto::TableColumnStatsValue]| {
        rows.iter().map(|r| r.column_id).collect::<Vec<_>>()
    };
    assert_eq!(
        ids(&tx.visible_table_column_stats().await.unwrap()),
        vec![10, 11, 12]
    );

    // Restaging 10 puts it last; deleting 11 and restaging it puts it
    // after 10, not back where it began.
    tx.stage(insert_row(
        TableKind::TableColumnStats,
        table_column_stats_row(1, 10, "a2"),
    ));
    tx.stage(RowOperation::Delete {
        table: TableKind::TableColumnStats,
        cells: vec![Cell::U64(1), Cell::U64(11)],
    });
    tx.stage(insert_row(
        TableKind::TableColumnStats,
        table_column_stats_row(1, 11, "b2"),
    ));
    assert_eq!(
        ids(&tx.visible_table_column_stats().await.unwrap()),
        vec![12, 10, 11]
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// A malformed staged row (wrong cell count) fails loudly as
/// `Corruption` rather than panicking or silently truncating.
#[tokio::test]
async fn malformed_row_is_corruption_not_a_panic() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    // A schema delete names the schema and the version's end snapshot;
    // this one stops short.
    tx.stage(RowOperation::Delete {
        table: TableKind::Schema,
        cells: vec![Cell::U64(1)],
    });
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Corruption(_)), "{err:?}");
}

/// The schema-only Arrow IPC stream stored once per inline schema
/// version, matching what the extension's encoder produces.
pub(super) fn inline_schema_ipc(schema: &arrow::datatypes::Schema) -> Vec<u8> {
    let mut buffer = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buffer, schema).unwrap();
        writer.finish().unwrap();
    }
    buffer
}

/// One inline chunk body: a little-endian `u32` message length, the
/// record-batch message, then the arrow data buffers.
fn inline_body(batch: &arrow::array::RecordBatch) -> Vec<u8> {
    use arrow::ipc::writer::{
        DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
    };

    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let options = IpcWriteOptions::default();
    let mut context = IpcWriteContext::default();
    let (dictionaries, encoded) = generator
        .encode(batch, &mut tracker, &options, &mut context)
        .unwrap();
    assert!(dictionaries.is_empty(), "test bodies carry no dictionaries");

    let mut buffer = Vec::new();
    buffer.extend_from_slice(
        &u32::try_from(encoded.ipc_message.len())
            .unwrap()
            .to_le_bytes(),
    );
    buffer.extend_from_slice(&encoded.ipc_message);
    buffer.extend_from_slice(&encoded.arrow_data);
    buffer
}

/// A one-column `BIGINT` batch, the shape the inline index tests insert.
fn bigint_batch(values: &[i64]) -> (arrow::datatypes::Schema, arrow::array::RecordBatch) {
    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };

    let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .unwrap();
    (schema, batch)
}

/// A single-`BIGINT`-column batch whose `None`s are SQL NULL.
fn nullable_bigint_batch(
    values: &[Option<i64>],
) -> (arrow::datatypes::Schema, arrow::array::RecordBatch) {
    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };

    let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .unwrap();
    (schema, batch)
}

/// A nullable `BIGINT` column.
fn bigint_column(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        column_type: "BIGINT".to_string(),
        nulls_allowed: true,
        ..Default::default()
    }
}

/// Creates table `t` (id 1) under `main` with one `BIGINT` column `a`
/// (id 1).
async fn seed_bigint_table(catalog: &Catalog) -> TableId {
    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("a")])
                .await?;
            *created.lock().unwrap() = Some(table);
            Ok(())
        })
        .await
        .unwrap();
    created.into_inner().unwrap().unwrap()
}

/// Creates an equality index `by_a` over column 1 of `table`.
async fn create_index_on_a(catalog: &Catalog, table: TableId, unique: bool) -> u64 {
    let index = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let id = tx
                .create_index(
                    table,
                    &IndexDef {
                        name: "by_a".into(),
                        columns: vec![crate::catalog::ColumnId::new(1)],
                        unique,
                    },
                )
                .await?;
            *index.lock().unwrap() = Some(id);
            Ok(())
        })
        .await
        .unwrap();
    index.into_inner().unwrap().unwrap().get()
}

/// Creates table 1 with one `BIGINT` column and an equality index over
/// it, returning the catalog and the index id.
async fn catalog_with_indexed_inline_table(unique: bool) -> (Catalog, u64) {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let index = create_index_on_a(&catalog, table, unique).await;
    (catalog, index)
}

/// Every stored entry key of one index, in scan order.
async fn index_entry_keys(catalog: &Catalog, unique: bool, index_id: u64) -> Vec<Vec<u8>> {
    use crate::store::key::{IndexKind, index_index_prefix};

    let kind = if unique {
        IndexKind::Unique
    } else {
        IndexKind::Multi
    };
    let tx = catalog.begin_write_tx().unwrap();
    let mut iter = ReadHandle::Tx(&tx)
        .scan_prefix(
            index_index_prefix(kind, index_id),
            ..,
            crate::store::handle::ScanShape::wide().reuse_only(),
        )
        .await
        .unwrap();
    let mut keys = Vec::new();
    while let Some(entry) = iter.next().await.unwrap() {
        keys.push(entry.key.to_vec());
    }
    tx.rollback();
    keys
}

/// The stored entry count for one index.
async fn index_entry_count(catalog: &Catalog, unique: bool, index_id: u64) -> usize {
    index_entry_keys(catalog, unique, index_id).await.len()
}

/// One inline chunk of `values` under schema version 0.
fn bigint_chunk(values: &[i64]) -> InlineChunk {
    let (schema, batch) = bigint_batch(values);
    InlineChunk {
        schema_version: 0,
        arrow_schema: inline_schema_ipc(&schema),
        arrow_body: inline_body(&batch),
        row_count: u64::try_from(values.len()).unwrap(),
    }
}

/// Inlines one chunk of `values` into table 1 at `row_id_start`, in a
/// commit of its own.
async fn inline_insert(catalog: &Catalog, row_id_start: u64, values: &[i64]) -> SnapshotId {
    let chunk = bigint_chunk(values);
    catalog
        .commit(async |tx| {
            tx.inline_insert_at(TableId::new(1), &chunk, row_id_start)
                .await
                .map(|_| ())
        })
        .await
        .unwrap()
}

/// Tombstones one inlined row of table 1 in its own commit.
async fn inline_row_delete(catalog: &Catalog, row_id: u64) -> Result<SnapshotId> {
    catalog
        .commit(async |tx| tx.inline_delete(TableId::new(1), row_id).await)
        .await
}

/// Updates one inlined row the way DuckLake does: a tombstone and a
/// re-insert under the same `row_id` in one commit.
async fn inline_update(catalog: &Catalog, row_id: u64, value: i64) -> Result<()> {
    let chunk = bigint_chunk(&[value]);
    catalog
        .commit(async |tx| {
            tx.inline_delete(TableId::new(1), row_id).await?;
            tx.inline_insert_at(TableId::new(1), &chunk, row_id).await?;
            Ok(())
        })
        .await
        .map(|_| ())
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
        tx.delete(super::inline::chunk_range_key(1, row_id_end, operation).unwrap())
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

    let first_decodes = crate::data_file::inline_batch_decode_count(FIRST_ROW);
    let second_decodes = crate::data_file::inline_batch_decode_count(SECOND_ROW);
    inline_row_delete(&catalog, FIRST_ROW).await.unwrap();

    assert_eq!(
        crate::data_file::inline_batch_decode_count(FIRST_ROW) - first_decodes,
        1,
        "the chunk holding the deleted row is decoded"
    );
    assert_eq!(
        crate::data_file::inline_batch_decode_count(SECOND_ROW) - second_decodes,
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

    use crate::data_file::{inline_batch_decode_count, inline_schema_decode_count};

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

#[derive(Clone, Copy)]
struct ParquetSize {
    file: u64,
    footer: u64,
}

impl ParquetSize {
    const fn recorded(file: u64, footer: u64) -> Self {
        Self { file, footer }
    }
}

/// Writes `batch` to `path` and returns the two sizes DuckLake records.
async fn write_parquet(
    store: &InMemory,
    path: &str,
    batch: &arrow::array::RecordBatch,
) -> ParquetSize {
    use object_store::ObjectStoreExt;

    let mut buffer = Vec::new();
    {
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }
    let footer_offset = buffer.len() - 8;
    let footer = u64::from(u32::from_le_bytes(
        buffer[footer_offset..footer_offset + 4].try_into().unwrap(),
    ));
    let file = u64::try_from(buffer.len()).unwrap();
    store
        .put(&object_store::path::Path::from(path), buffer.into())
        .await
        .unwrap();
    ParquetSize { file, footer }
}

/// Registers a file of `record_count` rows at `path` on table 1 under
/// `placeholder`.
fn data_file_operation(
    placeholder: u64,
    path: &str,
    record_count: u64,
    size: ParquetSize,
) -> RequestOperation {
    RequestOperation::RegisterDataFile {
        placeholder: Placeholder::new(placeholder),
        table: ObjectRef::Existing(TableId::new(1)),
        file: parquet_file(path, record_count, size),
        mapping: None,
        column_refs: Vec::new(),
    }
}

/// Registers a delete file at `path` naming `delete_count` positions of
/// `target`, a data file of table 1, under `placeholder`.
fn delete_file_operation(
    placeholder: u64,
    path: &str,
    target: DataFileId,
    delete_count: u64,
    size: ParquetSize,
) -> RequestOperation {
    RequestOperation::RegisterDeleteFile {
        placeholder: Placeholder::new(placeholder),
        table: ObjectRef::Existing(TableId::new(1)),
        data_file: ObjectRef::Existing(target),
        file: parquet_delete_file(path, target, delete_count, size),
        replacing: None,
    }
}

/// The data files `receipt` created, in placeholder order.
fn created_data_files(receipt: &CommitReceipt) -> Vec<DataFileId> {
    let mut created: Vec<(u64, DataFileId)> = receipt
        .created
        .iter()
        .filter_map(|(placeholder, id)| match id {
            CreatedId::DataFile(id) => Some((placeholder.get(), *id)),
            _ => None,
        })
        .collect();
    created.sort_unstable_by_key(|(placeholder, _)| *placeholder);
    created.into_iter().map(|(_, id)| id).collect()
}

/// A `DataFile` of `record_count` rows at `path` under the table's
/// location, with the sizes DuckLake records.
fn parquet_file(path: &str, record_count: u64, size: ParquetSize) -> DataFile {
    DataFile {
        path: path.to_string(),
        path_is_relative: true,
        file_format: "parquet".to_string(),
        record_count,
        file_size_bytes: size.file,
        footer_size: size.footer,
        encryption_key: None,
        partition_values: Vec::new(),
        column_stats: Vec::new(),
    }
}

/// A `DeleteFile` at `path` naming `delete_count` positions of `data_file`.
fn parquet_delete_file(
    path: &str,
    data_file: DataFileId,
    delete_count: u64,
    size: ParquetSize,
) -> DeleteFile {
    DeleteFile {
        data_file_id: data_file,
        path: path.to_string(),
        path_is_relative: true,
        format: "parquet".to_string(),
        delete_count,
        file_size_bytes: size.file,
        footer_size: size.footer,
        encryption_key: None,
    }
}

/// Commits `operations` as one request against the head, reading the
/// files they name from `data_store`.
async fn request_with_store(
    catalog: &Catalog,
    data_store: DataStore,
    operations: Vec<RequestOperation>,
) -> Result<CommitReceipt> {
    let baseline = catalog.materialized().await?.current_snapshot().id;
    catalog
        .commit_request_with_data_store(
            &CommitRequest {
                baseline,
                operations,
            },
            data_store,
            "",
        )
        .await
}

/// Registers the Parquet file `path`, read from `store`, on the indexed
/// table, returning the id it was allocated.
async fn register_data_file_request(
    catalog: &Catalog,
    store: Arc<dyn ObjectStore>,
    path: &str,
    record_count: u64,
    size: ParquetSize,
) -> DataFileId {
    let receipt = request_with_store(
        catalog,
        DataStore::new(store),
        vec![data_file_operation(1, path, record_count, size)],
    )
    .await
    .unwrap();
    created_data_files(&receipt)[0]
}

/// Registers a Parquet data file of `values` as `data.parquet` on the
/// indexed table, returning the store it lives on and its id.
async fn register_indexed_data_file(
    catalog: &Catalog,
    values: &[i64],
) -> (Arc<InMemory>, DataFileId) {
    let store = Arc::new(InMemory::new());
    let (_, batch) = bigint_batch(values);
    // `main/` and `t/` are the seeded schema and table path prefixes.
    let size = write_parquet(&store, "main/t/data.parquet", &batch).await;
    let rows = u64::try_from(values.len()).unwrap();

    let data_file =
        register_data_file_request(catalog, store.clone(), "data.parquet", rows, size).await;
    (store, data_file)
}

/// As [`catalog_with_indexed_inline_table`], with the index under deferred
/// maintenance.
async fn catalog_with_deferred_indexed_table() -> (Catalog, u64) {
    use crate::catalog::IndexMaintenance;

    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;

    let index = std::cell::Cell::new(None);
    catalog
        .commit_materialized(|tx| {
            let id = tx.create_index_ordered_with_maintenance(
                table,
                &IndexDef {
                    name: "by_a".into(),
                    columns: vec![crate::catalog::ColumnId::new(1)],
                    unique: false,
                },
                &[],
                IndexMaintenance::Deferred,
                &[],
            )?;
            index.set(Some(id));
            Ok(())
        })
        .await
        .unwrap();

    (catalog, index.get().unwrap().get())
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
    let db_tx = catalog.begin_write_tx().unwrap();
    let tx = StagedTransaction::begin_detached(catalog, db_tx);
    let stats = tx.visible_file_column_stats_of(1).await.unwrap();
    tx.rollback();
    stats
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

/// Registers a file of ten rows at `path` on `table`.
async fn register_file(catalog: &Catalog, table: TableId, path: &str) -> DataFileId {
    let registered = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let id = tx
                .register_data_file(
                    table,
                    parquet_file(path, 10, ParquetSize::recorded(1024, 64)),
                )
                .await?;
            *registered.lock().unwrap() = Some(id);
            Ok(())
        })
        .await
        .unwrap();
    registered.into_inner().unwrap().unwrap()
}

/// The inlined file-deletes of `table`, as `(data_file_id, row_id)`.
async fn inlined_file_deletes(catalog: &Catalog, table: TableId) -> Vec<(u64, u64)> {
    crate::ffi_support::inline::inline_file_deletes(catalog, table.get())
        .await
        .unwrap()
        .into_iter()
        .map(|(data_file_id, row_id, _)| (data_file_id, row_id))
        .collect()
}

/// Whether `ducklake_inlined_delete_<table>` resolves.
async fn inlined_delete_table_exists(catalog: &Catalog, table: TableId) -> bool {
    crate::ffi_support::inline::inline_file_delete_table_exists(catalog, table.get())
        .await
        .unwrap()
}

/// Hard-deleting a data file's catalog row drops the inlined deletions
/// targeting it.
///
/// A merge subsumes its sources' whole visibility history into the
/// backdated replacement and then hard-deletes their rows, current and
/// history alike — so nothing can ever read those files again, and an
/// inlined deletion against one is unreachable. Left behind, it would be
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

    // A maintenance commit hard-pruning the first file.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut prune = StagedTransaction::begin_detached(&catalog, db_tx);
    prune.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(table.get()), Cell::U64(pruned.get()), Cell::Null],
    });
    prune.commit().await.unwrap();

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

    commit_planner(
        &catalog,
        vec![RowOperation::InlineFileDeleteTableDrop {
            table_id: table.get(),
        }],
    )
    .await
    .unwrap();
    assert!(
        !inlined_delete_table_exists(&catalog, table).await,
        "dropping the table takes its inlined-deletion table with it"
    );
    catalog.close().await.unwrap();
}

/// Backfill over a table holding a per-row-id file derives its entries
/// under the embedded ids.
#[tokio::test]
async fn backfill_derives_per_row_id_file_entries_under_embedded_ids() {
    use crate::catalog::{ColumnId, TableId};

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
    use crate::catalog::{ColumnId, TableId};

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
    use crate::catalog::ColumnId;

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
    use crate::catalog::{ColumnId, TableId};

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
    use crate::catalog::ColumnId;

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

/// Commits planner operations head-preserving, in a transaction of their
/// own.
async fn commit_planner(catalog: &Catalog, operations: Vec<RowOperation>) -> Result<SnapshotId> {
    let mut tx = StagedTransaction::begin_at_head(catalog).await?;
    for operation in operations {
        tx.try_stage(operation)?;
    }
    tx.commit().await
}

/// Registers `arrow_schema` as `table`'s inline schema at `schema_version`.
async fn register_inline_schema(
    catalog: &Catalog,
    table: TableId,
    schema_version: u64,
    arrow_schema: &[u8],
) {
    catalog
        .commit(async |tx| {
            tx.register_inline_table(table, schema_version, arrow_schema)
                .await
        })
        .await
        .unwrap();
}

/// `InlineSchemaDrop` marks only the named schema version dropped,
/// retaining its `inline/schema` record and leaving a different schema
/// version's record (and its chunks) untouched — the scoped cleanup a
/// superseded-inlined-table flush needs.
#[tokio::test]
async fn an_inline_schema_drop_marks_only_the_named_schema_version() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema-v0").await?;
            tx.register_inline_table(table, 1, b"schema-v1").await?;
            tx.inline_insert(
                table,
                &InlineChunk {
                    schema_version: 1,
                    arrow_schema: b"schema-v1".to_vec(),
                    arrow_body: b"chunk".to_vec(),
                    row_count: 1,
                },
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    commit_planner(
        &catalog,
        vec![RowOperation::InlineSchemaDrop {
            table_id: table.get(),
            schema_version: 0,
        }],
    )
    .await
    .unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let dropped = store_inline::scan_inline_dropped_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let chunks = store_inline::scan_inline_chunks(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    assert_eq!(
        schemas,
        vec![
            (
                0,
                proto::InlineSchemaValue {
                    arrow_schema: b"schema-v0".to_vec().into(),
                    same_as_version: None,
                }
            ),
            (
                1,
                proto::InlineSchemaValue {
                    arrow_schema: b"schema-v1".to_vec().into(),
                    same_as_version: None,
                }
            )
        ],
        "a dropped version's columns stay resolvable"
    );
    assert_eq!(dropped, vec![0]);
    assert_eq!(chunks.len(), 1, "schema_version 1's chunk must survive");
}

/// Registering an inline table at a version that was dropped re-registers
/// it: the drop marker goes with the same batch, so a version is never
/// both registered and marked.
#[tokio::test]
async fn re_registering_an_inline_table_at_a_dropped_version_clears_its_marker() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    register_inline_schema(&catalog, table, 0, b"schema-v0").await;
    commit_planner(
        &catalog,
        vec![RowOperation::InlineSchemaDrop {
            table_id: table.get(),
            schema_version: 0,
        }],
    )
    .await
    .unwrap();

    register_inline_schema(&catalog, table, 0, b"schema-v0").await;

    let tx = catalog.begin_write_tx().unwrap();
    let dropped = store_inline::scan_inline_dropped_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    assert!(dropped.is_empty());
}

/// The collapse decision, over the record shapes a table can hold. A
/// duplicate collapses; unique bytes, a record that is already a
/// reference, and a record another reference resolves through do not.
#[test]
fn a_schema_version_collapses_only_onto_an_unreferenced_twin() {
    fn bytes(arrow_schema: &[u8]) -> proto::InlineSchemaValue {
        proto::InlineSchemaValue {
            arrow_schema: arrow_schema.to_vec().into(),
            same_as_version: None,
        }
    }
    fn reference(same_as_version: u64) -> proto::InlineSchemaValue {
        proto::InlineSchemaValue {
            arrow_schema: bytes::Bytes::new(),
            same_as_version: Some(same_as_version),
        }
    }

    let twins = [(0, bytes(b"same")), (1, bytes(b"same"))];
    assert_eq!(inline_schema_collapse_target(&twins, 0), Some(1));

    let distinct = [(0, bytes(b"first")), (1, bytes(b"second"))];
    assert_eq!(inline_schema_collapse_target(&distinct, 0), None);

    // Already a reference: collapsing again would chain.
    let collapsed = [(0, reference(1)), (1, bytes(b"same"))];
    assert_eq!(inline_schema_collapse_target(&collapsed, 0), None);

    // Version 1 is what version 0 resolves through, so its bytes stay
    // even though version 2 carries the same ones.
    let referenced = [(0, reference(1)), (1, bytes(b"same")), (2, bytes(b"same"))];
    assert_eq!(inline_schema_collapse_target(&referenced, 1), None);

    assert_eq!(inline_schema_collapse_target(&twins, 9), None);
}

/// Collapsing a duplicate schema keeps the format at its existing floor.
#[tokio::test]
async fn a_collapsing_deregistration_preserves_the_format_floor() {
    for (versions, collapses) in [
        ([(0u64, b"same".as_slice()), (1, b"same".as_slice())], true),
        ([(0, b"first".as_slice()), (1, b"second".as_slice())], false),
    ] {
        let catalog = open().await;
        let table = seed_bigint_table(&catalog).await;
        for (schema_version, arrow_schema) in versions {
            register_inline_schema(&catalog, table, schema_version, arrow_schema).await;
        }

        commit_planner(
            &catalog,
            vec![RowOperation::InlineSchemaDrop {
                table_id: table.get(),
                schema_version: 0,
            }],
        )
        .await
        .unwrap();

        let tx = catalog.begin_write_tx().unwrap();
        let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
            .await
            .unwrap();
        let format = crate::store::read::read_format(ReadHandle::Tx(&tx))
            .await
            .unwrap()
            .map_or(crate::transaction::commit::FORMAT_VERSION, |stamp| {
                stamp.format_version
            });
        tx.rollback();

        assert_eq!(schemas[0].1.same_as_version.is_some(), collapses);
        assert_eq!(
            format,
            crate::transaction::commit::MAX_FORMAT_VERSION,
            "a schema reference must not lower the current format"
        );
    }
}

/// A collapsed version still resolves to the bytes it was registered
/// with: the reference is a storage shape, not a change of answer.
#[tokio::test]
async fn a_collapsed_version_still_resolves_to_its_bytes() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    for schema_version in [0, 1] {
        register_inline_schema(&catalog, table, schema_version, b"same").await;
    }

    commit_planner(
        &catalog,
        vec![RowOperation::InlineSchemaDrop {
            table_id: table.get(),
            schema_version: 0,
        }],
    )
    .await
    .unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let resolved = store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();

    assert_eq!(schemas[0].1.same_as_version, Some(1));
    assert!(schemas[0].1.arrow_schema.is_empty());
    assert_eq!(
        resolved,
        vec![
            (0, bytes::Bytes::from_static(b"same")),
            (1, bytes::Bytes::from_static(b"same"))
        ]
    );
}

/// A `ducklake_view_column_tag` row decodes to its view and the tag it
/// carries, keyed within the view by column name rather than a column id.
#[test]
fn a_view_column_tag_row_decodes_to_its_view_and_tag() {
    let cells = vec![
        Cell::U64(7),
        Cell::Str("amount".into()),
        Cell::U64(3),
        Cell::Null,
        Cell::Str("unit".into()),
        Cell::Str("cents".into()),
    ];

    let (view_id, tag) = decode::decode_view_column_tag_row(&cells).unwrap();

    assert_eq!(view_id, 7);
    assert_eq!(tag.column_name, "amount");
    assert_eq!(tag.begin_snapshot, 3);
    assert_eq!(tag.end_snapshot, None);
    assert_eq!((tag.key.as_str(), tag.value.as_str()), ("unit", "cents"));
}

/// Every column catalog version 1.1 appends decodes whether the
/// writer sends it or not, so one build serves a writer on either version.
#[test]
fn appended_catalog_columns_decode_from_either_writer() {
    let delete_cells = delete_file_row(4, 1, 3, 1);
    let without = decode::decode_delete_file(&delete_cells).unwrap();
    assert_eq!(without.row_group_count, None);
    let mut appended = delete_cells;
    appended.push(Cell::U64(5));
    assert_eq!(
        decode::decode_delete_file(&appended)
            .unwrap()
            .row_group_count,
        Some(5)
    );

    let stats_cells = file_column_stats_row(3, 1, 0, "1", "9");
    let without = decode::decode_file_column_stats(&stats_cells).unwrap();
    assert_eq!((without.min_is_exact, without.max_is_exact), (None, None));
    let mut appended = stats_cells;
    appended.push(Cell::Bool(true));
    appended.push(Cell::Bool(false));
    let with = decode::decode_file_column_stats(&appended).unwrap();
    assert_eq!(
        (with.min_is_exact, with.max_is_exact),
        (Some(true), Some(false))
    );
}

/// DuckLake leaves `value_count` and `null_count` null for a column whose
/// null and value counts it does not have, so both decode as absent rather
/// than as a count of zero.
#[test]
fn file_column_stats_without_counts_decode_as_absent() {
    let mut cells = file_column_stats_row(3, 1, 0, "1", "9");
    cells[4] = Cell::Null;
    cells[5] = Cell::Null;

    let decoded = decode::decode_file_column_stats(&cells).unwrap();

    assert_eq!((decoded.value_count, decoded.null_count), (None, None));
}

/// A writer on catalog version 1.0 omits `row_group_count`; one on
/// 1.1 appends it. Both shapes decode, and only the later one carries
/// a count.
#[test]
fn a_data_file_row_decodes_with_or_without_its_row_group_count() {
    let without = decode::decode_data_file(&data_file_row(3, 1, 1)).unwrap();
    assert_eq!(without.row_group_count, None);

    let mut appended = data_file_row(3, 1, 1);
    appended.push(Cell::U64(7));
    let with = decode::decode_data_file(&appended).unwrap();
    assert_eq!(with.row_group_count, Some(7));

    // Appending the column leaves every earlier one where it was.
    assert_eq!(with.data_file_id, without.data_file_id);
    assert_eq!(with.footer_size, without.footer_size);
    assert_eq!(with.path, without.path);
}

/// Creates table `t` under `main` with one `BIGINT` column `a`, returning
/// the table and the column.
async fn seed_table(catalog: &Catalog) -> (TableId, crate::catalog::ColumnId) {
    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("a")])
                .await?;
            let column = tx.columns_of(table).await?[0].id;
            *created.lock().unwrap() = Some((table, column));
            Ok(())
        })
        .await
        .unwrap();
    created.into_inner().unwrap().unwrap()
}

/// A staged `ducklake_view_column_tag` row is visible to the transaction
/// that staged it. DuckLake re-reads this table after staging its own
/// writes, so committed-only state would make it re-author them.
#[tokio::test]
async fn staged_view_column_tags_are_visible_to_their_own_transaction() {
    let catalog = open().await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    assert!(
        tx.visible_view_column_tags().await.unwrap().is_empty(),
        "nothing staged, nothing committed"
    );

    tx.stage(insert_row(
        TableKind::ViewColumnTag,
        vec![
            Cell::U64(7),
            Cell::Str("amount".into()),
            Cell::U64(3),
            Cell::Null,
            Cell::Str("unit".into()),
            Cell::Str("cents".into()),
        ],
    ));

    let rows = tx.visible_view_column_tags().await.unwrap();
    assert_eq!(rows.len(), 1, "the staged row is visible before any commit");
    let (view_id, tag) = &rows[0];
    assert_eq!((*view_id, tag.column_name.as_str()), (7, "amount"));
    assert_eq!((tag.key.as_str(), tag.value.as_str()), ("unit", "cents"));

    tx.rollback();
    catalog.close().await.unwrap();
}

/// A column tag rides its column's record without opening a column
/// version: after tagging, the column still has exactly one row on the
/// dump surface, dated to its creation.
#[tokio::test]
async fn column_tags_ride_the_column_record_without_a_version_transition() {
    let catalog = open().await;
    let (table, column) = seed_table(&catalog).await;
    let created = catalog.materialized().await.unwrap().current_snapshot().id;

    catalog
        .commit(async |tx| {
            tx.set_column_tag(table, column, "comment", "col comment")
                .await
        })
        .await
        .unwrap();

    let columns = crate::ffi_support::dump_columns(&catalog).await.unwrap();
    let rows: Vec<_> = columns
        .iter()
        .filter(|c| c.table_id == table.get() && c.column_id == column.get())
        .collect();
    assert_eq!(rows.len(), 1, "a tag change must not mint a column version");
    assert_eq!(rows[0].begin_snapshot, created.get());
    assert!(rows[0].end_snapshot.is_none());
    assert_eq!(rows[0].tags.len(), 1);
    assert_eq!(rows[0].tags[0].value, "col comment");
    catalog.close().await.unwrap();
}

/// A column version transition (rename) carries the prior version's tag
/// entries onto the new current record.
#[tokio::test]
async fn column_alter_carries_tags_forward() {
    let catalog = open().await;
    let (table, column) = seed_table(&catalog).await;

    catalog
        .commit(async |tx| tx.set_column_tag(table, column, "comment", "kept").await)
        .await
        .unwrap();
    catalog
        .commit(async |tx| tx.rename_column(table, column, "renamed").await)
        .await
        .unwrap();

    let head = catalog.materialized().await.unwrap();
    let renamed = &head.columns[&table.get()][&column.get()];
    assert_eq!(renamed.column_name, "renamed");
    assert_eq!(renamed.tags.len(), 1);
    assert_eq!(renamed.tags[0].value, "kept");
    catalog.close().await.unwrap();
}

/// The fixture the expiry tests prune: a table whose one data file,
/// registered with the table at `created`, was dropped at `dropped`.
struct ExpiredFile {
    table: TableId,
    file: DataFileId,
    created: SnapshotId,
    dropped: SnapshotId,
}

/// Creates `t` with one `BIGINT` column `a` and registers `data.parquet`
/// (ten rows, with statistics on `a`) in the same commit, then drops the
/// file in the next — leaving one dead history row.
async fn seed_expired_file(catalog: &Catalog) -> ExpiredFile {
    let registered = Mutex::new(None);
    let created = catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("a")])
                .await?;
            let column = tx.columns_of(table).await?[0].id;
            let mut file = parquet_file("data.parquet", 10, ParquetSize::recorded(1024, 64));
            file.column_stats.push(crate::catalog::FileColumnStats {
                column_id: column,
                column_size_bytes: 64,
                value_count: Some(10),
                null_count: Some(0),
                min_value: Some("0".to_string()),
                max_value: Some("9".to_string()),
                contains_nan: None,
                extra_stats: None,
                variant_stats: Vec::new(),
            });
            let file = tx.register_data_file(table, file).await?;
            *registered.lock().unwrap() = Some((table, file));
            Ok(())
        })
        .await
        .unwrap();
    let (table, file) = registered.into_inner().unwrap().unwrap();

    let dropped = catalog
        .commit(async |tx| tx.drop_data_file(table, file).await)
        .await
        .unwrap();

    ExpiredFile {
        table,
        file,
        created,
        dropped,
    }
}

/// The expiry cascade's staged shape: delete a dead snapshot, prune
/// the history row it alone saw, and schedule the file's bytes — all
/// in one head-preserving maintenance commit.
#[tokio::test]
async fn expiry_prunes_history_and_schedules_files_without_advancing_head() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(seed.created.get())],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::SnapshotChanges,
        cells: vec![Cell::U64(seed.created.get())],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![
            Cell::U64(seed.table.get()),
            Cell::U64(seed.file.get()),
            Cell::U64(seed.dropped.get()),
        ],
    });
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(seed.file.get()),
            Cell::Str("f9.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    let id = tx.commit().await.unwrap();
    assert_eq!(id, seed.dropped, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, seed.dropped);
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, seed.file.get());
    assert_eq!(schedule[0].path, "f9.parquet");
    assert_eq!(
        schedule[0].schedule_start,
        crate::catalog::Timestamp::from_micros(1_000),
        "the staged instant reaches the projection unchanged"
    );

    // The dead snapshot no longer resolves — below head with its record
    // reclaimed, so `SnapshotExpired`, not a plain miss; the survivor
    // resolves, and the pruned history row is gone from the dump surface.
    let expired = catalog.materialized_at(seed.created).await.unwrap_err();
    assert!(matches!(expired, Error::SnapshotExpired(_)), "{expired}");
    let surviving = catalog.materialized_at(seed.dropped).await.unwrap();
    assert!(surviving.data_files_of(seed.table).is_empty());
    let files = crate::ffi_support::dump_data_files(&catalog).await.unwrap();
    assert!(files.is_empty(), "history row must be pruned: {files:?}");

    catalog.close().await.unwrap();
}

/// The statistics sweep reclaims each orphan exactly once, and the writer's
/// own view shrinks by what it took.
///
/// The sweep writes outside the commit protocol: no snapshot, no head
/// stamp, so nothing folds its deletes into the projections a warm writer
/// serves from. Left standing, those projections hand every later pass the
/// same victims — the reclaimed count then measures one pass's work
/// forever, and the memory the sweep exists to free is never released.
#[tokio::test]
async fn the_file_stats_sweep_reclaims_each_orphan_once() {
    use crate::catalog::MaintenanceRequest;

    let catalog = open().await;

    // A file registered with statistics, then dropped into history.
    let seed = seed_expired_file(&catalog).await;

    // Prune the history row the file was still resolvable through, which is
    // what leaves its statistics orphaned.
    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(seed.created.get())],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::SnapshotChanges,
        cells: vec![Cell::U64(seed.created.get())],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![
            Cell::U64(seed.table.get()),
            Cell::U64(seed.file.get()),
            Cell::U64(seed.dropped.get()),
        ],
    });
    tx.commit().await.unwrap();

    let first = catalog
        .maintain(MaintenanceRequest::default())
        .await
        .unwrap();
    assert_eq!(first.file_column_stats_reclaimed, 1);

    assert!(
        catalog
            .materialized()
            .await
            .unwrap()
            .file_column_stats
            .get(&seed.table.get())
            .is_none_or(imbl::OrdMap::is_empty),
        "the reclaimed row must be gone from the view the writer serves"
    );

    let second = catalog
        .maintain(MaintenanceRequest::default())
        .await
        .unwrap();
    assert_eq!(
        second.file_column_stats_reclaimed, 0,
        "a second pass has nothing left to reclaim"
    );

    catalog.close().await.unwrap();
}

/// Cleanup's staged shape: after DuckDB deletes the bytes, the
/// schedule row is forgotten in a head-preserving commit.
#[tokio::test]
async fn cleanup_forgets_the_schedule() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(seed.file.get()),
            Cell::Str("f9.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    tx.commit().await.unwrap();

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(RowOperation::Delete {
        table: TableKind::FilesScheduledForDeletion,
        cells: vec![Cell::U64(seed.file.get())],
    });
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    assert!(head.scheduled_deletions().is_empty());
    assert_eq!(head.current_snapshot().id, seed.dropped);
    catalog.close().await.unwrap();
}

/// The head snapshot can never be expired.
#[tokio::test]
async fn deleting_the_head_snapshot_is_rejected() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(seed.dropped.get())],
    });
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    catalog.close().await.unwrap();
}

/// A commit that mutates entities without minting a snapshot is not a
/// maintenance commit — it is a malformed write.
#[tokio::test]
async fn maintenance_commit_rejects_entity_inserts() {
    let catalog = open().await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    catalog.close().await.unwrap();
}

/// A file-stat insert is versioned state, which a maintenance commit may
/// not write, even against a registered file.
#[tokio::test]
async fn maintenance_commit_rejects_file_stats_inserts() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(insert_row(
        TableKind::FileColumnStats,
        file_column_stats_row(seed.file.get(), seed.table.get(), 1, "0", "9"),
    ));
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");

    catalog.close().await.unwrap();
}

/// Merging a partitioned table takes the sources' partition values with
/// their rows: the `ducklake_file_partition_value` surface carries only
/// the output's.
#[tokio::test]
async fn a_merge_on_a_partitioned_table_drops_the_sources_partition_values() {
    let catalog = open().await;

    let seeded = Mutex::new(None);
    let registered = catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("part_key")])
                .await?;
            let column = tx.columns_of(table).await?[0].id;
            tx.set_partitioning(
                table,
                &[crate::catalog::PartitionColumnDef {
                    column,
                    transform: "identity".to_string(),
                }],
            )
            .await?;
            let mut file = parquet_file("source.parquet", 10, ParquetSize::recorded(1024, 64));
            file.partition_values.push("7".to_string());
            let source = tx.register_data_file(table, file).await?;
            *seeded.lock().unwrap() = Some((table, source));
            Ok(())
        })
        .await
        .unwrap();
    let (table, source) = seeded.into_inner().unwrap().unwrap();

    let merged = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let mut file = parquet_file("merged.parquet", 10, ParquetSize::recorded(1024, 64));
            file.partition_values.push("7".to_string());
            let outputs = tx
                .merge_data_files(
                    table,
                    &[MergedSource {
                        id: source,
                        path: "source.parquet".to_string(),
                        path_is_relative: true,
                    }],
                    &[FlushedDataFile {
                        file,
                        row_id_start: 0,
                        begin_snapshot: registered,
                        partial_max: None,
                    }],
                )
                .await?;
            *merged.lock().unwrap() = Some(outputs[0]);
            Ok(())
        })
        .await
        .unwrap();
    let merged = merged.into_inner().unwrap().unwrap();

    let values = crate::ffi_support::dump_file_partition_value_rows(&catalog)
        .await
        .unwrap();
    assert_eq!(
        values.len(),
        1,
        "the source's value went with its row: {values:?}"
    );
    assert_eq!(values[0].data_file_id, merged.get());
    assert_eq!(values[0].partition_value, "7");
    let files = crate::ffi_support::dump_data_files(&catalog).await.unwrap();
    assert_eq!(
        files.iter().map(|f| f.data_file_id).collect::<Vec<_>>(),
        vec![merged.get()],
        "the source left no history mirror"
    );
    catalog.close().await.unwrap();
}

/// A parameterless macro implementation of `macro_type`.
fn macro_implementation(sql: &str, macro_type: &str) -> crate::catalog::MacroImplementationDef {
    crate::catalog::MacroImplementationDef {
        dialect: "duckdb".into(),
        sql: sql.into(),
        macro_type: macro_type.into(),
        parameters: Vec::new(),
    }
}

/// A macro needs at least one implementation.
#[tokio::test]
async fn a_macro_without_implementations_is_rejected() {
    let catalog = open().await;
    let err = catalog
        .commit(async |tx| {
            tx.create_macro(SchemaId::new(0), "m", &[]).await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    assert!(err.to_string().contains("implementation"), "{err}");
    catalog.close().await.unwrap();
}

/// Every implementation of one macro carries the same macro type.
#[tokio::test]
async fn mixed_macro_implementation_types_are_rejected() {
    let catalog = open().await;
    let err = catalog
        .commit(async |tx| {
            tx.create_macro(
                SchemaId::new(0),
                "m",
                &[
                    macro_implementation("1", "scalar"),
                    macro_implementation("SELECT 1", "table"),
                ],
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    assert!(err.to_string().contains("macro_type"), "{err}");
    catalog.close().await.unwrap();
}

/// A table `mapped` with columns `payload`, `id` and `region`, and a name
/// mapping over them with `id` nested under `payload` and `region` read
/// from the hive path. Returns the table, the mapping and the snapshot
/// that created them.
async fn seed_mapped_table(catalog: &Catalog) -> (TableId, crate::catalog::MappingId, SnapshotId) {
    let created = Mutex::new(None);
    let snapshot = catalog
        .commit(async |tx| {
            let table = tx
                .create_table(
                    SchemaId::new(0),
                    "mapped",
                    &[
                        bigint_column("payload"),
                        bigint_column("id"),
                        bigint_column("region"),
                    ],
                )
                .await?;
            let columns = tx.columns_of(table).await?;
            let field = |name: &str| {
                columns
                    .iter()
                    .find(|column| column.name == name)
                    .expect("seeded column")
                    .id
                    .get()
            };
            let mapping = tx
                .create_name_mapping(
                    table,
                    &[
                        crate::catalog::NameMappingDef {
                            column_id: 0,
                            source_name: "payload".into(),
                            target_field_id: field("payload"),
                            parent_column: None,
                            is_partition: false,
                        },
                        crate::catalog::NameMappingDef {
                            column_id: 1,
                            source_name: "id".into(),
                            target_field_id: field("id"),
                            parent_column: Some(0),
                            is_partition: false,
                        },
                        crate::catalog::NameMappingDef {
                            column_id: 2,
                            source_name: "region".into(),
                            target_field_id: field("region"),
                            parent_column: None,
                            is_partition: true,
                        },
                    ],
                )
                .await?;
            *created.lock().unwrap() = Some((table, mapping));
            Ok(())
        })
        .await
        .unwrap();
    let (table, mapping) = created.into_inner().unwrap().unwrap();
    (table, mapping, snapshot)
}

/// The staged `DELETE FROM ducklake_column_mapping` of `mapping`, keyed
/// `(mapping_id, table_id)` with no `end_snapshot`, mappings being
/// unversioned.
fn delete_column_mapping(table: TableId, mapping: crate::catalog::MappingId) -> RowOperation {
    RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(mapping.get()), Cell::U64(table.get())],
    }
}

/// A name mapping lands with its entries in order, a file registered
/// through it carries its `mapping_id`, and the record is served at a
/// time-travel target that predates it.
#[tokio::test]
async fn a_name_mapping_lands_and_serves_time_travel() {
    let catalog = open().await;
    let (table, mapping, mapped_at) = seed_mapped_table(&catalog).await;
    let registered = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let file = tx
                .register_data_file_mapped(
                    table,
                    parquet_file("mapped.parquet", 10, ParquetSize::recorded(1024, 64)),
                    Some(mapping),
                )
                .await?;
            *registered.lock().unwrap() = Some(file);
            Ok(())
        })
        .await
        .unwrap();
    let file = registered.into_inner().unwrap().unwrap();

    let head = catalog.materialized().await.unwrap();
    let stored = &head.mappings[&table.get()][&mapping.get()];
    assert_eq!(stored.map_type, "map_by_name");
    assert_eq!(stored.name_mappings.len(), 3);
    assert_eq!(stored.name_mappings[0].source_name, "payload");
    assert_eq!(stored.name_mappings[1].parent_column, Some(0));
    assert!(stored.name_mappings[2].is_partition);
    assert_eq!(
        head.data_files[&table.get()][&file.get()].mapping_id,
        Some(mapping.get())
    );

    // Unversioned: a view from before the file still serves the mapping.
    let past = catalog.materialized_at(mapped_at).await.unwrap();
    assert_eq!(
        past.mappings[&table.get()][&mapping.get()]
            .name_mappings
            .len(),
        3
    );
    assert!(
        past.data_files
            .get(&table.get())
            .is_none_or(|files| !files.contains_key(&file.get())),
        "the file must not predate its registration"
    );
    catalog.close().await.unwrap();
}

/// `ALL` is the wire-decode table: each kind's discriminant is its
/// index, and out-of-range values are refused. The exhaustive match
/// makes adding a variant a compile error here until `ALL` (and the
/// ABI doc) cover it.
#[test]
fn table_kind_wire_order_is_pinned() {
    for (index, kind) in TableKind::ALL.iter().enumerate() {
        assert_eq!(*kind as usize, index, "{kind:?}");
        assert_eq!(TableKind::try_from(*kind as i32), Ok(*kind));
    }
    assert_eq!(TableKind::try_from(28), Err(28));
    assert_eq!(TableKind::try_from(-1), Err(-1));

    for kind in TableKind::ALL {
        match kind {
            TableKind::Snapshot
            | TableKind::SnapshotChanges
            | TableKind::Schema
            | TableKind::Table
            | TableKind::View
            | TableKind::Column
            | TableKind::DataFile
            | TableKind::DeleteFile
            | TableKind::TableStats
            | TableKind::TableColumnStats
            | TableKind::FileColumnStats
            | TableKind::SchemaVersions
            | TableKind::PartitionInfo
            | TableKind::PartitionColumn
            | TableKind::FilePartitionValue
            | TableKind::FileVariantStats
            | TableKind::SortInfo
            | TableKind::SortExpression
            | TableKind::Tag
            | TableKind::ColumnTag
            | TableKind::FilesScheduledForDeletion
            | TableKind::Macro
            | TableKind::MacroImpl
            | TableKind::MacroParameters
            | TableKind::ColumnMapping
            | TableKind::NameMapping
            | TableKind::Metadata
            | TableKind::ViewColumnTag => {}
        }
    }
}

/// A `VARIANT` column's per-path statistics fold into the record of the
/// column they describe rather than becoming entities of their own, and
/// read back verbatim.
#[tokio::test]
async fn a_variant_column_lands_with_its_field_statistics() {
    use crate::catalog::{ColumnId, FileColumnStats, FileVariantStats};

    let catalog = open().await;
    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(
                    SchemaId::new(0),
                    "t",
                    &[ColumnDef {
                        name: "v".to_string(),
                        column_type: "VARIANT".to_string(),
                        nulls_allowed: true,
                        ..Default::default()
                    }],
                )
                .await?;
            *created.lock().unwrap() = Some(table);
            Ok(())
        })
        .await
        .unwrap();
    let table = created.into_inner().unwrap().unwrap();
    let source = register_file(&catalog, table, "data.parquet").await;

    // Registered through a rewrite: the typed verb that carries a file's
    // variant statistics.
    let mut file = parquet_file("rewritten.parquet", 10, ParquetSize::recorded(1024, 64));
    file.column_stats = vec![FileColumnStats {
        column_id: ColumnId::new(1),
        column_size_bytes: 64,
        value_count: Some(2),
        null_count: Some(0),
        min_value: None,
        max_value: None,
        contains_nan: None,
        extra_stats: None,
        variant_stats: ["$.b", "$.a"]
            .map(|path| FileVariantStats {
                variant_path: path.to_string(),
                shredded_type: "BIGINT".to_string(),
                column_size_bytes: 16,
                value_count: Some(2),
                null_count: Some(0),
                min_value: Some("1".to_string()),
                max_value: Some("9".to_string()),
                contains_nan: Some(false),
                extra_stats: None,
            })
            .to_vec(),
    }];
    let rewritten = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let ids = tx
                .rewrite_data_files(
                    table,
                    &[source],
                    &[RewrittenFile {
                        file: file.clone(),
                        row_id_start: None,
                    }],
                )
                .await?;
            *rewritten.lock().unwrap() = Some(ids[0]);
            Ok(())
        })
        .await
        .unwrap();
    let rewritten = rewritten.into_inner().unwrap().unwrap();

    let rows = crate::ffi_support::dump_file_variant_stats_rows(&catalog)
        .await
        .unwrap();
    let paths: Vec<&str> = rows.iter().map(|row| row.variant_path.as_str()).collect();
    assert_eq!(
        paths,
        ["$.b", "$.a"],
        "entries keep the order they were registered in"
    );
    assert!(rows.iter().all(|row| row.data_file_id == rewritten.get()
        && row.table_id == table.get()
        && row.column_id == 1
        && row.shredded_type == "BIGINT"
        && row.min_value.as_deref() == Some("1")));
    catalog.close().await.unwrap();
}

/// Options arrive as `ducklake_metadata` rows and mint no snapshot:
/// DuckLake writes them within its metadata connection, outside the
/// protocol, so the head must not move — while the option itself takes
/// effect. A later row for the same key overwrites it (last write wins),
/// a delete removes it, and a scope is carried through to the record the
/// key names.
///
/// Read back through a separate read-only handle rather than the staging
/// one: `begin_detached` stages against a throwaway projection cache, so
/// the staging handle's own cached view never learns of a commit that
/// leaves the head where it was. A reader opens on the store itself, which
/// is also the stronger claim — the option is durable, not just applied.
#[tokio::test]
async fn staged_option_rows_set_scoped_options_without_minting_a_snapshot() {
    use crate::catalog::{OptionScope, TableId};

    let store = Arc::new(InMemory::new());
    let catalog = Catalog::open(store.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let head_before = catalog
        .materialized()
        .await
        .unwrap()
        .current_snapshot()
        .id
        .get();

    let option_row = |key: &str, value: &str, scope: Option<(&str, u64)>| {
        vec![
            Cell::Str(key.to_string()),
            Cell::Str(value.to_string()),
            scope.map_or(Cell::Null, |(name, _)| Cell::Str(name.to_string())),
            scope.map_or(Cell::Null, |(_, id)| Cell::U64(id)),
        ]
    };
    let option_key_row = |key: &str, scope: Option<(&str, u64)>| {
        vec![
            Cell::Str(key.to_string()),
            scope.map_or(Cell::Null, |(name, _)| Cell::Str(name.to_string())),
            scope.map_or(Cell::Null, |(_, id)| Cell::U64(id)),
        ]
    };
    let stored = |key: &'static str, scope: OptionScope| {
        let store = store.clone();
        async move {
            let reader = Catalog::open_read_only(store, CatalogOptions::default())
                .await
                .unwrap();
            let value = reader.materialized().await.unwrap().option(scope, key);
            reader.close().await.unwrap();
            value
        }
    };

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::Metadata,
        option_row("parquet_compression", "zstd", None),
    ));
    tx.stage(insert_row(
        TableKind::Metadata,
        option_row("parquet_compression", "snappy", Some(("table", 1))),
    ));
    let id = tx.commit().await.unwrap();
    assert_eq!(
        id.get(),
        head_before,
        "an option write mints no snapshot, so the head stands"
    );

    assert_eq!(
        stored("parquet_compression", OptionScope::Global).await,
        Some("zstd".to_string())
    );
    assert_eq!(
        stored("parquet_compression", OptionScope::Table(TableId::new(1))).await,
        Some("snappy".to_string())
    );

    // Last write wins on the same key and scope; a delete removes it.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::Metadata,
        option_row("parquet_compression", "gzip", None),
    ));
    // A delete names the option, not its value: the key cells alone, as
    // every other raw-delete kind carries them.
    tx.stage(RowOperation::Delete {
        table: TableKind::Metadata,
        cells: option_key_row("parquet_compression", Some(("table", 1))),
    });
    assert_eq!(tx.commit().await.unwrap().get(), head_before);

    assert_eq!(
        stored("parquet_compression", OptionScope::Global).await,
        Some("gzip".to_string())
    );
    // The table override is gone, so the table scope resolves to the
    // global value again rather than to nothing.
    assert_eq!(
        stored("parquet_compression", OptionScope::Table(TableId::new(1))).await,
        Some("gzip".to_string())
    );
    catalog.close().await.unwrap();
}

/// Read-your-writes for the data-file projection: a transaction that
/// hard-deletes a committed row no longer sees it in its own scan, and
/// still sees every other. Without the overlay the planner's cascade
/// reads committed state and re-plans work it has already staged.
#[tokio::test]
async fn visible_data_files_overlay_staged_deletes() {
    let catalog = open().await;

    // Commit two files so the overlay has committed rows to move.
    let table = seed_bigint_table(&catalog).await;
    let first = register_file(&catalog, table, "first.parquet").await;
    let second = register_file(&catalog, table, "second.parquet").await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();

    // Committed state, before anything is staged.
    let mut ids: Vec<u64> = tx
        .visible_data_files()
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.data_file_id)
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![first.get(), second.get()]);

    // The hard delete a cascade issues against a live row.
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(table.get()), Cell::U64(first.get()), Cell::Null],
    });
    let visible = tx.visible_data_files().await.unwrap();
    assert!(
        !visible.iter().any(|f| f.data_file_id == first.get()),
        "the staged delete removes exactly the version it names"
    );
    assert!(
        visible.iter().any(|f| f.data_file_id == second.get()),
        "and leaves every other row alone"
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// The unversioned kinds overlay by key: an insert overwrites the row it
/// keys rather than duplicating it, and a delete removes it.
#[tokio::test]
async fn visible_table_column_stats_overlay_by_key() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    assert!(tx.visible_table_column_stats().await.unwrap().is_empty());

    tx.stage(insert_row(
        TableKind::TableColumnStats,
        table_column_stats_row(1, 10, "a"),
    ));
    tx.stage(insert_row(
        TableKind::TableColumnStats,
        table_column_stats_row(1, 11, "b"),
    ));
    // Same key again: an overwrite, not a second row.
    tx.stage(insert_row(
        TableKind::TableColumnStats,
        table_column_stats_row(1, 10, "a2"),
    ));

    let visible = tx.visible_table_column_stats().await.unwrap();
    assert_eq!(visible.len(), 2);
    assert_eq!(
        visible
            .iter()
            .find(|row| row.column_id == 10)
            .and_then(|row| row.min_value.as_deref()),
        Some("a2")
    );

    tx.stage(RowOperation::Delete {
        table: TableKind::TableColumnStats,
        cells: vec![Cell::U64(1), Cell::U64(11)],
    });
    let visible = tx.visible_table_column_stats().await.unwrap();
    assert_eq!(
        visible.iter().map(|row| row.column_id).collect::<Vec<_>>(),
        vec![10]
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// The overlay covers the kinds a cascade walks, not only files: a table
/// and a column hard-deleted in this transaction are gone from its own
/// next read, and the column it left alone stays.
#[tokio::test]
async fn visible_tables_and_columns_overlay_staged_deletes() {
    let catalog = open().await;

    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(
                    SchemaId::new(0),
                    "t",
                    &[bigint_column("a"), bigint_column("b")],
                )
                .await?;
            let columns = tx.columns_of(table).await?;
            *created.lock().unwrap() = Some((table, columns[0].id, columns[1].id));
            Ok(())
        })
        .await
        .unwrap();
    let (table, kept, deleted) = created.into_inner().unwrap().unwrap();

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.stage(RowOperation::Delete {
        table: TableKind::Table,
        cells: vec![Cell::U64(table.get()), Cell::Null],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::Column,
        cells: vec![Cell::U64(table.get()), Cell::U64(deleted.get()), Cell::Null],
    });

    let tables = tx.visible_tables().await.unwrap();
    assert!(
        !tables.iter().any(|t| t.table_id == table.get()),
        "the staged delete removes the table's live version"
    );

    let columns: Vec<u64> = tx
        .visible_columns()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.column_id)
        .collect();
    assert_eq!(
        columns,
        vec![kept.get()],
        "only the deleted column is hidden"
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// The container kinds fold rather than append: a staged `ducklake_tag`
/// row becomes an entry inside its object's record, and a delete removes
/// it — taking an emptied container with it, so the projection stops
/// reporting the object at all.
#[tokio::test]
async fn visible_tag_containers_fold_staged_entries() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    // `ducklake_tag`'s declared order: object_id, begin, end, key, value.
    let tag = |object_id: u64, key: &str, begin: u64| {
        vec![
            Cell::U64(object_id),
            Cell::U64(begin),
            Cell::Null,
            Cell::Str(key.to_string()),
            Cell::Str("v".to_string()),
        ]
    };

    assert!(tx.visible_tag_containers().await.unwrap().is_empty());

    tx.stage(insert_row(TableKind::Tag, tag(7, "owner", 1)));
    tx.stage(insert_row(TableKind::Tag, tag(7, "team", 1)));
    let containers = tx.visible_tag_containers().await.unwrap();
    assert_eq!(containers.len(), 1, "both entries ride one container");
    assert_eq!(containers[0].entries.len(), 2);

    for key in ["owner", "team"] {
        tx.stage(RowOperation::Delete {
            table: TableKind::Tag,
            cells: vec![Cell::U64(7), Cell::Str(key.to_string()), Cell::U64(1)],
        });
    }
    assert!(
        tx.visible_tag_containers().await.unwrap().is_empty(),
        "the emptied container goes with its last entry"
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// Options live outside the snapshot protocol, so their overlay is
/// last-write-wins by `(scope, key)`: an insert sets, a repeat overwrites,
/// a delete removes, and an emptied scope disappears. A delete of a key
/// already gone is a no-op, as translation treats it.
#[tokio::test]
async fn visible_option_scopes_overlay_last_write_wins() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    let option = |scope_kind: u64, scope_id: u64, key: &str, value: &str| {
        vec![
            Cell::Str(key.to_string()),
            Cell::Str(value.to_string()),
            match scope_kind {
                1 => Cell::Str("schema".to_string()),
                2 => Cell::Str("table".to_string()),
                _ => Cell::Null,
            },
            if scope_kind == 0 {
                Cell::Null
            } else {
                Cell::U64(scope_id)
            },
        ]
    };

    // Bootstrap already set the global scope's `encrypted`.
    let committed = tx.visible_option_scopes().await.unwrap();
    assert_eq!(committed.len(), 1);

    tx.stage(insert_row(TableKind::Metadata, option(2, 9, "k", "first")));
    tx.stage(insert_row(TableKind::Metadata, option(2, 9, "k", "second")));
    let scopes = tx.visible_option_scopes().await.unwrap();
    let table_scope = scopes
        .iter()
        .find(|(kind, id, _)| (*kind, *id) == (2, 9))
        .expect("the staged table scope");
    assert_eq!(
        table_scope.2.options.get("k").map(String::as_str),
        Some("second")
    );

    // The delete carries the key cells alone, as the shim sends them.
    tx.stage(RowOperation::Delete {
        table: TableKind::Metadata,
        cells: vec![
            Cell::Str("k".to_string()),
            Cell::Str("table".to_string()),
            Cell::U64(9),
        ],
    });
    let scopes = tx.visible_option_scopes().await.unwrap();
    assert!(
        !scopes.iter().any(|(kind, id, _)| (*kind, *id) == (2, 9)),
        "the emptied scope goes with its last key"
    );
    assert_eq!(scopes.len(), 1, "and no other scope is touched");

    tx.rollback();
    catalog.close().await.unwrap();
}

/// The `schema_version` records this transaction can see: its own inserts
/// and deletes over the committed ones. The `ducklake_schema_versions`
/// projection is assembled from these plus the snapshots and data files it
/// also overlays, so what is pinned here is the record set, not the fold.
#[tokio::test]
async fn visible_schema_version_records_follow_the_staged_rows() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    // Cells arrive in DuckLake's declared order: begin_snapshot, then
    // schema_version, then table_id.
    let row = |begin: u64, version: u64, table: u64| {
        vec![Cell::U64(begin), Cell::U64(version), Cell::U64(table)]
    };

    assert!(
        tx.visible_schema_version_records()
            .await
            .unwrap()
            .is_empty(),
        "a bootstrapped store has no schema-version records of its own"
    );

    tx.stage(insert_row(TableKind::SchemaVersions, row(1, 1, 5)));
    tx.stage(insert_row(TableKind::SchemaVersions, row(2, 2, 6)));
    assert_eq!(
        tx.visible_schema_version_records().await.unwrap(),
        vec![(5, 1, 1), (6, 2, 2)]
    );

    tx.stage(RowOperation::Delete {
        table: TableKind::SchemaVersions,
        cells: row(1, 1, 5),
    });
    assert_eq!(
        tx.visible_schema_version_records().await.unwrap(),
        vec![(6, 2, 2)]
    );

    tx.rollback();
    catalog.close().await.unwrap();
}

/// The dead-table cleanup's `DELETE FROM ducklake_column_mapping WHERE
/// table_id IN (...)`: the record goes, and its embedded name-mapping rows
/// go with it. The delete carries the key columns the metadata table
/// declares — `(mapping_id, table_id)` — and no `end_snapshot`, mappings
/// being unversioned.
#[tokio::test]
async fn column_mapping_delete_reclaims_the_record_and_its_embedded_rows() {
    let catalog = open().await;
    let (table, mapping, _) = seed_mapped_table(&catalog).await;
    assert_eq!(
        catalog.materialized().await.unwrap().mappings[&table.get()][&mapping.get()]
            .name_mappings
            .len(),
        3
    );

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(delete_column_mapping(table, mapping));
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    assert!(
        head.mappings
            .get(&table.get())
            .is_none_or(|per| !per.contains_key(&mapping.get())),
        "the mapping record must be gone"
    );
    // Embedded rows have no keys of their own, so the parent's deletion is
    // the whole reclamation — nothing survives to sweep.
    assert!(
        crate::ffi_support::dump_mappings(&catalog)
            .await
            .unwrap()
            .is_empty(),
        "no mapping row may survive its record"
    );
    catalog.close().await.unwrap();
}

/// A view held from before a mapping delete cannot replay it: the
/// head-preserving commit moves the batch count but not the snapshot, so
/// `refresh` declines and a fresh materialization is what drops the
/// mapping.
#[tokio::test]
async fn a_held_view_rematerializes_across_a_column_mapping_delete() {
    let catalog = open().await;
    let (table, mapping, _) = seed_mapped_table(&catalog).await;

    let tx = catalog.begin_write_tx().unwrap();
    let behind = commit::materialize(ReadHandle::Tx(&tx), None)
        .await
        .unwrap();
    tx.rollback();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(delete_column_mapping(table, mapping));
    tx.commit().await.unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let handle = ReadHandle::Tx(&tx);
    let refreshed = commit::refresh(handle, &behind).await.unwrap();
    let full = commit::materialize(handle, None).await.unwrap();
    tx.rollback();

    assert!(
        refreshed.is_none(),
        "a gap that minted no snapshot has no changelog to replay"
    );
    assert_eq!(full.snapshot, behind.snapshot);
    assert_eq!(full.batch_seq, behind.batch_seq + 1);
    assert!(
        full.mappings
            .get(&table.get())
            .is_none_or(|per_table| !per_table.contains_key(&mapping.get())),
        "the fresh view must drop the mapping"
    );
    assert_eq!(full.live_entity_count() + 1, behind.live_entity_count());
    catalog.close().await.unwrap();
}

/// DuckLake follows the mapping delete with an orphan sweep over
/// `ducklake_name_mapping`. In this keyspace those rows are embedded in
/// the record just deleted, so the sweep has nothing left to remove — it
/// must be accepted and land as a no-op rather than refused.
#[tokio::test]
async fn the_name_mapping_orphan_sweep_rides_its_parents_deletion() {
    let catalog = open().await;
    let (table, mapping, _) = seed_mapped_table(&catalog).await;

    // Both DELETEs in one transaction, in DuckLake's order.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(delete_column_mapping(table, mapping));
    tx.stage(RowOperation::Delete {
        table: TableKind::NameMapping,
        cells: vec![Cell::U64(mapping.get())],
    });
    tx.commit().await.unwrap();

    assert!(
        crate::ffi_support::dump_mappings(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    catalog.close().await.unwrap();
}

/// A sweep that arrives after its parent is already gone — the two DELETE
/// streams landing in separate transactions — is equally benign.
#[tokio::test]
async fn a_name_mapping_sweep_after_its_parent_is_gone_is_accepted() {
    let catalog = open().await;
    let (table, mapping, _) = seed_mapped_table(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(delete_column_mapping(table, mapping));
    tx.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::NameMapping,
        cells: vec![Cell::U64(mapping.get())],
    });
    tx.commit().await.unwrap();

    assert!(
        crate::ffi_support::dump_mappings(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    catalog.close().await.unwrap();
}

/// Read-your-writes across the delete: the transaction that staged it no
/// longer sees the mapping, while the committed state still does until it
/// lands.
#[tokio::test]
async fn a_staged_mapping_delete_is_invisible_to_its_own_transaction() {
    let catalog = open().await;
    let (table, mapping, _) = seed_mapped_table(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(delete_column_mapping(table, mapping));
    assert!(
        tx.visible_mappings().await.unwrap().is_empty(),
        "the staging transaction must not serve a mapping it deleted"
    );
    tx.rollback();

    assert_eq!(
        crate::ffi_support::dump_mappings(&catalog)
            .await
            .unwrap()
            .len(),
        1,
        "a rolled-back delete leaves the record"
    );
    catalog.close().await.unwrap();
}

#[test]
fn staged_statistics_deletes_update_entity_counts_once() {
    let mut state = CatalogSnapshot::default();
    state.put_table_column_stats(crate::store::proto::TableColumnStatsValue {
        table_id: 1,
        column_id: 2,
        ..Default::default()
    });
    state.put_file_column_stats(crate::store::proto::FileColumnStatsValue {
        table_id: 1,
        data_file_id: 3,
        column_id: 2,
        ..Default::default()
    });
    let mut touched = crate::transaction::commit::Touched::default();
    assert_eq!(state.live_entity_count(), 2);
    for expected in [1, 1] {
        apply::apply_stats_delete(
            &mut state,
            TableKind::TableColumnStats,
            &[Cell::U64(1), Cell::U64(2)],
            &mut touched,
        )
        .unwrap();
        assert_eq!(state.live_entity_count(), expected);
    }
    for _ in 0..2 {
        apply::apply_stats_delete(
            &mut state,
            TableKind::FileColumnStats,
            &[Cell::U64(3), Cell::U64(1), Cell::U64(2)],
            &mut touched,
        )
        .unwrap();
        assert_eq!(state.live_entity_count(), 0);
    }
}

/// A batch above the per-commit row limit is refused before it stages
/// anything, and its refusal reads as final rather than retryable.
#[tokio::test]
async fn an_oversized_batch_is_refused_rather_than_staged() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    for id in 0..=u64::try_from(super::MAX_STAGED_COST_PER_COMMIT).unwrap() {
        tx.stage(insert_row(TableKind::Schema, schema_row(id, "s", 1)));
    }

    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    let text = err.to_string().to_ascii_lowercase();
    assert!(text.contains("split the work"), "{text}");
    for retried in ["conflict", "concurrent", "unique", "primary key"] {
        assert!(
            !text.contains(retried),
            "the refusal must not read as retryable to DuckLake: {text}"
        );
    }

    // Nothing landed: the store still stands where it did.
    assert_eq!(
        catalog.materialized().await.unwrap().snapshot.snapshot_id,
        0
    );
}

/// Every inline record of table 1 still in the store.
async fn inlined_records(catalog: &crate::Catalog) -> usize {
    let tx = catalog.begin_write_tx().unwrap();
    let keys = crate::store::inline::scan_inline_table_keys(ReadHandle::Tx(&tx), 1)
        .await
        .unwrap();
    keys.len()
}

/// Inline rows under a table id the catalog records nowhere — where a
/// dropped table's rows end up once expiry has pruned its history. No
/// flush enumerates them and no read resolves them, so maintenance
/// reclaims them.
#[tokio::test]
async fn maintenance_sweeps_inlined_records_of_a_table_the_catalog_forgot() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let created = catalog.materialized().await.unwrap().current_snapshot().id;
    let inlined = inline_insert(&catalog, 0, &[1, 2]).await;
    let dropped = catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();
    // Expire every snapshot that saw the table, so neither live state nor
    // history records it.
    catalog
        .commit_request(&CommitRequest {
            baseline: dropped,
            operations: vec![RequestOperation::ExpireSnapshots {
                snapshots: vec![created, inlined],
            }],
        })
        .await
        .unwrap();
    assert!(
        inlined_records(&catalog).await > 0,
        "the rows outlive the table's history"
    );

    let report = catalog
        .maintain(crate::MaintenanceRequest::default())
        .await
        .unwrap();

    assert_eq!(report.inline_tables_swept, 1);
    assert!(report.inline_records_reclaimed > 0);
    assert_eq!(inlined_records(&catalog).await, 0);

    // Idempotent: a second pass finds nothing left to sweep.
    let again = catalog
        .maintain(crate::MaintenanceRequest::default())
        .await
        .unwrap();
    assert_eq!(again.inline_tables_swept, 0);

    catalog.close().await.unwrap();
}

/// The sweep waits for history. A table ended but still recorded is
/// reachable by a read below the drop, and its inlined rows are what that
/// read returns — the same rule the file-statistics sweep follows.
#[tokio::test]
async fn maintenance_keeps_inlined_records_of_a_table_history_still_records() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    inline_insert(&catalog, 0, &[1, 2]).await;
    let before = inlined_records(&catalog).await;

    catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();

    let report = catalog
        .maintain(crate::MaintenanceRequest::default())
        .await
        .unwrap();

    assert_eq!(report.inline_tables_swept, 0);
    assert_eq!(
        inlined_records(&catalog).await,
        before,
        "a read below the drop still resolves the table, so its rows stay"
    );
    catalog.close().await.unwrap();
}

/// Dropping `ducklake_inlined_delete_<t>` takes its records and the
/// existence marker, so the name stops resolving — unlike a flush, which
/// empties a table that still exists.
#[tokio::test]
async fn dropping_the_inlined_deletion_table_takes_its_records_and_marker() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let file = register_file(&catalog, table, "data.parquet").await;
    catalog
        .commit(async |tx| tx.inline_file_delete(table, file, &[3]).await)
        .await
        .unwrap();

    commit_planner(
        &catalog,
        vec![RowOperation::InlineFileDeleteTableDrop {
            table_id: table.get(),
        }],
    )
    .await
    .unwrap();

    assert!(
        inlined_file_deletes(&catalog, table).await.is_empty(),
        "the drop removes every record the table projects"
    );
    assert!(
        !inlined_delete_table_exists(&catalog, table).await,
        "and the marker with them, so the name no longer binds"
    );
    catalog.close().await.unwrap();
}

/// Planned expiry stages the cascade DuckLake's cleanup issues: the dead
/// snapshot's record, the history row it alone saw, and the file's
/// schedule, landing head-preserving.
#[tokio::test]
async fn planned_expiry_prunes_history_and_schedules_files_without_advancing_head() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    let report = tx.expire_snapshots(&[seed.created.get()]).await.unwrap();
    assert!(report.removed_mappings.is_empty());
    let id = tx.commit().await.unwrap();
    assert_eq!(id, seed.dropped, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, seed.dropped);
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, seed.file.get());
    assert_eq!(schedule[0].path, "main/t/data.parquet");
    let expired = catalog.materialized_at(seed.created).await.unwrap_err();
    assert!(matches!(expired, Error::SnapshotExpired(_)), "{expired}");
    let files = crate::ffi_support::dump_data_files(&catalog).await.unwrap();
    assert!(files.is_empty(), "history row must be pruned: {files:?}");
    assert_eq!(
        crate::ffi_support::dump_tables(&catalog)
            .await
            .unwrap()
            .len(),
        1,
        "the live table stays"
    );

    catalog.close().await.unwrap();
}

/// A file taken off the schedule leaves no row behind.
#[tokio::test]
async fn removing_scheduled_files_clears_their_rows() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;
    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.expire_snapshots(&[seed.created.get()]).await.unwrap();
    tx.commit().await.unwrap();

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.remove_scheduled_files(&[seed.file.get()]).unwrap();
    let id = tx.commit().await.unwrap();
    assert_eq!(id, seed.dropped, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert!(head.scheduled_deletions().is_empty());
    catalog.close().await.unwrap();
}

/// A dropped table no surviving snapshot sees goes whole: its versions,
/// columns, statistics, and files, with the files scheduled.
#[tokio::test]
async fn planned_expiry_reclaims_a_dead_table() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;
    let dropping = catalog
        .commit(async |tx| tx.drop_table(seed.table).await)
        .await
        .unwrap();

    let mut tx = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    tx.expire_snapshots(&[seed.created.get(), seed.dropped.get()])
        .await
        .unwrap();
    let id = tx.commit().await.unwrap();
    assert_eq!(id, dropping);

    assert!(
        crate::ffi_support::dump_tables(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        crate::ffi_support::dump_columns(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        crate::ffi_support::dump_data_files(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.scheduled_deletions().len(), 1);
    let remaining: Vec<u64> = crate::ffi_support::dump_snapshots(&catalog)
        .await
        .unwrap()
        .into_iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect();
    assert_eq!(
        remaining,
        vec![0, dropping.get()],
        "the genesis and the dropping snapshot survive"
    );
    catalog.close().await.unwrap();
}
