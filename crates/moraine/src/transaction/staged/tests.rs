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
        session::CommitSession,
    },
};

mod batching;
mod data_path;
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

    /// A phase's milliseconds, from whichever of the two commit records
    /// carries it: the summary, or the index-upkeep detail beside it.
    fn phase_milliseconds(&self, transaction_id: u64, phase: &str) -> u64 {
        let id = transaction_id.to_string();
        let mut carrying = self.one("staged commit landed", &id);
        if !carrying.contains_key(phase) {
            // The index detail rides its own record, and a commit that
            // touched no index emits none: its index phases are zero.
            if self.count("index upkeep landed", &id) == 0 {
                return 0;
            }
            carrying = self.one("index upkeep landed", &id);
        }
        carrying
            .get(phase)
            .unwrap_or_else(|| panic!("commit event has no {phase}"))
            .parse()
            .unwrap_or_else(|err| panic!("commit event has invalid {phase}: {err}"))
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
/// and the two events expose every phase needed to account for wall time.
#[tokio::test]
async fn staged_commit_diagnostics_join_scan_counts_and_commit_phases() {
    let events = captured_commit_events();

    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    let transaction_id = tx.diagnostic_id.to_string();
    tx.visible_tables().await.unwrap();
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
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
    // This commit touches no index, so the detail beside it is not
    // reported at all rather than reported as a row of zeroes.
    assert_eq!(events.count("index upkeep landed", &transaction_id), 0);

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

/// A DuckLake-shaped snapshot bump plus table create: table `t` (id
/// 1, schema 0 = bootstrap's `main`) with one column, staged and
/// committed as one batch, then verified through the ordinary
/// snapshot read (the same view the dump ABI serves).
#[tokio::test]
async fn stages_table_create_and_snapshot_bump() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));

    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 1);

    let snapshot = catalog.materialized().await.unwrap();
    let tables = snapshot.tables_in(crate::catalog::SchemaId::new(0));
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, "t");
    let cols = snapshot.columns_of(tables[0].id);
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "a");
}

/// Staged column inserts advance the table's field-id counter: a later
/// verb `add_column` — even after the highest staged column is dropped
/// — must never re-allocate a DuckLake-authored field id.
#[tokio::test]
async fn staged_columns_advance_the_field_id_counter() {
    use crate::catalog::{ColumnDef, ColumnId, SchemaId, TableId};

    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 2, "a", 0)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 5, "b", 1)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    // Drop the max-id column, then add: the freed id must not return.
    let table = TableId::new(1);
    catalog
        .commit_materialized(|tx| tx.drop_column(table, ColumnId::new(5)))
        .await
        .unwrap();
    let added = std::cell::Cell::new(None);
    catalog
        .commit_materialized(|tx| {
            added.set(Some(tx.add_column(
                table,
                &ColumnDef {
                    name: "c".into(),
                    column_type: "BIGINT".into(),
                    nulls_allowed: true,
                    default_value: None,
                    children: Vec::new(),
                    ..Default::default()
                },
            )?));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        added.get(),
        Some(ColumnId::new(6)),
        "field id 5 must not be reused"
    );

    // The counter-only table update stayed in place: one live table
    // row for snapshot 1's create, no counter-minted history version.
    let snapshot = catalog.materialized().await.unwrap();
    assert_eq!(snapshot.tables_in(SchemaId::new(0)).len(), 1);
}

/// DuckLake-authored data-file and delete-file rows carry
/// `encryption_key` through commit and back out of the snapshot read
/// verbatim — the faithful-conduit guarantee for key material.
#[tokio::test]
async fn encryption_keys_round_trip_through_staged_rows() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(
        TableKind::DataFile,
        vec![
            Cell::U64(1),                     // data_file_id
            Cell::U64(1),                     // table_id
            Cell::U64(1),                     // begin_snapshot
            Cell::Null,                       // end_snapshot
            Cell::Null,                       // file_order
            Cell::Str("data.parquet".into()), // path
            Cell::Bool(true),                 // path_is_relative
            Cell::Str("parquet".into()),      // file_format
            Cell::U64(10),                    // record_count
            Cell::U64(1024),                  // file_size_bytes
            Cell::U64(64),                    // footer_size
            Cell::U64(0),                     // row_id_start
            Cell::Null,                       // partition_id
            Cell::Str("ZGF0YS1rZXk=".into()), // encryption_key
            Cell::Null,                       // mapping_id
            Cell::Null,                       // partial_max
        ],
    ));
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),                         // delete_file_id
            Cell::U64(1),                         // table_id
            Cell::U64(1),                         // begin_snapshot
            Cell::Null,                           // end_snapshot
            Cell::U64(1),                         // data_file_id
            Cell::Str("delete.parquet".into()),   // path
            Cell::Bool(true),                     // path_is_relative
            Cell::Str("parquet".into()),          // format
            Cell::U64(2),                         // delete_count
            Cell::U64(128),                       // file_size_bytes
            Cell::U64(32),                        // footer_size
            Cell::Str("ZGVsZXRlLWtleQ==".into()), // encryption_key
            Cell::Null,                           // partial_max
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    let table = head.tables_in(crate::catalog::SchemaId::new(0))[0].id;
    assert_eq!(
        head.data_files_of(table)[0].encryption_key.as_deref(),
        Some("ZGF0YS1rZXk=")
    );
    assert_eq!(
        head.delete_files_of(table)[0].encryption_key.as_deref(),
        Some("ZGVsZXRlLWtleQ==")
    );
}

/// A lost race at commit is never retried: the loser's error carries
/// the literal substring `conflict`, and the store is left exactly as
/// the winner left it.
#[tokio::test]
async fn a_schema_creating_commit_commits_alone_and_surfaces_its_lost_race() {
    let catalog = open().await;

    let tx_a = catalog.begin_write_tx().unwrap();
    let tx_b = catalog.begin_write_tx().unwrap();
    let mut a = StagedTransaction::begin_detached(&catalog, tx_a);
    let mut b = StagedTransaction::begin_detached(&catalog, tx_b);

    for (tx, name) in [(&mut a, "a"), (&mut b, "b")] {
        tx.stage(insert_row(TableKind::Schema, schema_row(1, name, 1)));
        tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
        tx.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(1, format!(r#"created_schema:"{name}""#).as_str()),
        ));
    }

    a.commit().await.unwrap();
    let err = b.commit().await.unwrap_err();
    assert!(
        err.to_string().contains("conflict"),
        "error must carry the literal substring `conflict`: {err}"
    );

    // The store reflects only the winner: schema `a`, not `b`.
    let head = catalog.materialized().await.unwrap();
    assert!(head.schema_by_name("a").is_some());
    assert!(head.schema_by_name("b").is_none());
}

/// A malformed staged row (wrong cell count) fails loudly as
/// `Corruption` rather than panicking or silently truncating.
#[tokio::test]
async fn malformed_row_is_corruption_not_a_panic() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Insert {
        table: TableKind::Schema,
        cells: vec![Cell::U64(1)], // far too few cells
    });
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, ""),
    ));
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Corruption(_)));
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

/// A `ducklake_data_file` row for a file of `record_count` rows and
/// `file_size_bytes` bytes on the store.
fn indexed_data_file_row(record_count: u64, size: ParquetSize) -> Vec<Cell> {
    indexed_data_file_row_at(1, "data.parquet", record_count, size, 0)
}

/// As [`indexed_data_file_row`], for one of several files a commit
/// registers: its own id, path, and dense row-id range.
fn indexed_data_file_row_at(
    data_file_id: u64,
    path: &str,
    record_count: u64,
    size: ParquetSize,
    row_id_start: u64,
) -> Vec<Cell> {
    vec![
        Cell::U64(data_file_id),
        Cell::U64(1),
        Cell::U64(3),
        Cell::Null,
        Cell::Null,
        Cell::Str(path.into()),
        Cell::Bool(true),
        Cell::Str("parquet".into()),
        Cell::U64(record_count),
        Cell::U64(size.file),
        Cell::U64(size.footer),
        Cell::U64(row_id_start),
        Cell::Null,
        Cell::Null,
        Cell::Null,
        Cell::Null,
    ]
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

/// Registers a Parquet data file of `values` on the indexed table as
/// data file 1, returning the store it lives on.
async fn register_indexed_data_file(catalog: &Catalog, values: &[i64]) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let (_, batch) = bigint_batch(values);
    // `s/` and `t/` are the bootstrap schema and table path prefixes.
    let size = write_parquet(&store, "main/t/data.parquet", &batch).await;
    let rows = u64::try_from(values.len()).unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(catalog, db_tx, DataStore::new(store.clone()));
    tx.stage(insert_row(
        TableKind::DataFile,
        indexed_data_file_row(rows, size),
    ));
    tx.stage(insert_row(
        TableKind::TableStats,
        table_stats_row(1, rows, rows, size.file),
    ));
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row_allocating(3, 2, 2),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();
    store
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

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin(
        CommitSession::folder(db_tx),
        Arc::clone(catalog.projections()),
        Some(catalog.store()),
        Some(DataStore::new(store)),
        String::new(),
        Arc::default(),
        catalog.cache_counters(),
        Some(Arc::clone(catalog.commits())),
    );
    tx.stage(insert_row(
        TableKind::DataFile,
        indexed_data_file_row(3, size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    let report = Box::pin(tx.commit_reporting()).await.unwrap();

    assert_eq!(report.snapshot_id, SnapshotId::new(3));
    assert_eq!(report.deferred_indexes, vec![IndexId::new(index_id)]);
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

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(2, 0, "u", 3, None)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "created_table:2"),
    ));
    let report = Box::pin(tx.commit_reporting()).await.unwrap();

    assert_eq!(report.snapshot_id, SnapshotId::new(3));
    assert!(report.deferred_indexes.is_empty());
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

fn assert_index_phase_covers_read_waves(milliseconds: u64, waves: usize) {
    let waves = u64::try_from(waves).unwrap();
    let minimum = u64::try_from(CONTROLLED_READ_DELAY.as_millis()).unwrap() * waves;
    assert!(
        milliseconds >= minimum,
        "index maintenance took {milliseconds} ms, below {waves} controlled read waves \
         ({minimum} ms)"
    );
}

/// Registers `files` Parquet data files of `rows_per_file` rows each on
/// the indexed table, in one commit minting snapshot 3. Values are
/// distinct throughout, so a unique index admits every row, and each file
/// carries a dense row-id range of its own — file `n` is `f<n>.parquet`,
/// data file id `n + 1`.
async fn register_indexed_data_files(
    catalog: &Catalog,
    store: &Arc<InFlightStore>,
    files: usize,
    rows_per_file: usize,
) -> u64 {
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(catalog, db_tx, DataStore::new(store.clone()));
    let transaction_id = tx.diagnostic_id;
    let mut bytes = 0;
    for file in 0..files {
        let first = file * rows_per_file;
        let values: Vec<i64> = (first..first + rows_per_file)
            .map(|value| i64::try_from(value).unwrap())
            .collect();
        let (_, batch) = bigint_batch(&values);
        let name = format!("f{file}.parquet");
        let size = write_parquet(&store.inner, &format!("main/t/{name}"), &batch).await;
        bytes += size.file;

        tx.stage(insert_row(
            TableKind::DataFile,
            indexed_data_file_row_at(
                u64::try_from(file).unwrap() + 1,
                &name,
                u64::try_from(rows_per_file).unwrap(),
                size,
                u64::try_from(first).unwrap(),
            ),
        ));
    }
    let rows = u64::try_from(files * rows_per_file).unwrap();
    tx.stage(insert_row(
        TableKind::TableStats,
        table_stats_row(1, rows, rows, bytes),
    ));
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row_allocating(3, 2, u64::try_from(files).unwrap() + 1),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();
    transaction_id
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

/// A `ducklake_delete_file` row for one of several files a commit
/// registers against `data_file_id`.
fn delete_file_row_at(
    delete_file_id: u64,
    path: &str,
    data_file_id: u64,
    delete_count: u64,
    size: ParquetSize,
) -> Vec<Cell> {
    vec![
        Cell::U64(delete_file_id),
        Cell::U64(1),
        Cell::U64(4),
        Cell::Null,
        Cell::U64(data_file_id),
        Cell::Str(path.into()),
        Cell::Bool(true),
        Cell::Str("parquet".into()),
        Cell::U64(delete_count),
        Cell::U64(size.file),
        Cell::U64(size.footer),
        Cell::Null,
        Cell::Null,
    ]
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
/// Every delete file targets the same data file, so resolving the killed
/// positions to their values costs a single scoped read, whose object is
/// fetched beside the delete files rather than after them.
#[tokio::test]
async fn registering_many_delete_files_reads_them_concurrently() {
    const DELETES: usize = 8;

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = Arc::new(InFlightStore::new());
    register_indexed_data_files(&catalog, &store, 1, DELETES).await;
    store.reset();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    for position in 0..DELETES {
        let name = format!("d{position}.parquet");
        let size = write_delete_file(&store.inner, &name, "f0.parquet", &[position]).await;
        tx.stage(insert_row(
            TableKind::DeleteFile,
            delete_file_row_at(u64::try_from(position).unwrap() + 2, &name, 1, 1, size),
        ));
    }
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 20)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        0,
        "every position is killed, so no entry survives"
    );
    assert_eq!(
        store.peak_in_flight(),
        DELETES + 1,
        "every delete file's read and the target's own are in flight at once"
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
    register_indexed_data_files(&catalog, &store, FILES, 1).await;
    store.reset();

    let deletes = (0..FILES)
        .map(|file| RequestOperation::InlineFileDelete {
            table: ObjectRef::Existing(TableId::new(1)),
            data_file: ObjectRef::Existing(DataFileId::new(u64::try_from(file).unwrap() + 1)),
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
    register_indexed_data_files(&catalog, &store, 2, 1).await;
    store.reset();

    let first_size = write_delete_file(&store.inner, "d0.parquet", "f0.parquet", &[0]).await;
    let second_size = write_delete_file(&store.inner, "d1.parquet", "f1.parquet", &[0]).await;
    store.set_path_delay("main/t/d1.parquet", CONTROLLED_READ_DELAY.saturating_mul(4));

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row_at(3, "d0.parquet", 1, 1, first_size),
    ));
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row_at(4, "d1.parquet", 2, 1, second_size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 20)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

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
    let events = captured_commit_events();
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));

    let transaction_id = register_indexed_data_files(&catalog, &store, 1, 3).await;
    let milliseconds = events.phase_milliseconds(transaction_id, "index_maintenance_ms");

    assert_eq!(store.reads(), 1, "the small file is fetched whole");
    assert_index_phase_covers_read_waves(milliseconds, 1);
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 3);
    eprintln!("append-only: reads=1 index_maintenance_ms={milliseconds}");
    catalog.close().await.unwrap();
}

/// A delete file and its small target are each fetched whole, and the
/// target's read does not wait for the delete file's positions.
#[tokio::test]
async fn delete_only_index_maintenance_reads_both_small_objects_at_once() {
    let events = captured_commit_events();
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    register_indexed_data_files(&catalog, &store, 1, 3).await;
    store.reset();

    let size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    let transaction_id = tx.diagnostic_id;
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row_at(2, "delete.parquet", 1, 1, size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 20)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();
    let milliseconds = events.phase_milliseconds(transaction_id, "index_maintenance_ms");

    assert_eq!(
        store.reads(),
        2,
        "the delete file and its target are each fetched whole"
    );
    assert!(
        store.paths_overlapped("main/t/f0.parquet", "main/t/delete.parquet"),
        "the target's read starts before its delete file's positions resolve"
    );
    assert_index_phase_covers_read_waves(milliseconds, 1);
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 2);
    eprintln!("delete-only: reads=2 index_maintenance_ms={milliseconds}");
    catalog.close().await.unwrap();
}

/// A delete against a target too large to fetch whole reads the target's
/// footer and page index beside its delete file, then the selected pages.
#[tokio::test]
async fn a_delete_reads_a_large_targets_footer_beside_its_delete_file() {
    const ROWS: usize = 160_000;

    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    register_indexed_data_files(&catalog, &store, 1, ROWS).await;
    store.reset();

    let size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row_at(2, "delete.parquet", 1, 1, size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 20)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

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
    register_indexed_data_files(&catalog, &store, 1, 3).await;
    let table = TableId::new(1);
    let target = DataFileId::new(1);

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
    let events = captured_commit_events();
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    register_indexed_data_files(&catalog, &store, 1, 3).await;
    store.reset();

    let (_, replacement) = bigint_batch(&[10]);
    let replacement_size =
        write_parquet(&store.inner, "main/t/replacement.parquet", &replacement).await;
    let delete_size = write_delete_file(&store.inner, "delete.parquet", "f0.parquet", &[0]).await;
    let mut replacement_row =
        indexed_data_file_row_at(2, "replacement.parquet", 1, replacement_size, 3);
    replacement_row[2] = Cell::U64(4);

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    let transaction_id = tx.diagnostic_id;
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row_at(3, "delete.parquet", 1, 1, delete_size),
    ));
    tx.stage(insert_row(TableKind::DataFile, replacement_row));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 20)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1,inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();
    let milliseconds = events.phase_milliseconds(transaction_id, "index_maintenance_ms");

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
    assert_index_phase_covers_read_waves(milliseconds, 1);
    assert_eq!(index_entry_count(&catalog, false, index_id).await, 3);
    eprintln!("replace: reads=3 index_maintenance_ms={milliseconds}");
    catalog.close().await.unwrap();
}

/// A pure compaction preserves row ids and values, so it stages no index
/// entries and reads only its output's footer, for the bounds it records.
#[tokio::test]
async fn compaction_only_index_maintenance_reads_only_the_footer() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;
    let store = Arc::new(InFlightStore::with_read_delay(CONTROLLED_READ_DELAY));
    register_indexed_data_files(&catalog, &store, 1, 3).await;
    let before = index_entry_keys(&catalog, false, index_id).await;
    let (_, batch) = bigint_batch(&[0, 1, 2]);
    let size = write_parquet(&store.inner, "main/t/merged.parquet", &batch).await;
    store.reset();

    let begin_snapshot = catalog.materialized().await.unwrap().data_files[&1][&1].begin_snapshot;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::MergeDataFiles {
            table: TableId::new(1),
            sources: vec![MergedSource {
                id: DataFileId::new(1),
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
    register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    assert_eq!(
        row_id_bounds_of(&catalog, 1).await,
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

/// A `ducklake_data_file` row for a rewrite file: per-row ids
/// (`row_id_start` NULL), otherwise as `indexed_data_file_row`.
fn rewrite_data_file_row(
    data_file_id: u64,
    begin: u64,
    path: &str,
    record_count: u64,
    size: ParquetSize,
) -> Vec<Cell> {
    vec![
        Cell::U64(data_file_id),
        Cell::U64(1),
        Cell::U64(begin),
        Cell::Null,
        Cell::Null,
        Cell::Str(path.into()),
        Cell::Bool(true),
        Cell::Str("parquet".into()),
        Cell::U64(record_count),
        Cell::U64(size.file),
        Cell::U64(size.footer),
        Cell::Null, // row_id_start: this file carries per-row ids
        Cell::Null,
        Cell::Null,
        Cell::Null,
        Cell::Null,
    ]
}

/// Replaces file 1 with `merged.parquet`, which holds file 1's rows under
/// their ids: a merge keeping the dense range from `row_id_start`, or a
/// rewrite carrying per-row ids when it is `None`.
async fn commit_compaction(
    catalog: &Catalog,
    store: &Arc<InMemory>,
    row_id_start: Option<u64>,
) -> Result<CommitReceipt> {
    let size = if row_id_start.is_some() {
        let (_, batch) = bigint_batch(&[10, 20, 30]);
        write_parquet(store, "main/t/merged.parquet", &batch).await
    } else {
        write_parquet_with_row_ids(store, "main/t/merged.parquet", &[10, 20, 30], &[0, 1, 2]).await
    };
    let table = TableId::new(1);
    let source = DataFileId::new(1);
    let file = parquet_file("merged.parquet", 3, size);

    let operation = match row_id_start {
        Some(row_id_start) => {
            let begin_snapshot = catalog.materialized().await?.data_files[&1][&1].begin_snapshot;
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
        let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
        let before = index_entry_keys(&catalog, true, index_id).await;
        assert_eq!(before.len(), 3);

        let receipt = commit_compaction(&catalog, &store, row_id_start)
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
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // Row 1's value changes 20 -> 99; its id is preserved.
    let size = write_parquet_with_row_ids(&store, "main/t/update.parquet", &[99], &[1]).await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    tx.stage(insert_row(
        TableKind::DataFile,
        rewrite_data_file_row(12, 4, "update.parquet", 1, size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();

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
    let store = Arc::new(InMemory::new());
    let size =
        write_parquet_with_row_ids(&store, "main/t/flushed.parquet", &[10, 30], &[100, 102]).await;
    let mut cells = rewrite_data_file_row(1, 3, "flushed.parquet", 2, size);
    cells[11] = Cell::U64(100); // row_id_start recorded, as a flush does
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    tx.stage(insert_row(TableKind::DataFile, cells));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

    // The unique entries hold ids 100 and 102 — not 100 and 101.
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

/// Registers values 10,20,30 in a per-row-id file (file 1, embedded ids
/// 5,9,12) on the indexed table, returning the store it lives on.
async fn register_per_row_id_file(catalog: &Catalog) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let size =
        write_parquet_with_row_ids(&store, "main/t/rewrite.parquet", &[10, 20, 30], &[5, 9, 12])
            .await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(catalog, db_tx, DataStore::new(store.clone()));
    tx.stage(insert_row(
        TableKind::DataFile,
        rewrite_data_file_row(1, 3, "rewrite.parquet", 3, size),
    ));
    tx.stage(insert_row(
        TableKind::TableStats,
        table_stats_row(1, 3, 13, size.file),
    ));
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row_allocating(3, 2, 2),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();
    store
}

/// A delete file targeting a per-row-id file removes exactly the named
/// positions' entries, resolved through the embedded ids.
#[tokio::test]
async fn delete_file_against_per_row_id_target_removes_named_positions() {
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = register_per_row_id_file(&catalog).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    // Kill position 1 (value 20, embedded id 9): a DuckLake delete file
    // is a `file_path`/`pos` Parquet naming positions within the target.
    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["rewrite.parquet"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(&catalog, db_tx, DataStore::new(store));
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(4),
            Cell::Null,
            Cell::U64(1), // data_file_id: the per-row-id target
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(1), // delete_count
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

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
    let store = register_per_row_id_file(&catalog).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    // Position 1 holds value 20 (embedded id 9); the delete names the
    // position, and its entry resolves out of the file.
    inline_file_delete_request(&catalog, store, 1).await;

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
    let store = register_per_row_id_file(&catalog).await;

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
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    use crate::catalog::{ColumnId, TableId};

    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    // A data file with values 10, 20, 30 at positions/rows 0, 1, 2.
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // A delete file killing position 1 (value 20) of that data file.
    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["data.parquet"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_with_store(
        &catalog,
        db_tx,
        DataStore::new(store.clone()),
    );
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(4),
            Cell::Null,
            Cell::U64(1), // data_file_id: the target
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(1),
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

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
    let store = register_per_row_id_file(&catalog).await;

    // Kill position 1 (value 20, embedded id 9).
    inline_file_delete_request(&catalog, store.clone(), 1).await;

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

/// Inlines a deletion of `position` in data file 1 of table 1, reading the
/// file from `store` for the entry it removes.
async fn inline_file_delete_request(catalog: &Catalog, store: Arc<InMemory>, position: u64) {
    request_with_store(
        catalog,
        DataStore::new(store),
        vec![RequestOperation::InlineFileDelete {
            table: ObjectRef::Existing(TableId::new(1)),
            data_file: ObjectRef::Existing(DataFileId::new(1)),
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
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        3,
        "the registered file lands one entry per row"
    );

    inline_file_delete_request(&catalog, store, 1).await;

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
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // A DuckLake delete file: `file_path` plus the killed positions.
    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["data.parquet", "data.parquet"])),
            Arc::new(Int64Array::from(vec![0, 2])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let events = captured_commit_events();
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(&catalog, db_tx, DataStore::new(store));
    let transaction_id = tx.diagnostic_id.to_string();
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(4),
            Cell::Null,
            Cell::U64(1), // data_file_id
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(2), // delete_count
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    tx.commit().await.unwrap();

    assert_eq!(
        index_entry_count(&catalog, true, index_id).await,
        1,
        "positions 0 and 2 are unindexed; only row 1 survives"
    );
    // Derived deletions name rows live at the base, so the unique entries
    // are removed without a guard read each.
    let upkeep = events.one("index upkeep landed", &transaction_id);
    assert_eq!(upkeep.get("index_deletions").map(String::as_str), Some("2"));
    assert_eq!(
        upkeep.get("index_guard_reads").map(String::as_str),
        Some("0")
    );
}

/// Drops data file 1 of table 1, reading it from `store` for the entries
/// its surviving rows lose.
async fn drop_data_file_request(catalog: &Catalog, store: Arc<InMemory>) {
    request_with_store(
        catalog,
        DataStore::new(store),
        vec![RequestOperation::DropDataFile {
            table: TableId::new(1),
            file: DataFileId::new(1),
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
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 3);

    drop_data_file_request(&catalog, store).await;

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
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    let delete_size = write_delete_file(&store, "deletes.parquet", "data.parquet", &[0, 2]).await;
    request_with_store(
        &catalog,
        DataStore::new(store.clone()),
        vec![RequestOperation::RegisterDeleteFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(TableId::new(1)),
            data_file: ObjectRef::Existing(DataFileId::new(1)),
            file: parquet_delete_file("deletes.parquet", DataFileId::new(1), 2, delete_size),
            replacing: None,
        }],
    )
    .await
    .unwrap();
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 1);

    // Row 0's value, live again under a row the dropped file never held.
    inline_insert(&catalog, 100, &[10]).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 2);

    drop_data_file_request(&catalog, store).await;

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
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;

    let store = Arc::new(InMemory::new());
    let (_, batch) = bigint_batch(&[10, 20, 30]);
    let file_size = write_parquet(&store, "main/t/data.parquet", &batch).await;

    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["data.parquet", "data.parquet"])),
            Arc::new(Int64Array::from(vec![0, 2])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(&catalog, db_tx, DataStore::new(store));
    // The delete file is staged *before* its target, so the fix cannot
    // rest on DuckLake's emit order.
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(3),
            Cell::Null,
            Cell::U64(1), // data_file_id, registered below
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(2), // delete_count
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(
        TableKind::DataFile,
        indexed_data_file_row(3, file_size),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();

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
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let (catalog, index_id) = catalog_with_indexed_inline_table(false).await;

    let store = Arc::new(InMemory::new());
    // Both rows share one value, so the killed row's entry and the
    // survivor's differ only in the row id embedded in the key.
    let (_, batch) = bigint_batch(&[7, 7]);
    let file_size = write_parquet(&store, "main/t/data.parquet", &batch).await;

    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["data.parquet"])),
            Arc::new(Int64Array::from(vec![0])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(&catalog, db_tx, DataStore::new(store));
    tx.stage(insert_row(
        TableKind::DataFile,
        indexed_data_file_row(2, file_size),
    ));
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(3),
            Cell::Null,
            Cell::U64(1),
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(1),
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();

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
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    let (catalog, _index_id) = catalog_with_indexed_inline_table(true).await;
    let store = register_indexed_data_file(&catalog, &[10, 20, 30]).await;

    // The target holds 3 rows (positions 0..=2); position 5 names none.
    let deletes = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["data.parquet"])),
            Arc::new(Int64Array::from(vec![5])),
        ],
    )
    .unwrap();
    let delete_size = write_parquet(&store, "main/t/deletes.parquet", &deletes).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx =
        StagedTransaction::begin_detached_with_store(&catalog, db_tx, DataStore::new(store));
    tx.stage(insert_row(
        TableKind::DeleteFile,
        vec![
            Cell::U64(2),
            Cell::U64(1),
            Cell::U64(4),
            Cell::Null,
            Cell::U64(1), // data_file_id
            Cell::Str("deletes.parquet".into()),
            Cell::Bool(true),
            Cell::Str("parquet".into()),
            Cell::U64(1), // delete_count
            Cell::U64(delete_size.file),
            Cell::U64(delete_size.footer),
            Cell::Null,
            Cell::Null,
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(4, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(4, "deleted_from_table:1"),
    ));
    let err = tx.commit().await.unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
}

/// Commits planner operations head-preserving, in a transaction of their
/// own.
async fn commit_planner(catalog: &Catalog, operations: Vec<RowOperation>) -> Result<SnapshotId> {
    let mut tx = StagedTransaction::begin_at_head(catalog, None, String::new()).await?;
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

/// A partition spec, its columns, and a file's partition values fold into
/// one record apiece.
#[tokio::test]
async fn partition_spec_rows_land_and_fold() {
    let catalog = open().await;

    // Table + column + spec 10 (identity on column 1) + one data file
    // written under it, carrying one partition value.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(
        TableKind::Column,
        column_row(1, 1, "part_key", 0),
    ));
    tx.stage(insert_row(
        TableKind::PartitionInfo,
        partition_info_row(10, 1, 1),
    ));
    tx.stage(insert_row(
        TableKind::PartitionColumn,
        partition_column_row(10, 1, 0, 1),
    ));
    let mut file = data_file_row(1, 1, 1);
    file[12] = Cell::U64(10); // partition_id
    tx.stage(insert_row(TableKind::DataFile, file));
    tx.stage(insert_row(
        TableKind::FilePartitionValue,
        file_partition_value_row(1, 1, 0, "7"),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 11)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    let spec = &head.partitions[&1][&10];
    assert_eq!(spec.begin_snapshot, 1);
    assert_eq!(spec.columns.len(), 1);
    assert_eq!(spec.columns[0].column_id, 1);
    assert_eq!(spec.columns[0].transform, "identity");
    let stored = &head.data_files[&1][&1];
    assert_eq!(stored.partition_id, Some(10));
    assert_eq!(stored.partition_values.len(), 1);
    assert_eq!(stored.partition_values[0].partition_value, "7");

    catalog.close().await.unwrap();
}

/// A sort spec and its expressions land verbatim — direction, null
/// order, and dialect untouched.
#[tokio::test]
async fn sort_spec_rows_land_and_fold() {
    let catalog = open().await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "v", 0)));
    tx.stage(insert_row(TableKind::SortInfo, sort_info_row(20, 1, 1)));
    tx.stage(insert_row(
        TableKind::SortExpression,
        sort_expression_row(20, 1, 0, "v"),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 21)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    let spec = &head.sorts[&1][&20];
    assert_eq!(spec.begin_snapshot, 1);
    assert_eq!(spec.expressions.len(), 1);
    assert_eq!(spec.expressions[0].expression, "v");
    assert_eq!(spec.expressions[0].dialect, "duckdb");
    assert_eq!(spec.expressions[0].sort_direction, "DESC");
    assert_eq!(spec.expressions[0].null_order, "NULLS_FIRST");

    catalog.close().await.unwrap();
}

/// A `partition_column` row whose spec is not inserted in the same
/// commit is a shape error, not a silent drop.
#[tokio::test]
async fn orphaned_partition_column_row_is_rejected() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::PartitionColumn,
        partition_column_row(99, 1, 0, 1),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, "none"),
    ));
    let err = tx.commit().await.unwrap_err();
    assert!(err.to_string().contains("partition"), "{err}");
    catalog.close().await.unwrap();
}

async fn seed_table(catalog: &Catalog) {
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();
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

/// A column tag rides its column's record without minting a column
/// version: after tagging, the column still has exactly one row on
/// the dump surface, and the tag ends in place on a re-comment.
#[tokio::test]
async fn column_tags_ride_the_column_record_without_a_version_transition() {
    let catalog = open().await;
    seed_table(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::ColumnTag,
        column_tag_row(1, 1, 2, "comment", "col comment"),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "altered_table:1"),
    ));
    tx.commit().await.unwrap();

    let columns = crate::ffi_support::dump_columns(&catalog).await.unwrap();
    let rows: Vec<_> = columns.iter().filter(|c| c.column_id == 1).collect();
    assert_eq!(rows.len(), 1, "a tag change must not mint a column version");
    assert_eq!(rows[0].begin_snapshot, 0);
    assert!(rows[0].end_snapshot.is_none());
    assert_eq!(rows[0].tags.len(), 1);
    assert_eq!(rows[0].tags[0].value, "col comment");
    catalog.close().await.unwrap();
}

/// A column version transition (rename) carries the prior version's
/// tag entries onto the new current record — DuckLake keys column
/// tags by (table, column) with their own lifecycle, so an alter
/// never re-authors them.
#[tokio::test]
async fn column_alter_carries_tags_forward() {
    let catalog = open().await;
    seed_table(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::ColumnTag,
        column_tag_row(1, 1, 2, "comment", "kept"),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "altered_table:1"),
    ));
    tx.commit().await.unwrap();

    catalog
        .commit(async |tx| {
            tx.rename_column(TableId::new(1), crate::catalog::ColumnId::new(1), "renamed")
                .await
        })
        .await
        .unwrap();

    let head = catalog.materialized().await.unwrap();
    let column = &head.columns[&1][&1];
    assert_eq!(column.column_name, "renamed");
    assert_eq!(column.tags.len(), 1);
    assert_eq!(column.tags[0].value, "kept");
    catalog.close().await.unwrap();
}

/// Seeds `t` (table 1) with data file 9 (snapshot 1), then drops the
/// file at snapshot 2 — leaving one dead history row, the fixture the
/// expiry tests prune.
async fn seed_expired_file(catalog: &Catalog) {
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(9, 1, 1)));
    tx.stage(insert_row(
        TableKind::TableStats,
        table_stats_row(1, 10, 10, 1024),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    catalog
        .commit(async |tx| tx.drop_data_file(TableId::new(1), DataFileId::new(9)).await)
        .await
        .unwrap();
}

/// The expiry cascade's staged shape: delete a dead snapshot, prune
/// the history row it alone saw, and schedule the file's bytes — all
/// in one head-preserving maintenance commit.
#[tokio::test]
async fn expiry_prunes_history_and_schedules_files_without_advancing_head() {
    let catalog = open().await;
    seed_expired_file(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(1)],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::SnapshotChanges,
        cells: vec![Cell::U64(1)],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(1), Cell::U64(9), Cell::U64(2)],
    });
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(9),
            Cell::Str("f9.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 2, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id.get(), 2);
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, 9);
    assert_eq!(schedule[0].path, "f9.parquet");
    assert_eq!(
        schedule[0].schedule_start,
        crate::catalog::Timestamp::from_micros(1_000),
        "the staged instant reaches the projection unchanged"
    );

    // The dead snapshot no longer resolves — below head with its record
    // reclaimed, so `SnapshotExpired`, not a plain miss; the survivor
    // resolves, and the pruned history row is gone from the dump surface.
    let expired = catalog
        .materialized_at(crate::catalog::SnapshotId::new(1))
        .await
        .unwrap_err();
    assert!(matches!(expired, Error::SnapshotExpired(_)), "{expired}");
    let surviving = catalog
        .materialized_at(crate::catalog::SnapshotId::new(2))
        .await
        .unwrap();
    assert!(
        surviving
            .data_files_of(crate::catalog::TableId::new(1))
            .is_empty()
    );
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
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(9, 1, 1)));
    tx.stage(insert_row(
        TableKind::FileColumnStats,
        file_column_stats_row(9, 1, 1, "0", "9"),
    ));
    tx.stage(insert_row(
        TableKind::TableStats,
        table_stats_row(1, 10, 10, 1024),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    catalog
        .commit(async |tx| tx.drop_data_file(TableId::new(1), DataFileId::new(9)).await)
        .await
        .unwrap();

    // Prune the history row the file was still resolvable through, which is
    // what leaves its statistics orphaned.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(1)],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::SnapshotChanges,
        cells: vec![Cell::U64(1)],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(1), Cell::U64(9), Cell::U64(2)],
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
            .get(&1)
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
    seed_expired_file(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(9),
            Cell::Str("f9.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    tx.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::FilesScheduledForDeletion,
        cells: vec![Cell::U64(9)],
    });
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    assert!(head.scheduled_deletions().is_empty());
    assert_eq!(head.current_snapshot().id.get(), 2);
    catalog.close().await.unwrap();
}

/// The head snapshot can never be expired.
#[tokio::test]
async fn deleting_the_head_snapshot_is_rejected() {
    let catalog = open().await;
    seed_expired_file(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(2)],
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

/// A file-stat insert is versioned state, so it is refused without a
/// `ducklake_snapshot` insert — the reserved row-ID column included.
#[tokio::test]
async fn maintenance_commit_refuses_file_stats_without_minting_a_snapshot() {
    let catalog = open().await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(9, 1, 1)));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    for column_id in [2_147_483_540, 1] {
        let db_tx = catalog.begin_write_tx().unwrap();
        let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
        tx.stage(insert_row(
            TableKind::FileColumnStats,
            file_column_stats_row(9, 1, column_id, "0", "9"),
        ));
        let err = tx.commit().await.unwrap_err();
        assert!(matches!(err, Error::Constraint(_)), "{column_id}: {err}");
    }

    catalog.close().await.unwrap();
}

/// A merge-shaped compaction commit: the merged file lands backdated,
/// the source rows (current and history alike) are hard-deleted, the
/// source bytes are scheduled, and `next_row_id` is untouched — all
/// in one ordinary snapshot-minting commit.
#[tokio::test]
async fn merge_shaped_commit_replaces_files_and_schedules_sources() {
    let catalog = open().await;

    // Seed: table 1 with files 9 and 10, both live.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    tx.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 0)));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(9, 1, 1)));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(10, 1, 1)));
    tx.stage(insert_row(
        TableKind::TableStats,
        vec![Cell::U64(1), Cell::U64(20), Cell::U64(20), Cell::U64(2048)],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    // The merge: insert file 11 backdated to the sources' begin,
    // hard-delete both sources, schedule their bytes.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(insert_row(TableKind::DataFile, data_file_row(11, 1, 1)));
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(1), Cell::U64(9), Cell::Null],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(1), Cell::U64(10), Cell::Null],
    });
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(9),
            Cell::Str("data.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    tx.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(10),
            Cell::Str("data.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(1_000),
        ],
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "merge_adjacent:1"),
    ));
    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 2, "compaction mints an ordinary snapshot");

    let head = catalog.materialized().await.unwrap();
    let files = head.data_files_of(crate::catalog::TableId::new(1));
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].id.get(), 11);
    assert_eq!(
        head.scheduled_deletions()
            .iter()
            .map(|d| d.data_file_id)
            .collect::<Vec<_>>(),
        vec![9, 10]
    );
    assert_eq!(
        head.table_stats(crate::catalog::TableId::new(1))
            .unwrap()
            .next_row_id,
        20,
        "compaction never allocates row ids"
    );

    // The sources are gone outright — no history mirror.
    let rows = crate::ffi_support::dump_data_files(&catalog).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data_file_id, 11);
    assert_eq!(rows[0].begin_snapshot, 1, "the merged file is backdated");
    catalog.close().await.unwrap();
}

/// Merging a *partitioned* table: the sources carry
/// `ducklake_file_partition_value` rows that die with them, so the batch
/// hard-deletes a parent and its embedded child together. A hard delete
/// deliberately leaves the working state alone, so the embedded-delete
/// check cannot ask whether the parent survived by reading state alone —
/// it has to know the batch is deleting it. Staged in both delete orders,
/// since DuckLake's emission order is not part of the contract.
#[tokio::test]
async fn merge_of_a_partitioned_table_deletes_parent_and_partition_values() {
    // Seeds one partitioned table with file 9 carrying a partition value,
    // then stages a merge whose deletes are emitted in `child_first` order.
    async fn merge_with(child_first: bool) -> Result<()> {
        let catalog = open().await;

        let db_tx = catalog.begin_write_tx().unwrap();
        let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
        tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
        tx.stage(insert_row(
            TableKind::Column,
            column_row(1, 1, "part_key", 0),
        ));
        tx.stage(insert_row(
            TableKind::PartitionInfo,
            partition_info_row(10, 1, 1),
        ));
        tx.stage(insert_row(
            TableKind::PartitionColumn,
            partition_column_row(10, 1, 0, 1),
        ));
        let mut file = data_file_row(9, 1, 1);
        file[12] = Cell::U64(10);
        tx.stage(insert_row(TableKind::DataFile, file));
        tx.stage(insert_row(
            TableKind::FilePartitionValue,
            file_partition_value_row(9, 1, 0, "7"),
        ));
        tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
        tx.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(1, r#"created_table:"main"."t""#),
        ));
        tx.commit().await.unwrap();

        // The merge: a backdated replacement, then the source's rows
        // hard-deleted — parent and embedded child.
        let db_tx = catalog.begin_write_tx().unwrap();
        let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
        let mut merged = data_file_row(11, 1, 1);
        merged[12] = Cell::U64(10);
        tx.stage(insert_row(TableKind::DataFile, merged));
        tx.stage(insert_row(
            TableKind::FilePartitionValue,
            file_partition_value_row(11, 1, 0, "7"),
        ));

        let child = RowOperation::Delete {
            table: TableKind::FilePartitionValue,
            cells: vec![Cell::U64(9), Cell::U64(1), Cell::U64(0)],
        };
        let parent = RowOperation::Delete {
            table: TableKind::DataFile,
            cells: vec![Cell::U64(1), Cell::U64(9), Cell::Null],
        };
        if child_first {
            tx.stage(child);
            tx.stage(parent);
        } else {
            tx.stage(parent);
            tx.stage(child);
        }

        tx.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 2)));
        tx.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(2, r#"compacted_table:"main"."t""#),
        ));
        let result = tx.commit().await.map(|_| ());
        catalog.close().await.unwrap();
        result
    }

    // Boxed: each run drives a whole staged commit, whose future outgrows
    // the stack budget the lint allows.
    Box::pin(merge_with(false))
        .await
        .expect("merge with the parent deleted before its partition value");
    Box::pin(merge_with(true))
        .await
        .expect("merge with the partition value deleted before its parent");
}

/// Stages one commit's rows plus the snapshot pair and returns the
/// commit error, if any.
async fn stage_macro_batch(
    catalog: &Catalog,
    snapshot_id: u64,
    next_catalog_id: u64,
    rows: Vec<(TableKind, Vec<Cell>)>,
) -> Result<()> {
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(catalog, db_tx);
    for (table, cells) in rows {
        tx.stage(insert_row(table, cells));
    }
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row(snapshot_id, 1, next_catalog_id),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(snapshot_id, r#"created_scalar_macro:"main"."m""#),
    ));
    tx.commit().await.map(|_| ())
}

/// A macro insert with its impl and parameter rows folds into one
/// record, children ordered by their ordinals regardless of emit order.
#[tokio::test]
async fn macro_rows_land_and_fold() {
    let catalog = open().await;

    // Rows deliberately emitted out of ordinal order.
    stage_macro_batch(
        &catalog,
        1,
        11,
        vec![
            (
                TableKind::MacroParameters,
                macro_parameter_row(10, 1, 1, "b", Some("5")),
            ),
            (
                TableKind::MacroImpl,
                macro_impl_row(10, 1, "(a + b)", "scalar"),
            ),
            (TableKind::Macro, macro_row(0, 10, "add", 1)),
            (
                TableKind::MacroImpl,
                macro_impl_row(10, 0, "(a + 1)", "scalar"),
            ),
            (
                TableKind::MacroParameters,
                macro_parameter_row(10, 0, 0, "a", None),
            ),
            (
                TableKind::MacroParameters,
                macro_parameter_row(10, 1, 0, "a", None),
            ),
        ],
    )
    .await
    .unwrap();

    let head = catalog.materialized().await.unwrap();
    let stored = &head.macros[&10];
    assert_eq!(stored.begin_snapshot, 1);
    assert_eq!(stored.implementations.len(), 2);
    assert_eq!(stored.implementations[0].impl_id, 0);
    assert_eq!(stored.implementations[0].sql, "(a + 1)");
    assert_eq!(stored.implementations[1].parameters.len(), 2);
    assert_eq!(stored.implementations[1].parameters[1].parameter_name, "b");
    assert_eq!(
        stored.implementations[1].parameters[1]
            .default_value
            .as_deref(),
        Some("5")
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn macro_insert_without_impl_rows_is_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![(TableKind::Macro, macro_row(0, 10, "m", 1))],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("macro_impl"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn orphaned_macro_impl_row_is_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![(TableKind::MacroImpl, macro_impl_row(99, 0, "1", "scalar"))],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("macro_impl"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn orphaned_macro_parameter_row_is_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![
            (TableKind::Macro, macro_row(0, 10, "m", 1)),
            (TableKind::MacroImpl, macro_impl_row(10, 0, "1", "scalar")),
            (
                TableKind::MacroParameters,
                macro_parameter_row(10, 7, 0, "a", None),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("macro_parameters"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn macro_impl_id_gap_is_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![
            (TableKind::Macro, macro_row(0, 10, "m", 1)),
            (TableKind::MacroImpl, macro_impl_row(10, 0, "1", "scalar")),
            (TableKind::MacroImpl, macro_impl_row(10, 2, "2", "scalar")),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("contiguous"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn macro_parameter_column_id_gap_is_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![
            (TableKind::Macro, macro_row(0, 10, "m", 1)),
            (TableKind::MacroImpl, macro_impl_row(10, 0, "1", "scalar")),
            (
                TableKind::MacroParameters,
                macro_parameter_row(10, 0, 1, "a", None),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("contiguous"), "{err}");
    catalog.close().await.unwrap();
}

/// Stages one commit's rows plus the snapshot pair and returns the
/// commit result.
async fn stage_mapping_batch(
    catalog: &Catalog,
    snapshot_id: u64,
    rows: Vec<(TableKind, Vec<Cell>)>,
) -> Result<()> {
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(catalog, db_tx);
    for (table, cells) in rows {
        tx.stage(insert_row(table, cells));
    }
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row(snapshot_id, 1, 11),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(snapshot_id, "inserted_into_table:1"),
    ));
    tx.commit().await.map(|_| ())
}

/// A column mapping folds its name-mapping rows (emitted out of
/// ordinal order, one nested child, one hive-partition virtual
/// column) and the added file carries its `mapping_id`; the record
/// is served at any time-travel target.
#[tokio::test]
async fn mapping_rows_land_fold_and_serve_time_travel() {
    let catalog = open().await;

    let mut file = data_file_row(7, 1, 1);
    file[14] = Cell::U64(21); // mapping_id
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (
                TableKind::NameMapping,
                name_mapping_row(21, 2, "region", 3, None, true),
            ),
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 1, "id", 2, Some(0), false),
            ),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
            (TableKind::DataFile, file),
        ],
    )
    .await
    .unwrap();

    let head = catalog.materialized().await.unwrap();
    let stored = &head.mappings[&1][&21];
    assert_eq!(stored.map_type, "map_by_name");
    assert_eq!(stored.name_mappings.len(), 3);
    assert_eq!(stored.name_mappings[0].source_name, "payload");
    assert_eq!(stored.name_mappings[1].parent_column, Some(0));
    assert!(stored.name_mappings[2].is_partition);
    assert_eq!(head.data_files[&1][&7].mapping_id, Some(21));

    // Unversioned: a time-travel view still serves the mapping.
    let past = catalog.materialized_at(SnapshotId::new(1)).await.unwrap();
    assert_eq!(past.mappings[&1][&21].name_mappings.len(), 3);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn column_mapping_without_name_rows_is_rejected() {
    let catalog = open().await;
    let err = stage_mapping_batch(
        &catalog,
        1,
        vec![(TableKind::ColumnMapping, column_mapping_row(21, 1))],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("name_mapping"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn orphaned_name_mapping_row_is_rejected() {
    let catalog = open().await;
    let err = stage_mapping_batch(
        &catalog,
        1,
        vec![(
            TableKind::NameMapping,
            name_mapping_row(99, 0, "id", 1, None, false),
        )],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("name_mapping"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_name_mapping_ordinals_are_rejected() {
    let catalog = open().await;
    let err = stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "a", 1, None, false),
            ),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "b", 2, None, false),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("unique"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn name_mapping_parent_after_child_is_rejected() {
    let catalog = open().await;
    let err = stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "a", 1, Some(1), false),
            ),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 1, "b", 2, None, false),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("earlier"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_mapping_id_against_base_is_rejected() {
    let catalog = open().await;
    let mapping = || {
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "id", 1, None, false),
            ),
        ]
    };
    stage_mapping_batch(&catalog, 1, mapping()).await.unwrap();
    let err = stage_mapping_batch(&catalog, 2, mapping())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn mixed_macro_impl_types_are_rejected() {
    let catalog = open().await;
    let err = stage_macro_batch(
        &catalog,
        1,
        11,
        vec![
            (TableKind::Macro, macro_row(0, 10, "m", 1)),
            (TableKind::MacroImpl, macro_impl_row(10, 0, "1", "scalar")),
            (
                TableKind::MacroImpl,
                macro_impl_row(10, 1, "SELECT 1", "table"),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("share a type"), "{err}");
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

/// A lost race says what landed in between, taken from the `changes_made`
/// each commit authors — and whether any of it touched what the loser
/// read or wrote. It still surfaces: the ids in the batch were minted
/// against the head it read, so only DuckLake can re-drive it.
#[tokio::test]
async fn a_lost_race_names_the_commits_it_lost_to() {
    for (theirs, ours, expected) in [
        // Both alter table 1: a real conflict, named by snapshot.
        (
            "altered_table:1",
            "altered_table:1",
            "changed state this one read or wrote",
        ),
        // Disjoint tables: the race is benign, and says so.
        (
            "altered_table:1",
            "altered_table:2",
            "none of them touching what this one",
        ),
    ] {
        let catalog = open().await;
        let db_tx = catalog.begin_write_tx().unwrap();
        let mut setup = StagedTransaction::begin_detached_on(&catalog, db_tx);
        for (id, name) in [(1u64, "t"), (2, "u")] {
            setup.stage(insert_row(
                TableKind::Table,
                table_row(id, 0, name, 1, None),
            ));
        }
        setup.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 3)));
        setup.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(1, r#"created_table:"main"."t""#),
        ));
        setup.commit().await.unwrap();

        // Both read head 1. The winner lands snapshot 2; the loser
        // authored the same id against the head it read.
        let loser_tx = catalog.begin_write_tx().unwrap();
        let mut loser = StagedTransaction::begin_detached_on(&catalog, loser_tx);

        let winner_tx = catalog.begin_write_tx().unwrap();
        let mut winner = StagedTransaction::begin_detached_on(&catalog, winner_tx);
        winner.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 3)));
        winner.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(2, theirs),
        ));
        winner.commit().await.unwrap();

        loser.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 3)));
        loser.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(2, ours),
        ));
        let err = loser.commit().await.unwrap_err();

        assert!(matches!(&err, Error::CommitConflict(_)), "{err:?}");
        let message = err.to_string();
        assert!(
            message.to_lowercase().contains("conflict"),
            "the loser must carry the text DuckLake's commit loop retries on: {message}"
        );
        assert!(message.contains("head was 1"), "{message}");
        assert!(message.contains(expected), "{ours} vs {theirs}: {message}");

        catalog.close().await.unwrap();
    }
}

/// A head-preserving batch mints no snapshot id and states no changes, so
/// a walk over the ids never visits it. A race whose gap holds one cannot
/// be called benign — it reports the bare loss instead of claiming
/// nothing touched it.
#[tokio::test]
async fn a_race_it_cannot_fully_account_for_is_not_called_benign() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut setup = StagedTransaction::begin_detached_on(&catalog, db_tx);
    for (id, name) in [(1u64, "t"), (2, "u")] {
        setup.stage(insert_row(
            TableKind::Table,
            table_row(id, 0, name, 1, None),
        ));
    }
    setup.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 3)));
    setup.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    setup.commit().await.unwrap();

    let loser_tx = catalog.begin_write_tx().unwrap();
    let mut loser = StagedTransaction::begin_detached_on(&catalog, loser_tx);

    // A head-preserving batch: no `ducklake_snapshot` insert, so it moves
    // the batch count without minting an id.
    let maintenance_tx = catalog.begin_write_tx().unwrap();
    let mut maintenance = StagedTransaction::begin_detached_on(&catalog, maintenance_tx);
    maintenance.stage(insert_row(
        TableKind::FilesScheduledForDeletion,
        vec![
            Cell::U64(77),
            Cell::Str("gone.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(7),
        ],
    ));
    maintenance.commit().await.unwrap();

    // A minting commit over disjoint state, which on its own would read
    // as benign.
    let winner_tx = catalog.begin_write_tx().unwrap();
    let mut winner = StagedTransaction::begin_detached_on(&catalog, winner_tx);
    winner.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 3)));
    winner.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "altered_table:1"),
    ));
    winner.commit().await.unwrap();

    loser.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 3)));
    loser.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "altered_table:2"),
    ));
    let message = loser.commit().await.unwrap_err().to_string();

    assert!(message.to_lowercase().contains("conflict"), "{message}");
    assert!(
        !message.contains("none of them touching"),
        "a gap holding an unwalkable batch must not be called benign: {message}"
    );

    catalog.close().await.unwrap();
}

/// DuckLake mints the snapshot id from the head it read, so an id that does
/// not advance the head means a commit landed in between. Landing it would
/// overwrite a snapshot record and move the head backwards, so it is
/// refused — as the lost race it is, carrying the text DuckLake re-drives
/// on, never as corruption it would abandon the transaction over.
#[tokio::test]
async fn a_snapshot_id_that_does_not_advance_the_head_is_refused() {
    for authored in [0, 1] {
        let catalog = open().await;
        // Head stands at 1 after this commit.
        let db_tx = catalog.begin_write_tx().unwrap();
        let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
        tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
        tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
        tx.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(1, r#"created_table:"main"."t""#),
        ));
        tx.commit().await.unwrap();

        let db_tx = catalog.begin_write_tx().unwrap();
        let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
        tx.stage(insert_row(
            TableKind::Table,
            table_row(2, 0, "u", authored, None),
        ));
        tx.stage(insert_row(
            TableKind::Snapshot,
            snapshot_row(authored, 2, 3),
        ));
        tx.stage(insert_row(
            TableKind::SnapshotChanges,
            snapshot_changes_row(authored, r#"created_table:"main"."u""#),
        ));
        let err = tx.commit().await.unwrap_err();
        assert!(
            matches!(&err, Error::CommitConflict(_)),
            "{authored}: {err:?}"
        );
        assert!(
            err.to_string().to_lowercase().contains("conflict"),
            "the loser must carry the text DuckLake's commit loop retries on: {err}"
        );

        let snapshot = catalog.materialized().await.unwrap();
        assert_eq!(snapshot.current_snapshot().id.get(), 1);
        assert!(
            snapshot
                .table_by_name(crate::catalog::SchemaId::new(0), "u")
                .is_none()
        );
    }
}

/// A `VARIANT` column lands through the staged path like any other: the
/// type is storable, and its per-path statistics fold into the record of
/// the column they describe rather than becoming entities of their own.
#[tokio::test]
async fn a_variant_column_lands_with_its_field_statistics() {
    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);

    tx.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    let mut column = column_row(1, 1, "v", 0);
    column[6] = Cell::Str("variant".to_string());
    tx.stage(insert_row(TableKind::Column, column));
    tx.stage(insert_row(TableKind::DataFile, data_file_row(1, 1, 1)));
    tx.stage(insert_row(
        TableKind::FileColumnStats,
        vec![
            Cell::U64(1),
            Cell::U64(1),
            Cell::U64(1),
            Cell::U64(64),
            Cell::U64(2),
            Cell::U64(0),
            Cell::Null,
            Cell::Null,
            Cell::Null,
            Cell::Null,
        ],
    ));
    for path in ["$.b", "$.a"] {
        tx.stage(insert_row(
            TableKind::FileVariantStats,
            vec![
                Cell::U64(1),
                Cell::U64(1),
                Cell::U64(1),
                Cell::Str(path.to_owned()),
                Cell::Str("BIGINT".to_owned()),
                Cell::U64(16),
                Cell::U64(2),
                Cell::U64(0),
                Cell::Str("1".to_owned()),
                Cell::Str("9".to_owned()),
                Cell::Bool(false),
                Cell::Null,
            ],
        ));
    }
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    tx.commit().await.unwrap();

    let rows = crate::ffi_support::dump_file_variant_stats_rows(&catalog)
        .await
        .unwrap();
    let paths: Vec<&str> = rows.iter().map(|row| row.variant_path.as_str()).collect();
    assert_eq!(paths, ["$.a", "$.b"], "entries are ordered by path");
    assert!(rows.iter().all(|row| row.data_file_id == 1
        && row.table_id == 1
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

/// Stages `rows` plus the snapshot pair minting `snapshot_id`, and commits.
async fn stage_batch(
    catalog: &Catalog,
    snapshot_id: u64,
    rows: Vec<(TableKind, Vec<Cell>)>,
) -> Result<()> {
    let db_tx = catalog.begin_write_tx()?;
    let mut tx = StagedTransaction::begin_detached(catalog, db_tx);
    for (table, cells) in rows {
        tx.stage(insert_row(table, cells));
    }
    tx.stage(insert_row(
        TableKind::Snapshot,
        snapshot_row(snapshot_id, snapshot_id, 100),
    ));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(snapshot_id, "none"),
    ));
    tx.commit().await.map(|_| ())
}

/// The id-collision backstop, one case per primary-keyed kind DuckLake's
/// own schema declares: `ducklake_schema`, `ducklake_data_file`, and
/// `ducklake_delete_file`. Inserting an id whose row is already live
/// would displace that row and mint a history version DuckLake never
/// authored, so it is refused with a typed `Constraint` — the same
/// refusal a SQL catalog's primary key gives DuckLake.
#[tokio::test]
async fn duplicate_live_ids_are_refused_on_every_primary_keyed_kind() {
    // Seed: schema 7, table 1, data file 3, delete file 4 — all live.
    let catalog = open().await;
    stage_batch(
        &catalog,
        1,
        vec![
            (TableKind::Schema, schema_row(7, "s", 1)),
            (TableKind::Table, table_row(1, 7, "t", 1, None)),
            (TableKind::DataFile, data_file_row(3, 1, 1)),
            (TableKind::DeleteFile, delete_file_row(4, 1, 3, 1)),
        ],
    )
    .await
    .unwrap();

    let collisions = [
        (TableKind::Schema, schema_row(7, "other", 2), "schema_id 7"),
        (
            TableKind::DataFile,
            data_file_row(3, 1, 2),
            "data_file_id 3",
        ),
        (
            TableKind::DeleteFile,
            delete_file_row(4, 1, 3, 2),
            "delete_file_id 4",
        ),
    ];
    for (table, cells, named) in collisions {
        let err = stage_batch(&catalog, 2, vec![(table, cells)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::Constraint(detail)
                if detail.contains(named) && detail.contains("already live")),
            "{table:?}: {err:?}"
        );
    }

    // Nothing landed: head still stands where the seed left it.
    let snapshot = catalog.materialized().await.unwrap();
    assert_eq!(snapshot.current_snapshot().id.get(), 1);
    assert_eq!(
        snapshot
            .schema_by_id(crate::catalog::SchemaId::new(7))
            .expect("schema 7 survives")
            .name,
        "s"
    );
    catalog.close().await.unwrap();
}

/// The two snapshot kinds are primary-keyed too, and their backstop is
/// the head-advance check rather than a lookup: a snapshot record exists
/// only for an id at or below head, so an id that advances the head
/// cannot collide, and one that does not is already refused
/// (`a_snapshot_id_that_does_not_advance_the_head_is_refused`). This
/// pins the reasoning as a property — re-inserting *any* already-minted
/// snapshot id fails.
///
/// It fails as a lost race rather than as corruption, which is the right
/// reading: DuckLake mints the id from the head it read, so an id at or
/// below head means a commit landed in between, and DuckLake re-drives on
/// the text of that error.
#[tokio::test]
async fn re_minting_an_existing_snapshot_id_is_refused() {
    let catalog = open().await;
    stage_batch(
        &catalog,
        1,
        vec![(TableKind::Schema, schema_row(7, "s", 1))],
    )
    .await
    .unwrap();
    stage_batch(
        &catalog,
        2,
        vec![(TableKind::Schema, schema_row(8, "u", 2))],
    )
    .await
    .unwrap();

    for existing in [0, 1, 2] {
        let err = stage_batch(&catalog, existing, vec![]).await.unwrap_err();
        assert!(
            matches!(&err, Error::CommitConflict(_)),
            "snapshot {existing}: {err:?}"
        );
    }
    catalog.close().await.unwrap();
}

/// No name uniqueness is enforced anywhere on the staged path. DuckLake's
/// own catalog schema declares no `UNIQUE` constraint on any name column
/// — it polices naming in its binder, above the catalog — so moraine
/// must accept two live rows sharing a name rather than inventing a
/// constraint DuckLake's other backends do not have. (The verb path is a
/// different surface: it authors ids itself and does refuse a duplicate
/// name.)
#[tokio::test]
async fn staged_rows_enforce_no_name_uniqueness() {
    let catalog = open().await;
    stage_batch(
        &catalog,
        1,
        vec![
            (TableKind::Schema, schema_row(7, "dup", 1)),
            (TableKind::Schema, schema_row(8, "dup", 1)),
            (TableKind::Table, table_row(1, 7, "dup", 1, None)),
            (TableKind::Table, table_row(2, 7, "dup", 1, None)),
            (TableKind::Column, column_row(1, 1, "dup", 0)),
            (TableKind::Column, column_row(1, 2, "dup", 1)),
        ],
    )
    .await
    .unwrap();

    let snapshot = catalog.materialized().await.unwrap();
    let schemas: Vec<_> = snapshot
        .schemas()
        .into_iter()
        .filter(|s| s.name == "dup")
        .collect();
    assert_eq!(schemas.len(), 2, "two live schemas may share a name");
    let tables = snapshot.tables_in(crate::catalog::SchemaId::new(7));
    assert_eq!(tables.len(), 2, "two live tables may share a name");
    let columns = snapshot.columns_of(crate::catalog::TableId::new(1));
    assert_eq!(
        columns.iter().filter(|c| c.name == "dup").count(),
        2,
        "two live columns may share a name"
    );
    catalog.close().await.unwrap();
}
/// Read-your-writes for the data-file projection: a transaction that
/// stages an insert and hard-deletes a committed row must see both in its
/// own scan. Without the overlay a cascade SELECT reads committed state and
/// re-plans work it has already staged.
#[tokio::test]
async fn visible_data_files_overlay_staged_inserts_and_deletes() {
    let catalog = open().await;

    // Commit two files so the overlay has committed rows to move.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut setup = StagedTransaction::begin_detached(&catalog, db_tx);
    setup.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    setup.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 1)));
    for id in [10, 11] {
        setup.stage(insert_row(TableKind::DataFile, data_file_row(id, 1, 1)));
    }
    setup.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    setup.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    setup.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);

    // Committed state, before anything is staged.
    let mut ids: Vec<u64> = tx
        .visible_data_files()
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.data_file_id)
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![10, 11]);

    tx.stage(insert_row(TableKind::DataFile, data_file_row(12, 1, 2)));
    let visible = tx.visible_data_files().await.unwrap();
    assert!(
        visible.iter().any(|f| f.data_file_id == 12),
        "the staged insert is visible before commit"
    );

    // The hard delete a cascade issues against a live row.
    tx.stage(RowOperation::Delete {
        table: TableKind::DataFile,
        cells: vec![Cell::U64(1), Cell::U64(10), Cell::Null],
    });
    let visible = tx.visible_data_files().await.unwrap();
    assert!(
        !visible.iter().any(|f| f.data_file_id == 10),
        "the staged delete removes exactly the version it names"
    );
    assert!(
        visible.iter().any(|f| f.data_file_id == 11),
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
/// hard-deleted in this transaction, and a column inserted by it, are both
/// visible to its own next read.
#[tokio::test]
async fn visible_tables_and_columns_follow_the_staged_rows() {
    let catalog = open().await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut setup = StagedTransaction::begin_detached(&catalog, db_tx);
    setup.stage(insert_row(TableKind::Table, table_row(1, 0, "t", 1, None)));
    setup.stage(insert_row(TableKind::Column, column_row(1, 1, "a", 1)));
    setup.stage(insert_row(TableKind::Snapshot, snapshot_row(1, 1, 2)));
    setup.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(1, r#"created_table:"main"."t""#),
    ));
    setup.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::Table,
        cells: vec![Cell::U64(1), Cell::Null],
    });
    tx.stage(insert_row(TableKind::Column, column_row(1, 2, "b", 2)));

    let tables = tx.visible_tables().await.unwrap();
    assert!(
        !tables.iter().any(|t| t.table_id == 1),
        "the staged delete removes the table's live version"
    );

    let mut columns: Vec<u64> = tx
        .visible_columns()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.column_id)
        .collect();
    columns.sort_unstable();
    assert_eq!(columns, vec![1, 2]);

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
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 1, "id", 2, Some(0), false),
            ),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        catalog.materialized().await.unwrap().mappings[&1][&21]
            .name_mappings
            .len(),
        2
    );

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(21), Cell::U64(1)],
    });
    tx.commit().await.unwrap();

    let head = catalog.materialized().await.unwrap();
    assert!(
        head.mappings
            .get(&1)
            .is_none_or(|per| !per.contains_key(&21)),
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

/// A view held from before a mapping delete replays it from the
/// changelog like any other record removal.
#[tokio::test]
async fn a_held_view_refreshes_across_a_column_mapping_delete() {
    let catalog = open().await;
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
        ],
    )
    .await
    .unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let behind = commit::materialize(ReadHandle::Tx(&tx), None)
        .await
        .unwrap();
    tx.rollback();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(21), Cell::U64(1)],
    });
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(2, 1, 11)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(2, "inserted_into_table:1"),
    ));
    tx.commit().await.unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let handle = ReadHandle::Tx(&tx);
    let refreshed = commit::refresh(handle, &behind)
        .await
        .unwrap()
        .expect("a one-commit gap replays");
    let full = commit::materialize(handle, None).await.unwrap();
    tx.rollback();

    assert!(
        refreshed
            .mappings
            .get(&1)
            .is_none_or(|per_table| !per_table.contains_key(&21)),
        "the replayed view must drop the mapping"
    );
    assert_eq!(refreshed.snapshot, full.snapshot);
    assert_eq!(refreshed.live_entity_count(), full.live_entity_count());
    catalog.close().await.unwrap();
}

/// DuckLake follows the mapping delete with an orphan sweep over
/// `ducklake_name_mapping`. In this keyspace those rows are embedded in
/// the record just deleted, so the sweep has nothing left to remove — it
/// must be accepted and land as a no-op rather than refused.
#[tokio::test]
async fn the_name_mapping_orphan_sweep_rides_its_parents_deletion() {
    let catalog = open().await;
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
        ],
    )
    .await
    .unwrap();

    // Both DELETEs in one transaction, in DuckLake's order.
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(21), Cell::U64(1)],
    });
    tx.stage(RowOperation::Delete {
        table: TableKind::NameMapping,
        cells: vec![Cell::U64(21)],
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
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
        ],
    )
    .await
    .unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(21), Cell::U64(1)],
    });
    tx.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::NameMapping,
        cells: vec![Cell::U64(21)],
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
    stage_mapping_batch(
        &catalog,
        1,
        vec![
            (TableKind::ColumnMapping, column_mapping_row(21, 1)),
            (
                TableKind::NameMapping,
                name_mapping_row(21, 0, "payload", 1, None, false),
            ),
        ],
    )
    .await
    .unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.stage(RowOperation::Delete {
        table: TableKind::ColumnMapping,
        cells: vec![Cell::U64(21), Cell::U64(1)],
    });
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

/// A staged delete file naming a retired data file is a lost race for
/// DuckLake to re-drive, not a silent orphan.
#[tokio::test]
async fn staged_deletes_refuse_retired_data_files() {
    let catalog = open().await;
    seed_expired_file(&catalog).await;
    let mut tx = StagedTransaction::begin_detached(&catalog, catalog.begin_write_tx().unwrap());
    tx.stage(insert_row(
        TableKind::DeleteFile,
        delete_file_row(20, 1, 9, 3),
    ));
    tx.stage(insert_row(TableKind::Snapshot, snapshot_row(3, 1, 21)));
    tx.stage(insert_row(
        TableKind::SnapshotChanges,
        snapshot_changes_row(3, "deleted_from_table:1"),
    ));
    let error = tx.commit().await.unwrap_err();
    assert!(matches!(error, Error::CommitConflict(_)), "{error:?}");
    catalog.close().await.unwrap();
}

/// Planned expiry stages the cascade DuckLake's cleanup issues: the dead
/// snapshot's record, the history row it alone saw, and the file's
/// schedule, landing head-preserving.
#[tokio::test]
async fn planned_expiry_prunes_history_and_schedules_files_without_advancing_head() {
    let catalog = open().await;
    seed_expired_file(&catalog).await;

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    let report = tx.expire_snapshots(&[1]).await.unwrap();
    assert!(report.removed_mappings.is_empty());
    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 2, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id.get(), 2);
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, 9);
    assert_eq!(schedule[0].path, "main/t/data.parquet");
    let expired = catalog
        .materialized_at(crate::catalog::SnapshotId::new(1))
        .await
        .unwrap_err();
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
    seed_expired_file(&catalog).await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.expire_snapshots(&[1]).await.unwrap();
    tx.commit().await.unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.remove_scheduled_files(&[9]).unwrap();
    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 2, "maintenance must not advance head");

    let head = catalog.materialized().await.unwrap();
    assert!(head.scheduled_deletions().is_empty());
    catalog.close().await.unwrap();
}

/// A dropped table no surviving snapshot sees goes whole: its versions,
/// columns, statistics, and files, with the files scheduled.
#[tokio::test]
async fn planned_expiry_reclaims_a_dead_table() {
    let catalog = open().await;
    seed_expired_file(&catalog).await;
    catalog
        .commit(async |tx| tx.drop_table(TableId::new(1)).await)
        .await
        .unwrap();

    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached(&catalog, db_tx);
    tx.expire_snapshots(&[1, 2]).await.unwrap();
    let id = tx.commit().await.unwrap();
    assert_eq!(id.get(), 3);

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
        vec![0, 3],
        "the genesis and the dropping snapshot survive"
    );
    catalog.close().await.unwrap();
}
