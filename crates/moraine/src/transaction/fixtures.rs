//! Catalog fixtures shared by the transaction tests: an in-memory catalog,
//! one-column tables, inline chunks, Parquet files, and typed requests.

use std::sync::{Arc, Mutex};

use object_store::{ObjectStore, memory::InMemory};

use crate::{
    Result,
    catalog::{
        Catalog, CatalogOptions, ColumnDef, DataFile, DataFileId, DeleteFile, IndexDef,
        InlineChunk, SchemaId, SnapshotId, TableId,
    },
    data_file::DataStore,
    store::handle::ReadHandle,
    transaction::{
        CommitReceipt, CommitRequest, CreatedId, ObjectRef, Placeholder, RequestOperation,
    },
};

pub(crate) async fn open() -> Catalog {
    Box::pin(Catalog::open(
        Arc::new(InMemory::new()),
        CatalogOptions::default(),
    ))
    .await
    .unwrap()
}

/// The schema-only Arrow IPC stream stored once per inline schema
/// version, matching what the extension's encoder produces.
pub(crate) fn inline_schema_ipc(schema: &arrow::datatypes::Schema) -> Vec<u8> {
    let mut buffer = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buffer, schema).unwrap();
        writer.finish().unwrap();
    }
    buffer
}

/// One inline chunk body: a little-endian `u32` message length, the
/// record-batch message, then the arrow data buffers.
pub(crate) fn inline_body(batch: &arrow::array::RecordBatch) -> Vec<u8> {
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
pub(crate) fn bigint_batch(
    values: &[i64],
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

/// A single-`BIGINT`-column batch whose `None`s are SQL NULL.
pub(crate) fn nullable_bigint_batch(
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
pub(crate) fn bigint_column(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        column_type: "BIGINT".to_string(),
        nulls_allowed: true,
        ..Default::default()
    }
}

/// Creates table `t` (id 1) under `main` with one `BIGINT` column `a`
/// (id 1).
pub(crate) async fn seed_bigint_table(catalog: &Catalog) -> TableId {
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
pub(crate) async fn create_index_on_a(catalog: &Catalog, table: TableId, unique: bool) -> u64 {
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
pub(crate) async fn catalog_with_indexed_inline_table(unique: bool) -> (Catalog, u64) {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let index = create_index_on_a(&catalog, table, unique).await;
    (catalog, index)
}

/// Every stored entry key of one index, in scan order.
pub(crate) async fn index_entry_keys(
    catalog: &Catalog,
    unique: bool,
    index_id: u64,
) -> Vec<Vec<u8>> {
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
pub(crate) async fn index_entry_count(catalog: &Catalog, unique: bool, index_id: u64) -> usize {
    index_entry_keys(catalog, unique, index_id).await.len()
}

/// One inline chunk of `values` under schema version 0.
pub(crate) fn bigint_chunk(values: &[i64]) -> InlineChunk {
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
pub(crate) async fn inline_insert(
    catalog: &Catalog,
    row_id_start: u64,
    values: &[i64],
) -> SnapshotId {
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
pub(crate) async fn inline_row_delete(catalog: &Catalog, row_id: u64) -> Result<SnapshotId> {
    catalog
        .commit(async |tx| tx.inline_delete(TableId::new(1), row_id).await)
        .await
}

/// Updates one inlined row the way DuckLake does: a tombstone and a
/// re-insert under the same `row_id` in one commit.
pub(crate) async fn inline_update(catalog: &Catalog, row_id: u64, value: i64) -> Result<()> {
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

/// The two sizes DuckLake records for a Parquet file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ParquetSize {
    pub(crate) file: u64,
    pub(crate) footer: u64,
}

impl ParquetSize {
    pub(crate) const fn recorded(file: u64, footer: u64) -> Self {
        Self { file, footer }
    }
}

/// Writes `batch` to `path` and returns the two sizes DuckLake records.
pub(crate) async fn write_parquet(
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
pub(crate) fn data_file_operation(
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
pub(crate) fn delete_file_operation(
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
pub(crate) fn created_data_files(receipt: &CommitReceipt) -> Vec<DataFileId> {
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
pub(crate) fn parquet_file(path: &str, record_count: u64, size: ParquetSize) -> DataFile {
    DataFile {
        path: path.to_string(),
        path_is_relative: true,
        file_format: "parquet".to_string(),
        record_count,
        file_size_bytes: size.file,
        footer_size: size.footer,
        embedded_row_ids: None,
        encryption_key: None,
        partition_values: Vec::new(),
        column_stats: Vec::new(),
    }
}

/// A `DeleteFile` at `path` naming `delete_count` positions of `data_file`.
pub(crate) fn parquet_delete_file(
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
pub(crate) async fn request_with_store(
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
pub(crate) async fn register_data_file_request(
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
pub(crate) async fn register_indexed_data_file(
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
pub(crate) async fn catalog_with_deferred_indexed_table() -> (Catalog, u64) {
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

/// Registers a file of ten rows at `path` on `table`.
pub(crate) async fn register_file(catalog: &Catalog, table: TableId, path: &str) -> DataFileId {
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
pub(crate) async fn inlined_file_deletes(catalog: &Catalog, table: TableId) -> Vec<(u64, u64)> {
    crate::ffi_support::inline::inline_file_deletes(catalog, table.get())
        .await
        .unwrap()
        .into_iter()
        .map(|(data_file_id, row_id, _)| (data_file_id, row_id))
        .collect()
}

/// Whether `ducklake_inlined_delete_<table>` resolves.
pub(crate) async fn inlined_delete_table_exists(catalog: &Catalog, table: TableId) -> bool {
    crate::ffi_support::inline::inline_file_delete_table_exists(catalog, table.get())
        .await
        .unwrap()
}

/// Creates table `t` under `main` with one `BIGINT` column `a`, returning
/// the table and the column.
pub(crate) async fn seed_table(catalog: &Catalog) -> (TableId, crate::catalog::ColumnId) {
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

/// The fixture the expiry tests prune: a table whose one data file,
/// registered with the table at `created`, was dropped at `dropped`.
pub(crate) struct ExpiredFile {
    pub(crate) table: TableId,
    pub(crate) file: DataFileId,
    pub(crate) created: SnapshotId,
    pub(crate) dropped: SnapshotId,
}

/// Creates `t` with one `BIGINT` column `a` and registers `data.parquet`
/// (ten rows, with statistics on `a`) in the same commit, then drops the
/// file in the next — leaving one dead history row.
pub(crate) async fn seed_expired_file(catalog: &Catalog) -> ExpiredFile {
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
                min_is_exact: None,
                max_is_exact: None,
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

/// Creates `t` with one `BIGINT` column `a` and registers one ten-row file
/// per range, each carrying that range as its statistics on `a`. Returns the
/// table, the column, and the files in range order.
pub(crate) async fn seed_column_ranges(
    catalog: &Catalog,
    ranges: &[(i64, i64)],
) -> (TableId, crate::catalog::ColumnId, Vec<DataFileId>) {
    let seeded = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("a")])
                .await?;
            let column = tx.columns_of(table).await?[0].id;
            let mut files = Vec::new();
            for (index, (low, high)) in ranges.iter().enumerate() {
                let mut file = parquet_file(
                    &format!("data{index}.parquet"),
                    10,
                    ParquetSize::recorded(1024, 64),
                );
                file.column_stats.push(crate::catalog::FileColumnStats {
                    column_id: column,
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
                files.push(tx.register_data_file(table, file).await?);
            }
            *seeded.lock().unwrap() = Some((table, column, files));
            Ok(())
        })
        .await
        .unwrap();
    seeded.into_inner().unwrap().unwrap()
}

/// A table `mapped` with columns `payload`, `id` and `region`, and a name
/// mapping over them with `id` nested under `payload` and `region` read
/// from the hive path. Returns the table, the mapping and the snapshot
/// that created them.
pub(crate) async fn seed_mapped_table(
    catalog: &Catalog,
) -> (TableId, crate::catalog::MappingId, SnapshotId) {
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
