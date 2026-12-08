use object_store::ObjectStoreExt;

use super::*;
use crate::catalog::{ColumnId, TableId};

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
