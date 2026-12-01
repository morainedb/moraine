use std::sync::Arc;

use object_store::memory::InMemory;

use super::*;
use crate::{
    Error,
    catalog::{Catalog, CatalogOptions, ColumnDef, DataFile, OptionScope, TableId},
};

async fn open() -> Catalog {
    Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
        .await
        .unwrap()
}

fn column(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        column_type: "BIGINT".to_string(),
        nulls_allowed: true,
        ..ColumnDef::default()
    }
}

fn parquet(path: &str) -> DataFile {
    DataFile {
        path: path.to_string(),
        path_is_relative: true,
        file_format: "parquet".to_string(),
        record_count: 10,
        file_size_bytes: 1_000,
        footer_size: 100,
        encryption_key: None,
        partition_values: Vec::new(),
        column_stats: Vec::new(),
    }
}

/// A table under `main`, and the snapshot that created it.
async fn seed_table(catalog: &Catalog, name: &str) -> (TableId, SnapshotId) {
    let created = std::sync::Mutex::new(None);
    let snapshot = catalog
        .commit(async |tx| {
            let schema = match tx.schema_by_name("main").await? {
                Some(schema) => schema.id,
                None => tx.create_schema("main").await?,
            };
            let table = tx
                .create_table(schema, name, &[column("a"), column("b")])
                .await?;
            *created.lock().unwrap() = Some(table);
            Ok(())
        })
        .await
        .unwrap();
    (created.into_inner().unwrap().unwrap(), snapshot)
}

/// Placeholders resolve across operations and the receipt maps each to
/// the id the commit allocated.
#[tokio::test]
async fn request_resolves_placeholders_and_reports_created_ids() {
    let catalog = open().await;
    let baseline = catalog
        .commit(async |tx| tx.create_schema("seed").await.map(|_| ()))
        .await
        .unwrap();

    let schema = Placeholder::new(1);
    let table = Placeholder::new(2);
    let file = Placeholder::new(3);
    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![
                RequestOperation::CreateSchema {
                    placeholder: schema,
                    name: "sales".to_string(),
                },
                RequestOperation::CreateTable {
                    placeholder: table,
                    schema: ObjectRef::Created(schema),
                    name: "orders".to_string(),
                    columns: vec![column("id"), column("amount")],
                },
                RequestOperation::RegisterDataFile {
                    placeholder: file,
                    table: ObjectRef::Created(table),
                    file: parquet("orders-1.parquet"),
                },
                RequestOperation::UpdateTableStats {
                    table: ObjectRef::Created(table),
                    record_count: 10,
                    file_size_bytes: 1_000,
                },
            ],
        })
        .await
        .unwrap();

    let snapshot = receipt.snapshot.expect("a snapshot was minted");
    assert_eq!(snapshot.get(), baseline.get() + 1);
    let created: std::collections::HashMap<_, _> = receipt.created.into_iter().collect();
    let CreatedId::Schema(schema_id) = created[&schema] else {
        panic!("schema placeholder resolved to {:?}", created[&schema]);
    };
    let CreatedId::Table {
        id: table_id,
        columns,
    } = &created[&table]
    else {
        panic!("table placeholder resolved to {:?}", created[&table]);
    };
    let CreatedId::DataFile(file_id) = created[&file] else {
        panic!("file placeholder resolved to {:?}", created[&file]);
    };
    assert_eq!(columns.len(), 2);

    let table_id = *table_id;
    catalog
        .commit(async |tx| {
            let info = tx.table_by_id(table_id).await?.expect("table exists");
            assert_eq!(info.schema_id, schema_id);
            assert_eq!(info.name, "orders");
            let files = tx.data_files_of(table_id).await?;
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].id, file_id);
            let stats = tx.table_stats(table_id).await?.expect("stats recorded");
            assert_eq!(stats.record_count, 10);
            Ok(())
        })
        .await
        .unwrap();
}

/// A commit landing after the request's baseline that touches the same
/// table is a conflict, even when the head is quiet while the request runs.
#[tokio::test]
async fn request_conflicts_with_an_alteration_after_its_baseline() {
    let catalog = open().await;
    let (table, baseline) = seed_table(&catalog, "orders").await;
    catalog
        .commit(async |tx| tx.add_column(table, &column("c")).await.map(|_| ()))
        .await
        .unwrap();

    let error = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![RequestOperation::RegisterDataFile {
                placeholder: Placeholder::new(1),
                table: ObjectRef::Existing(table),
                file: parquet("orders-1.parquet"),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(error, Error::CommitConflict(_)), "{error}");
    assert!(error.to_string().contains("conflict"));

    catalog
        .commit(async |tx| {
            assert!(tx.data_files_of(table).await?.is_empty());
            Ok(())
        })
        .await
        .unwrap();
}

/// Commits after the baseline that only append, or touch other tables,
/// leave the request benign.
#[tokio::test]
async fn request_tolerates_benign_commits_after_its_baseline() {
    let catalog = open().await;
    let (orders, _) = seed_table(&catalog, "orders").await;
    let (events, baseline) = seed_table(&catalog, "events").await;
    catalog
        .commit(async |tx| {
            tx.register_data_file(orders, parquet("orders-0.parquet"), &[])
                .await?;
            tx.add_column(events, &column("c")).await?;
            Ok(())
        })
        .await
        .unwrap();

    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![RequestOperation::RegisterDataFile {
                placeholder: Placeholder::new(1),
                table: ObjectRef::Existing(orders),
                file: parquet("orders-1.parquet"),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        receipt.snapshot.map(SnapshotId::get),
        Some(baseline.get() + 2)
    );
}

/// An options-only request mints no snapshot.
#[tokio::test]
async fn options_only_request_mints_no_snapshot() {
    let catalog = open().await;
    let (_, baseline) = seed_table(&catalog, "orders").await;

    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![RequestOperation::SetOption {
                scope: OptionScope::Global,
                key: "data_inlining_row_limit".to_string(),
                value: "10".to_string(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(receipt.snapshot, None);
    assert!(receipt.created.is_empty());

    catalog
        .commit(async |tx| {
            assert_eq!(tx.current_snapshot().id, baseline);
            assert_eq!(
                tx.option(OptionScope::Global, "data_inlining_row_limit")
                    .await?
                    .as_deref(),
                Some("10")
            );
            Ok(())
        })
        .await
        .unwrap();
}

/// A reference to a placeholder no earlier operation created, or a
/// baseline ahead of the head, is refused before anything is staged.
#[tokio::test]
async fn malformed_requests_are_refused() {
    let catalog = open().await;
    let (table, baseline) = seed_table(&catalog, "orders").await;

    let dangling = catalog
        .commit_request(&CommitRequest {
            baseline,
            operations: vec![RequestOperation::RegisterDataFile {
                placeholder: Placeholder::new(1),
                table: ObjectRef::Created(Placeholder::new(9)),
                file: parquet("orders-1.parquet"),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(dangling, Error::Constraint(_)), "{dangling}");

    let ahead = catalog
        .commit_request(&CommitRequest {
            baseline: SnapshotId::new(baseline.get() + 5),
            operations: vec![RequestOperation::DropTable { table }],
        })
        .await
        .unwrap_err();
    assert!(matches!(ahead, Error::Constraint(_)), "{ahead}");

    catalog
        .commit(async |tx| {
            assert!(tx.table_by_id(table).await?.is_some());
            Ok(())
        })
        .await
        .unwrap();
}
