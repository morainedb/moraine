//! Maintenance requests land snapshot-preserving.

use super::*;
use crate::catalog::NameMappingDef;

fn register(baseline: SnapshotId, table: TableId, path: &str) -> CommitRequest {
    CommitRequest {
        baseline,
        operations: vec![RequestOperation::RegisterDataFile {
            placeholder: Placeholder::new(1),
            table: ObjectRef::Existing(table),
            file: parquet(path),
            mapping: None,
            column_refs: Vec::new(),
        }],
    }
}

fn file_id(receipt: &CommitReceipt) -> DataFileId {
    match receipt.created[0].1 {
        CreatedId::DataFile(id) => id,
        ref other => panic!("file placeholder resolved to {other:?}"),
    }
}

/// Expiring the snapshot that registered a file the next snapshot dropped
/// prunes the file, schedules its bytes, and leaves the head where it was.
#[tokio::test]
async fn an_expiry_request_prunes_the_dead_file_and_mints_no_snapshot() {
    let catalog = open().await;
    let (table, seeded) = seed_table(&catalog, "orders").await;
    let registered = catalog
        .commit_request(&register(seeded, table, "orders-1.parquet"))
        .await
        .unwrap();
    let file = file_id(&registered);
    let appended = registered.snapshot.unwrap();
    let dropped = catalog
        .commit_request(&CommitRequest {
            baseline: appended,
            operations: vec![RequestOperation::DropDataFile { table, file }],
        })
        .await
        .unwrap()
        .snapshot
        .unwrap();

    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline: dropped,
            operations: vec![RequestOperation::ExpireSnapshots {
                snapshots: vec![appended],
            }],
        })
        .await
        .unwrap();

    assert_eq!(receipt.snapshot, None, "maintenance mints no snapshot");
    assert!(receipt.created.is_empty());
    assert!(receipt.reclaimed_mappings.is_empty());
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, dropped);
    let scheduled: Vec<u64> = head
        .scheduled_deletions()
        .iter()
        .map(|row| row.data_file_id)
        .collect();
    assert_eq!(scheduled, vec![file.get()]);
    let expired = catalog.materialized_at(appended).await.unwrap_err();
    assert!(matches!(expired, Error::SnapshotExpired(_)), "{expired}");
    catalog.close().await.unwrap();
}

/// The receipt names the name mappings that went with a dead table.
#[tokio::test]
async fn an_expiry_request_reports_the_name_mappings_of_a_dead_table() {
    let catalog = open().await;
    let (table, seeded) = seed_table(&catalog, "orders").await;
    let mapped = catalog
        .commit_request(&CommitRequest {
            baseline: seeded,
            operations: vec![
                RequestOperation::CreateNameMapping {
                    placeholder: Placeholder::new(1),
                    table: ObjectRef::Existing(table),
                    entries: vec![NameMappingDef {
                        column_id: 1,
                        source_name: "alpha".to_string(),
                        target_field_id: 0,
                        parent_column: None,
                        is_partition: false,
                    }],
                    targets: vec![ColumnRef::Existing(ColumnId::new(1))],
                },
                RequestOperation::RegisterDataFile {
                    placeholder: Placeholder::new(2),
                    table: ObjectRef::Existing(table),
                    file: parquet("mapped.parquet"),
                    mapping: Some(ObjectRef::Created(Placeholder::new(1))),
                    column_refs: Vec::new(),
                },
            ],
        })
        .await
        .unwrap();
    let CreatedId::Mapping(mapping) = mapped.created[0].1 else {
        panic!("mapping placeholder resolved to {:?}", mapped.created[0].1)
    };
    let dropped = catalog
        .commit_request(&CommitRequest {
            baseline: mapped.snapshot.unwrap(),
            operations: vec![RequestOperation::DropTable { table }],
        })
        .await
        .unwrap()
        .snapshot
        .unwrap();

    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline: dropped,
            operations: vec![RequestOperation::ExpireSnapshots {
                snapshots: vec![seeded, mapped.snapshot.unwrap()],
            }],
        })
        .await
        .unwrap();

    assert_eq!(receipt.reclaimed_mappings, vec![mapping]);
    assert!(
        crate::ffi_support::dump_tables(&catalog)
            .await
            .unwrap()
            .is_empty(),
        "the dead table goes with its mappings"
    );
    catalog.close().await.unwrap();
}

/// Only the named schedule rows go, and the head stays.
#[tokio::test]
async fn a_remove_scheduled_files_request_removes_only_the_named_rows() {
    let catalog = open().await;
    let merged = merge_two_files(&catalog).await;
    let before = catalog.materialized().await.unwrap();
    assert_eq!(before.scheduled_deletions().len(), 2);

    let receipt = catalog
        .commit_request(&CommitRequest {
            baseline: before.current_snapshot().id,
            operations: vec![RequestOperation::RemoveScheduledFiles {
                files: vec![merged.sources.0],
            }],
        })
        .await
        .unwrap();

    assert_eq!(receipt.snapshot, None);
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, before.current_snapshot().id);
    let remaining: Vec<u64> = head
        .scheduled_deletions()
        .iter()
        .map(|row| row.data_file_id)
        .collect();
    assert_eq!(remaining, vec![merged.sources.1.get()]);
    catalog.close().await.unwrap();
}

/// Maintenance shares a request with nothing else.
#[tokio::test]
async fn a_request_mixing_maintenance_with_other_operations_is_refused() {
    let catalog = open().await;
    let (_, seeded) = seed_table(&catalog, "orders").await;

    let error = catalog
        .commit_request(&CommitRequest {
            baseline: seeded,
            operations: vec![
                RequestOperation::ExpireSnapshots {
                    snapshots: Vec::new(),
                },
                RequestOperation::SetOption {
                    scope: OptionRef::Existing(OptionScope::Global),
                    key: "k".to_string(),
                    value: "v".to_string(),
                },
            ],
        })
        .await
        .unwrap_err();

    assert!(matches!(error, Error::Constraint(_)), "{error}");
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, seeded, "nothing landed");
    catalog.close().await.unwrap();
}

/// The receipt names every file a request registered, with its table.
#[tokio::test]
async fn a_receipt_names_the_files_the_request_registered() {
    let catalog = open().await;
    let (table, seeded) = seed_table(&catalog, "orders").await;

    let receipt = catalog
        .commit_request(&register(seeded, table, "orders-1.parquet"))
        .await
        .unwrap();

    assert_eq!(receipt.registered_files, vec![(table, file_id(&receipt))]);
    catalog.close().await.unwrap();
}
