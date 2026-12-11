use super::*;
use crate::{
    ReadOnlyCatalog,
    ffi_support::{self, TableKind, metadata_cursor::MetadataCursor},
    store::proto::{DataFileValue, SchemaVersionValue, SnapshotValue},
};

async fn legacy_store(snapshots: u64) -> Arc<InMemory> {
    let objects = Arc::new(InMemory::new());
    let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let write = catalog.begin_write_tx().unwrap();
    write
        .put(
            Key::Sys(SysKey::Format).encode(),
            value::encode_value(&proto::FormatValue {
                format_version: 13,
                writer_version: "legacy".into(),
                ..Default::default()
            }),
        )
        .unwrap();
    for snapshot_id in 1..=snapshots {
        write
            .put(
                Key::Snapshot { snapshot_id }.encode(),
                value::encode_value(&SnapshotValue {
                    snapshot_id,
                    schema_version: snapshot_id,
                    schema_changed_table_ids: vec![7, 8, 7],
                    ..Default::default()
                }),
            )
            .unwrap();
    }
    for (table_id, begin_snapshot) in [(7, 1), (99, 10_000)] {
        write
            .put(
                Key::SchemaVersion {
                    table_id,
                    begin_snapshot,
                }
                .encode(),
                value::encode_value(&SchemaVersionValue {
                    schema_version: 999,
                }),
            )
            .unwrap();
    }
    for table_id in [7, 9] {
        write
            .put(
                Key::current(EntityKey::File {
                    table_id,
                    data_file_id: table_id,
                })
                .encode(),
                value::encode_value(&DataFileValue {
                    table_id,
                    data_file_id: table_id,
                    begin_snapshot: 0,
                    ..Default::default()
                }),
            )
            .unwrap();
    }
    catalog.commit_write_tx(write).await.unwrap();
    catalog.close().await.unwrap();
    objects
}

async fn rows(catalog: &ReadOnlyCatalog) -> Vec<ffi_support::SchemaVersionRow> {
    let mut cursor = MetadataCursor::open(catalog, TableKind::SchemaVersions, None, None)
        .await
        .unwrap();
    let mut rows = Vec::new();
    loop {
        let page = cursor.schema_versions().await.unwrap();
        if page.records.is_empty() {
            break;
        }
        rows.extend(page.records);
    }
    rows.sort_by_key(|row| (row.table_id, row.begin_snapshot));
    rows
}

async fn assert_backfilled(objects: &Arc<InMemory>, snapshots: u64) {
    let catalog = Catalog::open_read_only(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let read = catalog.begin_read().await.unwrap();
    let format = read::read_format(read.handle()).await.unwrap().unwrap();
    assert_eq!(format.format_version, MAX_FORMAT_VERSION);
    let records = read::scan_schema_versions(read.handle()).await.unwrap();
    assert_eq!(records.len() as u64, snapshots * 2 + 1);
    assert!(records.contains(&(7, 1, 999)));
    assert!(records.contains(&(99, 10_000, 999)));
    for snapshot in 1..=snapshots {
        assert!(records.contains(&(8, snapshot, snapshot)));
        if snapshot > 1 {
            assert!(records.contains(&(7, snapshot, snapshot)));
        }
    }
    read.finish();
    assert_eq!(
        rows(&catalog).await,
        ffi_support::dump_schema_versions(&catalog).await.unwrap()
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn schema_version_backfill_preserves_legacy_rows_and_file_floors() {
    let objects = legacy_store(513).await;
    let catalog = Catalog::open_read_only(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let before = rows(&catalog).await;
    assert_eq!(
        before,
        ffi_support::dump_schema_versions(&catalog).await.unwrap()
    );
    catalog.close().await.unwrap();
    assert_eq!(durable_state(&objects).await, (13, None));

    let report = Catalog::migrate(
        objects.clone(),
        CatalogOptions::default(),
        MigrationRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        (report.from_format, report.to_format),
        (13, MAX_FORMAT_VERSION)
    );
    assert_eq!(
        report.units_run,
        ["backfill-schema-versions", "index-file-column-bounds"]
    );
    assert_backfilled(&objects, 513).await;
    let catalog = Catalog::open_read_only(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(&catalog).await, before);
    catalog.close().await.unwrap();
    let again = Catalog::migrate(
        objects,
        CatalogOptions::default(),
        MigrationRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        (again.from_format, again.to_format),
        (MAX_FORMAT_VERSION, MAX_FORMAT_VERSION)
    );
    assert!(again.units_run.is_empty());
}

#[tokio::test]
async fn schema_version_backfill_resumes_without_publishing_an_incomplete_format() {
    for point in [
        CrashPoint::AfterStart,
        CrashPoint::AfterStep,
        CrashPoint::BeforeFinish,
        CrashPoint::AfterFinish,
    ] {
        let objects = legacy_store(257).await;
        inject_crash(Some(point));
        assert!(
            Catalog::migrate(
                objects.clone(),
                CatalogOptions::default(),
                MigrationRequest::default()
            )
            .await
            .is_err()
        );
        let (format, marker) = durable_state(&objects).await;
        if point == CrashPoint::AfterFinish {
            assert_eq!((format, marker), (14, None));
        } else {
            assert_eq!(format, 13);
            assert!(marker.is_some());
            if point == CrashPoint::AfterStep {
                let db = open_migrator(&objects).await;
                let records = read::scan_schema_versions(ReadHandle::Writer(&db))
                    .await
                    .unwrap();
                assert!(records.len() > 2 && records.len() < 257 * 2 + 1);
                db.close().await.unwrap();
            }
            assert!(matches!(
                Catalog::open_read_only(objects.clone(), CatalogOptions::default()).await,
                Err(Error::Migration(_))
            ));
        }
        let report = Catalog::migrate(
            objects.clone(),
            CatalogOptions::default(),
            MigrationRequest::default(),
        )
        .await
        .unwrap();
        assert_eq!(report.to_format, MAX_FORMAT_VERSION);
        assert_eq!(report.resumed, point != CrashPoint::AfterFinish);
        assert_backfilled(&objects, 257).await;
    }
}

#[tokio::test]
async fn schema_version_backfill_cannot_be_skipped_by_an_additive_raise() {
    let objects = legacy_store(1).await;
    let catalog = Catalog::open(objects, CatalogOptions::default())
        .await
        .unwrap();
    for dry_run in [true, false] {
        let raised = catalog.raise_format(dry_run).await.unwrap();
        assert_eq!((raised.from_format, raised.to_format), (13, 13));
    }
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn schema_version_backfill_keeps_the_old_format_when_a_snapshot_is_corrupt() {
    let objects = legacy_store(1).await;
    let db = open_migrator(&objects).await;
    db.put(Key::Snapshot { snapshot_id: 1 }.encode(), [0xff])
        .await
        .unwrap();
    db.close().await.unwrap();
    assert!(matches!(
        Catalog::migrate(
            objects.clone(),
            CatalogOptions::default(),
            MigrationRequest::default()
        )
        .await,
        Err(Error::Corruption(_))
    ));
    let (format, marker) = durable_state(&objects).await;
    assert_eq!(format, 13);
    assert!(marker.is_some());
}
