use super::*;
use crate::{
    store::{
        handle::ScanShape,
        key::{EntityKind, current_entity_kind_prefix, history_entity_kind_prefix},
        proto::FileColumnStatsValue,
    },
    transaction::migration::legacy,
};

/// A row as a file-major writer keyed it: the ids in the order that writer
/// stored them, under the same prefix the column-major order uses.
fn file_major(
    table_id: u64,
    data_file_id: u64,
    column_id: u64,
    end_snapshot: Option<u64>,
) -> Vec<u8> {
    let mut key = match end_snapshot {
        Some(_) => history_entity_kind_prefix(EntityKind::FileColumnStats),
        None => current_entity_kind_prefix(EntityKind::FileColumnStats),
    };
    for id in [table_id, data_file_id, column_id] {
        key.extend_from_slice(&id.to_be_bytes());
    }
    if let Some(end_snapshot) = end_snapshot {
        key.extend_from_slice(&end_snapshot.to_be_bytes());
    }
    key
}

fn stats(table_id: u64, data_file_id: u64, column_id: u64) -> Vec<u8> {
    value::encode_value(&FileColumnStatsValue {
        table_id,
        data_file_id,
        column_id,
        column_size_bytes: 64,
        ..Default::default()
    })
}

/// A store a file-major writer left, with history rows whose ids sort
/// below every current row's: the case a clear that carried one range's
/// cursor into the other would skip.
async fn file_major_store() -> Arc<InMemory> {
    let objects = Arc::new(InMemory::new());
    let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    catalog.close().await.unwrap();
    legacy::stamp(objects.clone(), &CatalogOptions::default(), 15)
        .await
        .unwrap();

    let db = open_migrator(&objects).await;
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    for (data_file_id, column_id) in [(9, 1), (9, 2)] {
        tx.put(
            file_major(1, data_file_id, column_id, None),
            stats(1, data_file_id, column_id),
        )
        .unwrap();
    }
    tx.put(file_major(1, 3, 1, Some(5)), stats(1, 3, 1))
        .unwrap();
    tx.commit()
        .await
        .unwrap()
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    db.close().await.unwrap();
    objects
}

/// Every statistics row, as the ids its key names and the ids its value
/// carries. The two agree only where the key is in the order the reader
/// decodes.
async fn keyed_stats(objects: &Arc<InMemory>) -> Vec<((u64, u64, u64), (u64, u64, u64))> {
    let db = open_migrator(objects).await;
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut keyed = Vec::new();
    for prefix in [
        current_entity_kind_prefix(EntityKind::FileColumnStats),
        history_entity_kind_prefix(EntityKind::FileColumnStats),
    ] {
        let mut rows = ReadHandle::Tx(&tx)
            .scan_prefix(prefix, .., ScanShape::bounded().reuse_only())
            .await
            .unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            let entity = match Key::decode(&row.key).unwrap() {
                Key::Current(crate::store::key::CurrentKey::Entity(entity)) => entity,
                Key::History(history) => history.entity,
                other => panic!("statistics prefix held {other:?}"),
            };
            let EntityKey::FileColumnStats {
                table_id,
                column_id,
                data_file_id,
            } = entity
            else {
                panic!("statistics prefix held {entity:?}")
            };
            let value: FileColumnStatsValue = value::decode_value(&row.value).unwrap();
            keyed.push((
                (table_id, column_id, data_file_id),
                (value.table_id, value.column_id, value.data_file_id),
            ));
        }
    }
    tx.rollback();
    db.close().await.unwrap();
    keyed.sort_unstable();
    keyed
}

#[tokio::test]
async fn the_rekey_leaves_every_statistics_row_under_the_ids_its_value_carries() {
    let objects = file_major_store().await;
    let report = Catalog::migrate(
        objects.clone(),
        CatalogOptions::default(),
        MigrationRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        (report.from_format, report.to_format),
        (15, MAX_FORMAT_VERSION)
    );

    let keyed = keyed_stats(&objects).await;
    assert_eq!(
        keyed,
        [
            ((1, 1, 3), (1, 1, 3)),
            ((1, 1, 9), (1, 1, 9)),
            ((1, 2, 9), (1, 2, 9)),
        ]
    );
}

#[tokio::test]
async fn an_interrupted_rekey_resumes_to_the_same_rows() {
    for point in [
        CrashPoint::AfterStart,
        CrashPoint::AfterStep,
        CrashPoint::BeforeFinish,
    ] {
        let objects = file_major_store().await;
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
        let report = Catalog::migrate(
            objects.clone(),
            CatalogOptions::default(),
            MigrationRequest::default(),
        )
        .await
        .unwrap();
        assert_eq!(report.to_format, MAX_FORMAT_VERSION);
        assert_eq!(
            keyed_stats(&objects).await,
            [
                ((1, 1, 3), (1, 1, 3)),
                ((1, 1, 9), (1, 1, 9)),
                ((1, 2, 9), (1, 2, 9)),
            ]
        );
    }
}
