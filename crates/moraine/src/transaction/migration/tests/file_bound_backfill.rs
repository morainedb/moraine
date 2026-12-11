use super::*;
use crate::{
    catalog::file_bounds::{BoundSide, encode_bound},
    store::{
        proto::{ColumnValue, FileColumnStatsValue},
        read::file_bounds::{ColumnBounds, pruned_files},
    },
};

/// The table, column and the ranges the fixture's files hold.
const TABLE: u64 = 7;
const COLUMN: u64 = 3;
const RANGES: [(u64, u64); 3] = [(0, 9), (20, 29), (40, 49)];

/// The column's range as a predicate carries it.
fn range(lower: u64, upper: u64) -> Vec<ColumnBounds> {
    let encode =
        |value: u64, side| encode_bound("BIGINT", side, &value.to_string(), None).ordered();
    vec![ColumnBounds {
        column_id: COLUMN,
        lower: encode(lower, BoundSide::Low),
        upper: encode(upper, BoundSide::High),
    }]
}

/// A store at the format before file bounds, holding one `BIGINT` column
/// whose files carry [`RANGES`] and no bound entries. Its statistics are
/// keyed file-major, and its column id differs from every file id so an
/// order read the wrong way round does not pass for the right one.
async fn legacy_store() -> Arc<InMemory> {
    let objects = Arc::new(InMemory::new());
    let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let write = catalog.begin_write_tx().unwrap();
    write
        .put(
            Key::Sys(SysKey::Format).encode(),
            value::encode_value(&proto::FormatValue {
                format_version: 14,
                writer_version: "legacy".into(),
                ..Default::default()
            }),
        )
        .unwrap();
    write
        .put(
            Key::current(EntityKey::Column {
                table_id: TABLE,
                column_id: COLUMN,
            })
            .encode(),
            value::encode_value(&ColumnValue {
                column_id: COLUMN,
                table_id: TABLE,
                column_name: "a".into(),
                column_type: "BIGINT".into(),
                ..Default::default()
            }),
        )
        .unwrap();
    for (data_file_id, (low, high)) in RANGES.iter().enumerate() {
        let data_file_id = data_file_id as u64;
        write
            .put(
                file_major_stats_key(TABLE, data_file_id, COLUMN, None),
                value::encode_value(&FileColumnStatsValue {
                    table_id: TABLE,
                    data_file_id,
                    column_id: COLUMN,
                    min_value: Some(low.to_string()),
                    max_value: Some(high.to_string()),
                    ..Default::default()
                }),
            )
            .unwrap();
    }
    catalog.commit_write_tx(write).await.unwrap();
    catalog.close().await.unwrap();
    objects
}

/// The backfill keys every standing statistics row, so a predicate prunes
/// the files of a store that predates the entries.
#[tokio::test]
async fn backfilled_bounds_prune_the_files_of_a_legacy_store() {
    let objects = legacy_store().await;
    let report = Catalog::migrate(
        objects.clone(),
        CatalogOptions::default(),
        MigrationRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        (report.from_format, report.to_format),
        (14, MAX_FORMAT_VERSION)
    );
    assert_eq!(
        report.units_run,
        ["index-file-column-bounds", "column-major-file-column-stats"]
    );

    let catalog = Catalog::open_read_only(objects, CatalogOptions::default())
        .await
        .unwrap();
    let session = catalog.begin_read().await.unwrap();
    let pruned = pruned_files(session.handle(), TABLE, &range(25, 30))
        .await
        .unwrap();
    assert!(pruned.skips(0), "0..9 is below the predicate");
    assert!(pruned.skips(2), "40..49 is above the predicate");
    assert!(!pruned.skips(1), "20..29 meets the predicate");
    session.finish();
    catalog.close().await.unwrap();
}
