//! A head-preserving commit re-drives the head race it loses to a typed commit.

use super::*;

/// A head-preserving commit derives nothing from the head, so a race it
/// loses is moraine's own to re-drive: it lands behind the winner rather
/// than surfacing a conflict for DuckLake to retry into a session that
/// never stops committing.
#[tokio::test]
async fn a_head_preserving_commit_re_drives_its_own_lost_race() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;

    // Opened before the winner lands.
    let mut maintenance = StagedTransaction::begin_at_head(&catalog).await.unwrap();
    maintenance.stage(RowOperation::Insert {
        table: TableKind::FilesScheduledForDeletion,
        cells: vec![
            Cell::U64(77),
            Cell::Str("gone.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(7),
        ],
    });

    let file = register_file(&catalog, table, "data.parquet").await;
    let winner = catalog.materialized().await.unwrap().current_snapshot().id;

    assert_eq!(
        maintenance.commit().await.unwrap(),
        winner,
        "head-preserving: it lands on the head it finds"
    );
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, winner, "and leaves it standing");
    assert_eq!(head.scheduled_deletions().len(), 1);
    assert!(
        head.data_files[&table.get()].contains_key(&file.get()),
        "the winner's file is untouched"
    );
    catalog.close().await.unwrap();
}
