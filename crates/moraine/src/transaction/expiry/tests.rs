//! The planner against a live catalog: what an expired snapshot takes with
//! it, what survives, and what the sweeps reclaim afterwards.

use std::sync::Mutex;

use super::*;
use crate::{
    MaintenanceRequest,
    catalog::{Catalog, MappingId, OptionScope, SchemaId, SnapshotId, TableId, TagTarget},
    transaction::fixtures::*,
};

/// Expires `snapshots` through the planner, landing snapshot-preserving, and
/// returns what the landed plan reported.
async fn expire(catalog: &Catalog, snapshots: &[SnapshotId]) -> Result<ExpiryReport> {
    let ids: Vec<u64> = snapshots.iter().map(|snapshot| snapshot.get()).collect();
    let report = Mutex::new(ExpiryReport::default());
    commit::commit_snapshot_preserving(
        &catalog.store(),
        catalog.folded_head(),
        &catalog.cache_counters(),
        catalog.commits(),
        async |attempt| {
            let (writes, planned) = plan_expiry(attempt, catalog.folded_head(), &ids).await?;
            *report.lock().unwrap() = planned;
            Ok(writes)
        },
    )
    .await?;
    Ok(report.into_inner().unwrap())
}

/// Lands `writes` as one snapshot-preserving commit, returning the head it
/// left unchanged.
async fn land(catalog: &Catalog, writes: Vec<StagedWrite>) -> SnapshotId {
    commit::commit_snapshot_preserving(
        &catalog.store(),
        catalog.folded_head(),
        &catalog.cache_counters(),
        catalog.commits(),
        async |_| Ok(writes.clone()),
    )
    .await
    .unwrap();
    catalog.materialized().await.unwrap().current_snapshot().id
}

/// Expiring the snapshot that registered a file the next one dropped takes
/// the dead snapshot record and history row, schedules the file under its
/// table path, and leaves the head where it was.
#[tokio::test]
async fn planned_expiry_prunes_history_and_schedules_files_without_advancing_head() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let report = expire(&catalog, &[seed.created]).await.unwrap();

    assert!(report.removed_mappings.is_empty());
    let head = catalog.materialized().await.unwrap();
    assert_eq!(
        head.current_snapshot().id,
        seed.dropped,
        "maintenance must not advance head"
    );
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

/// A file taken off the schedule leaves no row behind, and the head stays.
#[tokio::test]
async fn removing_scheduled_files_clears_their_rows() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;
    expire(&catalog, &[seed.created]).await.unwrap();
    assert_eq!(
        catalog
            .materialized()
            .await
            .unwrap()
            .scheduled_deletions()
            .len(),
        1
    );

    let landed = land(&catalog, schedule_removal(&[seed.file.get()])).await;

    assert_eq!(landed, seed.dropped, "maintenance must not advance head");
    let head = catalog.materialized().await.unwrap();
    assert!(head.scheduled_deletions().is_empty());
    assert_eq!(head.current_snapshot().id, seed.dropped);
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

    expire(&catalog, &[seed.created, seed.dropped])
        .await
        .unwrap();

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
    assert!(
        crate::ffi_support::dump_file_column_stats(&catalog)
            .await
            .unwrap()
            .is_empty()
    );
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, dropping);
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

/// Expiring the head is refused before anything is written.
#[tokio::test]
async fn expiring_the_head_snapshot_is_rejected() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;
    let before = crate::ffi_support::head_stamp(&catalog).await.unwrap();

    let error = expire(&catalog, &[seed.created, seed.dropped])
        .await
        .unwrap_err();

    assert!(matches!(error, Error::Constraint(_)), "{error}");
    assert_eq!(
        crate::ffi_support::head_stamp(&catalog).await.unwrap(),
        before,
        "nothing landed"
    );
    assert!(
        catalog.materialized_at(seed.created).await.is_ok(),
        "the other named snapshot stays too"
    );
    catalog.close().await.unwrap();
}

/// The statistics sweep reclaims each orphan exactly once, and the view
/// the writer serves shrinks by what it took.
#[tokio::test]
async fn the_file_stats_sweep_reclaims_each_orphan_once() {
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    // Prune the history row the file was resolvable through, but not its
    // statistics, which orphans them.
    land(
        &catalog,
        vec![
            (
                Key::Snapshot {
                    snapshot_id: seed.created.get(),
                }
                .encode(),
                None,
            ),
            (
                Key::history(
                    EntityKey::File {
                        table_id: seed.table.get(),
                        data_file_id: seed.file.get(),
                    },
                    seed.dropped.get(),
                )
                .encode(),
                None,
            ),
        ],
    )
    .await;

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

/// How many inline records table 1 has in the store, registered or not.
async fn inlined_records(catalog: &Catalog) -> usize {
    let tx = catalog.begin_write_tx().unwrap();
    let keys = store_inline::scan_inline_table_keys(ReadHandle::Tx(&tx), 1)
        .await
        .unwrap();
    tx.rollback();
    keys.len()
}

/// Inline rows under a table id the catalog records nowhere, as a dropped
/// table's rows stand once expiry has pruned its history, are the sweep's.
#[tokio::test]
async fn maintenance_sweeps_inlined_records_of_a_table_the_catalog_forgot() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let created = catalog.materialized().await.unwrap().current_snapshot().id;
    let inlined = inline_insert(&catalog, 0, &[1, 2]).await;
    catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();
    expire(&catalog, &[created, inlined]).await.unwrap();
    assert!(
        inlined_records(&catalog).await > 0,
        "the rows outlive the table's history"
    );

    let report = catalog
        .maintain(MaintenanceRequest::default())
        .await
        .unwrap();

    assert_eq!(report.inline_tables_swept, 1);
    assert!(report.inline_records_reclaimed > 0);
    assert_eq!(inlined_records(&catalog).await, 0);

    let again = catalog
        .maintain(MaintenanceRequest::default())
        .await
        .unwrap();
    assert_eq!(again.inline_tables_swept, 0, "a second pass finds nothing");
    catalog.close().await.unwrap();
}

/// Expiring a dead table deregisters every version it had in one commit;
/// twin versions among them all still resolve, so the sweep that follows
/// and any attach between read the table's records without error.
#[tokio::test]
async fn expiring_a_dead_table_with_twin_versions_leaves_its_schemas_resolvable() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let created = catalog.materialized().await.unwrap().current_snapshot().id;
    let mut inserted = Vec::new();
    for schema_version in [1, 3, 5] {
        inserted.push(
            catalog
                .commit(async |tx| {
                    tx.register_inline_table(table, schema_version, b"same")
                        .await?;
                    tx.inline_insert(
                        table,
                        &crate::catalog::InlineChunk {
                            schema_version,
                            arrow_schema: b"same".to_vec(),
                            arrow_body: b"chunk".to_vec(),
                            row_count: 1,
                        },
                    )
                    .await
                    .map(|_| ())
                })
                .await
                .unwrap(),
        );
    }
    catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();

    let mut expired = vec![created];
    expired.extend(inserted);
    expire(&catalog, &expired).await.unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let resolved =
        store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get()).await;
    tx.rollback();
    let references: Vec<_> = schemas
        .iter()
        .map(|(version, value)| (*version, value.same_as_version))
        .collect();
    assert_eq!(references, vec![(1, None), (3, Some(1)), (5, Some(1))]);
    assert!(resolved.is_ok(), "{resolved:?}");
    assert!(
        catalog
            .repair_inline_schema_references()
            .await
            .unwrap()
            .is_empty()
    );
    catalog.close().await.unwrap();
}

/// A table ended but still recorded is reachable by a read below the drop,
/// so its inlined rows stay until expiry takes the history.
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
        .maintain(MaintenanceRequest::default())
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

/// Creates a mapped table, drops it, and moves the head past the drop,
/// returning the table, its mapping, and the snapshots below the head.
async fn seed_dead_mapped_table(catalog: &Catalog) -> (TableId, MappingId, Vec<SnapshotId>) {
    let (table, mapping, created) = seed_mapped_table(catalog).await;
    let dropped = catalog
        .commit(async |tx| tx.drop_table(table).await)
        .await
        .unwrap();
    catalog
        .commit(async |tx| {
            tx.create_table(SchemaId::new(0), "after", &[bigint_column("a")])
                .await
                .map(|_| ())
        })
        .await
        .unwrap();
    (table, mapping, vec![created, dropped])
}

/// Expiring every snapshot that saw a mapped table reclaims the mapping
/// record with the table, its embedded rows with it, and reports it.
#[tokio::test]
async fn expiring_every_snapshot_that_saw_a_mapped_table_reclaims_its_mapping() {
    let catalog = open().await;
    let (table, mapping, below_head) = seed_dead_mapped_table(&catalog).await;
    assert!(
        catalog.materialized().await.unwrap().mappings[&table.get()].contains_key(&mapping.get()),
        "the drop alone leaves the mapping standing"
    );

    let report = expire(&catalog, &below_head).await.unwrap();

    assert_eq!(report.removed_mappings, vec![mapping.get()]);
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.mappings
            .get(&table.get())
            .is_none_or(|per_table| !per_table.contains_key(&mapping.get())),
        "the mapping record must be gone"
    );
    assert!(
        crate::ffi_support::dump_mappings(&catalog)
            .await
            .unwrap()
            .is_empty(),
        "no mapping row may survive its record"
    );
    assert!(
        crate::ffi_support::dump_name_mapping_rows(&catalog)
            .await
            .unwrap()
            .is_empty(),
        "the embedded rows go with the record"
    );
    let tables: Vec<u64> = crate::ffi_support::dump_tables(&catalog)
        .await
        .unwrap()
        .iter()
        .map(|record| record.table_id)
        .collect();
    assert!(
        !tables.contains(&table.get()),
        "the dead table goes with its mapping: {tables:?}"
    );
    catalog.close().await.unwrap();
}

/// A view held from before a mapping's expiry cannot replay it: the
/// snapshot-preserving commit moves the batch count but not the snapshot, so
/// `refresh` declines and a fresh materialization is what drops the mapping.
#[tokio::test]
async fn a_held_view_rematerializes_across_a_mapping_expiry() {
    let catalog = open().await;
    let (table, mapping, below_head) = seed_dead_mapped_table(&catalog).await;
    let tx = catalog.begin_write_tx().unwrap();
    let behind = commit::materialize(ReadHandle::Tx(&tx), None)
        .await
        .unwrap();
    tx.rollback();
    assert!(behind.mappings[&table.get()].contains_key(&mapping.get()));

    expire(&catalog, &below_head).await.unwrap();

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
    assert!(full.live_entity_count() < behind.live_entity_count());
    catalog.close().await.unwrap();
}

/// A dead tag entry is edited out of its container where it stands, and a
/// container with no entry left is deleted.
#[tokio::test]
async fn an_expiry_removes_dead_tag_entries_and_an_emptied_container() {
    let catalog = open().await;
    let (table, _) = seed_table(&catalog).await;
    let target = TagTarget::Table(table);
    let first = catalog
        .commit(async |tx| tx.set_tag(target, "owner", "ada").await)
        .await
        .unwrap();
    let second = catalog
        .commit(async |tx| tx.set_tag(target, "owner", "grace").await)
        .await
        .unwrap();

    expire(&catalog, &[first]).await.unwrap();

    let values: Vec<String> = crate::ffi_support::dump_tags(&catalog)
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.object_id == table.get())
        .map(|row| row.value)
        .collect();
    assert_eq!(
        values,
        vec!["grace"],
        "the superseded entry goes, the live one stays"
    );

    catalog
        .commit(async |tx| tx.remove_tag(target, "owner").await)
        .await
        .unwrap();
    expire(&catalog, &[second]).await.unwrap();

    assert!(
        crate::ffi_support::dump_tags(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|row| row.object_id != table.get()),
        "an emptied container is deleted"
    );
    assert!(
        !catalog
            .materialized()
            .await
            .unwrap()
            .tags
            .contains_key(&table.get())
    );
    catalog.close().await.unwrap();
}

/// Expiring a dead schema takes its versions and leaves the options of the
/// schemas that survive.
#[tokio::test]
async fn an_expiry_of_a_dead_schema_keeps_the_surviving_schemas_options() {
    let catalog = open().await;
    let created = Mutex::new(None);
    let seeded = catalog
        .commit(async |tx| {
            let dead = tx.create_schema("staging").await?;
            let kept = tx.create_schema("warehouse").await?;
            tx.set_option(OptionScope::Schema(kept), "owner", "analytics")
                .await?;
            *created.lock().unwrap() = Some((dead, kept));
            Ok(())
        })
        .await
        .unwrap();
    let (dead, kept) = created.into_inner().unwrap().unwrap();
    catalog
        .commit(async |tx| tx.drop_schema(dead).await)
        .await
        .unwrap();

    expire(&catalog, &[seeded]).await.unwrap();

    let schemas = crate::ffi_support::dump_schemas(&catalog).await.unwrap();
    assert!(
        schemas.iter().all(|schema| schema.schema_id != dead.get()),
        "the dead schema's versions go: {schemas:?}"
    );
    assert!(schemas.iter().any(|schema| schema.schema_id == kept.get()));
    let schema_options: Vec<Option<u64>> = crate::ffi_support::dump_options(&catalog)
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.scope.as_deref() == Some("schema"))
        .map(|row| row.scope_id)
        .collect();
    assert_eq!(schema_options, vec![Some(kept.get())]);
    catalog.close().await.unwrap();
}
