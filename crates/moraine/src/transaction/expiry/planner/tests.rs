use super::*;
use crate::{
    Catalog,
    store::{
        handle::ReadHandle,
        key::{EntityKey, InlineKey},
        value,
    },
    transaction::{commit, fixtures::*},
};

async fn hold(catalog: &Catalog, writes: &[StagedWrite]) -> Result<Option<Plan>> {
    let store = catalog.store();
    let session = store.begin_commit_session().await.unwrap();
    let head = commit::header(session.handle()).await.unwrap();
    let outcome = Plan::hold(
        &SnapshotPreservingAttempt {
            session: &session,
            head: &head,
            transaction_id: 0,
        },
        writes.to_vec(),
        true,
    )
    .await?;
    Ok(match outcome {
        Held::Plan(plan) => Some(plan),
        Held::Unheld(_) => None,
    })
}

async fn capture(catalog: &Catalog, writes: &[StagedWrite]) -> Option<Plan> {
    hold(catalog, writes).await.unwrap()
}

async fn valid(catalog: &Catalog, plan: &Plan) -> bool {
    let store = catalog.store();
    let session = store.begin_commit_session().await.unwrap();
    let head = commit::header(session.handle()).await.unwrap();
    plan.valid(&SnapshotPreservingAttempt {
        session: &session,
        head: &head,
        transaction_id: 0,
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn grouped_appends_cover_one_batch_and_allow_reuse() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let cached = capture(&catalog, &schedule_removal(&[999])).await.unwrap();
    let append: crate::CommitMember<'_> = &|tx: &mut crate::Transaction| {
        Box::pin(async move {
            tx.register_data_file(
                table,
                parquet_file("group.parquet", 10, ParquetSize::recorded(1024, 64)),
            )
            .await?;
            Ok(())
        })
    };
    catalog.commit_group(&[append, append]).await.unwrap();
    assert!(valid(&catalog, &cached).await);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn changed_values_and_schema_changes_refuse_reuse() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let writes = vec![(
        Key::current(EntityKey::TableStats {
            table_id: table.get(),
        })
        .encode(),
        Some(vec![1]),
    )];
    let cached = capture(&catalog, &writes).await.unwrap();
    assert!(
        cached
            .prior_values
            .iter()
            .filter_map(|(_, prior)| prior.as_ref())
            .all(Bytes::is_unique)
    );
    register_file(&catalog, table, "new.parquet").await;
    assert!(!valid(&catalog, &cached).await);
    let cached = capture(&catalog, &schedule_removal(&[999])).await.unwrap();
    catalog
        .commit(async |tx| tx.create_schema("new_schema").await.map(|_| ()))
        .await
        .unwrap();
    assert!(!valid(&catalog, &cached).await);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn absent_batch_provenance_refuses_reuse() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let cached = capture(&catalog, &schedule_removal(&[999])).await.unwrap();
    register_file(&catalog, table, "new.parquet").await;
    let write = catalog.begin_write_tx().unwrap();
    let handle = ReadHandle::Tx(&write);
    let head = commit::header(handle).await.unwrap();
    let mut snapshot = read::read_snapshot(handle, head.snapshot.snapshot_id)
        .await
        .unwrap()
        .unwrap();
    snapshot.commit_batch_seq = None;
    write
        .put(
            Key::Snapshot {
                snapshot_id: snapshot.snapshot_id,
            }
            .encode(),
            value::encode_value(&snapshot),
        )
        .unwrap();
    // Model an old writer's snapshot without adding a maintenance batch.
    catalog.commit_write_tx(write).await.unwrap();
    assert!(!valid(&catalog, &cached).await);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn inline_plans_are_not_held() {
    let catalog = open().await;
    let inline = vec![(
        Key::Inline(InlineKey::Schema {
            table_id: 1,
            schema_version: 1,
        })
        .encode(),
        None,
    )];
    assert!(capture(&catalog, &inline).await.is_none());
    assert!(capture(&catalog, &schedule_removal(&[999])).await.is_some());
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn deletes_and_updates_allow_reuse_while_compaction_refuses() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let target = register_file(&catalog, table, "target.parquet").await;
    let dropped = register_file(&catalog, table, "dropped.parquet").await;
    let compacted = register_file(&catalog, table, "compacted.parquet").await;
    let cached = capture(&catalog, &schedule_removal(&[999])).await.unwrap();

    catalog
        .commit(async |tx| {
            tx.register_delete_file(
                table,
                parquet_delete_file("delete.parquet", target, 1, ParquetSize::recorded(256, 32)),
            )
            .await
            .map(|_| ())
        })
        .await
        .unwrap();
    assert!(valid(&catalog, &cached).await, "a delete keeps the plan");

    catalog
        .commit(async |tx| {
            tx.drop_data_file(table, dropped).await?;
            tx.register_data_file(
                table,
                parquet_file("rewritten.parquet", 10, ParquetSize::recorded(1024, 64)),
            )
            .await
            .map(|_| ())
        })
        .await
        .unwrap();
    assert!(valid(&catalog, &cached).await, "an update keeps the plan");

    catalog
        .commit(async |tx| tx.expire_data_file(table, compacted).await)
        .await
        .unwrap();
    assert!(!valid(&catalog, &cached).await, "a compaction re-plans");
    catalog.close().await.unwrap();
}

/// Reordering keeps the last write planned for a key, held or not.
#[tokio::test]
async fn a_key_written_twice_keeps_its_last_write() {
    let catalog = open().await;
    let key = Key::current(EntityKey::TableStats { table_id: 7 }).encode();
    let writes = vec![(key.clone(), None), (key.clone(), Some(vec![1]))];
    let kept = capture(&catalog, &writes).await.unwrap();
    assert_eq!(kept.writes, vec![(key.clone(), Some(vec![1]))]);

    let store = catalog.store();
    let session = store.begin_commit_session().await.unwrap();
    let head = commit::header(session.handle()).await.unwrap();
    let attempt = SnapshotPreservingAttempt {
        session: &session,
        head: &head,
        transaction_id: 0,
    };
    let inline = Key::Inline(InlineKey::Schema {
        table_id: 1,
        schema_version: 1,
    })
    .encode();
    let writes = vec![
        (inline.clone(), Some(vec![2])),
        (key.clone(), None),
        (inline.clone(), None),
    ];
    match Plan::hold(&attempt, writes, true).await.unwrap() {
        Held::Unheld(writes) => assert_eq!(writes, vec![(key, None), (inline, None)]),
        Held::Plan(_) => panic!("an inline plan is not held"),
    }
    catalog.close().await.unwrap();
}
