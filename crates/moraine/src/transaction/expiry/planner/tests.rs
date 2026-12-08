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

async fn capture(catalog: &Catalog, writes: &[StagedWrite]) -> Option<Cached> {
    let store = catalog.store();
    let session = store.begin_commit_session().await.unwrap();
    let head = commit::header(session.handle()).await.unwrap();
    Cached::capture(
        &HeadPreservingAttempt {
            session: &session,
            head: &head,
            transaction_id: 0,
        },
        writes,
        &ExpiryReport::default(),
    )
    .await
    .unwrap()
}

async fn valid(catalog: &Catalog, cached: &Cached) -> bool {
    let store = catalog.store();
    let session = store.begin_commit_session().await.unwrap();
    let head = commit::header(session.handle()).await.unwrap();
    cached
        .valid(&HeadPreservingAttempt {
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
async fn changed_values_and_non_append_changes_refuse_reuse() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let writes = vec![(
        Key::current(EntityKey::TableStats {
            table_id: table.get(),
        })
        .encode(),
        None,
    )];
    let cached = capture(&catalog, &writes).await.unwrap();
    assert!(cached.prior.iter().flatten().all(Bytes::is_unique));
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
async fn large_and_inline_plans_are_not_cached() {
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
    let large = vec![(
        Key::current(EntityKey::TableStats { table_id: 1 }).encode(),
        Some(vec![0; usize::try_from(CACHE_BYTES).unwrap()]),
    )];
    assert!(capture(&catalog, &large).await.is_none());
    let write = catalog.begin_write_tx().unwrap();
    write
        .put(&large[0].0, vec![0; usize::try_from(CACHE_BYTES).unwrap()])
        .unwrap();
    catalog.commit_write_tx(write).await.unwrap();
    assert!(
        capture(&catalog, &[(large[0].0.clone(), None)])
            .await
            .is_none()
    );
    catalog.close().await.unwrap();
}
