//! Group commit through the public API: several logical commits staged
//! into one batch and made durable by one flush.
//!
//! Each member is its own snapshot with its own id — a group is a batching
//! of commits, not a merging of them — and each stages against the state
//! the members before it left behind.

use std::sync::Arc;

use moraine::{Catalog, CatalogOptions, CommitMember, Error, Transaction};
use object_store::memory::InMemory;

use crate::{
    crash_recovery::freezing_store::FreezingStore,
    fixtures::{col, open_memory, seeded},
};

/// A catalog over a store that counts the writes it serves.
#[allow(clippy::unwrap_used)]
async fn counted() -> (Catalog, Arc<FreezingStore>) {
    let store = Arc::new(FreezingStore::thawed(Arc::new(InMemory::new())));
    let catalog = Catalog::open(store.clone(), CatalogOptions::default())
        .await
        .unwrap();
    (catalog, store)
}

/// The headline property: three logical commits cost the object-store
/// writes of one, because they share a batch and a flush.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn a_group_costs_one_flush_where_separate_commits_cost_one_each() {
    let (catalog, store) = counted().await;

    let before_separate = store.writes_attempted();
    for name in ["s1", "s2", "s3"] {
        catalog
            .commit(async move |tx| tx.create_schema(name).await.map(|_| ()))
            .await
            .unwrap();
    }
    let separate = store.writes_attempted() - before_separate;

    let before_group = store.writes_attempted();
    catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("g1").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("g2").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("g3").await.map(|_| ()) })
            },
        ])
        .await
        .unwrap();
    let grouped = store.writes_attempted() - before_group;

    assert!(
        grouped > 0 && grouped < separate,
        "three grouped commits wrote {grouped} objects, three separate ones {separate}; \
         grouping is supposed to amortize the flush"
    );
    catalog.close().await.unwrap();
}

/// Every member mints its own snapshot, numbered consecutively from the
/// head the group started at, and the returned ids are in member order.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn every_member_mints_its_own_consecutive_snapshot() {
    let catalog = open_memory().await;
    let start = catalog
        .read_scope()
        .await
        .unwrap()
        .current_snapshot()
        .id
        .get();

    let ids = catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("one").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("two").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("three").await.map(|_| ()) })
            },
        ])
        .await
        .unwrap();

    assert_eq!(
        ids.iter().map(|id| id.get()).collect::<Vec<_>>(),
        vec![start + 1, start + 2, start + 3]
    );
    let head = catalog.read_scope().await.unwrap();
    assert_eq!(head.current_snapshot().id.get(), start + 3);
    for name in ["one", "two", "three"] {
        assert!(
            head.schema_by_name(name).await.unwrap().is_some(),
            "{name} is missing"
        );
    }
    catalog.close().await.unwrap();
}

/// A member stages against what the members before it left, not against
/// the head the group started at.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used)]
async fn a_member_sees_the_state_the_previous_member_committed() {
    let catalog = open_memory().await;

    catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move {
                    let schema = tx.create_schema("shop").await?;
                    tx.create_table(schema, "orders", &[col("id")])
                        .await
                        .map(|_| ())
                })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move {
                    let schema = tx
                        .schema_by_name("shop")
                        .await
                        .unwrap()
                        .expect("the first member's schema");
                    let table = tx
                        .table_by_name(schema.id, "orders")
                        .await
                        .unwrap()
                        .expect("the first member's table");
                    tx.add_column(table.id, &col("total")).await.map(|_| ())
                })
            },
        ])
        .await
        .unwrap();

    let head = catalog.read_scope().await.unwrap();
    let schema = head.schema_by_name("shop").await.unwrap().unwrap();
    let table = head
        .table_by_name(schema.id, "orders")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.columns_of(table.id).await.unwrap().len(), 2);
    catalog.close().await.unwrap();
}

/// One batch, but not one snapshot: time travel resolves each member's id
/// to exactly the state that member left.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn time_travel_resolves_each_member_separately() {
    let catalog = open_memory().await;

    let ids = catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("first").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("second").await.map(|_| ()) })
            },
        ])
        .await
        .unwrap();

    let after_first = catalog.read_scope_at(ids[0]).await.unwrap();
    assert!(after_first.schema_by_name("first").await.unwrap().is_some());
    assert!(
        after_first
            .schema_by_name("second")
            .await
            .unwrap()
            .is_none(),
        "the second member's schema must not exist at the first member's snapshot"
    );

    let after_second = catalog.read_scope_at(ids[1]).await.unwrap();
    assert!(
        after_second
            .schema_by_name("first")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        after_second
            .schema_by_name("second")
            .await
            .unwrap()
            .is_some()
    );
    catalog.close().await.unwrap();
}

/// A member that stages nothing mints nothing, exactly as a lone commit of
/// the same closure would: it reports the head standing at its turn.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn a_member_that_stages_nothing_mints_no_snapshot() {
    let catalog = open_memory().await;
    let start = catalog
        .read_scope()
        .await
        .unwrap()
        .current_snapshot()
        .id
        .get();

    let ids = catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("before").await.map(|_| ()) })
            },
            &|_tx: &mut Transaction| Box::pin(async move { Ok(()) }),
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("after").await.map(|_| ()) })
            },
        ])
        .await
        .unwrap();

    assert_eq!(
        ids.iter().map(|id| id.get()).collect::<Vec<_>>(),
        vec![start + 1, start + 1, start + 2],
        "an empty member reports the head standing at its turn"
    );
    catalog.close().await.unwrap();
}

/// A group of no members commits nothing and reports nothing.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn an_empty_group_commits_nothing() {
    let catalog = open_memory().await;
    let start = catalog.read_scope().await.unwrap().current_snapshot().id;

    let members: [CommitMember<'_>; 0] = [];
    assert!(catalog.commit_group(&members).await.unwrap().is_empty());

    assert_eq!(
        catalog.read_scope().await.unwrap().current_snapshot().id,
        start
    );
    catalog.close().await.unwrap();
}

/// A group is one batch, so a member that fails takes the whole group with
/// it — including the members that already staged. The failure here is one
/// only the folded premise can produce: the second member sees the first
/// member's schema and refuses the duplicate.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn a_failing_member_aborts_the_whole_group() {
    let catalog = open_memory().await;
    let start = catalog.read_scope().await.unwrap().current_snapshot().id;

    let err = catalog
        .commit_group(&[
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("dup").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("dup").await.map(|_| ()) })
            },
            &|tx: &mut Transaction| {
                Box::pin(async move { tx.create_schema("never").await.map(|_| ()) })
            },
        ])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::AlreadyExists(_)), "{err:?}");

    let head = catalog.read_scope().await.unwrap();
    assert_eq!(
        head.current_snapshot().id,
        start,
        "an aborted group must leave the head where it was"
    );
    assert!(head.schema_by_name("dup").await.unwrap().is_none());
    assert!(head.schema_by_name("never").await.unwrap().is_none());
    catalog.close().await.unwrap();
}

/// A group of one is the ordinary commit: same snapshot, same effect.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn a_group_of_one_is_an_ordinary_commit() {
    let catalog = open_memory().await;
    let start = catalog
        .read_scope()
        .await
        .unwrap()
        .current_snapshot()
        .id
        .get();

    let ids = catalog
        .commit_group(&[&|tx: &mut Transaction| {
            Box::pin(async move { tx.create_schema("alone").await.map(|_| ()) })
        }])
        .await
        .unwrap();

    assert_eq!(
        ids.iter().map(|id| id.get()).collect::<Vec<_>>(),
        vec![start + 1]
    );
    assert!(
        catalog
            .read_scope()
            .await
            .unwrap()
            .schema_by_name("alone")
            .await
            .unwrap()
            .is_some()
    );
    catalog.close().await.unwrap();
}

/// Grouping does not need asking for: concurrent commits meet in whichever
/// batch is forming, so a burst of them costs far fewer flushes than the
/// same commits one at a time — while each still mints its own snapshot.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::unwrap_used)]
async fn concurrent_commits_coalesce_without_being_asked() {
    const COMMITS: usize = 8;
    let (catalog, store) = counted().await;

    // The baseline: the same commits one at a time, each its own flush.
    let before_separate = store.writes_attempted();
    for round in 0..COMMITS {
        let name = format!("alone_{round}");
        catalog
            .commit(async move |tx| tx.create_schema(&name).await.map(|_| ()))
            .await
            .unwrap();
    }
    let separate = store.writes_attempted() - before_separate;

    let before_together = store.writes_attempted();
    let mut running = Vec::new();
    for round in 0..COMMITS {
        let catalog = catalog.clone();
        let name = format!("together_{round}");
        running.push(tokio::spawn(async move {
            catalog
                .commit(async move |tx| tx.create_schema(&name).await.map(|_| ()))
                .await
        }));
    }
    let mut ids = Vec::new();
    for commit in running {
        ids.push(commit.await.unwrap().unwrap().get());
    }
    let together = store.writes_attempted() - before_together;

    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids.len(),
        COMMITS,
        "every coalesced commit still mints a snapshot of its own"
    );
    assert!(
        together < separate,
        "{COMMITS} concurrent commits wrote {together} objects, the same {COMMITS} one at a \
         time wrote {separate}; concurrent commits are supposed to share batches"
    );
    catalog.close().await.unwrap();
}

/// A commit whose future is dropped — the shape a host interrupt takes —
/// must not leave the batch it was joining waiting for a member that will
/// never arrive. The deadline sweeps across the commit's life so the drop
/// lands before staging, during it, and while waiting for the flush.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::unwrap_used)]
async fn a_cancelled_commit_never_strands_the_batch_it_left() {
    let catalog = open_memory().await;

    for round in 0..16_u64 {
        let abandoning = catalog.clone();
        let doomed = format!("doomed_{round}");
        let giving_up = tokio::spawn(async move {
            let deadline = std::time::Duration::from_micros(round * 200 + 1);
            let _ = tokio::time::timeout(
                deadline,
                abandoning.commit(async move |tx| tx.create_schema(&doomed).await.map(|_| ())),
            )
            .await;
        });

        let surviving = catalog.clone();
        let name = format!("survivor_{round}");
        let lands = tokio::spawn(async move {
            surviving
                .commit(async move |tx| tx.create_schema(&name).await.map(|_| ()))
                .await
        });

        giving_up.await.unwrap();
        // A strand would hang here rather than fail, so it is bounded.
        let landed = tokio::time::timeout(std::time::Duration::from_secs(10), lands)
            .await
            .unwrap_or_else(|_| panic!("round {round}: a commit was stranded by a cancelled one"));
        landed.unwrap().unwrap();
    }

    let head = catalog.read_scope().await.unwrap();
    for round in 0..16 {
        assert!(
            head.schema_by_name(&format!("survivor_{round}"))
                .await
                .unwrap()
                .is_some(),
            "round {round}'s surviving commit is missing"
        );
    }
    catalog.close().await.unwrap();
}

/// A group races a concurrent commit exactly as a lone commit does: a
/// disjoint loser re-runs every member against the winner's state and
/// lands, with no member left behind.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::unwrap_used)]
async fn a_group_losing_a_disjoint_race_retries_every_member() {
    let (catalog, _s, a, b) = seeded().await;
    let grouped = catalog.clone();
    let lone = catalog.clone();

    let group = tokio::spawn(async move {
        grouped
            .commit_group(&[
                &|tx: &mut Transaction| {
                    Box::pin(async move { tx.add_column(a, &col("g1")).await.map(|_| ()) })
                },
                &|tx: &mut Transaction| {
                    Box::pin(async move { tx.add_column(a, &col("g2")).await.map(|_| ()) })
                },
            ])
            .await
    });
    let single = tokio::spawn(async move {
        lone.commit(async move |tx| tx.add_column(b, &col("s1")).await.map(|_| ()))
            .await
    });
    group.await.unwrap().unwrap();
    single.await.unwrap().unwrap();

    let head = catalog.read_scope().await.unwrap();
    assert_eq!(
        head.columns_of(a).await.unwrap().len(),
        3,
        "both grouped members must land"
    );
    assert_eq!(head.columns_of(b).await.unwrap().len(), 2);
    catalog.close().await.unwrap();
}

/// A writer without siblings pays no flush spacing: each commit flushes at
/// once, and one flush per commit is what it cost before too.
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn a_writer_without_siblings_pays_no_spacing() {
    use std::time::{Duration, Instant};

    let spacing = Duration::from_millis(100);
    let (catalog, store) = {
        let store = Arc::new(FreezingStore::thawed(Arc::new(InMemory::new())));
        let mut options = CatalogOptions::default();
        options.flush_interval = spacing;
        let catalog = Catalog::open(store.clone(), options).await.unwrap();
        (catalog, store)
    };

    let started = Instant::now();
    let before = store.writes_attempted();
    for index in 0..5 {
        catalog
            .commit(async |tx| {
                tx.create_schema(&format!("s{index}")).await?;
                Ok(())
            })
            .await
            .unwrap();
    }
    let elapsed = started.elapsed();
    let writes = store.writes_attempted() - before;

    assert!(
        elapsed < spacing * 3,
        "five lone commits took {elapsed:?}; each waiting the spacing out would be 400ms+"
    );
    assert!(
        writes <= 5 * 3,
        "a lone commit costs one flush, not a burst of writes: {writes} for five"
    );
    catalog.close().await.unwrap();
}
