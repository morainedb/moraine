//! Snapshot-preserving commits against a moving head, and the diagnostics one
//! leaves behind.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use tracing::{Event, Subscriber, field::Visit};
use tracing_subscriber::{layer::Context, prelude::*};

use super::*;
use crate::{
    Catalog,
    store::{
        handle::ReadHandle,
        key::{CurrentKey, Key},
        proto,
        value::encode_value,
    },
    transaction::{expiry::plan_expiry, fixtures::*},
};

/// One schedule row for `data_file_id`, as a maintenance plan writes it.
fn scheduled(data_file_id: u64) -> StagedWrite {
    (
        Key::Current(CurrentKey::GcFile { data_file_id }).encode(),
        Some(encode_value(&proto::GcFileValue {
            data_file_id,
            path: "gone.parquet".to_owned(),
            path_is_relative: true,
            schedule_start_micros: 7,
        })),
    )
}

/// A writer committing concurrently cannot overtake a snapshot-preserving
/// commit. The commit holds the submission slot until its write is visible,
/// so the writer waits and lands behind it rather than moving the head out
/// from under the plan, and the commit lands on its first attempt.
#[tokio::test]
async fn a_writer_cannot_overtake_a_snapshot_preserving_commit() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let attempts = AtomicUsize::new(0);
    let writer_landed = AtomicBool::new(false);
    // A writer runs concurrently on this task, released once the commit is
    // inside its hold. `join!` avoids a spawn, which cannot prove the
    // borrowing commit future `Send`.
    let go = tokio::sync::Notify::new();

    let store = catalog.store();
    let counters = catalog.cache_counters();
    let expiry = commit_snapshot_preserving(
        &store,
        catalog.projections(),
        &counters,
        catalog.commits(),
        async |_| {
            // Release the writer once inside the hold, then give it every
            // chance to run. It cannot land while the hold stands.
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                go.notify_one();
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                assert!(
                    !writer_landed.load(Ordering::SeqCst),
                    "the writer must not land while the hold stands"
                );
            }
            Ok(vec![scheduled(77)])
        },
    );
    let writer = async {
        go.notified().await;
        let file = register_file(&catalog, table, "writer.parquet").await;
        writer_landed.store(true, Ordering::SeqCst);
        file
    };
    let preserved = catalog.materialized().await.unwrap().current_snapshot().id;
    let (landed, file) = tokio::join!(expiry, writer);
    landed.unwrap();

    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "the commit lands on its first attempt, never having lost a race"
    );

    let head = catalog.materialized().await.unwrap();
    assert_eq!(
        head.current_snapshot().id.get(),
        preserved.get() + 1,
        "the writer landed one snapshot above the head the commit preserved"
    );
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, 77, "the commit's write survives");
    assert!(
        head.data_files[&table.get()].contains_key(&file.get()),
        "the writer's file landed behind it"
    );
    catalog.close().await.unwrap();
}

#[derive(Clone, Default)]
struct CapturedCommitEvents(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl<S> tracing_subscriber::Layer<S> for CapturedCommitEvents
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        #[derive(Default)]
        struct Fields(BTreeMap<String, String>);

        impl Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().to_owned(), format!("{value:?}"));
            }

            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                self.0.insert(field.name().to_owned(), value.to_string());
            }
        }

        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            message == "scanned committed entities for expiry"
                || message == "scanned committed snapshots for expiry"
                || message == "snapshot-preserving commit landed"
        }) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(fields.0);
        }
    }
}

impl CapturedCommitEvents {
    /// Every captured `message` event carrying `transaction_id`.
    fn matching(&self, message: &str, transaction_id: &str) -> Vec<BTreeMap<String, String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|fields| {
                fields.get("message").is_some_and(|value| value == message)
                    && fields
                        .get("transaction_id")
                        .is_some_and(|value| value == transaction_id)
            })
            .cloned()
            .collect()
    }

    fn one(&self, message: &str, transaction_id: &str) -> BTreeMap<String, String> {
        let matching = self.matching(message, transaction_id);
        assert_eq!(matching.len(), 1, "events for {message}: {matching:?}");
        matching.into_iter().next().unwrap()
    }
}

/// The process-wide capture; a tracing subscriber installs once.
fn captured_commit_events() -> &'static CapturedCommitEvents {
    static EVENTS: OnceLock<CapturedCommitEvents> = OnceLock::new();
    EVENTS.get_or_init(|| {
        let events = CapturedCommitEvents::default();
        let subscriber = tracing_subscriber::registry().with(events.clone());
        assert!(
            tracing::subscriber::set_global_default(subscriber).is_ok(),
            "the unit test process installs only this tracing subscriber"
        );
        events
    })
}

/// A planner's scan events and the commit they planned share one
/// transaction id, and the commit event's phases are integer milliseconds.
#[tokio::test]
async fn a_planners_scan_events_and_its_landed_commit_share_one_transaction_id() {
    let events = captured_commit_events();
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;

    let transaction_id = Mutex::new(None);
    commit_snapshot_preserving(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        catalog.commits(),
        async |attempt| {
            *transaction_id.lock().unwrap() = Some(attempt.transaction_id);
            let (writes, _) =
                plan_expiry(attempt, catalog.projections(), &[seed.created.get()]).await?;
            Ok(writes)
        },
    )
    .await
    .unwrap();
    let transaction_id = transaction_id.into_inner().unwrap().unwrap().to_string();

    let scans = events.matching("scanned committed entities for expiry", &transaction_id);
    let tables: Vec<_> = scans
        .iter()
        .filter(|scan| scan.get("kind").map(String::as_str) == Some("Table"))
        .collect();
    assert_eq!(tables.len(), 1, "one table scan: {scans:?}");
    assert!(tables[0].contains_key("records"));
    assert!(tables[0].contains_key("extracted"));
    events.one("scanned committed snapshots for expiry", &transaction_id);

    let commit = events.one("snapshot-preserving commit landed", &transaction_id);
    assert_eq!(
        commit.get("snapshot"),
        Some(&seed.dropped.get().to_string())
    );
    for phase in [
        "plan_ms",
        "land_ms",
        "durable_ms",
        "projection_ms",
        "elapsed_ms",
    ] {
        let value = commit
            .get(phase)
            .unwrap_or_else(|| panic!("missing {phase}: {commit:?}"));
        assert!(
            value.parse::<u64>().is_ok(),
            "{phase} is not integer ms: {value}"
        );
    }
    catalog.close().await.unwrap();
}

/// Snapshot expiry keeps its held plan while a writer keeps committing
/// between its slices, and reclaims exactly what it would have alone.
#[tokio::test]
async fn an_expiry_keeps_its_plan_while_a_writer_keeps_committing() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let table = seed.table;
    let mut planner =
        crate::transaction::expiry::Planner::new(expired.clone(), vec![]).with_commit_bytes(2048);
    let store = catalog.store();

    // One slice lands, three writer commits land against the moved head,
    // then the rest of the plan lands, reusing it across them.
    assert!(
        !planner
            .land_next(
                &store,
                catalog.projections(),
                &catalog.cache_counters(),
                catalog.commits(),
            )
            .await
            .unwrap()
    );
    let mut files = Vec::new();
    for path in ["a.parquet", "b.parquet", "c.parquet"] {
        files.push(register_file(&catalog, table, path).await);
    }
    planner
        .land(
            &store,
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();

    assert_eq!(
        scans(events, &planner),
        1,
        "the writer commits keep the plan"
    );
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    for file in files {
        assert!(head.data_files[&table.get()].contains_key(&file.get()));
    }
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|snapshot| !expired.contains(&snapshot.snapshot_id)),
        "the expired snapshots are gone"
    );
    catalog.close().await.unwrap();
}

/// A grouped commit mints several snapshots under one batch sequence; a
/// maintenance batch beside it mints none but still advances the count. The
/// planner walks the batch sequences, not the snapshot total, so a
/// maintenance batch hidden between an expiry's slices forces a re-plan.
#[tokio::test]
async fn a_grouped_commit_cannot_hide_intervening_maintenance() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let table = seed.table;
    let mut planner =
        crate::transaction::expiry::Planner::new(expired.clone(), vec![]).with_commit_bytes(2048);
    let store = catalog.store();

    assert!(
        !planner
            .land_next(
                &store,
                catalog.projections(),
                &catalog.cache_counters(),
                catalog.commits(),
            )
            .await
            .unwrap()
    );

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
    commit_snapshot_preserving(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        catalog.commits(),
        async |_| Ok(vec![scheduled(88)]),
    )
    .await
    .unwrap();

    planner
        .land(
            &store,
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();

    assert_eq!(
        scans(events, &planner),
        2,
        "the hidden maintenance batch forces a re-plan"
    );
    catalog.close().await.unwrap();
}

/// Snapshot expiry keeps its held plan while a writer deletes from one file
/// and rewrites another between its slices, and reclaims what it would have.
#[tokio::test]
async fn an_expiry_keeps_its_plan_while_a_writer_deletes() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let table = seed.table;
    let target = register_file(&catalog, table, "target.parquet").await;
    let rewritten = register_file(&catalog, table, "rewritten.parquet").await;
    let mut planner =
        crate::transaction::expiry::Planner::new(expired.clone(), vec![]).with_commit_bytes(2048);
    let store = catalog.store();

    assert!(
        !planner
            .land_next(
                &store,
                catalog.projections(),
                &catalog.cache_counters(),
                catalog.commits(),
            )
            .await
            .unwrap()
    );
    // A writer deletes from one file and rewrites another between slices.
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
    catalog
        .commit(async |tx| {
            tx.drop_data_file(table, rewritten).await?;
            tx.register_data_file(
                table,
                parquet_file("rewrite.parquet", 10, ParquetSize::recorded(1024, 64)),
            )
            .await
            .map(|_| ())
        })
        .await
        .unwrap();
    planner
        .land(
            &store,
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();

    assert_eq!(
        scans(events, &planner),
        1,
        "the writer's data commits keep the plan"
    );
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    let files = &head.data_files[&table.get()];
    assert!(files.contains_key(&target.get()));
    assert!(!files.contains_key(&rewritten.get()));
    assert!(
        head.delete_files[&table.get()]
            .values()
            .any(|delete| delete.data_file_id == target.get()),
        "the concurrent delete survives"
    );
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|snapshot| !expired.contains(&snapshot.snapshot_id)),
        "the expired snapshots are gone"
    );
    catalog.close().await.unwrap();
}

/// Ten files registered one per snapshot and dropped together, then a live
/// file to move the head on; returns the snapshots to expire, every one
/// below the head.
async fn seed_dead_files(catalog: &Catalog) -> (ExpiredFile, Vec<u64>) {
    let seed = seed_expired_file(catalog).await;
    let mut files = Vec::new();
    for index in 0..10 {
        files.push(register_file(catalog, seed.table, &format!("dead-{index}.parquet")).await);
    }
    let dropped = catalog
        .commit(async |tx| {
            for file in &files {
                tx.drop_data_file(seed.table, *file).await?;
            }
            Ok(())
        })
        .await
        .unwrap();
    register_file(catalog, seed.table, "keep.parquet").await;
    let expired = (seed.created.get()..=dropped.get()).collect();
    (seed, expired)
}

fn scans(events: &CapturedCommitEvents, planner: &crate::transaction::expiry::Planner) -> usize {
    planner
        .transaction_ids
        .iter()
        .map(|id| {
            events
                .matching("scanned committed snapshots for expiry", &id.to_string())
                .len()
        })
        .sum()
}

async fn head_batch_seq(catalog: &Catalog) -> u64 {
    let write = catalog.begin_write_tx().unwrap();
    header(ReadHandle::Tx(&write)).await.unwrap().batch_seq
}

/// An expiry above the commit size lands in several commits from one scan,
/// snapshot records first, and reclaims what one commit would have.
#[tokio::test]
async fn an_expiry_above_the_commit_size_lands_in_several_commits_from_one_scan() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let before = head_batch_seq(&catalog).await;
    let mut planner =
        crate::transaction::expiry::Planner::new(expired.clone(), vec![]).with_commit_bytes(2048);

    planner
        .land(
            &catalog.store(),
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();

    assert_eq!(scans(events, &planner), 1, "the catalog is scanned once");
    assert!(
        head_batch_seq(&catalog).await >= before + 3,
        "the plan landed in several commits"
    );
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|snapshot| !expired.contains(&snapshot.snapshot_id)),
        "the expired snapshots are gone"
    );
    catalog.close().await.unwrap();
}

/// Between two commits of one expiry, an append keeps the held plan and a
/// schema change plans the remainder again.
#[tokio::test]
async fn a_schema_change_between_expiry_commits_replans_the_remainder() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let table = seed.table;
    let mut planner =
        crate::transaction::expiry::Planner::new(expired.clone(), vec![]).with_commit_bytes(2048);
    let store = catalog.store();

    assert!(
        !planner
            .land_next(
                &store,
                catalog.projections(),
                &catalog.cache_counters(),
                catalog.commits(),
            )
            .await
            .unwrap()
    );
    register_file(&catalog, table, "live.parquet").await;
    assert!(
        !planner
            .land_next(
                &store,
                catalog.projections(),
                &catalog.cache_counters(),
                catalog.commits(),
            )
            .await
            .unwrap()
    );
    assert_eq!(scans(events, &planner), 1, "an append keeps the plan");

    catalog
        .commit(async |tx| tx.create_schema("later").await.map(|_| ()))
        .await
        .unwrap();
    planner
        .land(
            &store,
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();
    assert_eq!(scans(events, &planner), 2, "a schema change plans again");

    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    assert_eq!(
        head.data_files[&table.get()].len(),
        2,
        "the live files survive"
    );
    catalog.close().await.unwrap();
}

/// A plan that cannot be held still lands in capped commits, planning
/// afresh for each, and converges on the same state.
#[tokio::test]
async fn an_unheld_plan_above_the_commit_size_lands_in_several_commits() {
    let events = captured_commit_events();
    let catalog = open().await;
    let (seed, expired) = seed_dead_files(&catalog).await;
    let before = head_batch_seq(&catalog).await;
    let mut planner = crate::transaction::expiry::Planner::new(expired.clone(), vec![])
        .with_commit_bytes(2048)
        .without_holding();

    planner
        .land(
            &catalog.store(),
            catalog.projections(),
            &catalog.cache_counters(),
            catalog.commits(),
        )
        .await
        .unwrap();

    let commits = head_batch_seq(&catalog).await - before;
    assert!(commits >= 2, "the plan landed in several commits");
    assert_eq!(
        scans(events, &planner),
        usize::try_from(commits).unwrap(),
        "every commit planned afresh"
    );
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|snapshot| !expired.contains(&snapshot.snapshot_id)),
        "the expired snapshots are gone"
    );
    catalog.close().await.unwrap();
}
