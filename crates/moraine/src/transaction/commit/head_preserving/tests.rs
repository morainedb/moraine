//! Head-preserving commits against a moving head, and the diagnostics one
//! leaves behind.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use tracing::{Event, Subscriber, field::Visit};
use tracing_subscriber::{layer::Context, prelude::*};

use super::*;
use crate::{
    store::{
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

/// A lost head race is re-planned against the winner's head and lands
/// behind it, rather than surfacing a conflict.
#[tokio::test]
async fn a_head_preserving_commit_re_drives_its_own_lost_race() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let attempts = AtomicUsize::new(0);
    let heads = Mutex::new(Vec::new());
    let winner = Mutex::new(None);

    let landed = commit_head_preserving(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        async |attempt| {
            heads
                .lock()
                .unwrap()
                .push(attempt.head.snapshot.snapshot_id);
            // A typed commit overtakes the first plan before it lands.
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                let file = register_file(&catalog, table, "data.parquet").await;
                let head = catalog.materialized().await.unwrap().current_snapshot().id;
                *winner.lock().unwrap() = Some((file, head));
            }
            Ok(vec![scheduled(77)])
        },
    )
    .await
    .unwrap();

    let (file, winner) = winner.into_inner().unwrap().unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        *heads.lock().unwrap(),
        vec![winner.get() - 1, winner.get()],
        "the second attempt plans against the winner's head"
    );
    assert_eq!(landed.snapshot_id, winner, "it lands on the head it finds");
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, winner, "and leaves it standing");
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, 77);
    assert!(
        head.data_files[&table.get()].contains_key(&file.get()),
        "the winner's file is untouched"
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
                || message == "head-preserving commit landed"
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
    commit_head_preserving(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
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

    let commit = events.one("head-preserving commit landed", &transaction_id);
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

/// The keys the commit that minted `snapshot_id` recorded in its changelog.
async fn changelog_keys(catalog: &crate::Catalog, snapshot_id: u64) -> Vec<Vec<u8>> {
    let session = catalog.store().begin_commit_session().await.unwrap();
    crate::store::read::read_changelog(session.handle(), snapshot_id)
        .await
        .unwrap()
        .expect("a minting commit records its changelog")
        .keys
}

/// A rebasing plan that loses its race to an unrelated minting commit lands
/// on the winner's head without being planned again.
#[tokio::test]
async fn a_rebasing_commit_keeps_its_plan_across_an_unrelated_minting_commit() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let plans = AtomicUsize::new(0);
    let winner = Mutex::new(None);

    let landed = commit_head_preserving_rebasing(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        async |_| {
            if plans.fetch_add(1, Ordering::SeqCst) == 0 {
                let file = register_file(&catalog, table, "data.parquet").await;
                let head = catalog.materialized().await.unwrap().current_snapshot().id;
                *winner.lock().unwrap() = Some((file, head));
            }
            Ok(vec![scheduled(77)])
        },
    )
    .await
    .unwrap();

    let (file, winner) = winner.into_inner().unwrap().unwrap();
    assert_eq!(
        plans.load(Ordering::SeqCst),
        1,
        "the plan is not made again"
    );
    assert_eq!(landed.snapshot_id, winner, "it lands on the winner's head");
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.current_snapshot().id, winner);
    let schedule = head.scheduled_deletions();
    assert_eq!(schedule.len(), 1);
    assert_eq!(schedule[0].data_file_id, 77);
    assert!(head.data_files[&table.get()].contains_key(&file.get()));
    catalog.close().await.unwrap();
}

/// A minting commit that wrote a key the plan writes sends the plan back to
/// be made again: landing it unchanged would overwrite that write.
#[tokio::test]
async fn a_rebasing_commit_plans_again_when_the_winner_wrote_one_of_its_keys() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let stats = Key::current(crate::store::key::EntityKey::TableStats {
        table_id: table.get(),
    })
    .encode();
    let plans = AtomicUsize::new(0);
    let winner = Mutex::new(None);

    commit_head_preserving_rebasing(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        async |_| {
            if plans.fetch_add(1, Ordering::SeqCst) == 0 {
                register_file(&catalog, table, "data.parquet").await;
                let head = catalog.materialized().await.unwrap().current_snapshot().id;
                *winner.lock().unwrap() = Some(head);
            }
            Ok(vec![scheduled(77), (stats.clone(), None)])
        },
    )
    .await
    .unwrap();

    let winner = winner.into_inner().unwrap().unwrap();
    assert!(
        changelog_keys(&catalog, winner.get())
            .await
            .contains(&stats),
        "the winner wrote the table's statistics"
    );
    assert_eq!(plans.load(Ordering::SeqCst), 2, "the plan is made again");
    catalog.close().await.unwrap();
}

/// Another head-preserving commit in the gap sends the plan back to be made
/// again, whatever keys it wrote: it may be maintenance the plan overlaps.
#[tokio::test]
async fn a_rebasing_commit_plans_again_after_another_head_preserving_commit() {
    let catalog = open().await;
    seed_bigint_table(&catalog).await;
    let plans = AtomicUsize::new(0);

    commit_head_preserving_rebasing(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        async |_| {
            if plans.fetch_add(1, Ordering::SeqCst) == 0 {
                commit_head_preserving(
                    &catalog.store(),
                    catalog.projections(),
                    &catalog.cache_counters(),
                    async |_| Ok(vec![scheduled(88)]),
                )
                .await
                .unwrap();
            }
            Ok(vec![scheduled(77)])
        },
    )
    .await
    .unwrap();

    assert_eq!(plans.load(Ordering::SeqCst), 2, "the plan is made again");
    let ids: Vec<u64> = catalog
        .materialized()
        .await
        .unwrap()
        .scheduled_deletions()
        .iter()
        .map(|row| row.data_file_id)
        .collect();
    assert_eq!(ids, vec![77, 88]);
    catalog.close().await.unwrap();
}

/// Snapshot expiry, as maintenance requests it, keeps its plan while a writer
/// keeps committing, and reclaims exactly what it would have reclaimed alone.
#[tokio::test]
async fn an_expiry_keeps_its_plan_while_a_writer_keeps_committing() {
    let events = captured_commit_events();
    let catalog = open().await;
    let seed = seed_expired_file(&catalog).await;
    let table = seed.table;
    let plans = AtomicUsize::new(0);
    let transaction_id = Mutex::new(None);
    let files = Mutex::new(Vec::new());

    commit_head_preserving_rebasing(
        &catalog.store(),
        catalog.projections(),
        &catalog.cache_counters(),
        async |attempt| {
            *transaction_id.lock().unwrap() = Some(attempt.transaction_id);
            let (writes, _) =
                plan_expiry(attempt, catalog.projections(), &[seed.created.get()]).await?;
            // A writer lands three commits while the first attempt plans.
            if plans.fetch_add(1, Ordering::SeqCst) == 0 {
                for path in ["a.parquet", "b.parquet", "c.parquet"] {
                    let file = register_file(&catalog, table, path).await;
                    files.lock().unwrap().push(file);
                }
            }
            Ok(writes)
        },
    )
    .await
    .unwrap();

    assert_eq!(plans.load(Ordering::SeqCst), 1, "expiry is planned once");
    let transaction_id = transaction_id.into_inner().unwrap().unwrap().to_string();
    assert_eq!(
        events
            .matching("scanned committed snapshots for expiry", &transaction_id)
            .len(),
        1,
        "the catalog is scanned once"
    );
    let head = catalog.materialized().await.unwrap();
    assert!(
        head.scheduled_deletions()
            .iter()
            .any(|row| row.data_file_id == seed.file.get()),
        "the expired file is scheduled for removal"
    );
    for file in files.into_inner().unwrap() {
        assert!(head.data_files[&table.get()].contains_key(&file.get()));
    }
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .all(|snapshot| snapshot.snapshot_id != seed.created.get()),
        "the expired snapshot is gone"
    );
    catalog.close().await.unwrap();
}
