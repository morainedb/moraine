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
