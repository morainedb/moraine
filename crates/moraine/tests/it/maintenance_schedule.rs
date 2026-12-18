//! Shared decisions survive quiet periods and changes to pass definitions.
use std::time::Duration;

use moraine::{
    MaintenanceAttempt, MaintenanceBoundary, MaintenanceDue, MaintenanceKind, MaintenancePolicy,
    MaintenanceProgress, MaintenanceState, Timestamp,
};

fn state() -> MaintenanceState {
    MaintenanceState {
        head: MaintenanceBoundary {
            snapshot_id: 12,
            batch_seq: 30,
        },
        progress: vec![MaintenanceProgress {
            kind: MaintenanceKind::Routine,
            boundary: MaintenanceBoundary {
                snapshot_id: 12,
                batch_seq: 29,
            },
            completed_at: Timestamp::from_micros(1_000_000),
            work_pending: false,
            definition: "retention-v1".into(),
        }],
        attempts: Vec::new(),
    }
}

fn policy() -> MaintenancePolicy {
    MaintenancePolicy {
        after_snapshots: Some(10),
        interval: Some(Duration::from_mins(1)),
    }
}

#[test]
fn quiet_lakes_recheck_retention_without_new_commits() {
    let state = state();
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(60_999_999)
        ),
        None
    );
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(61_000_000)
        ),
        Some(MaintenanceDue::Periodic)
    );
}

#[test]
fn changed_definitions_and_missing_success_are_due() {
    let mut state = state();
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v2",
            Timestamp::from_micros(2_000_000)
        ),
        Some(MaintenanceDue::DefinitionChanged)
    );
    state.progress.clear();
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(2_000_000)
        ),
        Some(MaintenanceDue::NoSuccess)
    );
}

#[test]
fn a_fresh_success_suppresses_a_stale_decision() {
    let mut state = state();
    let now = Timestamp::from_micros(61_000_000);
    assert!(
        policy()
            .due(&state, MaintenanceKind::Routine, "retention-v1", now)
            .is_some()
    );
    state.progress[0].completed_at = now;
    assert_eq!(
        policy().due(&state, MaintenanceKind::Routine, "retention-v1", now),
        None
    );
}

#[test]
fn pending_work_waits_for_interval_but_new_snapshots_can_trigger_earlier() {
    let mut state = state();
    state.progress[0].work_pending = true;
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(2_000_000)
        ),
        None
    );
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(61_000_000)
        ),
        Some(MaintenanceDue::PendingWork)
    );
    state.head.snapshot_id += 10;
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            Timestamp::from_micros(2_000_000)
        ),
        Some(MaintenanceDue::Snapshots)
    );
}

#[test]
fn disabled_policy_stays_disabled_even_with_changed_configuration() {
    let policy = MaintenancePolicy {
        after_snapshots: None,
        interval: None,
    };
    assert_eq!(
        policy.due(&state(), MaintenanceKind::Routine, "new", Timestamp::now()),
        None
    );
}

fn attempt(unsuccessful: u32) -> MaintenanceAttempt {
    MaintenanceAttempt {
        definition: "retention-v1".into(),
        kind: MaintenanceKind::Routine,
        started_at: Timestamp::from_micros(1_000_000_000),
        unsuccessful,
    }
}

fn after_start(seconds: i64) -> Timestamp {
    Timestamp::from_micros(1_000_000_000 + seconds * 1_000_000)
}

#[test]
fn an_unsuccessful_start_delays_every_trigger() {
    let policy = MaintenancePolicy {
        after_snapshots: Some(10),
        interval: Some(Duration::from_mins(10)),
    };
    let mut state = state();
    state.progress.clear();
    state.attempts.push(attempt(1));
    let due = |state: &MaintenanceState, now| {
        policy.due(state, MaintenanceKind::Routine, "retention-v1", now)
    };

    assert_eq!(due(&state, after_start(59)), None);
    assert_eq!(
        due(&state, after_start(60)),
        Some(MaintenanceDue::NoSuccess)
    );

    state.attempts[0].unsuccessful = 3;
    assert_eq!(due(&state, after_start(239)), None);
    assert_eq!(
        due(&state, after_start(240)),
        Some(MaintenanceDue::NoSuccess)
    );
}

#[test]
fn retry_delays_double_up_to_the_interval() {
    let policy = MaintenancePolicy {
        after_snapshots: None,
        interval: Some(Duration::from_mins(10)),
    };
    let delays: Vec<_> = (0..=6).map(|count| policy.retry_delay(count)).collect();
    assert_eq!(
        delays,
        [1, 1, 2, 4, 8, 10, 10].map(Duration::from_mins).to_vec()
    );

    let snapshots_only = MaintenancePolicy {
        after_snapshots: Some(10),
        interval: None,
    };
    assert_eq!(
        snapshots_only.retry_delay(u32::MAX),
        Duration::from_hours(1)
    );
}

#[test]
fn starts_of_another_kind_or_definition_delay_nothing() {
    let mut state = state();
    state.progress.clear();
    let mut other_kind = attempt(5);
    other_kind.kind = MaintenanceKind::Heavy;
    let mut other_definition = attempt(5);
    other_definition.definition = "retention-v0".into();
    state.attempts = vec![other_kind, other_definition];
    assert_eq!(
        policy().due(
            &state,
            MaintenanceKind::Routine,
            "retention-v1",
            after_start(0)
        ),
        Some(MaintenanceDue::NoSuccess)
    );
}
