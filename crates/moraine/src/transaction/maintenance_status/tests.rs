use object_store::memory::InMemory;

use super::*;
use crate::{
    CatalogOptions, MaintenanceDue, MaintenanceKind, MaintenancePolicy, MaintenanceStepStatus,
};

async fn catalog() -> Catalog {
    Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
        .await
        .unwrap()
}

async fn change(catalog: &Catalog, name: &str) {
    catalog
        .commit_materialized(|transaction| transaction.create_schema(name).map(|_| ()))
        .await
        .unwrap();
}

fn pass(kind: MaintenanceKind, boundary: crate::MaintenanceBoundary) -> MaintenanceStatusPass {
    MaintenanceStatusPass::new(Timestamp::now(), "test", Vec::new()).with_coverage(kind, boundary)
}

#[tokio::test]
async fn progress_covers_the_start_not_concurrent_commits() {
    let catalog = catalog().await;
    change(&catalog, "before").await;
    let boundary = catalog.maintenance_state().await.unwrap().head;
    change(&catalog, "during").await;
    let head = catalog.maintenance_state().await.unwrap().head;
    catalog
        .record_maintenance_pass(pass(MaintenanceKind::Routine, boundary))
        .await
        .unwrap();
    let state = catalog.maintenance_state().await.unwrap();
    assert_eq!(state.head.snapshot_id, head.snapshot_id);
    assert_eq!(state.progress[0].boundary, boundary);
    assert!(state.head.snapshot_id > state.progress[0].boundary.snapshot_id);
    assert_eq!(
        catalog.maintenance_status().await.unwrap()[0]
            .coverage
            .as_ref()
            .unwrap()
            .boundary,
        boundary
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn failed_and_stale_passes_do_not_advance_success() {
    let catalog = catalog().await;
    let old = catalog.maintenance_state().await.unwrap().head;
    change(&catalog, "newer").await;
    let newer = catalog.maintenance_state().await.unwrap().head;
    catalog
        .record_maintenance_pass(pass(MaintenanceKind::Routine, newer).with_work_pending(true))
        .await
        .unwrap();
    let success = catalog.maintenance_state().await.unwrap().progress;
    let mut failed = pass(
        MaintenanceKind::Routine,
        catalog.maintenance_state().await.unwrap().head,
    );
    failed.steps.push(MaintenanceStatusStep::new(
        "flush",
        MaintenanceStepStatus::Failed,
        "error",
    ));
    catalog.record_maintenance_pass(failed).await.unwrap();
    catalog
        .record_maintenance_pass(pass(MaintenanceKind::Routine, old))
        .await
        .unwrap();
    assert_eq!(catalog.maintenance_state().await.unwrap().progress, success);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn both_kinds_survive_history_eviction_and_reopen() {
    let backing = Arc::new(InMemory::new());
    let catalog = Catalog::open(backing.clone(), CatalogOptions::default())
        .await
        .unwrap();
    for kind in [MaintenanceKind::Routine, MaintenanceKind::Heavy] {
        let boundary = catalog.maintenance_state().await.unwrap().head;
        catalog
            .record_maintenance_pass(pass(kind, boundary))
            .await
            .unwrap();
    }
    let progress = catalog.maintenance_state().await.unwrap().progress;
    for _ in 0..20 {
        catalog
            .record_maintenance_pass(MaintenanceStatusPass::new(
                Timestamp::now(),
                "manual",
                Vec::new(),
            ))
            .await
            .unwrap();
    }
    assert_eq!(
        catalog.maintenance_status().await.unwrap().len(),
        RETAINED_PASSES
    );
    catalog.close().await.unwrap();
    let reader = Catalog::open_read_only(backing, CatalogOptions::default())
        .await
        .unwrap();
    assert_eq!(reader.maintenance_state().await.unwrap().progress, progress);
    reader.close().await.unwrap();
}

#[tokio::test]
async fn future_coverage_is_rejected_without_recording() {
    let catalog = catalog().await;
    let mut boundary = catalog.maintenance_state().await.unwrap().head;
    boundary.batch_seq += 1;
    assert!(
        catalog
            .record_maintenance_pass(pass(MaintenanceKind::Routine, boundary))
            .await
            .is_err()
    );
    assert!(catalog.maintenance_status().await.unwrap().is_empty());
    catalog.close().await.unwrap();
}

#[test]
fn legacy_status_has_no_certified_coverage() {
    use prost::Message;
    let legacy = [0x0a, 0x02, 0x08, 0x01];
    let status = crate::store::proto::MaintenanceStatusValue::decode(legacy.as_slice()).unwrap();
    assert!(status.progress.is_empty());
    assert!(
        decode_pass(status.passes.into_iter().next().unwrap())
            .unwrap()
            .coverage
            .is_none()
    );
}

#[tokio::test]
async fn definition_survives_reopen_and_failed_changes_do_not_certify_it() {
    let backing = Arc::new(InMemory::new());
    let catalog = Catalog::open(backing.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let boundary = catalog.maintenance_state().await.unwrap().head;
    catalog
        .record_maintenance_pass(
            pass(MaintenanceKind::Routine, boundary).with_definition("retention-v1"),
        )
        .await
        .unwrap();
    let boundary = catalog.maintenance_state().await.unwrap().head;
    let mut failed = pass(MaintenanceKind::Routine, boundary).with_definition("retention-v2");
    failed.steps.push(MaintenanceStatusStep::new(
        "cleanup",
        MaintenanceStepStatus::Failed,
        "unavailable",
    ));
    catalog.record_maintenance_pass(failed).await.unwrap();
    catalog.close().await.unwrap();
    let reopened = Catalog::open(backing, CatalogOptions::default())
        .await
        .unwrap();
    assert_eq!(
        reopened.maintenance_state().await.unwrap().progress[0].definition,
        "retention-v1"
    );
    assert_eq!(
        reopened.maintenance_status().await.unwrap()[0].definition,
        "retention-v2"
    );
    reopened.close().await.unwrap();
}

fn every_tick() -> MaintenancePolicy {
    MaintenancePolicy {
        after_snapshots: None,
        interval: Some(std::time::Duration::from_mins(10)),
    }
}

#[tokio::test]
async fn a_claimed_start_delays_the_next_claim_across_reopen() {
    let backing = Arc::new(InMemory::new());
    let catalog = Catalog::open(backing.clone(), CatalogOptions::default())
        .await
        .unwrap();
    let head = catalog.maintenance_state().await.unwrap().head;
    let claimed = catalog
        .claim_maintenance(MaintenanceKind::Routine, "retention-v1", every_tick())
        .await
        .unwrap();
    assert_eq!(claimed, Some((MaintenanceDue::NoSuccess, head)));
    assert!(catalog.maintenance_status().await.unwrap().is_empty());
    catalog.close().await.unwrap();

    let reopened = Catalog::open(backing, CatalogOptions::default())
        .await
        .unwrap();
    let attempts = reopened.maintenance_state().await.unwrap().attempts;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].unsuccessful, 1);
    assert_eq!(
        reopened
            .claim_maintenance(MaintenanceKind::Routine, "retention-v1", every_tick())
            .await
            .unwrap(),
        None
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn unsuccessful_starts_accumulate_until_a_success_clears_them() {
    let catalog = catalog().await;
    let without_delay = MaintenancePolicy {
        after_snapshots: None,
        interval: Some(std::time::Duration::ZERO),
    };
    for _ in 0..3 {
        catalog
            .claim_maintenance(MaintenanceKind::Routine, "retention-v1", without_delay)
            .await
            .unwrap()
            .unwrap();
    }
    let boundary = catalog.maintenance_state().await.unwrap().head;
    let mut failed = pass(MaintenanceKind::Routine, boundary).with_definition("retention-v1");
    failed.steps.push(MaintenanceStatusStep::new(
        "merge",
        MaintenanceStepStatus::Failed,
        "error",
    ));
    catalog.record_maintenance_pass(failed).await.unwrap();
    assert_eq!(
        catalog.maintenance_state().await.unwrap().attempts[0].unsuccessful,
        3
    );

    catalog
        .claim_maintenance(MaintenanceKind::Heavy, "orphans-v1", without_delay)
        .await
        .unwrap()
        .unwrap();
    let boundary = catalog.maintenance_state().await.unwrap().head;
    catalog
        .record_maintenance_pass(
            pass(MaintenanceKind::Routine, boundary).with_definition("retention-v1"),
        )
        .await
        .unwrap();
    let attempts = catalog.maintenance_state().await.unwrap().attempts;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].kind, MaintenanceKind::Heavy);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn a_failed_report_restarts_the_delay_from_the_report() {
    let catalog = catalog().await;
    catalog
        .claim_maintenance(MaintenanceKind::Routine, "retention-v1", every_tick())
        .await
        .unwrap()
        .unwrap();
    let started_at = catalog.maintenance_state().await.unwrap().attempts[0].started_at;

    let boundary = catalog.maintenance_state().await.unwrap().head;
    let mut failed = pass(MaintenanceKind::Routine, boundary).with_definition("retention-v1");
    failed.steps.push(MaintenanceStatusStep::new(
        "merge",
        MaintenanceStepStatus::Failed,
        "error",
    ));
    catalog.record_maintenance_pass(failed).await.unwrap();

    let attempts = catalog.maintenance_state().await.unwrap().attempts;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].unsuccessful, 1);
    assert!(attempts[0].started_at > started_at);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn a_claim_that_is_not_due_writes_nothing() {
    let catalog = catalog().await;
    let boundary = catalog.maintenance_state().await.unwrap().head;
    catalog
        .record_maintenance_pass(
            pass(MaintenanceKind::Routine, boundary).with_definition("retention-v1"),
        )
        .await
        .unwrap();
    let before = catalog.maintenance_state().await.unwrap();
    assert_eq!(
        catalog
            .claim_maintenance(MaintenanceKind::Routine, "retention-v1", every_tick())
            .await
            .unwrap(),
        None
    );
    assert_eq!(catalog.maintenance_state().await.unwrap(), before);
    catalog.close().await.unwrap();
}

/// A stored step status this binary does not know is corruption, never a
/// guessed outcome.
#[tokio::test]
async fn an_unknown_stored_step_status_is_corruption() {
    let catalog = catalog().await;
    let store = catalog.store();
    let counters = catalog.cache_counters();
    let plan = async |_attempt: &commit::SnapshotPreservingAttempt<'_>| {
        let status = MaintenanceStatusValue {
            passes: vec![MaintenanceStatusPassValue {
                trigger: "test".into(),
                steps: vec![MaintenanceStatusStepValue {
                    step: "merge".into(),
                    status: "exploded".into(),
                    detail: String::new(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        Ok(Some(vec![(
            Key::Sys(SysKey::MaintenanceStatus).encode(),
            Some(value::encode_value(&status)),
        )]))
    };
    commit::submit_snapshot_preserving(
        &store,
        catalog.folded_head(),
        &counters,
        catalog.commits(),
        commit::SnapshotPreservingOptions::default(),
        plan,
    )
    .await
    .unwrap();

    let error = catalog.maintenance_status().await.unwrap_err();
    assert!(matches!(error, Error::Corruption(_)), "{error:?}");
    catalog.close().await.unwrap();
}
