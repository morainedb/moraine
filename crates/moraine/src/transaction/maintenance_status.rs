//! Durable, bounded maintenance-pass status.

#[cfg(test)]
use std::sync::Arc;

use crate::{
    Catalog, MaintenanceAttempt, MaintenanceBoundary, MaintenanceCoverage, MaintenanceDue,
    MaintenanceKind, MaintenancePolicy, MaintenanceProgress, MaintenanceState,
    MaintenanceStatusPass, MaintenanceStatusStep, ReadOnlyCatalog, Timestamp,
    error::{Error, Result},
    store::{
        key::{Key, SysKey},
        proto::{
            HeadValue, MaintenanceAttemptValue, MaintenanceCoverageValue, MaintenanceProgressValue,
            MaintenanceStatusPassValue, MaintenanceStatusStepValue, MaintenanceStatusValue,
        },
        read, value,
    },
    transaction::commit,
};

const RETAINED_PASSES: usize = 16;

/// Reads the durable history, newest first.
pub(crate) async fn read(catalog: &ReadOnlyCatalog) -> Result<Vec<MaintenanceStatusPass>> {
    let session = catalog.begin_read().await?;
    let stored = read::read_maintenance_status(session.handle()).await;
    session.finish();

    stored?
        .unwrap_or_default()
        .passes
        .into_iter()
        .rev()
        .map(decode_pass)
        .collect()
}

/// Reads progress and its comparison head from the same view.
pub(crate) async fn state(catalog: &ReadOnlyCatalog) -> Result<MaintenanceState> {
    let session = catalog.begin_read().await?;
    let head = commit::read_head_value(session.handle()).await?;
    let stored = read::read_maintenance_status(session.handle()).await?;
    session.finish();
    Ok(decode_state(&head, stored.unwrap_or_default()))
}

/// Decides from one view whether `kind` is due and, when it is, records the
/// start in the same snapshot-preserving commit. Returns the trigger and the
/// boundary the pass covers.
pub(crate) async fn claim(
    catalog: &Catalog,
    kind: MaintenanceKind,
    definition: &str,
    policy: MaintenancePolicy,
) -> Result<Option<(MaintenanceDue, MaintenanceBoundary)>> {
    let store = catalog.store();
    let counters = catalog.cache_counters();
    let mut claimed = None;

    let plan = async |attempt: &commit::SnapshotPreservingAttempt<'_>| {
        claimed = None;
        let head = HeadValue {
            snapshot_id: attempt.head.snapshot.snapshot_id,
            batch_seq: attempt.head.batch_seq,
        };
        let mut status = read::read_maintenance_status(attempt.session.handle())
            .await?
            .unwrap_or_default();
        let now = Timestamp::now();
        let state = decode_state(&head, status.clone());
        let Some(due) = policy.due(&state, kind, definition, now) else {
            return Ok(None);
        };

        let encoded_kind = encode_kind(kind);
        let unsuccessful = status
            .attempts
            .iter()
            .find(|value| value.kind == encoded_kind && value.definition == definition)
            .map_or(1, |value| value.unsuccessful.saturating_add(1));
        status.attempts.retain(|value| value.kind != encoded_kind);
        status.attempts.push(MaintenanceAttemptValue {
            kind: encoded_kind,
            definition: definition.to_owned(),
            started_at_micros: now.as_micros(),
            unsuccessful,
        });
        claimed = Some((due, state.head));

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
    .await?;
    Ok(claimed)
}

fn decode_state(head: &HeadValue, stored: MaintenanceStatusValue) -> MaintenanceState {
    MaintenanceState {
        head: MaintenanceBoundary {
            snapshot_id: head.snapshot_id,
            batch_seq: head.batch_seq,
        },
        progress: stored
            .progress
            .into_iter()
            .filter_map(|progress| {
                let coverage = decode_coverage(progress.coverage?)?;
                Some(MaintenanceProgress {
                    definition: progress.definition,
                    kind: coverage.kind,
                    boundary: coverage.boundary,
                    completed_at: Timestamp::from_micros(progress.completed_at_micros),
                    work_pending: progress.work_pending,
                })
            })
            .collect(),
        attempts: stored
            .attempts
            .into_iter()
            .filter_map(|attempt| {
                Some(MaintenanceAttempt {
                    kind: decode_kind(attempt.kind)?,
                    definition: attempt.definition,
                    started_at: Timestamp::from_micros(attempt.started_at_micros),
                    unsuccessful: attempt.unsuccessful,
                })
            })
            .collect(),
    }
}

/// Appends one pass and durably retains the newest bounded window, as a
/// snapshot-preserving commit stamped with the head it was recorded against.
pub(crate) async fn record(catalog: &Catalog, mut pass: MaintenanceStatusPass) -> Result<()> {
    let completed_at = Timestamp::now();
    let store = catalog.store();
    let counters = catalog.cache_counters();

    let plan = async |attempt: &commit::SnapshotPreservingAttempt<'_>| {
        let base_snapshot_id = attempt.head.snapshot.snapshot_id;
        let base_batch_seq = attempt.head.batch_seq;
        let status = read::read_maintenance_status(attempt.session.handle()).await?;
        pass.head_snapshot_id = base_snapshot_id;
        pass.head_batch_seq = base_batch_seq;
        let mut status = status.unwrap_or_default();
        if let Some(coverage) = pass.coverage {
            if coverage.boundary.snapshot_id > base_snapshot_id
                || coverage.boundary.batch_seq > base_batch_seq
            {
                return Err(Error::Constraint(
                    "maintenance coverage is ahead of the catalog head".into(),
                ));
            }
            let encoded = encode_coverage(coverage);
            let encoded_kind = encoded.kind;
            if pass.succeeded() {
                let previous = status.progress.iter().position(|progress| {
                    progress
                        .coverage
                        .as_ref()
                        .is_some_and(|value| value.kind == encoded.kind)
                });
                let newer = previous.is_none_or(|index| {
                    status.progress[index]
                        .coverage
                        .as_ref()
                        .is_none_or(|value| encoded.batch_seq > value.batch_seq)
                });
                if newer {
                    let progress = MaintenanceProgressValue {
                        definition: pass.definition.clone(),
                        coverage: Some(encoded),
                        completed_at_micros: completed_at.as_micros(),
                        work_pending: pass.work_pending,
                    };
                    if let Some(index) = previous {
                        status.progress[index] = progress;
                    } else {
                        status.progress.push(progress);
                    }
                    status
                        .attempts
                        .retain(|attempt| attempt.kind != encoded_kind);
                }
            } else {
                // The delay runs from the failure, not from a start the
                // pass may have outlived.
                for attempt in status.attempts.iter_mut().filter(|attempt| {
                    attempt.kind == encoded_kind && attempt.definition == pass.definition
                }) {
                    attempt.started_at_micros = completed_at.as_micros();
                }
            }
        }
        status.passes.push(encode_pass(pass.clone()));
        if status.passes.len() > RETAINED_PASSES {
            let remove = status.passes.len() - RETAINED_PASSES;
            status.passes.drain(..remove);
        }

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
    .map(|_| ())
}

fn encode_pass(pass: MaintenanceStatusPass) -> MaintenanceStatusPassValue {
    MaintenanceStatusPassValue {
        definition: pass.definition,
        started_at_micros: pass.started_at.as_micros(),
        trigger: pass.trigger,
        head_snapshot_id: pass.head_snapshot_id,
        head_batch_seq: pass.head_batch_seq,
        work_pending: pass.work_pending,
        coverage: pass.coverage.map(encode_coverage),
        steps: pass
            .steps
            .into_iter()
            .map(|step| MaintenanceStatusStepValue {
                step: step.step,
                status: step.status.as_str().to_owned(),
                detail: step.detail,
            })
            .collect(),
    }
}

fn decode_pass(pass: MaintenanceStatusPassValue) -> Result<MaintenanceStatusPass> {
    let steps = pass
        .steps
        .into_iter()
        .map(|step| {
            let status = step.status.parse().map_err(|_| {
                Error::Corruption(format!("unknown maintenance step status `{}`", step.status))
            })?;
            Ok(MaintenanceStatusStep::new(step.step, status, step.detail))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut decoded = MaintenanceStatusPass::new(
        Timestamp::from_micros(pass.started_at_micros),
        pass.trigger,
        steps,
    );
    decoded.definition = pass.definition;
    decoded.head_snapshot_id = pass.head_snapshot_id;
    decoded.head_batch_seq = pass.head_batch_seq;
    decoded.work_pending = pass.work_pending;
    decoded.coverage = pass.coverage.and_then(decode_coverage);
    Ok(decoded)
}

fn encode_kind(kind: MaintenanceKind) -> u32 {
    match kind {
        MaintenanceKind::Routine => 1,
        MaintenanceKind::Heavy => 2,
    }
}

fn decode_kind(value: u32) -> Option<MaintenanceKind> {
    match value {
        1 => Some(MaintenanceKind::Routine),
        2 => Some(MaintenanceKind::Heavy),
        _ => None,
    }
}

fn encode_coverage(coverage: MaintenanceCoverage) -> MaintenanceCoverageValue {
    MaintenanceCoverageValue {
        kind: encode_kind(coverage.kind),
        snapshot_id: coverage.boundary.snapshot_id,
        batch_seq: coverage.boundary.batch_seq,
    }
}

fn decode_coverage(value: MaintenanceCoverageValue) -> Option<MaintenanceCoverage> {
    Some(MaintenanceCoverage {
        kind: decode_kind(value.kind)?,
        boundary: MaintenanceBoundary {
            snapshot_id: value.snapshot_id,
            batch_seq: value.batch_seq,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn maintenance_writes_do_not_decode_catalog_entities() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        let transaction = catalog.begin_write_tx().unwrap();
        transaction
            .put(
                Key::current(crate::store::key::EntityKey::File {
                    table_id: 99,
                    data_file_id: 1,
                })
                .encode(),
                [0xff],
            )
            .unwrap();
        catalog.commit_write_tx(transaction).await.unwrap();
        record(
            &catalog,
            MaintenanceStatusPass::new(Timestamp::from_micros(1), "test", Vec::new()),
        )
        .await
        .unwrap();
        assert_eq!(read(&catalog).await.unwrap().len(), 1);
        catalog.commit_own_rows_durably(Vec::new()).await.unwrap();
        catalog.close().await.unwrap();
    }
}

#[cfg(test)]
#[path = "maintenance_status/tests.rs"]
mod progress_tests;
