//! A commit that mints no snapshot: maintenance planned against the head it
//! lands on, stamping the batch count and nothing else. A lost head race is
//! re-planned against the new head rather than surfaced.

use std::{sync::Arc, time::Instant};

use tracing::debug;

use super::{
    Coalescer, HeadTransition, Landed, OwnedLanding, StagedWrite, header, next_transaction_id,
    retry_backoff,
};
use crate::{
    catalog::{CatalogSnapshot, SnapshotId, Store, projection::ProjectionCache},
    error::{Error, Result},
    store::cache::CacheCounters,
    telemetry::{milliseconds, reporting_phase},
    transaction::session::CommitSession,
};

/// How many times a snapshot-preserving commit re-drives a lost head race
/// before giving up: a session committing without pause moves the head
/// every few milliseconds, and the commit must land between two of them.
const MAX_SNAPSHOT_PRESERVING_ATTEMPTS: usize = 10;

/// What one attempt plans against: the session its reads and writes go
/// through and the head record it will land on.
pub(crate) struct SnapshotPreservingAttempt<'a> {
    /// The session the batch stages onto; its reads see the head below.
    pub(crate) session: &'a CommitSession,
    /// The head's snapshot record and batch count, with no entity decoded.
    pub(crate) head: &'a CatalogSnapshot,
    /// Joins the attempt's diagnostics to the landed commit's.
    pub(crate) transaction_id: u64,
}

/// What a landed snapshot-preserving commit produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SnapshotPreservingReport {
    /// The head the commit landed on, unchanged.
    pub(crate) snapshot_id: SnapshotId,
    /// Encoded key and value bytes in the committed store batch.
    pub(crate) staged_bytes: u64,
}

/// Lands the writes `plan` produces against the head, re-planning against
/// the new head on a lost race up to [`MAX_SNAPSHOT_PRESERVING_ATTEMPTS`].
///
/// Every attempt holds the store's submission slot against writer batches
/// for its whole length, so no writer lands between the head this attempt
/// plans against and the stamp that preserves it. In writer mode nothing
/// else moves the head while the hold stands, so the attempt cannot lose;
/// the retry budget covers a commit-log peer, which races through its own
/// slots beyond the hold's reach.
///
/// `plan` reads and must not itself commit: from inside the hold a commit
/// would wait for the slot this attempt holds.
///
/// # Errors
///
/// `plan`'s error, with nothing written. [`Error::CommitConflict`] when
/// every attempt lost the head race; its text contains `conflict`, which
/// DuckLake's retry loop scans for. An unacknowledged submission returns
/// [`Error::CommitOutcomeUnknown`].
pub(crate) async fn commit_snapshot_preserving<F>(
    store: &Store,
    projections: &Arc<std::sync::RwLock<ProjectionCache>>,
    memory: &CacheCounters,
    commits: &Arc<Coalescer>,
    mut plan: F,
) -> Result<SnapshotPreservingReport>
where
    F: AsyncFnMut(&SnapshotPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    let transaction_id = next_transaction_id();
    let started = Instant::now();
    let durability = store.commit_durability();
    let log = store.commit_log().cloned();

    for attempt in 0..MAX_SNAPSHOT_PRESERVING_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(retry_backoff(attempt)).await;
        }
        // Held from before the session opens until the attempt ends, so no
        // writer batch lands between the view it plans against and the
        // stamp that preserves it.
        let _hold = reporting_phase("hold", commits.hold_submissions()).await;
        let session = Arc::new(store.begin_commit_session().await?);

        let phase_started = Instant::now();
        let planned = async {
            let head = reporting_phase("head-view", header(session.handle())).await?;
            let mut writes = plan(&SnapshotPreservingAttempt {
                session: &session,
                head: &head,
                transaction_id,
            })
            .await?;
            writes.push(super::head_stamp(head.snapshot.snapshot_id, head.batch_seq));
            let staged_bytes = super::stage_writes_on(&session, &writes).await?;
            Ok::<_, Error>((head.snapshot.snapshot_id, writes, staged_bytes))
        }
        .await;
        let (head, writes, staged_bytes) = match planned {
            Ok(planned) => planned,
            Err(error) => {
                super::rollback(session);
                return Err(error);
            }
        };
        let plan_elapsed = phase_started.elapsed();

        // Landed off-task: the write cannot be retracted once issued, so a
        // host interrupt races the wait, not the write.
        let phase_started = Instant::now();
        let landed = reporting_phase(
            "commit-batch",
            super::commit_batch_off_task(
                session,
                HeadTransition {
                    before: head,
                    after: head,
                },
                writes,
                staged_bytes,
                OwnedLanding {
                    projections: Arc::clone(projections),
                    log: log.clone(),
                },
                durability.clone(),
            ),
        )
        .await?;
        match landed {
            Landed::Committed(timings) => {
                memory.record_commit(0, staged_bytes.0);
                debug!(
                    transaction_id,
                    snapshot = head,
                    attempt,
                    staged_bytes = staged_bytes.0,
                    plan_ms = milliseconds(plan_elapsed),
                    land_ms = milliseconds(phase_started.elapsed()),
                    durable_ms = milliseconds(timings.durable),
                    projection_ms = milliseconds(timings.projection),
                    elapsed_ms = milliseconds(started.elapsed()),
                    "snapshot-preserving commit landed"
                );
                return Ok(SnapshotPreservingReport {
                    snapshot_id: SnapshotId::new(head),
                    staged_bytes: staged_bytes.0,
                });
            }
            Landed::LostRace => debug!(
                transaction_id,
                attempt, head, "snapshot-preserving commit lost the head race; re-planning"
            ),
        }
    }

    debug!(
        transaction_id,
        attempts = MAX_SNAPSHOT_PRESERVING_ATTEMPTS,
        "snapshot-preserving commit lost the head race on every attempt; DuckLake re-drives"
    );
    Err(Error::CommitConflict(format!(
        "a concurrent commit moved the head on every attempt; the commit lost the head race \
         {MAX_SNAPSHOT_PRESERVING_ATTEMPTS} times"
    )))
}

#[cfg(test)]
mod tests;
