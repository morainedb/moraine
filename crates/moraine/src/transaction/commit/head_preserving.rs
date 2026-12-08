//! A commit that mints no snapshot: maintenance planned against the head it
//! lands on, stamping the batch count and nothing else. A lost head race is
//! re-planned against the new head rather than surfaced.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use tracing::debug;

use super::{HeadTransition, Landed, OwnedLanding, StagedWrite, header, retry_backoff};
use crate::{
    catalog::{CatalogSnapshot, SnapshotId, Store, projection::ProjectionCache},
    error::{Error, Result},
    store::cache::CacheCounters,
    telemetry::{milliseconds, reporting_phase},
    transaction::session::CommitSession,
};

/// How many times a head-preserving commit re-drives a lost head race
/// before giving up: a session committing without pause moves the head
/// every few milliseconds, and the commit must land between two of them.
const MAX_HEAD_PRESERVING_ATTEMPTS: usize = 10;

/// What one attempt plans against: the session its reads and writes go
/// through and the head record it will land on.
pub(crate) struct HeadPreservingAttempt<'a> {
    /// The session the batch stages onto; its reads see the head below.
    pub(crate) session: &'a CommitSession,
    /// The head's snapshot record and batch count, with no entity decoded.
    pub(crate) head: &'a CatalogSnapshot,
    /// Joins the attempt's diagnostics to the landed commit's.
    pub(crate) transaction_id: u64,
}

/// What a landed head-preserving commit produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeadPreservingReport {
    /// The head the commit landed on, unchanged.
    pub(crate) snapshot_id: SnapshotId,
    /// Encoded key and value bytes in the committed store batch.
    pub(crate) staged_bytes: u64,
}

fn next_transaction_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Lands the writes `plan` produces against the head, re-planning against
/// the new head on a lost race up to [`MAX_HEAD_PRESERVING_ATTEMPTS`].
///
/// # Errors
///
/// `plan`'s error, with nothing written. [`Error::CommitConflict`] when
/// every attempt lost the head race; its text contains `conflict`, which
/// DuckLake's retry loop scans for. An unacknowledged submission returns
/// [`Error::CommitOutcomeUnknown`].
pub(crate) async fn commit_head_preserving<F>(
    store: &Store,
    projections: &Arc<std::sync::RwLock<ProjectionCache>>,
    memory: &CacheCounters,
    mut plan: F,
) -> Result<HeadPreservingReport>
where
    F: AsyncFnMut(&HeadPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    let transaction_id = next_transaction_id();
    let started = Instant::now();
    let durability = store.commit_durability();
    let log = store.commit_log().cloned();

    for attempt in 0..MAX_HEAD_PRESERVING_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(retry_backoff(attempt)).await;
        }
        let session = Arc::new(store.begin_commit_session().await?);

        let phase_started = Instant::now();
        let planned = async {
            let head = reporting_phase("head-view", header(session.handle())).await?;
            let mut writes = plan(&HeadPreservingAttempt {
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
                    "head-preserving commit landed"
                );
                return Ok(HeadPreservingReport {
                    snapshot_id: SnapshotId::new(head),
                    staged_bytes: staged_bytes.0,
                });
            }
            Landed::LostRace => debug!(
                transaction_id,
                attempt, head, "head-preserving commit lost the head race; re-planning"
            ),
        }
    }

    debug!(
        transaction_id,
        attempts = MAX_HEAD_PRESERVING_ATTEMPTS,
        "head-preserving commit lost the head race on every attempt; DuckLake re-drives"
    );
    Err(Error::CommitConflict(format!(
        "a concurrent commit moved the head on every attempt; the commit lost the head race \
         {MAX_HEAD_PRESERVING_ATTEMPTS} times"
    )))
}

#[cfg(test)]
mod tests;
