//! A commit that mints no snapshot: writes planned against the head it lands
//! on, stamping the batch count and nothing else. A lost head race is
//! re-planned against the new head rather than surfaced.

use std::{sync::Arc, time::Instant};

use tracing::{debug, warn};

use super::{
    Coalescer, CommitDurability, HeadTransition, Landed, OwnedLanding, Rounds, StagedWrite,
    Submission, SubmissionHold, Submitted, await_submitted, header, next_transaction_id,
    retry_backoff, stage_writes_on, submit_batch,
};
use crate::{
    cache::CacheCounters,
    catalog::{
        CatalogSnapshot, Store,
        folded_head::{FoldedHeadState, invalidate_head_view},
    },
    error::{Error, Result},
    store::StagedBytes,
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

/// How a snapshot-preserving commit reaches durability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SnapshotPreservingOptions {
    /// Return only once the commit is durable. `false` returns as soon as
    /// the write is visible and folded, for a caller whose work a crash
    /// would resume rather than lose.
    pub(crate) await_durable: bool,
}

impl Default for SnapshotPreservingOptions {
    fn default() -> Self {
        Self {
            await_durable: true,
        }
    }
}

/// Lands the writes `plan` produces against the head, re-driving a lost
/// race against the new head up to [`MAX_SNAPSHOT_PRESERVING_ATTEMPTS`].
/// `plan` always commits; see [`submit_snapshot_preserving`] for a plan
/// that may decline.
///
/// # Errors
///
/// `plan`'s error, with nothing written. [`Error::CommitConflict`] when
/// every attempt lost the head race; its text contains `conflict`, which
/// DuckLake's retry loop scans for. An unacknowledged submission returns
/// [`Error::CommitOutcomeUnknown`].
pub(crate) async fn commit_snapshot_preserving<F>(
    store: &Store,
    folded_head: &Arc<std::sync::RwLock<FoldedHeadState>>,
    memory: &CacheCounters,
    commits: &Arc<Coalescer>,
    mut plan: F,
) -> Result<()>
where
    F: AsyncFnMut(&SnapshotPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    submit_snapshot_preserving(
        store,
        folded_head,
        memory,
        commits,
        SnapshotPreservingOptions::default(),
        async |attempt| Ok(Some(plan(attempt).await?)),
    )
    .await
    .map(|_committed| ())
}

/// The single driver for every commit that moves only the batch count: each
/// attempt holds the coalescer's submission slot until its write is visible
/// so no writer moves the head between the view `plan` runs against and the
/// stamp that preserves it, and `plan` — which reads the held head but must
/// never itself commit — either stages writes to commit (`Ok(true)`) or
/// returns `None` to decline (`Ok(false)`).
///
/// # Errors
///
/// As [`commit_snapshot_preserving`].
pub(crate) async fn submit_snapshot_preserving<F>(
    store: &Store,
    folded_head: &Arc<std::sync::RwLock<FoldedHeadState>>,
    memory: &CacheCounters,
    commits: &Arc<Coalescer>,
    options: SnapshotPreservingOptions,
    mut plan: F,
) -> Result<bool>
where
    F: AsyncFnMut(&SnapshotPreservingAttempt<'_>) -> Result<Option<Vec<StagedWrite>>>,
{
    let transaction_id = next_transaction_id();
    let started = Instant::now();
    let durability = store.commit_durability();
    let log = store.commit_log().cloned();
    let rounds = Arc::new(Rounds::default());

    for attempt in 0..MAX_SNAPSHOT_PRESERVING_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(retry_backoff(attempt)).await;
        }
        // Held from before the session opens, so no writer batch lands
        // between the view this attempt plans against and the stamp that
        // preserves it. The landing drops it once the write is visible.
        let hold = reporting_phase("hold", commits.admit_exclusive()).await;
        let session = Arc::new(store.begin_commit_session().await?);

        let phase_started = Instant::now();
        let planned = async {
            let head = reporting_phase("head-view", header(session.handle())).await?;
            let staged = plan(&SnapshotPreservingAttempt {
                session: &session,
                head: &head,
                transaction_id,
            })
            .await?;
            let Some(mut writes) = staged else {
                return Ok::<_, Error>(None);
            };
            writes.push(super::head_stamp(head.snapshot.snapshot_id, head.batch_seq));
            let staged_bytes = stage_writes_on(&session, &writes).await?;
            Ok(Some((head.snapshot.snapshot_id, writes, staged_bytes)))
        }
        .await;
        let (head, writes, staged_bytes) = match planned {
            Ok(Some(planned)) => planned,
            Ok(None) => {
                super::rollback(session);
                drop(hold);
                return Ok(false);
            }
            Err(error) => {
                super::rollback(session);
                drop(hold);
                return Err(error);
            }
        };
        let plan_elapsed = phase_started.elapsed();

        // Landed off-task: the write cannot be retracted once issued, so a
        // host interrupt races the wait, not the write. The task drops the
        // hold the moment the write is visible, before awaiting durability.
        let phase_started = Instant::now();
        let landed = reporting_phase(
            "commit-batch",
            land_off_task(
                StagedBatch {
                    session,
                    head,
                    writes,
                    staged_bytes,
                },
                OwnedLanding {
                    folded_head: Arc::clone(folded_head),
                    log: log.clone(),
                    rounds: Arc::clone(&rounds),
                },
                durability.clone(),
                options.await_durable,
                hold,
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
                    fold_ms = milliseconds(timings.fold),
                    elapsed_ms = milliseconds(started.elapsed()),
                    "snapshot-preserving commit landed"
                );
                return Ok(true);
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

/// A session with its staged writes and their byte count, ready to submit.
struct StagedBatch {
    session: Arc<CommitSession>,
    head: u64,
    writes: Vec<StagedWrite>,
    staged_bytes: StagedBytes,
}

/// Submits a snapshot-preserving batch on a task of its own and waits for
/// it, so the caller's cancellation races the wait rather than the write.
/// `hold` is released the moment the write is visible, before durability
/// is awaited, so a writer stalls only for the submission.
async fn land_off_task(
    batch: StagedBatch,
    landing: OwnedLanding,
    durability: CommitDurability,
    await_durable: bool,
    hold: SubmissionHold,
) -> Result<Landed> {
    let StagedBatch {
        session,
        head,
        writes,
        staged_bytes,
    } = batch;
    // Kept for the outer error path; the task uses `landing`'s own clone.
    let folded_head = Arc::clone(&landing.folded_head);
    let task = tokio::spawn(async move {
        let heads = HeadTransition {
            before: head,
            after: head,
        };
        let submission =
            submit_batch(session, heads, &writes, staged_bytes, landing.borrow()).await;
        super::hold_landed(&submission, &durability);
        // Visible and folded, or decided: writers resume while this one
        // awaits its flush, so the two may share it.
        drop(hold);
        match submission? {
            Submission::Rejected(reason) => Err(Error::Constraint(reason)),
            Submission::LostRace => Ok(Landed::LostRace),
            Submission::Submitted(submitted) if await_durable => {
                await_submitted(submitted, &landing.folded_head, &durability, 1).await
            }
            Submission::Submitted(submitted) => {
                let Submitted { fold, .. } = submitted;
                Ok(Landed::Committed(super::CommitTimings {
                    durable: std::time::Duration::ZERO,
                    fold,
                }))
            }
        }
    });

    match task.await {
        Ok(landed) => landed,
        Err(err) => {
            // The task may have died between the durable write and the fold.
            invalidate_head_view(&folded_head);
            warn!(error = %err, "the durable write did not report back; its outcome is unknown");
            Err(Error::CommitOutcomeUnknown(format!(
                "the durable write did not report back ({err}); it may or may not have \
                 landed — reconcile the operation before resubmitting"
            )))
        }
    }
}

#[cfg(test)]
mod tests;
