//! A commit that mints no snapshot: maintenance planned against the head it
//! lands on, stamping the batch count and nothing else. A lost head race is
//! re-planned against the new head rather than surfaced, or, for a plan that
//! allows it, landed unchanged on the new head when nothing it depends on
//! moved.

use std::{sync::Arc, time::Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tracing::debug;

use super::{
    HeadTransition, Landed, OwnedLanding, StagedWrite, header, next_transaction_id, retry_backoff,
};
use crate::{
    catalog::{CatalogSnapshot, SnapshotId, Store, projection::ProjectionCache},
    error::{Error, Result},
    store::{cache::CacheCounters, handle::ReadHandle},
    telemetry::{milliseconds, reporting_phase},
    transaction::session::CommitSession,
};

/// How many times a head-preserving commit re-drives a lost head race
/// before giving up: a session committing without pause moves the head
/// every few milliseconds, and the commit must land between two of them.
const MAX_HEAD_PRESERVING_ATTEMPTS: usize = 10;

/// How many point reads a rebasable plan keeps in flight while it records or
/// re-checks the values its writes replace.
const REBASE_READ_CONCURRENCY: usize = 64;

/// What a lost head race does with the plan that lost it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnLostRace {
    /// Plan again against the new head.
    Replan,
    /// Land the same writes on the new head when only snapshot-minting
    /// commits came between and none of them wrote a key the plan writes;
    /// plan again otherwise.
    Rebase,
}

/// A plan kept across a lost head race, with what it was planned against.
struct Planned {
    /// The head the writes were planned against.
    snapshot_id: u64,
    /// That head's batch count.
    batch_seq: u64,
    /// The plan's writes, without the head stamp.
    writes: Vec<StagedWrite>,
    /// Each write's key as it stood at that head, in the same order.
    prior: Vec<Option<Bytes>>,
}

/// Each key's value as `handle` reads it, in order.
async fn read_values(handle: ReadHandle<'_>, writes: &[StagedWrite]) -> Result<Vec<Option<Bytes>>> {
    stream::iter(
        writes
            .iter()
            .map(|(key, _)| async move { handle.get(key).await.map_err(Error::from) }),
    )
    .buffered(REBASE_READ_CONCURRENCY)
    .try_collect()
    .await
}

/// Whether `planned` may land unchanged on `head`: every commit since the
/// head it was planned against minted a snapshot, so no other maintenance
/// came between, and none of them changed a key the plan writes.
async fn still_holds(
    handle: ReadHandle<'_>,
    head: &CatalogSnapshot,
    planned: &Planned,
) -> Result<bool> {
    // Every commit moves the batch count by one; only a minting commit
    // moves the snapshot id, so equal gaps mean no head-preserving batch.
    let minted = head.snapshot.snapshot_id.checked_sub(planned.snapshot_id);
    let batches = head.batch_seq.checked_sub(planned.batch_seq);
    if minted.is_none() || minted != batches {
        return Ok(false);
    }
    Ok(read_values(handle, &planned.writes).await? == planned.prior)
}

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
    plan: F,
) -> Result<HeadPreservingReport>
where
    F: AsyncFnMut(&HeadPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    drive(store, projections, memory, plan, OnLostRace::Replan).await
}

/// As [`commit_head_preserving`], for a plan whose writes stay correct on a
/// later head as long as no key they write has changed and every commit in
/// between minted a snapshot. Such a plan judges only records no snapshot
/// at or after its head can see; snapshot expiry is the one: a version it
/// removes ended at or before that head, so a snapshot minted after it
/// cannot see the version. A lost race then lands the same writes on the
/// new head, after point reads of the keys they write, instead of planning
/// again. A gap holding another head-preserving batch, or a changed key,
/// plans again as [`commit_head_preserving`] does.
///
/// # Errors
///
/// As [`commit_head_preserving`].
pub(crate) async fn commit_head_preserving_rebasing<F>(
    store: &Store,
    projections: &Arc<std::sync::RwLock<ProjectionCache>>,
    memory: &CacheCounters,
    plan: F,
) -> Result<HeadPreservingReport>
where
    F: AsyncFnMut(&HeadPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    drive(store, projections, memory, plan, OnLostRace::Rebase).await
}

/// The writes one attempt lands: `carried` unchanged when it still holds
/// on `head`, or a fresh plan, with the values its keys hold when the
/// attempt may rebase later.
async fn prepare<F>(
    session: &CommitSession,
    head: &CatalogSnapshot,
    carried: Option<Planned>,
    plan: &mut F,
    on_lost_race: OnLostRace,
    transaction_id: u64,
    attempt: usize,
) -> Result<Planned>
where
    F: AsyncFnMut(&HeadPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    if let Some(previous) = carried
        && still_holds(session.handle(), head, &previous).await?
    {
        debug!(
            transaction_id,
            attempt,
            planned_at = previous.snapshot_id,
            head = head.snapshot.snapshot_id,
            writes = previous.writes.len(),
            "head-preserving commit rebased onto the new head without re-planning"
        );
        return Ok(previous);
    }
    let writes = plan(&HeadPreservingAttempt {
        session,
        head,
        transaction_id,
    })
    .await?;
    // Read before staging: the session's reads see its own staged writes.
    let prior = match on_lost_race {
        OnLostRace::Rebase => read_values(session.handle(), &writes).await?,
        OnLostRace::Replan => Vec::new(),
    };
    Ok(Planned {
        snapshot_id: head.snapshot.snapshot_id,
        batch_seq: head.batch_seq,
        writes,
        prior,
    })
}

async fn drive<F>(
    store: &Store,
    projections: &Arc<std::sync::RwLock<ProjectionCache>>,
    memory: &CacheCounters,
    mut plan: F,
    on_lost_race: OnLostRace,
) -> Result<HeadPreservingReport>
where
    F: AsyncFnMut(&HeadPreservingAttempt<'_>) -> Result<Vec<StagedWrite>>,
{
    let transaction_id = next_transaction_id();
    let started = Instant::now();
    let durability = store.commit_durability();
    let log = store.commit_log().cloned();

    let mut carried: Option<Planned> = None;
    for attempt in 0..MAX_HEAD_PRESERVING_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(retry_backoff(attempt)).await;
        }
        let session = Arc::new(store.begin_commit_session().await?);

        let phase_started = Instant::now();
        let planned = async {
            let head = reporting_phase("head-view", header(session.handle())).await?;
            let kept = prepare(
                &session,
                &head,
                carried.take(),
                &mut plan,
                on_lost_race,
                transaction_id,
                attempt,
            )
            .await?;
            let mut writes = kept.writes.clone();
            writes.push(super::head_stamp(head.snapshot.snapshot_id, head.batch_seq));
            let staged_bytes = super::stage_writes_on(&session, &writes).await?;
            Ok::<_, Error>((head.snapshot.snapshot_id, writes, staged_bytes, kept))
        }
        .await;
        let (head, writes, staged_bytes, kept) = match planned {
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
            Landed::LostRace => {
                debug!(
                    transaction_id,
                    attempt, head, "head-preserving commit lost the head race"
                );
                if on_lost_race == OnLostRace::Rebase {
                    carried = Some(kept);
                }
            }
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
