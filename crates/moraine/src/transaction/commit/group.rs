//! Coalesces concurrent commits into batches without a timer.
//! Submission is serialized; durability waits overlap so batches can share a
//! flush.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use futures::FutureExt;
use tokio::sync::{Mutex, MutexGuard, watch};

use super::{
    CommitDurability, HeadTransition, Landed, Prepared, StagedWrite, Submission, await_submitted,
    fold, prepare_and_stage, submit_batch,
};
use crate::{
    catalog::{CatalogSnapshot, SnapshotId, Store, folded_head::FoldedHeadState},
    commit_log::LogCommitter,
    error::{Error, Result},
    store::StagedBytes,
    telemetry::{STALL_INTERVAL, reporting_phase},
    transaction::{operations::ChangeSet, session::CommitSession, verbs::Transaction},
};

/// The most commits one batch carries; a full batch seals even while
/// callers are still arriving.
const MAX_BATCH_MEMBERS: usize = 64;

/// What a batch did, told to every member that rode it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Committed. Every member's allocated ids stand.
    Committed,
    /// Lost the head race. Every member re-runs, classifying its own
    /// change set against the commits that won.
    LostRace,
    /// Abandoned before submission; every member may re-attempt.
    Abandoned,
    /// Refused before submission. No member was committed.
    Rejected(String),
    /// Submitted, but durability was not acknowledged. Never re-attempt.
    Unknown(String),
    /// The writer lost its epoch and cannot submit further work.
    Fenced(String),
}

/// Submission distinguishes an abandoned batch from a lost acknowledgement.
#[derive(Clone)]
pub(crate) enum BatchState {
    Forming,
    Submitted,
    Finished(Outcome),
}

/// What one caller staged onto a batch.
pub(crate) struct Staged {
    /// One snapshot id per member of that caller, in member order.
    pub(crate) ids: Vec<SnapshotId>,
    /// One change set per member that staged writes, for conflict
    /// classification if the batch loses its race.
    pub(crate) ours: Vec<ChangeSet>,
    /// The head the batch's premise was read at.
    pub(crate) head_before: u64,
    /// Whether this caller's answer depends on the batch landing: it
    /// staged writes, or staged against writes already in it.
    pub(crate) rides: bool,
    /// The batch's outcome, once it lands.
    pub(crate) outcome: watch::Receiver<BatchState>,
}

/// A batch being formed: one open transaction carrying every member's
/// writes, and the premise the next member stages against.
pub(crate) struct Batch {
    pub(crate) db_tx: Arc<CommitSession>,
    /// The head view the batch opened at.
    base: Arc<CatalogSnapshot>,
    #[cfg(test)]
    complete_base: bool,
    /// `base` folded forward through the members staged so far; `None`
    /// until a second member needs it.
    premise: Option<CatalogSnapshot>,
    /// How much of `writes` the premise already reflects.
    folded: usize,
    head_before: u64,
    sequence_before: u64,
    /// The id the batch will leave at the head pointer: its last
    /// snapshot-minting member's.
    head: u64,
    /// Commits staged onto the batch, against [`MAX_BATCH_MEMBERS`].
    members: usize,
    writes: Vec<StagedWrite>,
    /// What every member staged so far changed, for a later member to
    /// classify itself against.
    change_sets: Vec<ChangeSet>,
    /// What the members have staged onto `db_tx`, index entries included.
    staged_bytes: StagedBytes,
    outcome: watch::Sender<BatchState>,
    /// The round count of the commit that formed the batch. A rider brings
    /// its own count and does not replace this one: the slot is the forming
    /// commit's, and a rider raced for none of it.
    rounds: Arc<super::Rounds>,
}

/// What staging onto a batch did.
pub(crate) enum Staging {
    /// One snapshot id per logical commit, and the change set of each
    /// that staged writes.
    Staged {
        ids: Vec<SnapshotId>,
        ours: Vec<ChangeSet>,
    },
    /// The member found it cannot ride this batch — a conflict with what
    /// is already on it — and left it untouched. The batch goes on; only
    /// this caller gets the error.
    Declined(Error),
}

/// Something that can stage itself onto a forming batch: a slice of verb
/// closures, or a request member.
pub(crate) trait StageOnto {
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging>;
}

#[cfg(test)]
impl<F> StageOnto for [F]
where
    F: Fn(&mut Transaction) -> Result<()>,
{
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        _db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging> {
        let (ids, ours) = batch.stage(self, folded_head).await?;
        Ok(Staging::Staged { ids, ours })
    }
}

#[cfg(test)]
impl<F, const N: usize> StageOnto for [F; N]
where
    F: Fn(&mut Transaction) -> Result<()>,
{
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging> {
        self.as_slice().stage_onto(batch, db, folded_head).await
    }
}

/// A closure whose premises are restricted to one operation.
pub(crate) struct ScopedMember<'a, F> {
    pub(crate) selection: crate::transaction::scoped::CommitRead<'a>,
    pub(crate) mutate: F,
}

impl<F> StageOnto for ScopedMember<'_, F>
where
    F: Fn(&mut Transaction) -> Result<()>,
{
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        _db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging> {
        let mut view = self.selection.load(batch.db_tx.handle()).await?;
        batch.apply_pending(&mut view)?;
        batch.count_member();
        let prepared = prepare_and_stage(&batch.db_tx, folded_head, &self.mutate, &view).await?;
        let (snapshot, ours) = match prepared {
            Prepared::Nothing { head } => (head, Vec::new()),
            Prepared::Staged {
                ours,
                commits,
                writes,
                staged_bytes,
            } => {
                let changes = vec![(*ours).clone()];
                batch.admit_member(commits, *ours, writes, staged_bytes);
                (commits, changes)
            }
        };
        Ok(Staging::Staged {
            ids: vec![SnapshotId::new(snapshot)],
            ours,
        })
    }
}

/// A demand-loaded public commit callback.
pub(crate) struct DemandMember<F> {
    pub(crate) callback: F,
    pub(crate) reads: Arc<crate::data_file::DataStoreCounters>,
}

impl<F> StageOnto for DemandMember<F>
where
    F: AsyncFn(&mut crate::transaction::demand::Transaction) -> Result<()>,
{
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        _db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging> {
        batch
            .stage_demand(&self.callback, folded_head, &self.reads)
            .await
    }
}

pub(crate) struct DemandGroup<'a> {
    pub(crate) members: &'a [crate::CommitMember<'a>],
    pub(crate) reads: Arc<crate::data_file::DataStoreCounters>,
}

impl StageOnto for DemandGroup<'_> {
    async fn stage_onto(
        &self,
        batch: &mut Batch,
        _db: &Store,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<Staging> {
        let mut ids = Vec::new();
        let mut ours = Vec::new();
        for member in self.members {
            let (mut transaction, observed) = batch.begin_demand().await?;
            transaction.derive.reads = Arc::clone(&self.reads);
            let result = member(&mut transaction).await;
            match batch
                .finish_demand(transaction, observed, result, folded_head, None)
                .await?
            {
                Staging::Staged {
                    ids: more_ids,
                    ours: more_changes,
                } => {
                    ids.extend(more_ids);
                    ours.extend(more_changes);
                }
                Staging::Declined(error) => return Ok(Staging::Declined(error)),
            }
        }
        Ok(Staging::Staged { ids, ours })
    }
}

impl Batch {
    async fn stage_demand<F>(
        &mut self,
        callback: &F,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
        reads: &Arc<crate::data_file::DataStoreCounters>,
    ) -> Result<Staging>
    where
        F: AsyncFn(&mut crate::transaction::demand::Transaction) -> Result<()>,
    {
        let (mut transaction, observed) = self.begin_demand().await?;
        transaction.derive.reads = Arc::clone(reads);
        let result = callback(&mut transaction).await;
        self.finish_demand(transaction, observed, result, folded_head, None)
            .await
    }

    pub(crate) async fn begin_demand(
        &mut self,
    ) -> Result<(
        crate::transaction::demand::Transaction,
        crate::store::proto::HeadValue,
    )> {
        self.count_member();
        self.refold()?;
        let transaction = crate::transaction::demand::Transaction::new(
            self.db_tx.clone(),
            self.premise().clone(),
            &self.writes,
        )?;
        let observed = super::read_head_value(self.db_tx.handle()).await?;
        if !self.db_tx.is_folder()
            && (observed.snapshot_id != self.head_before
                || observed.batch_seq != self.sequence_before)
        {
            return Err(Error::CommitConflict(
                "catalog moved before loading mutation dependencies".into(),
            ));
        }
        Ok((transaction, observed))
    }

    pub(crate) async fn finish_demand(
        &mut self,
        transaction: crate::transaction::demand::Transaction,
        observed: crate::store::proto::HeadValue,
        result: Result<()>,
        folded_head: &std::sync::RwLock<FoldedHeadState>,
        context: Option<&super::RequestContext>,
    ) -> Result<Staging> {
        if super::read_head_value(self.db_tx.handle()).await? != observed {
            return Err(Error::CommitConflict(
                "catalog moved while loading mutation dependencies".into(),
            ));
        }
        result?;
        let prepared = super::finish_and_stage(
            &self.db_tx,
            folded_head,
            transaction.inner.into_parts(),
            &transaction.base,
            context,
            Some(context.map_or(&transaction.derive, |context| &context.derive)),
        )
        .await?;
        let (id, ours) = match prepared {
            Prepared::Nothing { head } => (head, Vec::new()),
            Prepared::Staged {
                ours,
                commits,
                writes,
                staged_bytes,
            } => {
                let changes = vec![(*ours).clone()];
                self.admit_member(commits, *ours, writes, staged_bytes);
                (commits, changes)
            }
        };
        Ok(Staging::Staged {
            ids: vec![SnapshotId::new(id)],
            ours,
        })
    }

    async fn open(
        db: &Store,
        _folded_head: &std::sync::RwLock<FoldedHeadState>,
        rounds: &Arc<super::Rounds>,
    ) -> Result<Self> {
        let db_tx = db.begin_commit_session().await?;
        let base = match super::header(db_tx.handle()).await {
            Ok(base) => Arc::new(base),
            Err(err) => {
                db_tx.rollback();
                return Err(err);
            }
        };
        let head_before = base.snapshot.snapshot_id;
        let sequence_before = base.batch_seq;

        Ok(Self {
            db_tx: Arc::new(db_tx),
            base,
            #[cfg(test)]
            complete_base: false,
            premise: None,
            folded: 0,
            head_before,
            sequence_before,
            head: head_before,
            members: 0,
            writes: Vec::new(),
            change_sets: Vec::new(),
            staged_bytes: StagedBytes::default(),
            outcome: watch::Sender::new(BatchState::Forming),
            rounds: Arc::clone(rounds),
        })
    }

    /// Brings the premise up to date with everything staged since it was
    /// last folded.
    pub(crate) fn refold(&mut self) -> Result<()> {
        if self.folded == self.writes.len() {
            return Ok(());
        }
        let mut premise = self.premise.take().unwrap_or_else(|| (*self.base).clone());
        fold::fold_batch(&mut premise, &self.writes[self.folded..])?;
        // Members mint separate snapshots but share one durable batch/slot.
        premise.batch_seq = self.sequence_before;
        self.folded = self.writes.len();
        self.premise = Some(premise);
        Ok(())
    }

    /// The state the next member stages against: the base folded forward
    /// through every member so far. Call [`Self::refold`] first.
    pub(crate) fn premise(&self) -> &CatalogSnapshot {
        self.premise.as_ref().unwrap_or(&self.base)
    }

    /// Applies this batch's pending writes to an operation-owned projection.
    pub(crate) fn apply_pending(&self, view: &mut CatalogSnapshot) -> Result<()> {
        fold::fold_batch(view, &self.writes)?;
        view.batch_seq = self.sequence_before;
        Ok(())
    }

    /// Records one more member's staged writes on the batch.
    pub(crate) fn admit_member(
        &mut self,
        commits: u64,
        ours: ChangeSet,
        writes: Vec<StagedWrite>,
        staged_bytes: StagedBytes,
    ) {
        self.head = commits;
        self.writes.extend(writes);
        self.change_sets.push(ours);
        self.staged_bytes.0 = self.staged_bytes.0.saturating_add(staged_bytes.0);
    }

    /// What the members staged so far changed. A later member's baseline
    /// precedes all of them, so any overlap with one is a conflict.
    pub(crate) fn change_sets(&self) -> &[ChangeSet] {
        &self.change_sets
    }

    /// The head snapshot id the batch's premise was read at.
    pub(crate) fn head_before(&self) -> u64 {
        self.head_before
    }

    /// Counts a member against the batch's ceiling.
    pub(crate) fn count_member(&mut self) {
        self.members += 1;
    }

    /// Runs every member's closure in turn and stages the result. An error
    /// leaves the batch poisoned: the caller must discard it.
    #[cfg(test)]
    async fn stage<F>(
        &mut self,
        members: &[F],
        folded_head: &std::sync::RwLock<FoldedHeadState>,
    ) -> Result<(Vec<SnapshotId>, Vec<ChangeSet>)>
    where
        F: Fn(&mut Transaction) -> Result<()>,
    {
        if !self.complete_base {
            self.base = super::head_view_for(self.db_tx.handle(), folded_head).await?;
            Arc::make_mut(&mut self.base).batch_seq = self.sequence_before;
            self.complete_base = true;
            self.premise = None;
            self.folded = self.writes.len();
        }
        let mut ids = Vec::with_capacity(members.len());
        let mut ours = Vec::new();

        for member in members {
            self.count_member();
            self.refold()?;
            let db_tx = Arc::clone(&self.db_tx);
            let prepared = prepare_and_stage(&db_tx, folded_head, member, self.premise()).await?;
            match prepared {
                Prepared::Nothing { head } => ids.push(SnapshotId::new(head)),
                Prepared::Staged {
                    ours: theirs,
                    commits,
                    writes,
                    staged_bytes,
                } => {
                    ids.push(SnapshotId::new(commits));
                    ours.push((*theirs).clone());
                    self.admit_member(commits, *theirs, writes, staged_bytes);
                }
            }
        }

        Ok((ids, ours))
    }
}

/// The forming batch, under a lock so it leaves `forming` and enters
/// flight atomically.
struct Shared {
    forming: Option<Batch>,
}

/// Where concurrent commits meet. One per store handle, shared by every
/// clone of the catalog.
pub(crate) struct Coalescer {
    shared: Mutex<Shared>,
    /// Callers that have arrived and not yet staged; a batch seals when
    /// this reaches zero.
    arriving: AtomicUsize,
    /// Whether a batch holds the store's one flight slot. Claimed under
    /// `shared`, released by dropping the [`Flight`] that claimed it.
    in_flight: AtomicBool,
    /// How many snapshot-preserving commits hold the slot or wait to take
    /// it.
    holds: AtomicUsize,
    /// Bumped whenever a batch leaves flight or a hold is released.
    flights: watch::Sender<u64>,
    folded_head: Arc<std::sync::RwLock<FoldedHeadState>>,
    /// How a sealed batch reaches object storage.
    durability: CommitDurability,
    /// The commit log a sealed batch is offered to, when commits are slots.
    commit_log: Option<LogCommitter>,
}

impl Coalescer {
    pub(crate) fn new(
        folded_head: Arc<std::sync::RwLock<FoldedHeadState>>,
        durability: CommitDurability,
        commit_log: Option<LogCommitter>,
    ) -> Self {
        Self {
            shared: Mutex::new(Shared { forming: None }),
            arriving: AtomicUsize::new(0),
            in_flight: AtomicBool::new(false),
            holds: AtomicUsize::new(0),
            flights: watch::Sender::new(0),
            folded_head,
            durability,
            commit_log,
        }
    }

    /// Registers a caller as on its way into the batch now forming.
    fn arrive(self: &Arc<Self>) -> Arrival {
        self.arriving.fetch_add(1, Ordering::AcqRel);
        Arrival {
            coalescer: Arc::clone(self),
            settled: false,
        }
    }

    /// Admits a writer to the forming batch: waits until no batch is in flight
    /// and no [`admit_exclusive`](Self::admit_exclusive) holds the slot, then
    /// returns the lock on it. Callers are admitted one at a time.
    async fn admit(&self) -> MutexGuard<'_, Shared> {
        self.admit_once_idle(true).await
    }

    /// The wait shared by [`admit`](Self::admit) and
    /// [`admit_exclusive`](Self::admit_exclusive): returns the forming-batch
    /// lock once the slot is idle. `yield_to_holds` also waits out an
    /// exclusive admission; the exclusive caller passes `false`, since it
    /// waits out only a batch in flight and not its own hold.
    async fn admit_once_idle(&self, yield_to_holds: bool) -> MutexGuard<'_, Shared> {
        loop {
            // Subscribed before the slot is read: a flight that ends in
            // between still bumps the generation, and `changed` reports
            // that bump rather than waiting for the one after it.
            let mut flights = self.flights.subscribe();
            let shared = self.shared.lock().await;
            let held = yield_to_holds && self.holds.load(Ordering::Acquire) > 0;
            if !self.in_flight.load(Ordering::Acquire) && !held {
                return shared;
            }
            drop(shared);
            let _ = flights.changed().await;
        }
    }

    /// Admits one commit exclusively, holding the slot against writer batches
    /// until the returned guard drops and sealing and landing any forming
    /// batch first so a writer lands ahead of it rather than racing the head
    /// stamp it writes.
    pub(crate) async fn admit_exclusive(self: &Arc<Self>) -> SubmissionHold {
        // Counted into a guard before the wait, so a cancelled acquisition
        // still releases the count rather than blocking writers forever.
        // Arriving writers stop at admission rather than racing for the slot
        // this hold waits on.
        let mut hold = SubmissionHold {
            coalescer: Arc::clone(self),
            flight: None,
        };
        self.holds.fetch_add(1, Ordering::AcqRel);
        let flight = loop {
            let mut shared = self.admit_once_idle(false).await;
            match shared.forming.take() {
                Some(batch) if !batch.writes.is_empty() => {
                    let flight = self.enter_flight();
                    drop(shared);
                    // Drives the forming batch to completion on this task;
                    // its members learn their outcome over the watch channel
                    // as they would from the sealing task.
                    Arc::clone(self).land(batch, flight).await;
                }
                Some(batch) => {
                    super::rollback(batch.db_tx);
                    break self.enter_flight();
                }
                None => break self.enter_flight(),
            }
        };
        hold.flight = Some(flight);
        hold
    }

    /// Claims the store's flight slot. The caller must hold `shared`, so
    /// the free slot it observed cannot be taken in between.
    fn enter_flight(self: &Arc<Self>) -> Flight {
        self.in_flight.store(true, Ordering::Release);
        Flight(Arc::clone(self))
    }

    /// Stages `members` onto whichever batch is forming, opening one if
    /// none is, and seals the batch if this caller is the last one in.
    pub(crate) async fn stage<M>(
        self: &Arc<Self>,
        db: &Store,
        members: &M,
        rounds: &Arc<super::Rounds>,
    ) -> Result<Staged>
    where
        M: StageOnto + ?Sized,
    {
        let arrival = self.arrive();
        let arrived = std::time::Instant::now();
        // Each await below is named, because none of them can be read from
        // a thread dump once the commit parks on it.
        let mut shared = reporting_phase("admit", self.admit()).await;
        let admitted = std::time::Instant::now();

        let mut batch = match shared.forming.take() {
            Some(batch) => batch,
            None => reporting_phase("open", Batch::open(db, &self.folded_head, rounds)).await?,
        };

        let staging = match reporting_phase(
            "stage",
            members.stage_onto(&mut batch, db, &self.folded_head),
        )
        .await
        {
            Ok(staging) => staging,
            Err(err) => {
                // The batch is poisoned; its members learn that nothing
                // landed when the outcome sender drops. Named here because
                // the error reaches only the member that raised it.
                tracing::warn!(
                    members = batch.members,
                    error = %err,
                    "a member failed to stage and took the forming batch with it"
                );
                super::rollback(batch.db_tx);
                return Err(err);
            }
        };

        tracing::debug!(
            members = batch.members,
            admit_ms = crate::telemetry::milliseconds(admitted.duration_since(arrived)),
            stage_ms = crate::telemetry::milliseconds(admitted.elapsed()),
            "member staged onto the forming batch"
        );
        let outcome = batch.outcome.subscribe();
        let head_before = batch.head_before;
        let rides = !batch.writes.is_empty();

        let alone = arrival.settle() == 0;
        let full = batch.members >= MAX_BATCH_MEMBERS;
        if (alone || full) && !batch.writes.is_empty() {
            let flight = self.enter_flight();
            drop(shared);
            self.launch(batch, flight);
        } else if batch.writes.is_empty() {
            super::rollback(batch.db_tx);
        } else {
            shared.forming = Some(batch);
        }

        // Sealing ran either way: a member that declined still counted as
        // an arrival, and the batch it left must not wait on it.
        match staging {
            Staging::Staged { ids, ours } => Ok(Staged {
                ids,
                ours,
                head_before,
                rides,
                outcome,
            }),
            Staging::Declined(err) => Err(err),
        }
    }

    /// Commits `batch` on a task of its own, so the caller that sealed it
    /// cannot take the batch down with it.
    fn launch(self: &Arc<Self>, batch: Batch, flight: Flight) {
        let coalescer = Arc::clone(self);
        drop(tokio::spawn(
            async move { coalescer.land(batch, flight).await },
        ));
    }

    /// Commits one batch, tells its members, and reopens the store.
    async fn land(self: Arc<Self>, batch: Batch, flight: Flight) {
        let Batch {
            db_tx,
            head_before,
            head,
            writes,
            staged_bytes,
            outcome,
            members,
            rounds,
            ..
        } = batch;

        outcome.send_replace(BatchState::Submitted);
        let submission = std::panic::AssertUnwindSafe(reporting_phase(
            "submit",
            submit_batch(
                db_tx,
                HeadTransition {
                    before: head_before,
                    after: head,
                },
                &writes,
                staged_bytes,
                super::Landing {
                    folded_head: &self.folded_head,
                    log: self.commit_log.as_ref(),
                    rounds: &rounds,
                },
            ),
        ))
        .catch_unwind()
        .await;
        if let Ok(submission) = &submission {
            super::hold_landed(submission, &self.durability);
        }
        // Visible and folded, or decided: the store admits the next batch
        // while this one awaits its flush, so the two may share it.
        drop(flight);

        let landed = match submission {
            Ok(Ok(Submission::Submitted(submitted))) => {
                match std::panic::AssertUnwindSafe(reporting_phase(
                    "durable",
                    await_submitted(submitted, &self.folded_head, &self.durability, members),
                ))
                .catch_unwind()
                .await
                {
                    Ok(Ok(Landed::Committed(_))) => Outcome::Committed,
                    Ok(Ok(Landed::LostRace)) => Outcome::LostRace,
                    Ok(Err(Error::Fenced(reason))) => Outcome::Fenced(reason),
                    Ok(Err(err)) => {
                        tracing::warn!(error = %err, "commit batch outcome is unknown; its members must not retry");
                        Outcome::Unknown(err.to_string())
                    }
                    Err(_) => {
                        super::invalidate_head_view(&self.folded_head);
                        Outcome::Unknown(
                            "the submitted batch panicked before acknowledgement".into(),
                        )
                    }
                }
            }
            Ok(Ok(Submission::LostRace)) => Outcome::LostRace,
            Ok(Ok(Submission::Rejected(reason))) => Outcome::Rejected(reason),
            Ok(Err(Error::Fenced(reason))) => Outcome::Fenced(reason),
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "commit batch outcome is unknown; its members must not retry");
                Outcome::Unknown(err.to_string())
            }
            Err(_) => {
                super::invalidate_head_view(&self.folded_head);
                Outcome::Unknown("the submitted batch panicked before acknowledgement".into())
            }
        };
        // Every member may already have gone; the batch landed regardless.
        let _ = outcome.send(BatchState::Finished(landed));
    }

    /// Seals whatever batch is forming, if nothing else will: the path a
    /// caller that vanished before staging leaves behind.
    async fn seal_abandoned(self: Arc<Self>) {
        let mut shared = self.shared.lock().await;
        if self.in_flight.load(Ordering::Acquire) || self.arriving.load(Ordering::Acquire) > 0 {
            return;
        }
        let Some(batch) = shared.forming.take() else {
            return;
        };
        if batch.writes.is_empty() {
            super::rollback(batch.db_tx);
            return;
        }
        let flight = self.enter_flight();
        drop(shared);
        self.land(batch, flight).await;
    }
}

/// Holds the submission slot; dropping it admits the next batch, including
/// after cancellation or panic.
struct Flight(Arc<Coalescer>);

impl Drop for Flight {
    fn drop(&mut self) {
        self.0.in_flight.store(false, Ordering::Release);
        self.0
            .flights
            .send_modify(|flight| *flight = flight.wrapping_add(1));
    }
}

/// Holds the slot for one snapshot-preserving commit. Dropping it admits
/// writer batches again, including after cancellation or panic. The hold
/// count clears before the [`Flight`] does, so the generation the flight
/// bumps wakes admission to a slot that is free and unheld. `flight` is
/// `None` only between registering the hold and acquiring the slot, so a
/// cancelled acquisition still releases the count.
pub(crate) struct SubmissionHold {
    coalescer: Arc<Coalescer>,
    flight: Option<Flight>,
}

impl Drop for SubmissionHold {
    fn drop(&mut self) {
        self.coalescer.holds.fetch_sub(1, Ordering::AcqRel);
        // A held flight bumps the generation as it drops; without one, no
        // flight was taken, so wake any writer that stopped at admission on
        // this hold to re-check now that it is gone.
        if self.flight.is_none() {
            self.coalescer
                .flights
                .send_modify(|flight| *flight = flight.wrapping_add(1));
        }
    }
}

/// Waits for acknowledgement, sealing abandoned batches if their background
/// sealing task never ran.
pub(crate) async fn await_outcome_sealing(
    coalescer: &Arc<Coalescer>,
    mut outcome: watch::Receiver<BatchState>,
) -> Outcome {
    loop {
        if let BatchState::Finished(landed) = &*outcome.borrow_and_update() {
            return landed.clone();
        }
        match tokio::time::timeout(STALL_INTERVAL, outcome.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return finished_or_boundary(&outcome),
            // `seal_abandoned` stands down while another arrival is on its
            // way in or a batch holds the slot, so this only acts on a batch
            // nothing else will take.
            Err(_) => Arc::clone(coalescer).seal_abandoned().await,
        }
    }
}

/// What a batch's last observed state means once its sender is gone.
fn finished_or_boundary(outcome: &watch::Receiver<BatchState>) -> Outcome {
    match &*outcome.borrow() {
        BatchState::Forming => Outcome::Abandoned,
        BatchState::Submitted => Outcome::Unknown("the submitted batch stopped reporting".into()),
        BatchState::Finished(landed) => landed.clone(),
    }
}

/// Counts one caller from the moment it arrives until it has staged.
/// Dropping it without settling both drops the count and seals what is
/// left, so a vanished caller cannot leave the batch waiting.
struct Arrival {
    coalescer: Arc<Coalescer>,
    settled: bool,
}

impl Arrival {
    /// Marks this caller as staged, reporting how many are still on their
    /// way in.
    fn settle(mut self) -> usize {
        self.settled = true;
        self.coalescer.arriving.fetch_sub(1, Ordering::AcqRel) - 1
    }
}

impl Drop for Arrival {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        if self.coalescer.arriving.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        // Outside a runtime, the next commit finds the batch and seals it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let coalescer = Arc::clone(&self.coalescer);
            drop(runtime.spawn(async move { coalescer.seal_abandoned().await }));
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;
    use crate::{Catalog, CatalogOptions};

    #[tokio::test]
    async fn a_lost_sender_preserves_the_submission_boundary() {
        for (state, expected) in [
            (BatchState::Forming, Outcome::Abandoned),
            (
                BatchState::Submitted,
                Outcome::Unknown("the submitted batch stopped reporting".into()),
            ),
            (BatchState::Finished(Outcome::Committed), Outcome::Committed),
        ] {
            let (sender, receiver) = watch::channel(state);
            drop(sender);
            assert_eq!(finished_or_boundary(&receiver), expected);
        }
    }

    #[tokio::test]
    async fn a_write_error_is_not_reported_as_safe_to_retry() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let store = catalog.store();
        let mut batch = Batch::open(
            &store,
            catalog.folded_head(),
            &Arc::new(super::super::Rounds::default()),
        )
        .await
        .unwrap();
        batch
            .stage(
                &[|tx: &mut Transaction| {
                    tx.create_schema("pending")?;
                    Ok(())
                }],
                catalog.folded_head(),
            )
            .await
            .unwrap();
        let outcome = batch.outcome.subscribe();
        catalog.close().await.unwrap();
        let coalescer = Arc::new(Coalescer::new(
            Arc::clone(catalog.folded_head()),
            catalog.store().commit_durability(),
            None,
        ));
        let flight = coalescer.enter_flight();
        Arc::clone(&coalescer).land(batch, flight).await;
        assert!(matches!(
            await_outcome_sealing(&coalescer, outcome).await,
            Outcome::Unknown(_)
        ));
    }

    /// A batch left forming by a caller that was not the last one in, whose
    /// sealing task never ran, is sealed by the member waiting on it rather
    /// than stranding that member for the life of the process.
    #[tokio::test(start_paused = true)]
    async fn a_waiter_seals_the_batch_no_one_else_will() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let store = catalog.store();
        // The store opens with no flush timer, so a durability wait has to
        // be paired with an explicit flush. That is what the store's own
        // pacer does; `OnFlushInterval` would wait for a timer that does
        // not exist.
        let coalescer = Arc::new(Coalescer::new(
            Arc::clone(catalog.folded_head()),
            store.commit_durability(),
            None,
        ));

        // Staged, not sealed: exactly what a caller leaves behind when it is
        // not the last arrival in.
        let mut batch = Batch::open(
            &store,
            catalog.folded_head(),
            &Arc::new(super::super::Rounds::default()),
        )
        .await
        .unwrap();
        batch
            .stage(
                &[|tx: &mut Transaction| {
                    tx.create_schema("stranded")?;
                    Ok(())
                }],
                catalog.folded_head(),
            )
            .await
            .unwrap();
        let outcome = batch.outcome.subscribe();
        coalescer.shared.lock().await.forming = Some(batch);

        // No arrival remains to seal it and no task was spawned to do it, so
        // nothing in the process will move this batch on its own.
        assert_eq!(coalescer.arriving.load(Ordering::Acquire), 0);
        assert!(!coalescer.in_flight.load(Ordering::Acquire));

        let landed = await_outcome_sealing(&coalescer, outcome).await;
        assert!(
            matches!(landed, Outcome::Committed),
            "the waiter must seal and land the batch it is riding, got {landed:?}"
        );
        catalog.close().await.unwrap();
    }

    /// A caller that stages nothing against a forming batch's uncommitted
    /// writes takes the batch's fate: its answer came from those writes,
    /// and the id it would report names a commit that can still lose.
    #[tokio::test]
    async fn a_no_op_member_rides_the_batch_it_read() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let store = catalog.store();
        let coalescer = Arc::new(Coalescer::new(
            Arc::clone(catalog.folded_head()),
            store.commit_durability(),
            None,
        ));

        // Left forming for a caller still on its way in.
        let pending = coalescer.arrive();
        let first = coalescer
            .stage(
                &store,
                &[|tx: &mut Transaction| tx.create_schema("a").map(|_| ())],
                &Arc::new(super::super::Rounds::default()),
            )
            .await
            .unwrap();

        // Another writer lands ahead of the batch.
        let rival = Arc::new(Coalescer::new(
            Arc::new(std::sync::RwLock::new(FoldedHeadState::empty())),
            store.commit_durability(),
            None,
        ));
        super::super::commit_cycle(
            &store,
            &[|tx: &mut Transaction| tx.create_schema("rival").map(|_| ())],
            &rival,
        )
        .await
        .unwrap();

        // The pending caller finds its schema already in the batch and
        // stages nothing.
        pending.settle();
        let outcome = super::super::attempt_group(
            &store,
            &[|tx: &mut Transaction| {
                tx.schema_by_name("a")
                    .map(|_| ())
                    .ok_or_else(|| Error::NotFound("a".into()))
            }],
            &coalescer,
            &Arc::new(super::super::Rounds::default()),
        )
        .await
        .unwrap();

        assert!(
            matches!(outcome, super::super::CommitOutcome::LostRace { .. }),
            "a member that read the batch's writes must share its lost race"
        );
        assert_eq!(
            await_outcome_sealing(&coalescer, first.outcome).await,
            Outcome::LostRace
        );
        catalog.close().await.unwrap();
    }

    /// A flight whose task never finishes still admits the next batch, so
    /// a lost submission cannot close the store to every later commit.
    #[tokio::test]
    async fn a_dropped_flight_admits_the_next_batch() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let coalescer = Arc::new(Coalescer::new(
            Arc::clone(catalog.folded_head()),
            catalog.store().commit_durability(),
            None,
        ));

        // The slot is claimed and its holder vanishes without landing.
        let flight = coalescer.enter_flight();
        assert!(coalescer.in_flight.load(Ordering::Acquire));
        drop(flight);

        let admitted = tokio::time::timeout(std::time::Duration::from_secs(5), coalescer.admit())
            .await
            .is_ok();
        assert!(admitted, "a dropped flight must not latch the store closed");
        catalog.close().await.unwrap();
    }

    /// Admission is not lost when the flight ends between subscribing and
    /// reading the slot.
    #[tokio::test]
    async fn a_flight_ending_during_admission_still_wakes_the_waiter() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let coalescer = Arc::new(Coalescer::new(
            Arc::clone(catalog.folded_head()),
            catalog.store().commit_durability(),
            None,
        ));

        let flight = coalescer.enter_flight();
        let waiting = tokio::spawn({
            let coalescer = Arc::clone(&coalescer);
            async move {
                drop(coalescer.admit().await);
            }
        });
        tokio::task::yield_now().await;
        drop(flight);

        tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
            .await
            .expect("the waiter must observe the flight ending")
            .unwrap();
        catalog.close().await.unwrap();
    }

    /// Two requests that read one inlined row at the same baseline and both
    /// replace it. Staged onto one batch, the first commits ahead of the
    /// second without being in the store yet, so the second must decline
    /// against the batch itself; otherwise it lands on a value it never read.
    #[tokio::test]
    async fn a_request_declines_against_an_earlier_member_of_its_batch() {
        use crate::transaction::{
            CommitRequest, ObjectRef, RequestOperation, fixtures, request::RequestMember,
        };

        let catalog = fixtures::open().await;
        let table = fixtures::seed_bigint_table(&catalog).await;
        let insert = |value: i64| RequestOperation::InlineInsert {
            table: ObjectRef::Existing(table),
            chunk: fixtures::bigint_chunk(&[value]),
            row_id_start: None,
        };
        let baseline = fixtures::inline_insert(&catalog, 0, &[0]).await;

        // An UPDATE of the only row, as DuckLake sends it: delete, then
        // insert. An inlined delete names no file, so the matrix classifies
        // the pair at table grain rather than by the row id.
        let update = |value: i64| CommitRequest {
            baseline,
            operations: vec![
                RequestOperation::InlineDelete {
                    table: ObjectRef::Existing(table),
                    row_id: 0,
                },
                insert(value),
            ],
        };
        let store = catalog.store();
        let member =
            |request| RequestMember::new(request, catalog.cache_counters(), catalog.data_reads());
        let (first, second) = (update(1), update(2));
        let mut batch = Batch::open(
            &store,
            catalog.folded_head(),
            &Arc::new(super::super::Rounds::default()),
        )
        .await
        .unwrap();
        let staged = member(&first)
            .stage_onto(&mut batch, &store, catalog.folded_head())
            .await
            .unwrap();
        assert!(matches!(staged, Staging::Staged { .. }));
        let declined = member(&second)
            .stage_onto(&mut batch, &store, catalog.folded_head())
            .await
            .unwrap();
        let Staging::Declined(Error::CommitConflict(reason)) = declined else {
            panic!("the second update of one row in a batch must conflict");
        };
        assert!(
            reason.contains("in the same batch"),
            "the conflict must say it came from the batch: {reason}"
        );
        super::super::rollback(batch.db_tx);

        // Two appends stay benign within a batch, as they do across commits.
        let append = CommitRequest {
            baseline,
            operations: vec![insert(3)],
        };
        let mut batch = Batch::open(
            &store,
            catalog.folded_head(),
            &Arc::new(super::super::Rounds::default()),
        )
        .await
        .unwrap();
        for _ in 0..2 {
            let appended = member(&append)
                .stage_onto(&mut batch, &store, catalog.folded_head())
                .await
                .unwrap();
            assert!(matches!(appended, Staging::Staged { .. }));
        }
        super::super::rollback(batch.db_tx);
        catalog.close().await.unwrap();
    }
}
