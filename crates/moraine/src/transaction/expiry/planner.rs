//! Plans one expiry request once and lands it in commits of bounded size.

use std::sync::Arc;

use bytes::Bytes;

use super::{
    ExpiryReport, MAX_BYTES_PER_MAINTENANCE_COMMIT, plan_expiry, schedule_removal, staged_bytes,
};
use crate::{
    MemoryReservation,
    catalog::{Store, projection::ProjectionCache},
    error::Result,
    store::{
        cache::CacheCounters,
        key::{CurrentKey, Key},
        read,
    },
    transaction::{
        commit::{self, SnapshotPreservingAttempt, StagedWrite},
        operations::ChangeSet,
    },
};

const MAX_SNAPSHOT_GAP: u64 = 64;

/// Owns one maintenance request's plan and lands it commit by commit.
pub(crate) struct Planner {
    snapshots: Vec<u64>,
    files: Vec<u64>,
    commit_bytes: u64,
    hold: bool,
    plan: Option<Plan>,
    report: ExpiryReport,
    landing: Option<Landing>,
    #[cfg(test)]
    pub(crate) transaction_ids: Vec<u64>,
}

/// Where the slice an attempt returned ends, and the base the plan is valid
/// from once it lands.
struct Landing {
    landed: usize,
    snapshot_id: u64,
    batch_seq: u64,
}

struct Plan {
    snapshot_id: u64,
    batch_seq: u64,
    schema_version: u64,
    writes: Vec<StagedWrite>,
    landed: usize,
    prior_values: Vec<(usize, Option<Bytes>)>,
    _memory: MemoryReservation,
}

/// A plan touching inline keys is not held, because inline pruning depends
/// on chunk ranges and tombstones outside its writes.
enum Held {
    Plan(Plan),
    Unheld(Vec<StagedWrite>),
}

impl Planner {
    pub(crate) fn new(snapshots: Vec<u64>, files: Vec<u64>) -> Self {
        Self {
            snapshots,
            files,
            commit_bytes: MAX_BYTES_PER_MAINTENANCE_COMMIT,
            hold: true,
            plan: None,
            report: ExpiryReport::default(),
            landing: None,
            #[cfg(test)]
            transaction_ids: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_commit_bytes(mut self, commit_bytes: u64) -> Self {
        self.commit_bytes = commit_bytes;
        self
    }

    /// Plans every commit afresh, as a plan touching inline keys does.
    #[cfg(test)]
    pub(crate) fn without_holding(mut self) -> Self {
        self.hold = false;
        self
    }

    /// Lands the whole request, one capped commit at a time.
    pub(crate) async fn land(
        &mut self,
        store: &Store,
        projections: &Arc<std::sync::RwLock<ProjectionCache>>,
        memory: &CacheCounters,
        commits: &Arc<commit::Coalescer>,
    ) -> Result<ExpiryReport> {
        while !self.land_next(store, projections, memory, commits).await? {}
        Ok(self.report.clone())
    }

    /// Lands the next commit; true once nothing is left to land.
    pub(crate) async fn land_next(
        &mut self,
        store: &Store,
        projections: &Arc<std::sync::RwLock<ProjectionCache>>,
        memory: &CacheCounters,
        commits: &Arc<commit::Coalescer>,
    ) -> Result<bool> {
        commit::commit_snapshot_preserving(store, projections, memory, commits, async |attempt| {
            self.slice(attempt, projections).await
        })
        .await?;
        match (self.landing.take(), self.plan.as_mut()) {
            (Some(landing), Some(plan)) => {
                plan.landed = landing.landed;
                plan.snapshot_id = landing.snapshot_id;
                plan.batch_seq = landing.batch_seq;
                Ok(plan.landed >= plan.writes.len())
            }
            (Some(_), None) => Ok(true),
            (None, _) => Ok(false),
        }
    }

    /// The writes the attempt lands: the next slice of the held plan when it
    /// is still valid, otherwise the first slice of a fresh one.
    pub(crate) fn slice<'a>(
        &'a mut self,
        attempt: &'a SnapshotPreservingAttempt<'a>,
        projections: &'a std::sync::RwLock<ProjectionCache>,
    ) -> impl Future<Output = Result<Vec<StagedWrite>>> + 'a {
        Box::pin(async move {
            #[cfg(test)]
            self.transaction_ids.push(attempt.transaction_id);
            let head = attempt.head;
            let next_batch_seq = head.batch_seq.saturating_add(1);

            let reusable = match &self.plan {
                Some(plan) => plan.valid(attempt).await?,
                None => false,
            };
            if !reusable {
                self.plan = None;
                let (mut writes, report) = if self.snapshots.is_empty() {
                    (Vec::new(), ExpiryReport::default())
                } else {
                    plan_expiry(attempt, projections, &self.snapshots).await?
                };
                writes.extend(schedule_removal(&self.files));
                self.report.removed_mappings.extend(report.removed_mappings);
                self.report.removed_mappings.sort_unstable();
                self.report.removed_mappings.dedup();
                match Plan::hold(attempt, writes, self.hold).await? {
                    Held::Plan(plan) => self.plan = Some(plan),
                    Held::Unheld(writes) => {
                        // Each commit plans afresh, so drop what already
                        // landed: a schedule row re-derived from a version
                        // whose delete is still to land.
                        let mut kept = Vec::with_capacity(writes.len());
                        for write in writes {
                            let scheduled = write.1.is_some()
                                && matches!(
                                    Key::decode(&write.0),
                                    Ok(Key::Current(CurrentKey::GcFile { .. }))
                                )
                                && attempt.session.handle().get(&write.0).await?.is_some();
                            if !scheduled {
                                kept.push(write);
                            }
                        }
                        let writes = kept;
                        let end = slice_end(&writes, 0, self.commit_bytes);
                        self.landing = (end == writes.len()).then_some(Landing {
                            landed: end,
                            snapshot_id: head.snapshot.snapshot_id,
                            batch_seq: next_batch_seq,
                        });
                        return Ok(writes[..end].to_vec());
                    }
                }
            }

            let Some(plan) = &self.plan else {
                return Ok(Vec::new());
            };
            let end = slice_end(&plan.writes, plan.landed, self.commit_bytes);
            self.landing = Some(Landing {
                landed: end,
                snapshot_id: head.snapshot.snapshot_id,
                batch_seq: next_batch_seq,
            });

            Ok(plan.writes[plan.landed..end].to_vec())
        })
    }
}

impl Plan {
    /// Holds `writes` for landing in slices, snapshot records first, under a
    /// memory reservation for the writes and the values they rewrite.
    async fn hold(
        attempt: &SnapshotPreservingAttempt<'_>,
        writes: Vec<StagedWrite>,
        hold: bool,
    ) -> Result<Held> {
        // One write per key, the last planned, so reordering cannot change
        // what a batch leaves behind.
        let mut last = std::collections::HashMap::with_capacity(writes.len());
        for (index, (key, _)) in writes.iter().enumerate() {
            last.insert(key.clone(), index);
        }
        let writes: Vec<StagedWrite> = writes
            .into_iter()
            .enumerate()
            .filter(|(index, (key, _))| last.get(key) == Some(index))
            .map(|(_, write)| write)
            .collect();
        // Snapshot records first, so no later write hides a record a
        // remaining snapshot sees; then rewrites, so a slice never lands a
        // delete whose dependent rewrite a fresh plan could no longer derive.
        let (snapshots, rest): (Vec<StagedWrite>, Vec<StagedWrite>) = writes
            .into_iter()
            .partition(|(key, _)| matches!(Key::decode(key), Ok(Key::Snapshot { .. })));
        let (rewrites, deletes): (Vec<StagedWrite>, Vec<StagedWrite>) =
            rest.into_iter().partition(|(_, value)| value.is_some());
        let mut writes = snapshots;
        writes.extend(rewrites);
        writes.extend(deletes);
        if !hold
            || writes
                .iter()
                .any(|(key, _)| matches!(Key::decode(key), Ok(Key::Inline(_))))
        {
            return Ok(Held::Unheld(writes));
        }

        let bytes = writes.iter().fold(0_u64, |bytes, write| {
            bytes.saturating_add(staged_bytes(write))
        });
        let mut memory = MemoryReservation::reserve(bytes)?;
        let mut prior_values = Vec::new();
        for (index, (key, value)) in writes.iter().enumerate() {
            if value.is_none() {
                continue;
            }
            let prior = attempt.session.handle().get(key).await?;
            memory.resize(
                memory
                    .bytes()
                    .saturating_add(prior.as_ref().map_or(0, |v| v.len() as u64)),
            )?;
            // Own the charged bytes rather than retaining an entire store block.
            prior_values.push((index, prior.map(|value| Bytes::copy_from_slice(&value))));
        }
        Ok(Held::Plan(Self {
            snapshot_id: attempt.head.snapshot.snapshot_id,
            batch_seq: attempt.head.batch_seq,
            schema_version: attempt.head.snapshot.schema_version,
            writes,
            landed: 0,
            prior_values,
            _memory: memory,
        }))
    }

    async fn valid(&self, attempt: &SnapshotPreservingAttempt<'_>) -> Result<bool> {
        let head = attempt.head;
        if self.batch_seq == u64::MAX || head.batch_seq == u64::MAX {
            return Ok(false);
        }
        let Some(gap) = head.snapshot.snapshot_id.checked_sub(self.snapshot_id) else {
            return Ok(false);
        };
        if gap > MAX_SNAPSHOT_GAP {
            return Ok(false);
        }
        let handle = attempt.session.handle();
        let mut sequence = self.batch_seq;
        for offset in 1..=gap {
            let Some(snapshot) = read::read_snapshot(handle, self.snapshot_id + offset).await?
            else {
                return Ok(false);
            };
            let Some(batch) = snapshot.commit_batch_seq else {
                return Ok(false);
            };
            // Several snapshots may share one batch; a missing sequence is maintenance.
            if batch == sequence.saturating_add(1) {
                sequence = batch;
            } else if batch != sequence || offset == 1 {
                return Ok(false);
            }
            if snapshot.schema_version != self.schema_version || !data_only(&snapshot.changes_made)
            {
                return Ok(false);
            }
        }
        if sequence != head.batch_seq {
            return Ok(false);
        }
        for (index, prior) in &self.prior_values {
            if *index < self.landed {
                continue;
            }
            let Some((key, _)) = self.writes.get(*index) else {
                return Ok(false);
            };
            let current = handle.get(key).await?;
            let Ok(_memory) =
                MemoryReservation::reserve(current.as_ref().map_or(0, |value| value.len() as u64))
            else {
                return Ok(false);
            };
            if current != *prior {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Where the slice starting at `from` ends: the first index past `budget`
/// bytes, and at least one write on.
fn slice_end(writes: &[StagedWrite], from: usize, budget: u64) -> usize {
    let mut bytes = 0_u64;
    let mut end = from;
    for write in &writes[from..] {
        bytes = bytes.saturating_add(staged_bytes(write));
        if bytes > budget && end > from {
            break;
        }
        end += 1;
    }
    end
}

fn data_only(changes: &str) -> bool {
    let parsed = ChangeSet::parse(changes);
    let allowed = ChangeSet {
        inserted_tables: parsed.inserted_tables.clone(),
        inlined_insert_tables: parsed.inlined_insert_tables.clone(),
        file_insert_tables: parsed.file_insert_tables.clone(),
        deleted_from_tables: parsed.deleted_from_tables.clone(),
        inlined_delete_tables: parsed.inlined_delete_tables.clone(),
        file_delete_tables: parsed.file_delete_tables.clone(),
        deleted_data_file_ids: parsed.deleted_data_file_ids.clone(),
        deletes_untargeted_files: parsed.deletes_untargeted_files,
        ..Default::default()
    };
    parsed == allowed
        && !(parsed.inserted_tables.is_empty() && parsed.deleted_from_tables.is_empty())
}

#[cfg(test)]
mod tests;
