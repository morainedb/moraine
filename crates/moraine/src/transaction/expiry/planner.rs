//! Caches one expiry request's plan across lost head races.
//!
//! The cached plan lands as is when every commit since it was planned only
//! inserted or deleted data and every key it writes is unchanged. Anything
//! else in between (maintenance, schema changes, compaction, flushes) plans
//! again from the new head.

use bytes::Bytes;

use super::{ExpiryReport, admit_plan, plan_expiry, schedule_removal};
use crate::{
    MemoryReservation,
    catalog::projection::ProjectionCache,
    error::Result,
    store::{key::Key, read},
    transaction::{
        commit::{HeadPreservingAttempt, StagedWrite},
        operations::ChangeSet,
    },
};

const CACHE_BYTES: u64 = 8 * 1024 * 1024;
const MAX_SNAPSHOT_GAP: u64 = 64;

/// Owns one maintenance request's optional, memory-admitted plan.
pub(crate) struct Planner {
    snapshots: Vec<u64>,
    files: Vec<u64>,
    cached: Option<Cached>,
}

struct Cached {
    snapshot_id: u64,
    batch_seq: u64,
    schema_version: u64,
    writes: Vec<StagedWrite>,
    prior: Vec<Option<Bytes>>,
    report: ExpiryReport,
    _memory: MemoryReservation,
}

impl Planner {
    pub(crate) fn new(snapshots: Vec<u64>, files: Vec<u64>) -> Self {
        Self {
            snapshots,
            files,
            cached: None,
        }
    }

    pub(crate) fn plan<'a>(
        &'a mut self,
        attempt: &'a HeadPreservingAttempt<'a>,
        projections: &'a std::sync::RwLock<ProjectionCache>,
    ) -> impl Future<Output = Result<(Vec<StagedWrite>, ExpiryReport)>> + 'a {
        Box::pin(async move {
            if let Some(cached) = &self.cached
                && cached.valid(attempt).await?
            {
                return Ok((cached.writes.clone(), cached.report.clone()));
            }
            self.cached = None;
            let (mut writes, report) = if self.snapshots.is_empty() {
                (Vec::new(), ExpiryReport::default())
            } else {
                plan_expiry(attempt, projections, &self.snapshots).await?
            };
            writes.extend(schedule_removal(&self.files));
            admit_plan(&writes)?;
            self.cached = Cached::capture(attempt, &writes, &report).await?;
            Ok((writes, report))
        })
    }
}

impl Cached {
    async fn capture(
        attempt: &HeadPreservingAttempt<'_>,
        writes: &[StagedWrite],
        report: &ExpiryReport,
    ) -> Result<Option<Self>> {
        // Inline pruning depends on chunk ranges and tombstones outside its writes.
        if writes
            .iter()
            .any(|(key, _)| matches!(Key::decode(key), Ok(Key::Inline(_))))
        {
            return Ok(None);
        }
        let bytes = writes
            .iter()
            .fold(0_u64, |bytes, (key, value)| {
                bytes.saturating_add((key.len() + value.as_ref().map_or(0, Vec::len) + 128) as u64)
            })
            .saturating_mul(2)
            .saturating_add((report.removed_mappings.len() as u64).saturating_mul(16));
        if bytes > CACHE_BYTES {
            return Ok(None);
        }
        let mut memory = MemoryReservation::reserve(0)?;
        if memory.resize(bytes).is_err() {
            return Ok(None);
        }
        let mut prior = Vec::with_capacity(writes.len());
        for (key, _) in writes {
            let value = attempt.session.handle().get(key).await?;
            let total = memory
                .bytes()
                .saturating_add(value.as_ref().map_or(0, |v| v.len() as u64));
            if total > CACHE_BYTES || memory.resize(total).is_err() {
                return Ok(None);
            }
            // Own the charged bytes rather than retaining an entire store block.
            prior.push(value.map(|value| Bytes::copy_from_slice(&value)));
        }
        Ok(Some(Self {
            snapshot_id: attempt.head.snapshot.snapshot_id,
            batch_seq: attempt.head.batch_seq,
            schema_version: attempt.head.snapshot.schema_version,
            writes: writes.to_vec(),
            prior,
            report: report.clone(),
            _memory: memory,
        }))
    }

    async fn valid(&self, attempt: &HeadPreservingAttempt<'_>) -> Result<bool> {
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
        for ((key, _), prior) in self.writes.iter().zip(&self.prior) {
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
