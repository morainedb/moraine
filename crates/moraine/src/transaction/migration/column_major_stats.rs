//! Moving the file column statistics to their column-major key order.
//!
//! Both orders are the same three trailing ids, so a key says nothing about
//! which order wrote it. The rows therefore travel through the `rekey`
//! subspace: every phase reads a range that nothing it writes falls in.

use std::ops::Bound;

use futures::{FutureExt, future::BoxFuture};

use super::{MigrationUnit, StepOutcome, StepProgress};
use crate::{
    Error, MemoryReservation, Result,
    store::{
        StagedBytes,
        handle::ScanShape,
        key::{
            EntityKey, EntityKind, HistoryKey, Key, RekeyKey, Subspace, current_entity_kind_prefix,
            history_entity_kind_prefix, subspace_prefix,
        },
    },
    transaction::session::CommitSession,
};

pub(super) const MIGRATION: MigrationUnit = MigrationUnit {
    name: "column-major-file-column-stats",
    from_format: 15,
    to_format: 16,
    step,
};

/// Rows one step moves.
const BATCH: usize = 256;
/// Staged bytes after which a step stops, one row past the crossing.
const BATCH_BYTES: u64 = 1024 * 1024;

/// What a step is doing. The cursor carries it, so an interrupted
/// migration resumes in the phase it left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    CopyCurrent,
    CopyHistory,
    ClearOld,
    MoveIntoPlace,
}

impl Phase {
    const fn tag(self) -> u8 {
        match self {
            Self::CopyCurrent => 0,
            Self::CopyHistory => 1,
            Self::ClearOld => 2,
            Self::MoveIntoPlace => 3,
        }
    }

    const fn of_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::CopyCurrent),
            1 => Some(Self::CopyHistory),
            2 => Some(Self::ClearOld),
            3 => Some(Self::MoveIntoPlace),
            _ => None,
        }
    }

    const fn next(self) -> Option<Self> {
        match self {
            Self::CopyCurrent => Some(Self::CopyHistory),
            Self::CopyHistory => Some(Self::ClearOld),
            Self::ClearOld => Some(Self::MoveIntoPlace),
            Self::MoveIntoPlace => None,
        }
    }
}

/// The phase and its own cursor, from the one the driver holds.
fn resume_at(cursor: &[u8]) -> Result<(Phase, Vec<u8>)> {
    let Some((tag, rest)) = cursor.split_first() else {
        return Ok((Phase::CopyCurrent, Vec::new()));
    };
    let phase =
        Phase::of_tag(*tag).ok_or_else(|| Error::Corruption("invalid rekey phase".into()))?;
    Ok((phase, rest.to_vec()))
}

/// The driver's cursor for `inner` within `phase`.
fn cursor_of(phase: Phase, inner: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(inner.len() + 1);
    bytes.push(phase.tag());
    bytes.extend_from_slice(inner);
    bytes
}

/// The ids an old file-major key carries, in the order it stored them.
fn file_major_ids(suffix: &[u8]) -> Result<(u64, u64, u64, Option<u64>)> {
    let ids: Vec<u64> = suffix
        .chunks_exact(size_of::<u64>())
        .map(|chunk| {
            let mut bytes = [0_u8; size_of::<u64>()];
            bytes.copy_from_slice(chunk);
            u64::from_be_bytes(bytes)
        })
        .collect();
    match ids.as_slice() {
        [table_id, data_file_id, column_id] => Ok((*table_id, *data_file_id, *column_id, None)),
        [table_id, data_file_id, column_id, end_snapshot] => {
            Ok((*table_id, *data_file_id, *column_id, Some(*end_snapshot)))
        }
        _ => Err(Error::Corruption(
            "file column statistics key of unexpected width".into(),
        )),
    }
}

/// The column-major key for the row an old key names.
fn column_major(prefix: &[u8], key: &[u8]) -> Result<Key> {
    let suffix = key
        .get(prefix.len()..)
        .ok_or_else(|| Error::Corruption("file column statistics key too short".into()))?;
    let (table_id, data_file_id, column_id, end_snapshot) = file_major_ids(suffix)?;
    let entity = EntityKey::FileColumnStats {
        table_id,
        column_id,
        data_file_id,
    };
    Ok(match end_snapshot {
        Some(end_snapshot) => Key::history(entity, end_snapshot),
        None => Key::current(entity),
    })
}

fn step<'a>(session: &'a CommitSession, cursor: &'a [u8]) -> BoxFuture<'a, Result<StepOutcome>> {
    async move {
        let (phase, inner) = resume_at(cursor)?;
        let progress = match phase {
            Phase::CopyCurrent => {
                copy(
                    session,
                    &inner,
                    current_entity_kind_prefix(EntityKind::FileColumnStats),
                )
                .await?
            }
            Phase::CopyHistory => {
                copy(
                    session,
                    &inner,
                    history_entity_kind_prefix(EntityKind::FileColumnStats),
                )
                .await?
            }
            Phase::ClearOld => clear(session).await?,
            Phase::MoveIntoPlace => move_into_place(session, &inner).await?,
        };

        match progress {
            Some((staged, inner)) => Ok(Some(StepProgress {
                cursor: cursor_of(phase, &inner),
                staged,
            })),
            // The phase is done; the next one starts at its own beginning.
            None => Ok(phase.next().map(|next| StepProgress {
                cursor: cursor_of(next, &[]),
                staged: StagedBytes::default(),
            })),
        }
    }
    .boxed()
}

/// Scans `prefix` from `inner`, yielding each row's key and value.
async fn scan_batch(
    session: &CommitSession,
    inner: &[u8],
    prefix: Vec<u8>,
    mut row: impl FnMut(&[u8], &[u8], &mut StagedBytes) -> Result<()>,
) -> Result<Option<(StagedBytes, Vec<u8>)>> {
    let lower = if inner.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(inner.to_vec())
    };
    let mut rows = session
        .handle()
        .scan_prefix(
            prefix.clone(),
            (lower, Bound::<Vec<u8>>::Unbounded),
            ScanShape::bounded().reuse_only(),
        )
        .await?;

    let mut staged = StagedBytes::default();
    let mut last = None;
    for _ in 0..BATCH {
        let Some(entry) = rows.next().await? else {
            break;
        };
        let _memory = MemoryReservation::reserve(
            (entry.key.len() as u64)
                .saturating_add(entry.value.len() as u64)
                .saturating_mul(2)
                .saturating_add(256),
        )?;
        row(&entry.key, &entry.value, &mut staged)?;
        let suffix = entry
            .key
            .get(prefix.len()..)
            .ok_or_else(|| Error::Corruption("row outside the range scanned".into()))?;
        last = Some(suffix.to_vec());
        if staged.0 >= BATCH_BYTES {
            break;
        }
    }
    Ok(last.map(|last| (staged, last)))
}

/// Holds every row of `prefix` under its column-major key in `rekey`.
async fn copy(
    session: &CommitSession,
    inner: &[u8],
    prefix: Vec<u8>,
) -> Result<Option<(StagedBytes, Vec<u8>)>> {
    let source = prefix.clone();
    scan_batch(session, inner, prefix, move |key, value, staged| {
        let staged_key = match column_major(&source, key)? {
            Key::Current(crate::store::key::CurrentKey::Entity(entity)) => {
                Key::Rekey(RekeyKey::Current(entity))
            }
            Key::History(history) => Key::Rekey(RekeyKey::History(history)),
            _ => {
                return Err(Error::Corruption(
                    "file column statistics key of another shape".into(),
                ));
            }
        }
        .encode();
        staged.add(staged_key.len(), value.len());
        session.put(staged_key, value)
    })
    .await
}

/// Deletes the file-major rows, every one of them now held in `rekey`.
/// Each batch starts at the beginning of its range: what a previous batch
/// deleted is gone from it, and a current row's key is no bound on a
/// history row's, which carries one more id.
async fn clear(session: &CommitSession) -> Result<Option<(StagedBytes, Vec<u8>)>> {
    for prefix in [
        current_entity_kind_prefix(EntityKind::FileColumnStats),
        history_entity_kind_prefix(EntityKind::FileColumnStats),
    ] {
        let batch = scan_batch(session, &[], prefix, |key, _, staged| {
            staged.add(key.len(), 0);
            session.delete(key)
        })
        .await?;
        if batch.is_some() {
            return Ok(batch);
        }
    }
    Ok(None)
}

/// Moves the held copies into the range `clear` emptied.
async fn move_into_place(
    session: &CommitSession,
    inner: &[u8],
) -> Result<Option<(StagedBytes, Vec<u8>)>> {
    let prefix = subspace_prefix(Subspace::Rekey);
    scan_batch(session, inner, prefix, |key, value, staged| {
        let Key::Rekey(held) = Key::decode(key)? else {
            return Err(Error::Corruption("non-rekey key in the rekey range".into()));
        };
        let destination = match held {
            RekeyKey::Current(entity) => Key::current(entity),
            RekeyKey::History(HistoryKey {
                entity,
                end_snapshot,
            }) => Key::history(entity, end_snapshot),
        }
        .encode();
        staged.add(destination.len(), value.len());
        session.put(destination, value)?;
        staged.add(key.len(), 0);
        session.delete(key)
    })
    .await
}
