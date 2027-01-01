//! The `inline/*` store writes: record builders and the translations that
//! read a table's inline records to decide what goes.

pub(crate) mod pruning;

use std::collections::{BTreeMap, BTreeSet, HashSet};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use crate::{
    catalog::{
        folded_head::{self, FoldedHeadState},
        inline::{InlineRow, materialize_inline_rows, materialize_locator_rows},
    },
    error::{Error, Result},
    store::{
        inline as store_inline,
        key::{InlineKey, InlineOperation, Key},
        proto, value,
    },
    transaction::{commit, session::CommitSession},
};

/// Independent per-table inline scans kept in flight during translation.
const INLINE_TRANSLATION_CONCURRENCY: usize = 8;

/// Removes every `inline/insert` chunk begun at or before `flush_snapshot`
/// for `(table_id, schema_version)` and the tombstones no surviving version
/// needs, reading `db_tx`'s pre-commit records. Returns the row ids drained.
///
/// A directory known complete serves the walk from its locators alone;
/// otherwise the chunk bodies are scanned, the directory verified against
/// them (remembered when the store format locks out writers that predate
/// it), and any gaps healed onto this batch.
pub(crate) async fn translate_inline_flush_delete(
    db_tx: &CommitSession,
    folded_head: &std::sync::RwLock<FoldedHeadState>,
    table_id: u64,
    schema_version: u64,
    flush_snapshot: u64,
    writes: &mut Vec<commit::StagedWrite>,
) -> Result<Vec<u64>> {
    let is_flushed = |operation: InlineOperation| {
        matches!(operation, InlineOperation::Insert { schema_version: version, begin_snapshot, .. }
            if version == schema_version && begin_snapshot <= flush_snapshot)
    };
    let (rows, tombstones, flushed) =
        if folded_head::inline_directory_complete(folded_head, table_id) {
            let (locators, tombstones) = futures::try_join!(
                store_inline::scan_inline_chunk_locators(db_tx.handle(), table_id),
                store_inline::scan_inline_deletes(db_tx.handle(), table_id),
            )?;

            let flushed: Vec<bool> = locators
                .iter()
                .map(|locator| is_flushed(locator.operation()))
                .collect();
            for locator in &locators {
                if is_flushed(locator.operation()) {
                    writes.push((
                        Key::Inline(InlineKey::Live(locator.operation())).encode(),
                        None,
                    ));
                    writes.push((
                        chunk_range_key(table_id, locator.row_id_end(), locator.operation())?,
                        None,
                    ));
                }
            }

            (
                materialize_locator_rows(&locators, &tombstones),
                tombstones,
                flushed,
            )
        } else {
            let (chunks, range_ends, legacy_ranges, tombstones) = futures::try_join!(
                store_inline::scan_inline_chunks(db_tx.handle(), table_id),
                store_inline::scan_inline_chunk_ranges(db_tx.handle(), table_id),
                store_inline::scan_legacy_inline_chunk_ranges(db_tx.handle(), table_id),
                store_inline::scan_inline_deletes(db_tx.handle(), table_id),
            )?;

            let flushed: Vec<bool> = chunks
                .iter()
                .map(|(operation, _)| is_flushed(*operation))
                .collect();
            let mut deleted = BTreeSet::new();
            for (op, chunk) in &chunks {
                if is_flushed(*op) {
                    writes.push((Key::Inline(InlineKey::Live(*op)).encode(), None));
                    let (range_key, _) = inline_chunk_range_delete(table_id, *op, chunk)?;
                    writes.push((range_key, None));
                    deleted.insert(*op);
                }
            }

            // A store carried across the locator-key change still holds the
            // superseded keys; nothing reads them, so the repair sweeps them.
            for row_id_end in legacy_ranges {
                writes.push((
                    Key::Inline(InlineKey::ChunkRange {
                        table_id,
                        row_id_end,
                    })
                    .encode(),
                    None,
                ));
            }

            reconcile_chunk_directory(
                folded_head,
                table_id,
                &chunks,
                &range_ends,
                &deleted,
                writes,
            )?;

            (
                materialize_inline_rows(&chunks, &tombstones),
                tombstones,
                flushed,
            )
        };

    Ok(prune_flushed_tombstones(
        table_id,
        &rows,
        &flushed,
        &tombstones,
        writes,
    ))
}

/// Removes consumed deletion events that no surviving version needs and
/// returns the drained rows' ids, one per physical row: a row id repeats
/// once per version drained.
fn prune_flushed_tombstones(
    table_id: u64,
    rows: &[InlineRow],
    flushed: &[bool],
    tombstones: &[(u64, proto::InlineInlineDeleteValue)],
    writes: &mut Vec<commit::StagedWrite>,
) -> Vec<u64> {
    prune_removed_tombstones(table_id, rows, |row| flushed[row.chunk], tombstones, writes)
}

fn prune_removed_tombstones(
    table_id: u64,
    rows: &[InlineRow],
    removed: impl Fn(&InlineRow) -> bool,
    tombstones: &[(u64, proto::InlineInlineDeleteValue)],
    writes: &mut Vec<commit::StagedWrite>,
) -> Vec<u64> {
    let mut drained = Vec::new();
    let mut consumed = HashSet::new();
    let mut retained = HashSet::new();
    for row in rows {
        if removed(row) {
            drained.push(row.row_id);
            if let Some(end) = row.end_snapshot {
                consumed.insert((row.row_id, end));
            }
        } else if let Some(end) = row.end_snapshot {
            retained.insert((row.row_id, end));
        }
    }
    // Another schema version or a newer chunk can still need the event.
    for &(row_id, record) in tombstones {
        let event = (row_id, record.end_snapshot);
        if consumed.contains(&event) && !retained.contains(&event) {
            writes.push((
                Key::Inline(InlineKey::RowTombstone {
                    table_id,
                    row_id,
                    end_snapshot: record.end_snapshot,
                })
                .encode(),
                None,
            ));
        }
    }

    drained
}

/// Compares the walked chunks against the directory. Equality is
/// remembered — but only when the store format shuts out writers that
/// predate the directory, since only then does a chunk always arrive with
/// its locator. A gap stages the repair onto this batch instead: locators
/// for uncovered surviving chunks, deletions for locators naming no chunk.
/// Nothing is remembered off a repair still riding the batch.
fn reconcile_chunk_directory(
    folded_head: &std::sync::RwLock<FoldedHeadState>,
    table_id: u64,
    chunks: &[(InlineOperation, proto::InlineChunkValue)],
    range_ends: &[(u64, InlineOperation)],
    deleted: &BTreeSet<InlineOperation>,
    writes: &mut Vec<commit::StagedWrite>,
) -> Result<()> {
    if folded_head::format_floor(folded_head) < commit::FORMAT_WITH_INLINE_CHUNK_DIRECTORY {
        return Ok(());
    }

    // Coverage is judged by chunk identity, not by range end: two live
    // chunks can end at one row id, and each still owns its own locator.
    let chunk_identities: BTreeSet<InlineOperation> = chunks.iter().map(|(op, _)| *op).collect();
    let directory: BTreeSet<InlineOperation> = range_ends.iter().map(|(_, op)| *op).collect();

    let mut complete = true;
    for (op, chunk) in chunks {
        if directory.contains(op) {
            continue;
        }
        complete = false;
        if deleted.contains(op) {
            continue;
        }
        if let InlineOperation::Insert {
            schema_version,
            begin_snapshot,
            chunk_seq,
            ..
        } = op
        {
            writes.push(inline_chunk_range_write(
                table_id,
                *schema_version,
                *begin_snapshot,
                *chunk_seq,
                chunk.row_id_start,
                chunk.row_count,
            )?);
        }
    }
    for (end, op) in range_ends {
        if !chunk_identities.contains(op) {
            complete = false;
            writes.push((chunk_range_key(table_id, *end, *op)?, None));
        }
    }

    if complete {
        folded_head::note_inline_directory_complete(folded_head, table_id);
    }

    Ok(())
}

/// Removes the live `inline/file_delete` records targeting any data file
/// this commit prunes. A pruned file carrying no inlined deletion is the
/// ordinary case, not an error.
pub(crate) async fn translate_pruned_file_delete_cascade(
    db_tx: &CommitSession,
    pruned: &BTreeSet<(u64, u64)>,
) -> Result<Vec<commit::StagedWrite>> {
    let tables: BTreeSet<u64> = pruned.iter().map(|(table_id, _)| *table_id).collect();
    stream::iter(tables.into_iter().map(|table_id| async move {
        let mut writes = Vec::new();
        for (data_file_id, row_id, _) in
            store_inline::scan_inline_file_deletes(db_tx.handle(), table_id).await?
        {
            if pruned.contains(&(table_id, data_file_id)) {
                writes.push((
                    Key::Inline(InlineKey::Live(InlineOperation::FileDelete {
                        table_id,
                        data_file_id,
                        row_id,
                    }))
                    .encode(),
                    None,
                ));
            }
        }
        Ok::<_, Error>(writes)
    }))
    .buffer_unordered(INLINE_TRANSLATION_CONCURRENCY)
    .try_fold(Vec::new(), |mut writes, table_writes| async move {
        writes.extend(table_writes);
        Ok(writes)
    })
    .await
}

/// Removes `table_id`'s `inline/file_delete` records and the existence
/// marker with them, so the name resolves to nothing rather than to an
/// empty table. Its other `inline/*` records are the sweep's.
pub(crate) async fn translate_inline_file_delete_table_drop(
    db_tx: &CommitSession,
    table_id: u64,
    writes: &mut Vec<commit::StagedWrite>,
) -> Result<()> {
    let removals = store_inline::scan_inline_file_deletes(db_tx.handle(), table_id).await?;
    for (data_file_id, row_id, _) in removals {
        writes.push((
            Key::Inline(InlineKey::Live(InlineOperation::FileDelete {
                table_id,
                data_file_id,
                row_id,
            }))
            .encode(),
            None,
        ));
    }
    writes.push((
        Key::Inline(InlineKey::FileDeleteTable { table_id }).encode(),
        None,
    ));
    Ok(())
}

pub(crate) fn inline_schema_write(
    table_id: u64,
    schema_version: u64,
    arrow_schema: &[u8],
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::Schema {
            table_id,
            schema_version,
        })
        .encode(),
        Some(value::encode_value(&proto::InlineSchemaValue {
            same_as_version: None,
            arrow_schema: arrow_schema.to_vec().into(),
        })),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn inline_insert_write(
    table_id: u64,
    schema_version: u64,
    begin_snapshot: u64,
    chunk_seq: u64,
    row_id_start: u64,
    row_count: u64,
    arrow_body: Bytes,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::Live(InlineOperation::Insert {
            table_id,
            schema_version,
            begin_snapshot,
            chunk_seq,
        }))
        .encode(),
        Some(value::encode_value(&proto::InlineChunkValue {
            body: arrow_body,
            row_id_start,
            row_count,
            data_file_id: None,
        })),
    )
}

fn inline_chunk_row_id_end(row_id_start: u64, row_count: u64) -> Option<u64> {
    row_count
        .checked_sub(1)
        .and_then(|offset| row_id_start.checked_add(offset))
}

pub(crate) fn inline_chunk_range_write(
    table_id: u64,
    schema_version: u64,
    begin_snapshot: u64,
    chunk_seq: u64,
    row_id_start: u64,
    row_count: u64,
) -> Result<commit::StagedWrite> {
    let row_id_end = inline_chunk_row_id_end(row_id_start, row_count).ok_or_else(|| {
        Error::Constraint(format!(
            "inline chunk for table {table_id} has an empty or overflowing row-id range"
        ))
    })?;

    Ok((
        Key::Inline(InlineKey::ChunkLocator {
            table_id,
            row_id_end,
            schema_version,
            begin_snapshot,
            chunk_seq,
        })
        .encode(),
        Some(value::encode_value(&proto::InlineChunkRangeValue {
            row_id_start,
            schema_version,
            begin_snapshot,
            chunk_seq,
        })),
    ))
}

/// The directory key naming one chunk: the range end leads so a scan still
/// seeks by row id, and the chunk's identity follows so two chunks ending
/// at one row id stay distinct.
pub(crate) fn chunk_range_key(
    table_id: u64,
    row_id_end: u64,
    operation: InlineOperation,
) -> Result<Vec<u8>> {
    let InlineOperation::Insert {
        schema_version,
        begin_snapshot,
        chunk_seq,
        ..
    } = operation
    else {
        return Err(Error::Corruption(
            "inline chunk directory names a non-insert operation".to_owned(),
        ));
    };

    Ok(Key::Inline(InlineKey::ChunkLocator {
        table_id,
        row_id_end,
        schema_version,
        begin_snapshot,
        chunk_seq,
    })
    .encode())
}

fn inline_chunk_range_delete(
    table_id: u64,
    operation: InlineOperation,
    chunk: &proto::InlineChunkValue,
) -> Result<commit::StagedWrite> {
    let row_id_end =
        inline_chunk_row_id_end(chunk.row_id_start, chunk.row_count).ok_or_else(|| {
            Error::Corruption(format!(
                "inline chunk for table {table_id} has an empty or overflowing row-id range"
            ))
        })?;

    Ok((chunk_range_key(table_id, row_id_end, operation)?, None))
}

pub(crate) fn inline_inline_delete_write(
    table_id: u64,
    row_id: u64,
    end_snapshot: u64,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::RowTombstone {
            table_id,
            row_id,
            end_snapshot,
        })
        .encode(),
        Some(value::encode_value(&proto::InlineInlineDeleteValue {
            end_snapshot,
        })),
    )
}

/// Deregisters one `(table_id, schema_version)` from
/// `ducklake_inlined_data_tables`, retaining its Arrow schema so the
/// name still resolves. DuckLake caches an inlined table's existence for
/// the life of an attach and never re-probes, so a reader holding the
/// pre-flush registry keeps naming a version this drop removed; retaining
/// the schema turns that from a failed bind into an empty scan, and the
/// rows it wanted are in the file the flush wrote.
pub(crate) fn inline_schema_drop_write(table_id: u64, schema_version: u64) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::SchemaDropped {
            table_id,
            schema_version,
        })
        .encode(),
        Some(value::encode_value(&proto::InlineSchemaDroppedValue {})),
    )
}

/// Points one version's schema record at another version of the same
/// table, whose bytes are identical.
pub(crate) fn inline_schema_reference_write(
    table_id: u64,
    schema_version: u64,
    same_as_version: u64,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::Schema {
            table_id,
            schema_version,
        })
        .encode(),
        Some(value::encode_value(&proto::InlineSchemaValue {
            arrow_schema: bytes::Bytes::new(),
            same_as_version: Some(same_as_version),
        })),
    )
}

/// The version whose bytes `schema_version`'s record can be replaced by a
/// reference to, if any: the lowest version carrying the same bytes, so
/// that two versions dropped against one state cannot choose each other.
/// Resolution is one hop onto a version carrying bytes, so a version that
/// is already a reference and a version some other reference resolves
/// through are both left whole.
pub(super) fn inline_schema_collapse_target(
    schemas: &[(u64, proto::InlineSchemaValue)],
    schema_version: u64,
) -> Option<u64> {
    let (_, dropped) = schemas
        .iter()
        .find(|(version, _)| *version == schema_version)?;
    if dropped.same_as_version.is_some()
        || schemas
            .iter()
            .any(|(_, value)| value.same_as_version == Some(schema_version))
    {
        return None;
    }

    schemas
        .iter()
        .find(|(_, value)| {
            value.same_as_version.is_none() && value.arrow_schema == dropped.arrow_schema
        })
        .map(|(version, _)| *version)
        .filter(|version| *version != schema_version)
}

/// Deregisters `schema_version` and, when its columns duplicate another
/// version's, collapses its record to a reference. Deregistered records
/// are retained for as long as their table lives, and a mint that changed
/// no column writes the same bytes again, so this is what keeps the
/// retention from growing with every mint.
pub(crate) async fn translate_inline_schema_drop(
    db_tx: &CommitSession,
    table_id: u64,
    schema_version: u64,
    writes: &mut Vec<commit::StagedWrite>,
) -> Result<()> {
    writes.push(inline_schema_drop_write(table_id, schema_version));

    let schemas = store_inline::scan_inline_schemas(db_tx.handle(), table_id).await?;
    if let Some(target) = inline_schema_collapse_target(&schemas, schema_version) {
        writes.push(inline_schema_reference_write(
            table_id,
            schema_version,
            target,
        ));
    }
    Ok(())
}

/// Removes a version's schema record outright. Only for a reference that
/// resolves to nothing: its bytes are gone, and the version holds no row.
pub(crate) fn inline_schema_delete_write(
    table_id: u64,
    schema_version: u64,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::Schema {
            table_id,
            schema_version,
        })
        .encode(),
        None,
    )
}

/// Refuses `writes` if, applied over the store's schema records, any
/// `same_as_version` reference would name a version carrying no bytes.
/// Only tables whose schema records `writes` touch are read.
pub(crate) async fn refuse_unresolvable_schema_references(
    db_tx: &CommitSession,
    writes: &[commit::StagedWrite],
) -> Result<()> {
    let mut staged: BTreeMap<u64, BTreeMap<u64, Option<proto::InlineSchemaValue>>> =
        BTreeMap::new();
    for (key, value) in writes {
        if let Key::Inline(InlineKey::Schema {
            table_id,
            schema_version,
        }) = Key::decode(key)?
        {
            let value = value
                .as_ref()
                .map(|bytes| value::decode_owned(Bytes::copy_from_slice(bytes)))
                .transpose()?;
            staged
                .entry(table_id)
                .or_default()
                .insert(schema_version, value);
        }
    }

    for (table_id, staged) in staged {
        let mut records: BTreeMap<u64, proto::InlineSchemaValue> =
            store_inline::scan_inline_schemas(db_tx.handle(), table_id)
                .await?
                .into_iter()
                .collect();
        for (schema_version, value) in staged {
            match value {
                Some(value) => records.insert(schema_version, value),
                None => records.remove(&schema_version),
            };
        }

        for (schema_version, value) in &records {
            let Some(target) = value.same_as_version else {
                continue;
            };
            if records
                .get(&target)
                .is_none_or(|value| value.same_as_version.is_some())
            {
                return Err(Error::Constraint(format!(
                    "refusing a commit that would leave inline schema {table_id}/{schema_version} \
                     referencing version {target}, which would carry no schema of its own"
                )));
            }
        }
    }

    Ok(())
}

/// Clears a version's drop marker, so registering it again cannot leave
/// it both listed and deregistered.
pub(crate) fn inline_schema_undrop_write(
    table_id: u64,
    schema_version: u64,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::SchemaDropped {
            table_id,
            schema_version,
        })
        .encode(),
        None,
    )
}

/// The existence marker for a table's `ducklake_inlined_delete_<table_id>`,
/// written idempotently by every path that stages a deletion into it or
/// removes one from it (the removal path heals stores written before the
/// marker existed).
pub(crate) fn inline_file_delete_table_write(table_id: u64) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::FileDeleteTable { table_id }).encode(),
        Some(value::encode_value(&proto::InlineFileDeleteTableValue {})),
    )
}

pub(crate) fn inline_file_delete_write(
    table_id: u64,
    data_file_id: u64,
    row_id: u64,
    begin_snapshot: u64,
) -> commit::StagedWrite {
    (
        Key::Inline(InlineKey::Live(InlineOperation::FileDelete {
            table_id,
            data_file_id,
            row_id,
        }))
        .encode(),
        Some(value::encode_value(&proto::InlineFileDeleteValue {
            begin_snapshot,
        })),
    )
}

#[cfg(test)]
mod tests;
