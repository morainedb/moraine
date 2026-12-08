//! Snapshot application: replaying decoded row operations onto the
//! working `CatalogSnapshot`.

use std::sync::Arc;

use super::{
    BTreeSet, CatalogSnapshot, Cell, EntityKey, Error, Key, Result, RowOperation, TableKind,
    commit,
    commit::Touched,
    corrupt_row,
    decode::{
        Cursor, StatsKey, decode_delete_key, decode_gc_file_row, decode_hard_delete,
        decode_metadata, decode_metadata_key,
    },
};

/// The entities this batch hard-deletes, gathered before anything is
/// applied. A hard delete leaves the working state untouched, so a parent
/// still reads as live there; embedded-child deletes consult this set
/// instead.
pub(super) fn collect_hard_deletes(ops: &[RowOperation]) -> Result<BTreeSet<EntityKey>> {
    ops.iter()
        .filter_map(|op| match op {
            RowOperation::Delete { table, cells }
                if matches!(
                    table,
                    TableKind::Schema
                        | TableKind::Table
                        | TableKind::View
                        | TableKind::Column
                        | TableKind::DataFile
                        | TableKind::DeleteFile
                        | TableKind::PartitionInfo
                        | TableKind::SortInfo
                        | TableKind::Macro
                        | TableKind::ColumnMapping
                ) =>
            {
                Some(decode_hard_delete(*table, cells).map(|(entity, _)| entity))
            }
            _ => None,
        })
        .collect()
}

/// Applies one staged row to the working snapshot.
pub(super) fn apply_op(
    state: &mut CatalogSnapshot,
    op: &RowOperation,
    direct: &mut Vec<commit::StagedWrite>,
    hard_deleted: &BTreeSet<EntityKey>,
    touched: &mut Touched,
) -> Result<()> {
    match op {
        RowOperation::Insert { table, cells } => apply_insert(state, *table, cells, touched),
        RowOperation::Delete { table, cells } => {
            apply_delete(state, *table, cells, direct, hard_deleted, touched)
        }
        // Inline ops are translated by `translate_inline`, not the diff.
        RowOperation::InlineFileDeleteTableDrop { .. }
        | RowOperation::InlineRowsDelete { .. }
        | RowOperation::InlineSchemaDrop { .. } => Ok(()),
    }
}

/// Whether `op` is one of the inline variants `translate_inline` handles.
pub(super) fn is_inline_op(op: &RowOperation) -> bool {
    matches!(
        op,
        RowOperation::InlineFileDeleteTableDrop { .. }
            | RowOperation::InlineRowsDelete { .. }
            | RowOperation::InlineSchemaDrop { .. }
    )
}

/// Applies one unversioned insert: a deletion-schedule row or an option
/// row. Every other kind is refused before translation reaches here.
pub(super) fn apply_insert(
    state: &mut CatalogSnapshot,
    table: TableKind,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    match table {
        // An option row overwrites its key in the scope's record.
        TableKind::Metadata => {
            let (components, key, value) = decode_metadata(cells)?;
            touched.touch(EntityKey::Option {
                scope_kind: components.0,
                scope_id: components.1,
            });
            Arc::make_mut(state.options.entry(components).or_default())
                .options
                .insert(key, value);
        }
        TableKind::FilesScheduledForDeletion => {
            let value = decode_gc_file_row(cells)?;
            touched.touch_gc_file(value.data_file_id);
            state.put_gc_file(value);
        }
        _ => {
            return Err(Error::Constraint(format!(
                "a staged commit may not insert {table:?} rows"
            )));
        }
    }
    Ok(())
}

/// Removes a row from the physical-deletion schedule; a missing entry is
/// an error.
fn apply_schedule_delete(
    state: &mut CatalogSnapshot,
    table: TableKind,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    let mut c = Cursor::new(table, cells);
    let data_file_id = c.u64()?;
    c.finish()?;
    touched.touch_gc_file(data_file_id);
    if state.gc_files.remove(&data_file_id).is_none() {
        return Err(corrupt_row(
            table,
            format!("no scheduled deletion for file {data_file_id}"),
        ));
    }
    Ok(())
}

/// Removes an option row's key from its scope, and the scope's record with
/// it once the last key goes. An absent key is a no-op.
fn apply_option_delete(
    state: &mut CatalogSnapshot,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    let (components, key) = decode_metadata_key(cells)?;
    touched.touch(EntityKey::Option {
        scope_kind: components.0,
        scope_id: components.1,
    });
    let Some(record) = state.options.get_mut(&components) else {
        return Ok(());
    };
    let record = Arc::make_mut(record);
    record.options.remove(&key);
    if record.options.is_empty() {
        state.remove_option_record(components);
    }
    Ok(())
}

/// Deletes one `schema_version` record; the copy inside the snapshot
/// record is left for expiry.
fn apply_schema_version_delete(
    cells: &[Cell],
    direct: &mut Vec<commit::StagedWrite>,
) -> Result<()> {
    let mut c = Cursor::new(TableKind::SchemaVersions, cells);
    let begin_snapshot = c.u64()?;
    let _schema_version = c.u64()?;
    let table_id = c.u64()?;
    c.finish()?;

    direct.push((
        Key::SchemaVersion {
            table_id,
            begin_snapshot,
        }
        .encode(),
        None,
    ));
    Ok(())
}

/// A raw `DELETE` row. Unversioned records (statistics, the deletion
/// schedule, options) leave the working state and reach the store through
/// the diff; versioned rows and snapshot records are pruned with direct
/// key deletes; embedded rows (tag entries, spec columns) rewrite or ride
/// their parent.
pub(super) fn apply_delete(
    state: &mut CatalogSnapshot,
    table: TableKind,
    cells: &[Cell],
    direct: &mut Vec<commit::StagedWrite>,
    hard_deleted: &BTreeSet<EntityKey>,
    touched: &mut Touched,
) -> Result<()> {
    match table {
        TableKind::TableStats | TableKind::TableColumnStats | TableKind::FileColumnStats => {
            apply_stats_delete(state, table, cells, touched)
        }
        TableKind::FileVariantStats => apply_variant_stats_delete(state, cells, touched),
        TableKind::FilesScheduledForDeletion => apply_schedule_delete(state, table, cells, touched),
        // The paired `ducklake_snapshot_changes` delete stages nothing.
        TableKind::Snapshot => {
            let mut c = Cursor::new(table, cells);
            let snapshot_id = c.u64()?;
            c.finish()?;
            if snapshot_id == state.snapshot.snapshot_id {
                return Err(Error::Constraint(format!(
                    "snapshot {snapshot_id} is the head and cannot be expired"
                )));
            }
            direct.push((Key::Snapshot { snapshot_id }.encode(), None));
            Ok(())
        }
        TableKind::SnapshotChanges => {
            let mut c = Cursor::new(table, cells);
            let _snapshot_id = c.u64()?;
            c.finish()?;
            Ok(())
        }
        TableKind::Metadata => apply_option_delete(state, cells, touched),
        // Mappings have no history mirror: a direct `current` key delete.
        TableKind::ColumnMapping => {
            let mut c = Cursor::new(table, cells);
            let mapping_id = c.u64()?;
            let table_id = c.u64()?;
            c.finish()?;
            direct.push((
                Key::current(EntityKey::Mapping {
                    table_id,
                    mapping_id,
                })
                .encode(),
                None,
            ));
            Ok(())
        }
        TableKind::Schema
        | TableKind::Table
        | TableKind::View
        | TableKind::Column
        | TableKind::DataFile
        | TableKind::DeleteFile
        | TableKind::PartitionInfo
        | TableKind::SortInfo
        | TableKind::Macro => {
            let (entity, end_snapshot) = decode_hard_delete(table, cells)?;
            let key = match end_snapshot {
                Some(end) => Key::history(entity, end),
                None => Key::current(entity),
            };
            // The working state is left alone: removing the row would make
            // the diff stage an end-transition on top of this delete.
            direct.push((key.encode(), None));
            Ok(())
        }
        TableKind::Tag => apply_tag_delete(state, cells, touched),
        // A column-tag entry on a still-current column rewrites the column
        // in place; on a pruned column there is nothing to rewrite.
        TableKind::ColumnTag => {
            let mut c = Cursor::new(table, cells);
            let table_id = c.u64()?;
            let column_id = c.u64()?;
            let key = c.string()?;
            let begin_snapshot = c.u64()?;
            c.finish()?;
            touched.touch(EntityKey::Column {
                table_id,
                column_id,
            });
            if let Some(column) = state
                .columns
                .get_mut(&table_id)
                .and_then(|cols| cols.get_mut(&column_id))
            {
                let column = Arc::make_mut(column);
                column
                    .tags
                    .retain(|t| !(t.key == key && t.begin_snapshot == begin_snapshot));
            }
            Ok(())
        }
        TableKind::ViewColumnTag => apply_view_column_tag_delete(state, cells, touched),
        TableKind::PartitionColumn
        | TableKind::SortExpression
        | TableKind::FilePartitionValue
        | TableKind::MacroImpl
        | TableKind::MacroParameters
        | TableKind::NameMapping => apply_embedded_delete(state, table, cells, hard_deleted),
        TableKind::SchemaVersions => apply_schema_version_delete(cells, direct),
    }
}

/// Removes a dead `ducklake_view_column_tag` entry. An entry on a
/// still-current view rewrites the view in place; on a pruned view there
/// is nothing to rewrite.
fn apply_view_column_tag_delete(
    state: &mut CatalogSnapshot,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    let mut c = Cursor::new(TableKind::ViewColumnTag, cells);
    let view_id = c.u64()?;
    let column_name = c.string()?;
    let key = c.string()?;
    let begin_snapshot = c.u64()?;
    c.finish()?;

    touched.touch(EntityKey::View { view_id });
    if let Some(view) = state.views.get_mut(&view_id) {
        let view = Arc::make_mut(view);
        view.column_tags.retain(|tag| {
            !(tag.column_name == column_name
                && tag.key == key
                && tag.begin_snapshot == begin_snapshot)
        });
    }
    Ok(())
}

/// Removes a dead `ducklake_tag` entry from its container; a container
/// left empty is removed outright.
pub(super) fn apply_tag_delete(
    state: &mut CatalogSnapshot,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    let mut c = Cursor::new(TableKind::Tag, cells);
    let object_id = c.u64()?;
    let key = c.string()?;
    let begin_snapshot = c.u64()?;
    c.finish()?;

    touched.touch(EntityKey::Tag { object_id });

    let removed = state.tags.get_mut(&object_id).is_some_and(|container| {
        let container = Arc::make_mut(container);
        let before = container.entries.len();
        container
            .entries
            .retain(|e| !(e.key == key && e.begin_snapshot == begin_snapshot));
        container.entries.len() < before
    });
    if !removed {
        return Err(corrupt_row(
            TableKind::Tag,
            format!("no tag entry ({object_id}, {key:?}, {begin_snapshot}) to delete"),
        ));
    }
    if state
        .tags
        .get(&object_id)
        .is_some_and(|container| container.entries.is_empty())
    {
        state.tags.remove(&object_id);
    }
    Ok(())
}

/// An embedded-row delete: the parent must be dead already or dying in
/// this batch, since an embedded row cannot die alone.
pub(super) fn apply_embedded_delete(
    state: &mut CatalogSnapshot,
    table: TableKind,
    cells: &[Cell],
    hard_deleted: &BTreeSet<EntityKey>,
) -> Result<()> {
    let mut c = Cursor::new(table, cells);
    let parent = match table {
        TableKind::PartitionColumn => {
            let partition_id = c.u64()?;
            let table_id = c.u64()?;
            let live = state
                .partitions
                .get(&table_id)
                .is_some_and(|specs| specs.contains_key(&partition_id));
            (
                live,
                EntityKey::Partition {
                    table_id,
                    partition_id,
                },
            )
        }
        TableKind::SortExpression => {
            let sort_id = c.u64()?;
            let table_id = c.u64()?;
            let live = state
                .sorts
                .get(&table_id)
                .is_some_and(|specs| specs.contains_key(&sort_id));
            (live, EntityKey::Sort { table_id, sort_id })
        }
        TableKind::FilePartitionValue => {
            let data_file_id = c.u64()?;
            let table_id = c.u64()?;
            let live = state
                .data_files
                .get(&table_id)
                .is_some_and(|files| files.contains_key(&data_file_id));
            (
                live,
                EntityKey::File {
                    table_id,
                    data_file_id,
                },
            )
        }
        TableKind::MacroImpl | TableKind::MacroParameters => {
            let macro_id = c.u64()?;
            (
                state.macros.contains_key(&macro_id),
                EntityKey::Macro { macro_id },
            )
        }
        TableKind::NameMapping => {
            let mapping_id = c.u64()?;
            let owner = state
                .mappings
                .iter()
                .find(|(_, per_table)| per_table.contains_key(&mapping_id))
                .map(|(table_id, _)| *table_id);
            (
                owner.is_some(),
                EntityKey::Mapping {
                    table_id: owner.unwrap_or_default(),
                    mapping_id,
                },
            )
        }
        _ => return Err(corrupt_row(table, "not an embedded kind")),
    };
    let (parent_is_current, parent_key) = parent;
    if parent_is_current && !hard_deleted.contains(&parent_key) {
        return Err(corrupt_row(
            table,
            "embedded row deleted while its parent record is still live",
        ));
    }
    Ok(())
}

/// Removes a statistics row; an absent row is a no-op, since dead-table
/// cleanup deletes by table id without reading first.
/// Applies a delete against `ducklake_file_variant_stats`, keyed by the
/// file whose entries go. They live inside their column's statistics
/// record, so each affected record is edited where it stands.
fn apply_variant_stats_delete(
    state: &mut CatalogSnapshot,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    let mut c = Cursor::new(TableKind::FileVariantStats, cells);
    let data_file_id = c.u64()?;
    let table_id = c.u64()?;
    c.finish()?;
    for column_id in state.clear_file_variant_stats(table_id, data_file_id) {
        touched.touch(EntityKey::FileColumnStats {
            table_id,
            data_file_id,
            column_id,
        });
    }
    Ok(())
}

pub(super) fn apply_stats_delete(
    state: &mut CatalogSnapshot,
    table: TableKind,
    cells: &[Cell],
    touched: &mut Touched,
) -> Result<()> {
    match decode_delete_key(table, cells)? {
        StatsKey::Table(table_id) => {
            touched.touch(EntityKey::TableStats { table_id });
            state.table_stats.remove(&table_id);
        }
        StatsKey::Column(table_id, column_id) => {
            touched.touch(EntityKey::TableColumnStats {
                table_id,
                column_id,
            });
            state.remove_table_column_stats(table_id, column_id);
        }
        StatsKey::FileColumn(table_id, data_file_id, column_id) => {
            touched.touch(EntityKey::FileColumnStats {
                table_id,
                data_file_id,
                column_id,
            });
            state.remove_file_column_stats(table_id, data_file_id, column_id);
        }
    }
    Ok(())
}
