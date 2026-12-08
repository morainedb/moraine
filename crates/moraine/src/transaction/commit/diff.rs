//! Turning a (base, staged) snapshot pair into the store writes that
//! transition one to the other: versioned kinds mint history mirrors,
//! unversioned kinds are overwritten in place.
//!
//! The diff walks a [`Scope`] of entity ids rather than the catalog,
//! discovering changes by skipping shared tree nodes; the whole-catalog
//! walk is the debug oracle it is checked against.

use std::{collections::BTreeSet, sync::Arc};

use imbl::{OrdMap, ordmap::DiffItem};

use super::StagedWrite;
use crate::{
    catalog::CatalogSnapshot,
    store::{
        key::{CurrentKey, EntityKey, Key},
        proto, value,
    },
};

/// Which entity ids a diff visits.
#[derive(Clone, Copy)]
pub(crate) enum Scope {
    /// Only branches changed since the base snapshot, skipping shared nodes.
    Changed,
    /// Every id either side holds, for the debug and test oracle.
    All,
}

/// The ids to visit in one flat map pair.
fn flat_ids<K: Copy + Ord, M: PartialEq>(
    scope: Scope,
    base: &OrdMap<K, M>,
    state: &OrdMap<K, M>,
) -> Vec<K> {
    match scope {
        Scope::Changed => changed_ids(base, state),
        Scope::All => base
            .keys()
            .chain(state.keys())
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
    }
}

/// The `(table_id, id)` pairs to visit in one nested map pair. Table-major
/// then id, the order a whole-catalog walk visits them in.
fn nested_ids<K: Copy + Ord, M: PartialEq>(
    scope: Scope,
    base: &OrdMap<u64, OrdMap<K, M>>,
    state: &OrdMap<u64, OrdMap<K, M>>,
) -> Vec<(u64, K)> {
    match scope {
        Scope::Changed => changed_ids(base, state)
            .into_iter()
            .flat_map(|table_id| {
                let ids = match (base.get(&table_id), state.get(&table_id)) {
                    (Some(base), Some(state)) => changed_ids(base, state),
                    (Some(only), None) | (None, Some(only)) => only.keys().copied().collect(),
                    (None, None) => Vec::new(),
                };
                ids.into_iter().map(move |id| (table_id, id))
            })
            .collect(),
        Scope::All => {
            let mut ids = BTreeSet::new();
            for (&table_id, inner) in base {
                ids.extend(inner.keys().map(|&id| (table_id, id)));
            }
            for (&table_id, inner) in state {
                ids.extend(inner.keys().map(|&id| (table_id, id)));
            }
            ids.into_iter().collect()
        }
    }
}

/// The changed keys in catalog order; shared tree nodes are not visited.
fn changed_ids<K: Ord + Copy, V: PartialEq>(base: &OrdMap<K, V>, state: &OrdMap<K, V>) -> Vec<K> {
    base.diff(state)
        .map(|change| match change {
            DiffItem::Add(key, _)
            | DiffItem::Remove(key, _)
            | DiffItem::Update { new: (key, _), .. } => *key,
        })
        .collect()
}

fn stage_transition<M: prost::Message + Clone + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    entity: EntityKey,
    base: Option<&M>,
    state: Option<&M>,
    new_snapshot: u64,
    set_end: impl Fn(&M) -> M,
) {
    match (base, state) {
        (Some(base), None) => {
            writes.push((Key::current(entity).encode(), None));
            writes.push((
                Key::history(entity, new_snapshot).encode(),
                Some(value::encode_value(&set_end(base))),
            ));
        }
        (Some(base), Some(state)) if base != state => {
            writes.push((
                Key::history(entity, new_snapshot).encode(),
                Some(value::encode_value(&set_end(base))),
            ));
            writes.push((
                Key::current(entity).encode(),
                Some(value::encode_value(state)),
            ));
        }
        (None, Some(state)) => {
            writes.push((
                Key::current(entity).encode(),
                Some(value::encode_value(state)),
            ));
        }
        _ => {}
    }
}

/// Stages an unversioned record: overwritten in place, never mirrored to
/// history.
fn stage_overwrite<M: prost::Message + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    entity: EntityKey,
    base: Option<&M>,
    state: Option<&M>,
) {
    match (base, state) {
        (Some(_), None) => writes.push((Key::current(entity).encode(), None)),
        (base, Some(state)) if base != Some(state) => {
            writes.push((
                Key::current(entity).encode(),
                Some(value::encode_value(state)),
            ));
        }
        _ => {}
    }
}

/// Stages the transition of every in-scope entity in one id-keyed map pair.
fn diff_versioned_map<K: Copy + Ord, M: prost::Message + Clone + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    ids: Vec<K>,
    base: &OrdMap<K, Arc<M>>,
    state: &OrdMap<K, Arc<M>>,
    make_key: impl Fn(K) -> EntityKey,
    new_snapshot: u64,
    set_end: impl Fn(&M) -> M,
) {
    for id in ids {
        stage_transition(
            writes,
            make_key(id),
            base.get(&id).map(Arc::as_ref),
            state.get(&id).map(Arc::as_ref),
            new_snapshot,
            &set_end,
        );
    }
}

/// Stages the transition of every in-scope entity in one table-scoped
/// nested map pair (`table_id` → `id` → record).
fn diff_nested_versioned<K: Copy + Ord, M: prost::Message + Clone + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    ids: Vec<(u64, K)>,
    base: &OrdMap<u64, OrdMap<K, Arc<M>>>,
    state: &OrdMap<u64, OrdMap<K, Arc<M>>>,
    make_key: impl Fn(u64, K) -> EntityKey,
    new_snapshot: u64,
    set_end: impl Fn(&M) -> M,
) {
    for (table_id, id) in ids {
        stage_transition(
            writes,
            make_key(table_id, id),
            base.get(&table_id)
                .and_then(|inner| inner.get(&id))
                .map(Arc::as_ref),
            state
                .get(&table_id)
                .and_then(|inner| inner.get(&id))
                .map(Arc::as_ref),
            new_snapshot,
            &set_end,
        );
    }
}

/// Stages the in-place overwrite of every in-scope record in one id-keyed
/// map pair.
fn diff_overwrite_map<K: Copy + Ord, M: prost::Message + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    ids: Vec<K>,
    base: &OrdMap<K, Arc<M>>,
    state: &OrdMap<K, Arc<M>>,
    make_key: impl Fn(K) -> EntityKey,
) {
    for id in ids {
        stage_overwrite(
            writes,
            make_key(id),
            base.get(&id).map(Arc::as_ref),
            state.get(&id).map(Arc::as_ref),
        );
    }
}

fn diff_schemas(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_versioned_map(
        writes,
        flat_ids(scope, &base.schemas, &state.schemas),
        &base.schemas,
        &state.schemas,
        |schema_id| EntityKey::Schema { schema_id },
        new_snapshot,
        |prior| proto::SchemaValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

/// As [`stage_transition`], except a change confined to the fields
/// `internal_free` zeroes overwrites the current record in place with no
/// history mint.
fn stage_transition_with_internal<M: prost::Message + Clone + PartialEq>(
    writes: &mut Vec<StagedWrite>,
    entity: EntityKey,
    base: Option<&M>,
    state: Option<&M>,
    new_snapshot: u64,
    set_end: impl Fn(&M) -> M,
    internal_free: impl Fn(&M) -> M,
) {
    if let (Some(prior), Some(next)) = (base, state)
        && prior != next
        && internal_free(prior) == internal_free(next)
    {
        writes.push((
            Key::current(entity).encode(),
            Some(value::encode_value(next)),
        ));
        return;
    }

    stage_transition(writes, entity, base, state, new_snapshot, set_end);
}

fn diff_tables(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    // The field-id counter alone never mints history.
    fn sans_counter(value: &proto::TableValue) -> proto::TableValue {
        proto::TableValue {
            next_column_id: 0,
            ..value.clone()
        }
    }

    for table_id in flat_ids(scope, &base.tables, &state.tables) {
        stage_transition_with_internal(
            writes,
            EntityKey::Table { table_id },
            base.tables.get(&table_id).map(Arc::as_ref),
            state.tables.get(&table_id).map(Arc::as_ref),
            new_snapshot,
            |prior| proto::TableValue {
                end_snapshot: Some(new_snapshot),
                ..prior.clone()
            },
            sans_counter,
        );
    }
}

fn diff_views(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    for view_id in flat_ids(scope, &base.views, &state.views) {
        // A dropped view takes its open column tags with it.
        let dropped = !state.views.contains_key(&view_id);
        stage_transition_with_internal(
            writes,
            EntityKey::View { view_id },
            base.views.get(&view_id).map(Arc::as_ref),
            state.views.get(&view_id).map(Arc::as_ref),
            new_snapshot,
            |prior| {
                let mut ended = prior.clone();
                ended.end_snapshot = Some(new_snapshot);
                if dropped {
                    for tag in &mut ended.column_tags {
                        tag.end_snapshot.get_or_insert(new_snapshot);
                    }
                }
                ended
            },
            |view| proto::ViewValue {
                column_tags: Vec::new(),
                ..view.clone()
            },
        );
    }
}

pub(super) fn diff_options(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    diff_overwrite_map(
        writes,
        flat_ids(scope, &base.options, &state.options),
        &base.options,
        &state.options,
        |(scope_kind, scope_id)| EntityKey::Option {
            scope_kind,
            scope_id,
        },
    );
}

fn diff_tags(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    diff_overwrite_map(
        writes,
        flat_ids(scope, &base.tags, &state.tags),
        &base.tags,
        &state.tags,
        |object_id| EntityKey::Tag { object_id },
    );
}

/// Deletion-schedule rows under `current/gcfile`, overwritten or removed
/// in place.
fn diff_gc_files(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    for data_file_id in flat_ids(scope, &base.gc_files, &state.gc_files) {
        let key = Key::Current(CurrentKey::GcFile { data_file_id });
        match (
            base.gc_files.get(&data_file_id).map(Arc::as_ref),
            state.gc_files.get(&data_file_id).map(Arc::as_ref),
        ) {
            (Some(_), None) => writes.push((key.encode(), None)),
            (prior, Some(next)) if prior != Some(next) => {
                writes.push((key.encode(), Some(value::encode_value(next))));
            }
            _ => {}
        }
    }
}

fn diff_macros(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_versioned_map(
        writes,
        flat_ids(scope, &base.macros, &state.macros),
        &base.macros,
        &state.macros,
        |macro_id| EntityKey::Macro { macro_id },
        new_snapshot,
        |prior| proto::MacroValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

/// Mappings are immutable, create-only records: never removed from the
/// working state, so `state` alone is iterated.
fn diff_mappings(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    let ids = match scope {
        Scope::Changed => nested_ids(scope, &base.mappings, &state.mappings),
        Scope::All => {
            let mut ids = Vec::new();
            for (&table_id, per_table) in &state.mappings {
                ids.extend(per_table.keys().map(|&mapping_id| (table_id, mapping_id)));
            }
            ids
        }
    };
    for (table_id, mapping_id) in ids {
        let Some(value) = state
            .mappings
            .get(&table_id)
            .and_then(|per_table| per_table.get(&mapping_id))
        else {
            continue;
        };
        stage_overwrite(
            writes,
            EntityKey::Mapping {
                table_id,
                mapping_id,
            },
            base.mappings
                .get(&table_id)
                .and_then(|b| b.get(&mapping_id))
                .map(Arc::as_ref),
            Some(value),
        );
    }
}

fn diff_columns(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    // Tag entries carry their own begin/end, so a tags-only change never
    // mints history.
    fn sans_tags(value: &proto::ColumnValue) -> proto::ColumnValue {
        proto::ColumnValue {
            tags: Vec::new(),
            ..value.clone()
        }
    }

    for (table_id, column_id) in nested_ids(scope, &base.columns, &state.columns) {
        stage_transition_with_internal(
            writes,
            EntityKey::Column {
                table_id,
                column_id,
            },
            base.columns
                .get(&table_id)
                .and_then(|columns| columns.get(&column_id))
                .map(Arc::as_ref),
            state
                .columns
                .get(&table_id)
                .and_then(|columns| columns.get(&column_id))
                .map(Arc::as_ref),
            new_snapshot,
            |prior| proto::ColumnValue {
                end_snapshot: Some(new_snapshot),
                ..prior.clone()
            },
            sans_tags,
        );
    }
}

fn diff_data_files(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_nested_versioned(
        writes,
        nested_ids(scope, &base.data_files, &state.data_files),
        &base.data_files,
        &state.data_files,
        |table_id, data_file_id| EntityKey::File {
            table_id,
            data_file_id,
        },
        new_snapshot,
        |prior| proto::DataFileValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

fn diff_delete_files(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_nested_versioned(
        writes,
        nested_ids(scope, &base.delete_files, &state.delete_files),
        &base.delete_files,
        &state.delete_files,
        |table_id, delete_file_id| EntityKey::DeleteFile {
            table_id,
            delete_file_id,
        },
        new_snapshot,
        |prior| proto::DeleteFileValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

fn diff_partitions(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_nested_versioned(
        writes,
        nested_ids(scope, &base.partitions, &state.partitions),
        &base.partitions,
        &state.partitions,
        |table_id, partition_id| EntityKey::Partition {
            table_id,
            partition_id,
        },
        new_snapshot,
        |prior| proto::PartitionValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

fn diff_sorts(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_nested_versioned(
        writes,
        nested_ids(scope, &base.sorts, &state.sorts),
        &base.sorts,
        &state.sorts,
        |table_id, sort_id| EntityKey::Sort { table_id, sort_id },
        new_snapshot,
        |prior| proto::SortValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

fn diff_indexes(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) {
    diff_nested_versioned(
        writes,
        nested_ids(scope, &base.indexes, &state.indexes),
        &base.indexes,
        &state.indexes,
        |table_id, index_id| EntityKey::Index { table_id, index_id },
        new_snapshot,
        |prior| proto::IndexValue {
            end_snapshot: Some(new_snapshot),
            ..prior.clone()
        },
    );
}

fn diff_table_stats(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    diff_overwrite_map(
        writes,
        flat_ids(scope, &base.table_stats, &state.table_stats),
        &base.table_stats,
        &state.table_stats,
        |table_id| EntityKey::TableStats { table_id },
    );
}

fn diff_table_column_stats(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    for (table_id, column_id) in
        nested_ids(scope, &base.table_column_stats, &state.table_column_stats)
    {
        stage_overwrite(
            writes,
            EntityKey::TableColumnStats {
                table_id,
                column_id,
            },
            base.table_column_stats
                .get(&table_id)
                .and_then(|columns| columns.get(&column_id))
                .map(Arc::as_ref),
            state
                .table_column_stats
                .get(&table_id)
                .and_then(|columns| columns.get(&column_id))
                .map(Arc::as_ref),
        );
    }
}

fn diff_file_column_stats(
    writes: &mut Vec<StagedWrite>,
    scope: Scope,
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
) {
    for (table_id, (data_file_id, column_id)) in
        nested_ids(scope, &base.file_column_stats, &state.file_column_stats)
    {
        {
            let base_stats = base
                .file_column_stats
                .get(&table_id)
                .and_then(|columns| columns.get(&(data_file_id, column_id)))
                .map(Arc::as_ref);
            let state_stats = state
                .file_column_stats
                .get(&table_id)
                .and_then(|columns| columns.get(&(data_file_id, column_id)))
                .map(Arc::as_ref);
            let file_is_known = base
                .data_files
                .get(&table_id)
                .is_some_and(|files| files.contains_key(&data_file_id))
                || state
                    .data_files
                    .get(&table_id)
                    .is_some_and(|files| files.contains_key(&data_file_id));
            let retiring = base_stats.is_some() && state_stats.is_none();
            // A file in neither side's data files may not *gain*
            // statistics — it was registered and expired within this
            // commit. Losing them still stages: this arm is the only one
            // that can retire a statistics row, so anything it skips is
            // stranded for good. Expiring the snapshots that registered a
            // file takes it out of both sides, which is exactly when a
            // caller is deleting its statistics.
            if !file_is_known && !retiring {
                continue;
            }
            stage_overwrite(
                writes,
                EntityKey::FileColumnStats {
                    table_id,
                    data_file_id,
                    column_id,
                },
                base_stats,
                state_stats,
            );
        }
    }
}

/// The write set turning `base` into `state` at `new_snapshot`: ended
/// versions move to history, new and changed versions land live, and
/// chained mutations of one entity collapse to a single transition.
pub(crate) fn diff_writes(
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
) -> Vec<StagedWrite> {
    let writes = diff_scoped(base, state, new_snapshot, Scope::Changed);
    debug_assert_eq!(writes, diff_scoped(base, state, new_snapshot, Scope::All));
    writes
}

/// The write set for one [`Scope`] of entity ids. Kind order is the store
/// key order a whole-catalog walk produces, so the two scopes are
/// comparable write for write.
fn diff_scoped(
    base: &CatalogSnapshot,
    state: &CatalogSnapshot,
    new_snapshot: u64,
    scope: Scope,
) -> Vec<StagedWrite> {
    let mut writes = Vec::new();
    diff_schemas(&mut writes, scope, base, state, new_snapshot);
    diff_tables(&mut writes, scope, base, state, new_snapshot);
    diff_views(&mut writes, scope, base, state, new_snapshot);
    diff_columns(&mut writes, scope, base, state, new_snapshot);
    diff_data_files(&mut writes, scope, base, state, new_snapshot);
    diff_delete_files(&mut writes, scope, base, state, new_snapshot);
    diff_partitions(&mut writes, scope, base, state, new_snapshot);
    diff_sorts(&mut writes, scope, base, state, new_snapshot);
    diff_indexes(&mut writes, scope, base, state, new_snapshot);
    diff_macros(&mut writes, scope, base, state, new_snapshot);
    diff_mappings(&mut writes, scope, base, state);
    diff_table_stats(&mut writes, scope, base, state);
    diff_table_column_stats(&mut writes, scope, base, state);
    diff_file_column_stats(&mut writes, scope, base, state);
    diff_options(&mut writes, scope, base, state);
    diff_tags(&mut writes, scope, base, state);
    diff_gc_files(&mut writes, scope, base, state);
    writes
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn changed_branches_match_full_diff_after_chained_mutations(
            edits in proptest::collection::vec((0u64..8, 0u64..80, 0u8..4), 0..100)
        ) {
            let mut base = CatalogSnapshot::default();
            for table_id in 0..8 {
                for file_id in 0..64 {
                    base.put_data_file(file(table_id, file_id, "original"));
                }
            }
            let mut state = base.clone();
            for (table_id, file_id, operation) in edits {
                match operation {
                    0 => state.put_data_file(file(table_id, file_id, "changed")),
                    1 => state.delete_data_file(table_id, file_id),
                    2 => {
                        let ids: Vec<_> = state.data_files.get(&table_id)
                            .into_iter().flat_map(|files| files.keys().copied()).collect();
                        for id in ids { state.delete_data_file(table_id, id); }
                    }
                    _ => state.put_data_file(file(table_id, file_id, "original")),
                }
                proptest::prop_assert_eq!(
                    diff_scoped(&base, &state, 9, Scope::Changed),
                    diff_scoped(&base, &state, 9, Scope::All)
                );
            }
        }
    }

    #[test]
    fn changed_ids_skip_shared_branches() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        #[derive(Clone)]
        struct Counted(u64, Arc<AtomicUsize>);

        impl PartialEq for Counted {
            fn eq(&self, other: &Self) -> bool {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0 == other.0
            }
        }

        let comparisons = Arc::new(AtomicUsize::new(0));
        let base: OrdMap<u64, Counted> = (0u64..32768)
            .map(|id| (id, Counted(id, Arc::clone(&comparisons))))
            .collect();
        for id in [0, 1, 23, 24, 63, 64, 512, 1023, 16384, 32767] {
            let mut state = base.clone();
            state.insert(id, Counted(id + 1, Arc::clone(&comparisons)));
            comparisons.store(0, Ordering::Relaxed);
            assert_eq!(changed_ids(&base, &state), [id]);
            assert!(comparisons.load(Ordering::Relaxed) < 512);
        }
    }

    fn file(table_id: u64, data_file_id: u64, path: &str) -> proto::DataFileValue {
        proto::DataFileValue {
            table_id,
            data_file_id,
            path: path.to_string(),
            ..proto::DataFileValue::default()
        }
    }
}
