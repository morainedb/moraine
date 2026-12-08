//! Snapshot expiry planned against the head: every record no surviving
//! snapshot can see, as the store writes that remove it, with the files
//! those records named scheduled for removal.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map::Entry};

use tracing::debug;

mod planner;
pub(crate) use planner::Planner;

use crate::{
    MemoryReservation,
    catalog::projection::ProjectionCache,
    error::{Error, Result},
    store::{
        handle::ReadHandle,
        inline as store_inline,
        key::{CurrentKey, EntityKey, InlineOperation, Key},
        proto,
        read::{self, EntityCursor, EntityRecord, EntityRecordKind, Versions},
        value,
    },
    transaction::{
        commit::{self, HeadPreservingAttempt, StagedWrite},
        inline::writes,
    },
};

/// What an expiry removed beyond its records, for the caches that hold it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ExpiryReport {
    /// Name mappings reclaimed with their dead tables.
    pub(crate) removed_mappings: Vec<u64>,
}

/// The snapshots that survive an expiry; a version is dead when none of
/// them falls in `[begin_snapshot, end_snapshot)`.
struct Survivors(BTreeSet<u64>);

impl Survivors {
    fn dead(&self, begin_snapshot: u64, end_snapshot: Option<u64>) -> bool {
        end_snapshot.is_some_and(|end| {
            begin_snapshot >= end || self.0.range(begin_snapshot..end).next().is_none()
        })
    }
}

/// Tables with no version a surviving snapshot sees, with each version's
/// `end_snapshot`.
type DeadTables = BTreeMap<u64, Vec<Option<u64>>>;

/// Plans the expiry of `snapshots` against the head `attempt` lands on:
/// their records, every entity version, file, inlined row, and dependent
/// record no surviving snapshot can see, and a schedule row per file.
///
/// # Errors
///
/// [`Error::Constraint`] when `snapshots` names the head; a read error
/// otherwise.
pub(crate) async fn plan_expiry(
    attempt: &HeadPreservingAttempt<'_>,
    projections: &std::sync::RwLock<ProjectionCache>,
    snapshots: &[u64],
) -> Result<(Vec<StagedWrite>, ExpiryReport)> {
    let head = attempt.head.snapshot.snapshot_id;
    let expired: BTreeSet<u64> = snapshots.iter().copied().collect();
    if expired.contains(&head) {
        return Err(Error::Constraint(format!(
            "snapshot {head} is the head and cannot be expired"
        )));
    }

    let mut expiry = Expiry {
        attempt,
        projections,
        writes: Vec::new(),
        pruned_files: BTreeSet::new(),
        report: ExpiryReport::default(),
    };
    let committed = read::scan_snapshots(expiry.handle()).await?;
    debug!(
        transaction_id = attempt.transaction_id,
        records = committed.len(),
        "scanned committed snapshots for expiry"
    );
    let survivors = Survivors(
        committed
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .filter(|id| !expired.contains(id))
            .collect(),
    );
    for snapshot_id in expired {
        expiry.delete(&Key::Snapshot { snapshot_id });
    }

    let tables: Vec<proto::TableValue> = expiry
        .scan(EntityRecordKind::Table, None, |record| match record {
            EntityRecord::Table(table) => Some((**table).clone()),
            _ => None,
        })
        .await?;
    let schemas: Vec<proto::SchemaValue> = expiry
        .scan(EntityRecordKind::Schema, None, |record| match record {
            EntityRecord::Schema(schema) => Some((**schema).clone()),
            _ => None,
        })
        .await?;
    let dead_tables = dead_tables(&tables, &survivors);
    let paths = table_paths(&tables, &schemas);

    expiry.expire_dead_tables(&dead_tables).await?;
    let removed_files = expiry
        .expire_files(&dead_tables, &paths, &survivors)
        .await?;
    expiry
        .expire_delete_files(&dead_tables, &removed_files, &paths, &survivors)
        .await?;
    expiry.expire_catalog_versions(&schemas, &survivors).await?;
    expiry.expire_inline_rows(&dead_tables, &survivors).await?;
    expiry.prune_inlined_deletions().await?;

    Ok((expiry.writes, expiry.report))
}

/// The most writes one maintenance commit may stage. A batch is held whole
/// in memory and leaves as one object-store PUT, so an oversized plan is
/// refused up front rather than discovered as a slow commit; the caller
/// splits its snapshot batch on the refusal.
pub(crate) const MAX_WRITES_PER_MAINTENANCE_COMMIT: usize = 100_000;

/// Refuses a plan over [`MAX_WRITES_PER_MAINTENANCE_COMMIT`]. The text must
/// avoid DuckLake's retry substrings (`conflict`, `concurrent`, `unique`,
/// `primary key`), which would re-drive a commit that can only fail the
/// same way, and ends as the extension's batch splitter expects.
///
/// # Errors
///
/// [`Error::Constraint`] for an oversized plan.
pub(crate) fn admit_plan(writes: &[StagedWrite]) -> Result<()> {
    let staged = writes.len();
    if staged > MAX_WRITES_PER_MAINTENANCE_COMMIT {
        return Err(Error::Constraint(format!(
            "commit stages {staged} writes, above the {MAX_WRITES_PER_MAINTENANCE_COMMIT} a \
             single commit allows. Split the work into several smaller commits."
        )));
    }
    Ok(())
}

/// The writes taking `file_ids` off the deletion schedule. A file not on
/// the schedule is left alone.
pub(crate) fn schedule_removal(file_ids: &[u64]) -> Vec<StagedWrite> {
    file_ids
        .iter()
        .map(|&data_file_id| {
            (
                Key::Current(CurrentKey::GcFile { data_file_id }).encode(),
                None,
            )
        })
        .collect()
}

/// The key one entity version lives under: `history` once ended, `current`
/// while live.
fn version_key(entity: EntityKey, end_snapshot: Option<u64>) -> Key {
    match end_snapshot {
        Some(end) => Key::history(entity, end),
        None => Key::current(entity),
    }
}

/// One expiry's walk of the catalog, accumulating the writes it decides on.
struct Expiry<'a> {
    attempt: &'a HeadPreservingAttempt<'a>,
    projections: &'a std::sync::RwLock<ProjectionCache>,
    writes: Vec<StagedWrite>,
    /// Data files hard-deleted, whose inlined deletions go with them.
    pruned_files: BTreeSet<(u64, u64)>,
    report: ExpiryReport,
}

impl Expiry<'_> {
    fn handle(&self) -> ReadHandle<'_> {
        self.attempt.session.handle()
    }

    fn delete(&mut self, key: &Key) {
        self.writes.push((key.encode(), None));
    }

    fn put<M: prost::Message>(&mut self, key: &Key, record: &M) {
        self.writes
            .push((key.encode(), Some(value::encode_value(record))));
    }

    /// Deletes every record of `kind` that `extract` keys under a table
    /// `dead_tables` names.
    async fn delete_dead_table_records(
        &mut self,
        kind: EntityRecordKind,
        dead_tables: &DeadTables,
        extract: impl Fn(&EntityRecord) -> Option<(u64, Key)>,
    ) -> Result<()> {
        for (table_id, key) in self.scan(kind, None, extract).await? {
            if dead_tables.contains_key(&table_id) {
                self.delete(&key);
            }
        }
        Ok(())
    }

    /// Every committed record of `kind`, live and ended, narrowed to one
    /// table when `scope` names it, as `extract` reads them.
    async fn scan<T>(
        &self,
        kind: EntityRecordKind,
        scope: Option<u64>,
        extract: impl Fn(&EntityRecord) -> Option<T>,
    ) -> Result<Vec<T>> {
        let handle = self.handle();
        read::consistent(handle, || async {
            let mut cursor = EntityCursor::open(
                handle,
                kind,
                Versions::LiveAndEnded,
                scope,
                crate::read_policy::CacheAdmission::Retain,
            )
            .await?;
            let mut rows = Vec::new();
            let mut memory = MemoryReservation::reserve(0)?;
            let mut records = 0_usize;
            while let Some(record) = cursor.next().await? {
                records += 1;
                if let Some(row) = extract(record.value()) {
                    memory.resize(
                        memory
                            .bytes()
                            .saturating_add(record.value().estimated_bytes()),
                    )?;
                    rows.push(row);
                }
            }
            debug!(
                transaction_id = self.attempt.transaction_id,
                ?kind,
                scope,
                records,
                extracted = rows.len(),
                "scanned committed entities for expiry"
            );
            Ok(rows)
        })
        .await
    }

    /// Every record of a table no surviving snapshot sees any version of.
    async fn expire_dead_tables(&mut self, dead_tables: &DeadTables) -> Result<()> {
        if dead_tables.is_empty() {
            return Ok(());
        }
        for (&table_id, ends) in dead_tables {
            for &end in ends {
                self.delete(&version_key(EntityKey::Table { table_id }, end));
            }
            self.delete(&Key::current(EntityKey::TableStats { table_id }));
        }
        self.delete_dead_table_records(EntityRecordKind::TableColumnStats, dead_tables, |record| {
            match record {
                EntityRecord::TableColumnStats(stats) => Some((
                    stats.table_id,
                    Key::current(EntityKey::TableColumnStats {
                        table_id: stats.table_id,
                        column_id: stats.column_id,
                    }),
                )),
                _ => None,
            }
        })
        .await?;
        self.delete_dead_table_records(EntityRecordKind::Partition, dead_tables, |record| {
            match record {
                EntityRecord::Partition(partition) => Some((
                    partition.table_id,
                    version_key(
                        EntityKey::Partition {
                            table_id: partition.table_id,
                            partition_id: partition.partition_id,
                        },
                        partition.end_snapshot,
                    ),
                )),
                _ => None,
            }
        })
        .await?;
        self.delete_dead_table_records(
            EntityRecordKind::Column,
            dead_tables,
            |record| match record {
                EntityRecord::Column(column) => Some((
                    column.table_id,
                    version_key(
                        EntityKey::Column {
                            table_id: column.table_id,
                            column_id: column.column_id,
                        },
                        column.end_snapshot,
                    ),
                )),
                _ => None,
            },
        )
        .await?;
        self.delete_dead_table_records(
            EntityRecordKind::Sort,
            dead_tables,
            |record| match record {
                EntityRecord::Sort(sort) => Some((
                    sort.table_id,
                    version_key(
                        EntityKey::Sort {
                            table_id: sort.table_id,
                            sort_id: sort.sort_id,
                        },
                        sort.end_snapshot,
                    ),
                )),
                _ => None,
            },
        )
        .await?;
        for (table_id, begin_snapshot, _) in read::scan_schema_versions(self.handle()).await? {
            if dead_tables.contains_key(&table_id) {
                self.delete(&Key::SchemaVersion {
                    table_id,
                    begin_snapshot,
                });
            }
        }
        self.expire_dead_table_mappings(dead_tables).await?;
        self.expire_options(2, |scope_id| dead_tables.contains_key(&scope_id))
            .await?;
        self.drop_dead_inline_tables(dead_tables).await
    }

    /// The name mappings of each dead table, reported for the caches that
    /// hold them.
    async fn expire_dead_table_mappings(&mut self, dead_tables: &DeadTables) -> Result<()> {
        let mappings = self
            .scan(EntityRecordKind::Mapping, None, |record| match record {
                EntityRecord::Mapping(mapping) => Some((mapping.table_id, mapping.mapping_id)),
                _ => None,
            })
            .await?;
        for (table_id, mapping_id) in mappings {
            if dead_tables.contains_key(&table_id) {
                self.delete(&Key::current(EntityKey::Mapping {
                    table_id,
                    mapping_id,
                }));
                self.report.removed_mappings.push(mapping_id);
            }
        }
        Ok(())
    }

    /// The inline schema registrations and file-deletion table of each dead
    /// table. Its other inline records are the sweep's.
    async fn drop_dead_inline_tables(&mut self, dead_tables: &DeadTables) -> Result<()> {
        for &table_id in dead_tables.keys() {
            let versions = store_inline::scan_inline_schemas(self.handle(), table_id).await?;
            for (schema_version, _) in versions {
                writes::translate_inline_schema_drop(
                    self.attempt.session,
                    table_id,
                    schema_version,
                    &mut self.writes,
                )
                .await?;
            }
            if store_inline::read_inline_file_delete_table(self.handle(), table_id).await? {
                writes::translate_inline_file_delete_table_drop(
                    self.attempt.session,
                    table_id,
                    &mut self.writes,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Removes the option records of `scope_kind` whose owner `dead` names.
    async fn expire_options(&mut self, scope_kind: u64, dead: impl Fn(u64) -> bool) -> Result<()> {
        let scopes = self
            .scan(EntityRecordKind::Option, None, |record| match record {
                EntityRecord::Option {
                    scope_kind,
                    scope_id,
                    ..
                } => Some((*scope_kind, *scope_id)),
                _ => None,
            })
            .await?;
        for (kind, scope_id) in scopes {
            if kind == scope_kind && dead(scope_id) {
                self.delete(&Key::current(EntityKey::Option {
                    scope_kind,
                    scope_id,
                }));
            }
        }
        Ok(())
    }

    /// Data files of dead tables and dead versions, with their statistics;
    /// each is scheduled for removal. Returns the removed files' ids.
    async fn expire_files(
        &mut self,
        dead_tables: &DeadTables,
        paths: &HashMap<u64, String>,
        survivors: &Survivors,
    ) -> Result<HashSet<u64>> {
        let files = self
            .scan(EntityRecordKind::File, None, |record| match record {
                EntityRecord::File(file) => Some((**file).clone()),
                _ => None,
            })
            .await?;
        let mut removed = HashSet::new();
        // Statistics are read per table with a dead file, once.
        let mut stats_by_table: HashMap<u64, Vec<(u64, u64)>> = HashMap::new();
        for file in files {
            if !dead_tables.contains_key(&file.table_id)
                && !survivors.dead(file.begin_snapshot, file.end_snapshot)
            {
                continue;
            }
            let table_id = file.table_id;
            let data_file_id = file.data_file_id;
            self.delete(&version_key(
                EntityKey::File {
                    table_id,
                    data_file_id,
                },
                file.end_snapshot,
            ));
            if let Entry::Vacant(vacant) = stats_by_table.entry(table_id) {
                let stats = self
                    .scan(
                        EntityRecordKind::FileColumnStats,
                        Some(table_id),
                        |record| match record {
                            EntityRecord::FileColumnStats(stats) if stats.table_id == table_id => {
                                Some((stats.data_file_id, stats.column_id))
                            }
                            _ => None,
                        },
                    )
                    .await?;
                vacant.insert(stats);
            }
            let columns: Vec<u64> = stats_by_table
                .get(&table_id)
                .into_iter()
                .flatten()
                .filter(|(file, _)| *file == data_file_id)
                .map(|(_, column_id)| *column_id)
                .collect();
            // Variant statistics ride the column statistics records.
            for column_id in columns {
                self.delete(&Key::current(EntityKey::FileColumnStats {
                    table_id,
                    data_file_id,
                    column_id,
                }));
            }
            self.schedule(
                data_file_id,
                table_id,
                &file.path,
                file.path_is_relative,
                paths,
            );
            self.pruned_files.insert((table_id, data_file_id));
            removed.insert(data_file_id);
        }
        Ok(removed)
    }

    /// Delete files of dead tables, of removed data files, and of dead
    /// versions, each scheduled for removal.
    async fn expire_delete_files(
        &mut self,
        dead_tables: &DeadTables,
        removed_files: &HashSet<u64>,
        paths: &HashMap<u64, String>,
        survivors: &Survivors,
    ) -> Result<()> {
        let files = self
            .scan(EntityRecordKind::DeleteFile, None, |record| match record {
                EntityRecord::DeleteFile(file) => Some((**file).clone()),
                _ => None,
            })
            .await?;
        for file in files {
            if !dead_tables.contains_key(&file.table_id)
                && !removed_files.contains(&file.data_file_id)
                && !survivors.dead(file.begin_snapshot, file.end_snapshot)
            {
                continue;
            }
            self.delete(&version_key(
                EntityKey::DeleteFile {
                    table_id: file.table_id,
                    delete_file_id: file.delete_file_id,
                },
                file.end_snapshot,
            ));
            self.schedule(
                file.delete_file_id,
                file.table_id,
                &file.path,
                file.path_is_relative,
                paths,
            );
        }
        Ok(())
    }

    /// Schedules a file for removal under its data-path-relative path.
    fn schedule(
        &mut self,
        file_id: u64,
        table_id: u64,
        path: &str,
        path_is_relative: bool,
        paths: &HashMap<u64, String>,
    ) {
        let (path, relative) = match (path_is_relative, paths.get(&table_id)) {
            (true, Some(prefix)) => (format!("{prefix}{path}"), true),
            _ => (path.to_owned(), path_is_relative),
        };
        self.put(
            &Key::Current(CurrentKey::GcFile {
                data_file_id: file_id,
            }),
            &proto::GcFileValue {
                data_file_id: file_id,
                path,
                path_is_relative: relative,
                schedule_start_micros: commit::now_micros(),
            },
        );
    }

    /// Dead versions of schemas, views, macros, tags, and view column tags,
    /// and the options of schemas with no version left.
    async fn expire_catalog_versions(
        &mut self,
        schemas: &[proto::SchemaValue],
        survivors: &Survivors,
    ) -> Result<()> {
        let mut remaining_schemas: HashSet<u64> = HashSet::new();
        let mut deleted_schemas = false;
        for schema in schemas {
            if survivors.dead(schema.begin_snapshot, schema.end_snapshot) {
                deleted_schemas = true;
                self.delete(&version_key(
                    EntityKey::Schema {
                        schema_id: schema.schema_id,
                    },
                    schema.end_snapshot,
                ));
            } else {
                remaining_schemas.insert(schema.schema_id);
            }
        }

        let views = self
            .scan(EntityRecordKind::View, None, |record| match record {
                EntityRecord::View(view) => Some((**view).clone()),
                _ => None,
            })
            .await?;
        for view in views {
            if survivors.dead(view.begin_snapshot, view.end_snapshot) {
                self.delete(&version_key(
                    EntityKey::View {
                        view_id: view.view_id,
                    },
                    view.end_snapshot,
                ));
            } else if view.end_snapshot.is_none() {
                // A dead tag entry on a live view is edited out of the record
                // where it stands; one on a history record goes with it.
                let mut retained = view.clone();
                retained
                    .column_tags
                    .retain(|tag| !survivors.dead(tag.begin_snapshot, tag.end_snapshot));
                if retained.column_tags.len() != view.column_tags.len() {
                    self.put(
                        &Key::current(EntityKey::View {
                            view_id: view.view_id,
                        }),
                        &retained,
                    );
                }
            }
        }

        let containers = self
            .scan(EntityRecordKind::Tag, None, |record| match record {
                EntityRecord::Tag(container) => Some((**container).clone()),
                _ => None,
            })
            .await?;
        for container in containers {
            let mut retained = container.clone();
            retained
                .entries
                .retain(|entry| !survivors.dead(entry.begin_snapshot, entry.end_snapshot));
            let key = Key::current(EntityKey::Tag {
                object_id: container.object_id,
            });
            if retained.entries.is_empty() {
                self.delete(&key);
            } else if retained.entries.len() != container.entries.len() {
                self.put(&key, &retained);
            }
        }

        let macros = self
            .scan(EntityRecordKind::Macro, None, |record| match record {
                EntityRecord::Macro(value) => {
                    Some((value.macro_id, value.begin_snapshot, value.end_snapshot))
                }
                _ => None,
            })
            .await?;
        for (macro_id, begin, end) in macros {
            if survivors.dead(begin, end) {
                self.delete(&version_key(EntityKey::Macro { macro_id }, end));
            }
        }

        if deleted_schemas {
            self.expire_options(1, |scope_id| !remaining_schemas.contains(&scope_id))
                .await?;
        }
        Ok(())
    }

    /// Inlined rows whose tombstone no surviving snapshot precedes, table
    /// by table; a dead table's inline records went with its drop.
    async fn expire_inline_rows(
        &mut self,
        dead_tables: &DeadTables,
        survivors: &Survivors,
    ) -> Result<()> {
        let tables: BTreeSet<u64> = store_inline::scan_all_inline_schema_keys(self.handle())
            .await?
            .into_iter()
            .map(|(table_id, _)| table_id)
            .filter(|table_id| !dead_tables.contains_key(table_id))
            .collect();
        for table_id in tables {
            let chunks = store_inline::scan_inline_chunk_headers(self.handle(), table_id).await?;
            let tombstones = store_inline::scan_inline_deletes(self.handle(), table_id).await?;
            let mut selected: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
            for (row_id, tombstone) in tombstones {
                // A re-inlined row sits in several chunks' ranges; the
                // tombstone ends the latest version begun before it.
                let Some((schema_version, begin_snapshot)) = chunks
                    .iter()
                    .filter(|chunk| chunk.row_id_start() <= row_id && row_id <= chunk.row_id_end())
                    .filter_map(|chunk| match chunk.operation() {
                        InlineOperation::Insert {
                            schema_version,
                            begin_snapshot,
                            ..
                        } if begin_snapshot < tombstone.end_snapshot => {
                            Some((schema_version, begin_snapshot))
                        }
                        _ => None,
                    })
                    .max_by_key(|(_, begin_snapshot)| *begin_snapshot)
                else {
                    continue;
                };
                if survivors.dead(begin_snapshot, Some(tombstone.end_snapshot)) {
                    selected.insert((schema_version, row_id, begin_snapshot));
                }
            }
            if !selected.is_empty() {
                let rewritten = writes::pruning::translate(
                    self.attempt.session,
                    self.projections,
                    table_id,
                    &selected,
                )
                .await?;
                self.writes.extend(rewritten);
            }
        }
        Ok(())
    }

    /// The inlined deletions against every data file this expiry prunes:
    /// nothing can read those files again, so the deletions are unreachable.
    async fn prune_inlined_deletions(&mut self) -> Result<()> {
        if self.pruned_files.is_empty() {
            return Ok(());
        }
        let cascade =
            writes::translate_pruned_file_delete_cascade(self.attempt.session, &self.pruned_files)
                .await?;
        self.writes.extend(cascade);
        Ok(())
    }
}

/// Tables with no version a surviving snapshot sees, with each version's
/// `end_snapshot`.
fn dead_tables(tables: &[proto::TableValue], survivors: &Survivors) -> DeadTables {
    let mut versions: BTreeMap<u64, Vec<(u64, Option<u64>)>> = BTreeMap::new();
    for table in tables {
        versions
            .entry(table.table_id)
            .or_default()
            .push((table.begin_snapshot, table.end_snapshot));
    }
    versions
        .into_iter()
        .filter(|(_, versions)| {
            versions
                .iter()
                .all(|(begin, end)| survivors.dead(*begin, *end))
        })
        .map(|(table_id, versions)| (table_id, versions.into_iter().map(|(_, end)| end).collect()))
        .collect()
}

/// Each table's data prefix under the data path: its schema's path then
/// its own, from the latest version of each.
fn table_paths(
    tables: &[proto::TableValue],
    schemas: &[proto::SchemaValue],
) -> HashMap<u64, String> {
    let mut schema_paths: HashMap<u64, (u64, &str)> = HashMap::new();
    for schema in schemas {
        let entry = schema_paths
            .entry(schema.schema_id)
            .or_insert((schema.begin_snapshot, &schema.path));
        if schema.begin_snapshot >= entry.0 {
            *entry = (schema.begin_snapshot, &schema.path);
        }
    }
    let mut paths: HashMap<u64, (u64, String)> = HashMap::new();
    for table in tables {
        let schema_path = schema_paths
            .get(&table.schema_id)
            .map_or("", |(_, path)| *path);
        let entry = paths
            .entry(table.table_id)
            .or_insert_with(|| (table.begin_snapshot, format!("{schema_path}{}", table.path)));
        if table.begin_snapshot >= entry.0 {
            *entry = (table.begin_snapshot, format!("{schema_path}{}", table.path));
        }
    }
    paths
        .into_iter()
        .map(|(table_id, (_, path))| (table_id, path))
        .collect()
}

#[cfg(test)]
mod tests;
