//! Staging the per-file column bound entries a scan excludes files by.
//!
//! An entry is keyed on the bound itself, so a changed bound retires one
//! entry and lands another. A bound that cannot be keyed — an unsupported
//! type, a possibly truncated highest value, a column holding NaN — keys
//! nothing, and the file is then never excluded on that column.

use std::collections::BTreeMap;

use super::{
    commit::{FORMAT_WITH_FILE_BOUNDS, StagedWrite},
    session::CommitSession,
};
use crate::{
    Error, MemoryReservation, Result,
    catalog::file_bounds::{BoundSide, stats_bound},
    store::{
        StagedBytes,
        handle::ScanShape,
        key::{
            CurrentKey, EntityKey, EntityKind, FileBoundKind, Key, current_entity_kind_prefix,
            file_bound_column_prefix,
        },
        proto::{ColumnValue, FileColumnStatsValue},
        read, value,
    },
};

/// The two entries one statistics row keys, lowest bound first.
pub(super) fn entries(
    entity: EntityKey,
    bytes: &[u8],
    column_type: &str,
) -> Result<[Option<Key>; 2]> {
    let EntityKey::FileColumnStats {
        table_id,
        data_file_id,
        column_id,
    } = entity
    else {
        return Err(Error::Corruption("invalid file-bound source key".into()));
    };
    let row: FileColumnStatsValue = value::decode_value(bytes)?;
    if row.table_id != table_id || row.data_file_id != data_file_id || row.column_id != column_id {
        return Err(Error::Corruption("file-bound source IDs disagree".into()));
    }

    Ok([
        (FileBoundKind::Low, BoundSide::Low),
        (FileBoundKind::High, BoundSide::High),
    ]
    .map(|(kind, side)| {
        stats_bound(&row, column_type, side)
            .map(|bound| kind.key(table_id, column_id, bound, data_file_id))
    }))
}

/// One commit's view of the column types a bound is keyed under: the type
/// the store's entries were written with, and the type this commit's own
/// writes give the column.
pub(super) struct ColumnTypes {
    stored: BTreeMap<(u64, u64), Option<String>>,
    staged: BTreeMap<(u64, u64), Option<String>>,
}

impl ColumnTypes {
    /// Reads the column records among `writes`; a column created or retyped
    /// here has no record in the store yet, and one dropped here has a
    /// stale one.
    pub(super) fn of_writes(writes: &[StagedWrite]) -> Result<Self> {
        let prefix = current_entity_kind_prefix(EntityKind::Column);
        let mut staged = BTreeMap::new();
        for (key, bytes) in writes {
            if !key.starts_with(&prefix) {
                continue;
            }
            let Key::Current(CurrentKey::Entity(EntityKey::Column {
                table_id,
                column_id,
            })) = Key::decode(key)?
            else {
                return Err(Error::Corruption("invalid file-bound column key".into()));
            };
            let column_type = bytes
                .as_deref()
                .map(|bytes| {
                    value::decode_value::<ColumnValue>(bytes).map(|column| column.column_type)
                })
                .transpose()?;
            staged.insert((table_id, column_id), column_type);
        }
        Ok(Self {
            stored: BTreeMap::new(),
            staged,
        })
    }

    /// The type the column's standing entries are keyed under.
    pub(super) async fn stored(
        &mut self,
        session: &CommitSession,
        table_id: u64,
        column_id: u64,
    ) -> Result<Option<String>> {
        if let Some(column_type) = self.stored.get(&(table_id, column_id)) {
            return Ok(column_type.clone());
        }
        let read = read::files::column(session.handle(), table_id, column_id)
            .await?
            .map(|column| column.column_type.clone());
        self.stored.insert((table_id, column_id), read.clone());
        Ok(read)
    }

    /// The type this commit leaves the column with.
    async fn after(
        &mut self,
        session: &CommitSession,
        table_id: u64,
        column_id: u64,
    ) -> Result<Option<String>> {
        match self.staged.get(&(table_id, column_id)) {
            Some(column_type) => Ok(column_type.clone()),
            None => self.stored(session, table_id, column_id).await,
        }
    }

    /// The columns this commit gives a new type, whose standing entries no
    /// longer compare in the type's order.
    fn retyped(&self) -> Vec<(u64, u64)> {
        self.staged
            .iter()
            .filter(|((table_id, column_id), staged)| {
                self.stored
                    .get(&(*table_id, *column_id))
                    .is_some_and(|stored| stored.is_some() && stored != *staged)
            })
            .map(|(column, _)| *column)
            .collect()
    }
}

/// Stages the entries the statistics rows among `writes` move, and retires
/// every entry of a column this commit retypes. A store below the format
/// holding them stages none: an older binary writing statistics would
/// leave entries standing for bounds it had replaced.
pub(crate) async fn stage(session: &CommitSession, writes: &[StagedWrite]) -> Result<StagedBytes> {
    let prefix = current_entity_kind_prefix(EntityKind::FileColumnStats);
    let mut changed = BTreeMap::new();
    for (key, bytes) in writes {
        if key.starts_with(&prefix) {
            let Key::Current(CurrentKey::Entity(entity)) = Key::decode(key)? else {
                return Err(Error::Corruption("invalid file-bound source".into()));
            };
            changed.insert(entity, bytes.as_deref());
        }
    }
    let mut types = ColumnTypes::of_writes(writes)?;
    if (changed.is_empty() && types.staged.is_empty())
        || read::read_format(session.handle())
            .await?
            .is_none_or(|stamp| stamp.format_version < FORMAT_WITH_FILE_BOUNDS)
    {
        return Ok(StagedBytes::default());
    }

    // Reads the standing type of every column this commit writes, which is
    // what tells a retype from a column created here.
    for (table_id, column_id) in types.staged.keys().copied().collect::<Vec<_>>() {
        types.stored(session, table_id, column_id).await?;
    }

    let mut staged = StagedBytes::default();
    for (table_id, column_id) in types.retyped() {
        retire_column(session, &mut staged, table_id, column_id).await?;
    }

    for (entity, after) in changed {
        let EntityKey::FileColumnStats {
            table_id,
            column_id,
            ..
        } = entity
        else {
            return Err(Error::Corruption("invalid file-bound source key".into()));
        };

        let before_type = types.stored(session, table_id, column_id).await?;
        let after_type = types.after(session, table_id, column_id).await?;

        let stored = session.handle().get(Key::current(entity).encode()).await?;
        let _memory = MemoryReservation::reserve(
            (stored.as_ref().map_or(0, bytes::Bytes::len) as u64)
                .saturating_add(after.map_or(0, <[u8]>::len) as u64)
                .saturating_mul(4)
                .saturating_add(256),
        )?;
        // A column no record describes has no type its bound text encodes
        // under, so it keys nothing.
        let before = match (stored.as_deref(), before_type) {
            (Some(bytes), Some(column_type)) => entries(entity, bytes, &column_type)?,
            _ => [None, None],
        };
        let after = match (after, after_type) {
            (Some(bytes), Some(column_type)) => entries(entity, bytes, &column_type)?,
            _ => [None, None],
        };

        for (before, after) in before.into_iter().zip(after) {
            if before == after {
                continue;
            }
            if let Some(before) = before {
                let key = before.encode();
                staged.add(key.len(), 0);
                session.delete(key)?;
            }
            if let Some(after) = after {
                let key = after.encode();
                staged.add(key.len(), 0);
                session.put(key, [])?;
            }
        }
    }
    Ok(staged)
}

/// Deletes every standing entry of one column, of both kinds.
async fn retire_column(
    session: &CommitSession,
    staged: &mut StagedBytes,
    table_id: u64,
    column_id: u64,
) -> Result<()> {
    for kind in [FileBoundKind::Low, FileBoundKind::High] {
        let mut entries = session
            .handle()
            .scan_prefix(
                file_bound_column_prefix(kind, table_id, column_id),
                ..,
                ScanShape::bounded().reuse_only(),
            )
            .await?;
        while let Some(entry) = entries.next().await? {
            let key = entry.key.to_vec();
            staged.add(key.len(), 0);
            session.delete(key)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use object_store::memory::InMemory;

    use super::*;
    use crate::{
        Catalog, CatalogOptions, SchemaId,
        catalog::file_bounds::encode_bound,
        store::read::file_bounds::{ColumnBounds, exclude_files},
        transaction::fixtures::seed_column_ranges,
    };

    /// One `BIGINT` column's range as a predicate carries it.
    fn range(column_id: u64, lower: Option<i64>, upper: Option<i64>) -> Vec<ColumnBounds> {
        let encode = |value: Option<i64>, side| {
            value.and_then(|value| encode_bound("BIGINT", side, &value.to_string(), None))
        };
        vec![ColumnBounds {
            column_id,
            lower: encode(lower, BoundSide::Low),
            upper: encode(upper, BoundSide::High),
        }]
    }

    /// The table, column, and file ids of a seeded set of ranges.
    async fn seed_ranges(catalog: &Catalog, ranges: &[(i64, i64)]) -> (u64, u64, Vec<u64>) {
        let (table, column, files) = seed_column_ranges(catalog, ranges).await;
        (
            table.get(),
            column.get(),
            files.into_iter().map(|file| file.get()).collect(),
        )
    }

    /// A commit's bound entries exclude every file whose range misses the
    /// predicate, and no file whose range meets it.
    #[tokio::test]
    async fn a_predicate_excludes_only_the_files_it_cannot_meet() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let ranges = [(0, 9), (20, 29), (40, 49)];
        let (table, column, files) = seed_ranges(&catalog, &ranges).await;

        let session = catalog.begin_read().await.unwrap();
        for (lower, upper) in [
            (Some(25), Some(100)),
            (Some(10), Some(15)),
            (None, Some(19)),
            (Some(30), None),
            (None, None),
            (Some(9), Some(40)),
        ] {
            let excluded = exclude_files(session.handle(), table, &range(column, lower, upper))
                .await
                .unwrap();
            for (file, (low, high)) in files.iter().zip(ranges) {
                let meets = lower.is_none_or(|lower| high >= lower)
                    && upper.is_none_or(|upper| low <= upper);
                assert_eq!(
                    excluded.holds(*file),
                    !meets,
                    "file {low}..{high} against {lower:?}..{upper:?}"
                );
            }
        }
        session.finish();
        catalog.close().await.unwrap();
    }

    /// A retyped column's entries are retired: text written in the old
    /// type no longer compares in the new type's order.
    #[tokio::test]
    async fn a_retyped_column_keeps_no_entry_of_the_old_type() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, column, files) = seed_ranges(&catalog, &[(0, 9)]).await;

        let session = catalog.begin_read().await.unwrap();
        let before = exclude_files(session.handle(), table, &range(column, Some(20), Some(30)))
            .await
            .unwrap();
        assert!(before.holds(files[0]));
        session.finish();

        catalog
            .commit(async |tx| {
                tx.alter_column(
                    crate::catalog::TableId::new(table),
                    crate::catalog::ColumnId::new(column),
                    crate::catalog::ColumnAlteration {
                        column_type: Some("VARCHAR".into()),
                        ..Default::default()
                    },
                )
                .await
            })
            .await
            .unwrap();

        let session = catalog.begin_read().await.unwrap();
        let after = exclude_files(session.handle(), table, &range(column, Some(20), Some(30)))
            .await
            .unwrap();
        assert_eq!(after.len(), 0);
        session.finish();
        catalog.close().await.unwrap();
    }

    /// A rewritten bound retires the entry it replaces, so the stale range
    /// excludes nothing.
    #[tokio::test]
    async fn a_changed_bound_leaves_no_entry_behind() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, column, files) = seed_ranges(&catalog, &[(0, 9)]).await;
        let file = files[0];

        catalog
            .commit_own_rows(vec![(
                Key::current(EntityKey::FileColumnStats {
                    table_id: table,
                    data_file_id: file,
                    column_id: column,
                })
                .encode(),
                Some(value::encode_value(&FileColumnStatsValue {
                    data_file_id: file,
                    table_id: table,
                    column_id: column,
                    column_size_bytes: 64,
                    min_value: Some("100".into()),
                    max_value: Some("109".into()),
                    ..FileColumnStatsValue::default()
                })),
            )])
            .await
            .unwrap();

        let session = catalog.begin_read().await.unwrap();
        let by_old_range = exclude_files(session.handle(), table, &range(column, Some(0), Some(9)))
            .await
            .unwrap();
        assert!(by_old_range.holds(file), "the moved file is out of 0..9");

        let by_new_range = exclude_files(
            session.handle(),
            table,
            &range(column, Some(100), Some(109)),
        )
        .await
        .unwrap();
        assert_eq!(by_new_range.len(), 0);
        session.finish();
        catalog.close().await.unwrap();
    }
}
