//! Staging the per-file column bound entries a scan excludes files by.
//!
//! An entry is keyed on the bound itself, so a changed bound retires one
//! entry and lands another. A bound that cannot be keyed — an unsupported
//! type, a possibly truncated highest value, a float that may hold NaN — keys
//! nothing, and the file is then never excluded on that column.

use std::collections::BTreeMap;

use super::{
    commit::{FORMAT_WITH_FILE_BOUNDS, StagedWrite},
    session::CommitSession,
};
use crate::{
    Error, MemoryReservation, Result,
    catalog::file_bounds::{BoundKey, BoundSide, stats_bound},
    store::{
        StagedBytes,
        key::{
            CurrentKey, EntityKey, EntityKind, FileBoundKind, Key, UnkeyedSide,
            current_entity_kind_prefix, file_bound_unkeyed_key,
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
        (FileBoundKind::Low, BoundSide::Low, UnkeyedSide::Low),
        (FileBoundKind::High, BoundSide::High, UnkeyedSide::High),
    ]
    .map(
        |(kind, side, unkeyed)| match stats_bound(&row, column_type, side) {
            BoundKey::Ordered(bound) => Some(kind.key(table_id, column_id, bound, data_file_id)),
            // A column that keys any file keys every one of them, so a bound
            // with no order of its own still keys the file.
            BoundKey::Unkeyed => Some(file_bound_unkeyed_key(
                unkeyed,
                table_id,
                column_id,
                data_file_id,
            )),
            BoundKey::NoEncoding => None,
        },
    ))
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
}

/// Stages the entries the statistics rows among `writes` move. A store
/// below the format holding them stages none: an older binary writing
/// statistics would leave entries standing for bounds it had replaced.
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
    if changed.is_empty()
        || read::read_format(session.handle())
            .await?
            .is_none_or(|stamp| stamp.format_version < FORMAT_WITH_FILE_BOUNDS)
    {
        return Ok(StagedBytes::default());
    }

    let mut types = ColumnTypes::of_writes(writes)?;
    let mut staged = StagedBytes::default();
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;
    use crate::{
        Catalog, CatalogOptions,
        catalog::{DataFileId, file_bounds::encode_bound},
        store::read::file_bounds::{ColumnBounds, pruned_files},
        transaction::fixtures::seed_column_ranges,
    };

    /// One `BIGINT` column's range as a predicate carries it.
    fn range(column_id: u64, lower: Option<i64>, upper: Option<i64>) -> Vec<ColumnBounds> {
        let encode = |value: Option<i64>, side| {
            value.and_then(|value| encode_bound("BIGINT", side, &value.to_string(), None).ordered())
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
            files.into_iter().map(DataFileId::get).collect(),
        )
    }

    /// A commit's bound entries read every file whose range meets the
    /// predicate, and no file whose range misses it.
    #[tokio::test]
    async fn a_predicate_reads_only_the_files_it_can_meet() {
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
            let pruned = pruned_files(session.handle(), table, &range(column, lower, upper))
                .await
                .unwrap();
            for (file, (low, high)) in files.iter().zip(ranges) {
                let meets = lower.is_none_or(|lower| high >= lower)
                    && upper.is_none_or(|upper| low <= upper);
                assert_eq!(
                    pruned.skips(*file),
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
        let before = pruned_files(session.handle(), table, &range(column, Some(20), Some(30)))
            .await
            .unwrap();
        assert!(before.skips(files[0]));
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

        // The entries now key the same text in the new type's order: the keys
        // the old type wrote are gone, and a range in the new type reaches
        // the file. Comparing a range of one type against entries of another
        // is meaningless by construction, so the old keys are checked for
        // directly rather than probed with a range.
        let session = catalog.begin_read().await.unwrap();
        for (kind, side, value) in [
            (FileBoundKind::Low, BoundSide::Low, "0"),
            (FileBoundKind::High, BoundSide::High, "9"),
        ] {
            let bound = encode_bound("BIGINT", side, value, Some(true))
                .ordered()
                .unwrap();
            let key = kind.key(table, column, bound, files[0]).encode();
            assert!(
                session.handle().get(key).await.unwrap().is_none(),
                "the {value} entry of the old type stands"
            );
        }

        let text = |value: &str, side| encode_bound("VARCHAR", side, value, Some(true)).ordered();
        let retyped = pruned_files(
            session.handle(),
            table,
            &[ColumnBounds {
                column_id: column,
                lower: text("0", BoundSide::Low),
                upper: text("9", BoundSide::High),
            }],
        )
        .await
        .unwrap();
        assert!(!retyped.skips(files[0]));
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
            .commit_own_rows_durably(vec![(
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
        let by_old_range = pruned_files(session.handle(), table, &range(column, Some(0), Some(9)))
            .await
            .unwrap();
        assert!(by_old_range.skips(file), "the moved file is out of 0..9");

        let by_new_range = pruned_files(
            session.handle(),
            table,
            &range(column, Some(100), Some(109)),
        )
        .await
        .unwrap();
        assert!(!by_new_range.skips(file), "the moved file is in 100..109");
        session.finish();
        catalog.close().await.unwrap();
    }
}
