//! The data files one column's bounds put outside a predicate's range.

use std::collections::BTreeSet;

use slatedb::ByteRangeBounds;

use crate::{
    error::Result,
    memory::MemoryReservation,
    store::{
        handle::{ReadHandle, ScanShape},
        index_encoding::CanonicalKey,
        key::{
            FileBoundKind, file_bound_column_prefix, file_bound_file_id, file_bound_suffix,
            increment_prefix,
        },
    },
};

/// Working memory one excluded file id holds: the set's node and its id.
const FILE_BYTES: u64 = 4 * size_of::<u64>() as u64;

/// The data files a scan may skip, and the working memory the set holds.
pub(crate) struct ExcludedFiles {
    files: BTreeSet<u64>,
    memory: MemoryReservation,
}

impl ExcludedFiles {
    fn new() -> Result<Self> {
        Ok(Self {
            files: BTreeSet::new(),
            memory: MemoryReservation::reserve(0)?,
        })
    }

    fn insert(&mut self, data_file_id: u64) -> Result<()> {
        if self.files.insert(data_file_id) {
            self.memory
                .resize(self.files.len() as u64 * FILE_BYTES)
                .inspect_err(|_| {
                    self.files.remove(&data_file_id);
                })?;
        }
        Ok(())
    }

    /// Whether this file holds no row the predicate can match.
    pub(crate) fn holds(&self, data_file_id: u64) -> bool {
        self.files.contains(&data_file_id)
    }

    /// How many files are excluded.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.files.len()
    }

    /// Whether no file is excluded, so no scan need consult the set.
    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }
}

/// One column's canonical bound pair as a predicate carries it. An absent
/// side is unbounded and excludes nothing.
pub(crate) struct ColumnBounds {
    pub(crate) column_id: u64,
    pub(crate) lower: Option<CanonicalKey>,
    pub(crate) upper: Option<CanonicalKey>,
}

/// Every file of `table_id` that no `columns` predicate can match: one
/// whose highest value on a column is below that column's lower bound, or
/// whose lowest value is above its upper bound. Predicates hold together,
/// so one column excluding a file is enough. A file whose bound was never
/// written is never excluded.
pub(crate) async fn exclude_files(
    handle: ReadHandle<'_>,
    table_id: u64,
    columns: &[ColumnBounds],
) -> Result<ExcludedFiles> {
    let mut excluded = ExcludedFiles::new()?;

    for column in columns {
        let column_id = column.column_id;
        if let Some(lower) = &column.lower {
            let prefix = file_bound_column_prefix(FileBoundKind::High, table_id, column_id);
            let end = file_bound_suffix(FileBoundKind::High, table_id, column_id, lower);
            collect(handle, &mut excluded, prefix, ..end).await?;
        }

        if let Some(upper) = &column.upper {
            let prefix = file_bound_column_prefix(FileBoundKind::Low, table_id, column_id);
            let at = file_bound_suffix(FileBoundKind::Low, table_id, column_id, upper);
            // Every entry carrying the bound itself extends that suffix, so
            // the incremented copy starts at the first file above it.
            if let Some(start) = increment_prefix(at) {
                collect(handle, &mut excluded, prefix, start..).await?;
            }
        }
    }

    Ok(excluded)
}

async fn collect<R>(
    handle: ReadHandle<'_>,
    excluded: &mut ExcludedFiles,
    prefix: Vec<u8>,
    range: R,
) -> Result<()>
where
    R: ByteRangeBounds + Send,
{
    let mut entries = handle
        .scan_prefix(prefix, range, ScanShape::bounded().retain())
        .await?;
    while let Some(entry) = entries.next().await? {
        if let Some(data_file_id) = file_bound_file_id(&entry.key) {
            excluded.insert(data_file_id)?;
        }
    }
    Ok(())
}
