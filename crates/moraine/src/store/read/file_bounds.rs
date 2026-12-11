//! The data files a predicate's ranges admit, from the recorded bounds.

use std::{collections::BTreeSet, ops::Bound};

use crate::{
    error::Result,
    memory::MemoryReservation,
    store::{
        handle::{ReadHandle, ScanIterator, ScanShape},
        index_encoding::CanonicalKey,
        key::{
            FileBoundKind, UnkeyedSide, file_bound_column_prefix, file_bound_file_id,
            file_bound_suffix, file_bound_unkeyed_prefix, increment_prefix,
        },
    },
};

/// Working memory one file id holds: the set's node and its id.
const FILE_BYTES: u64 = 4 * size_of::<u64>() as u64;

/// Entries a scan reads of the longer side before taking the shorter one
/// alone. Small enough to cost little beside the shorter side, large enough
/// that both sides of a modest column are read out and their intersection is
/// exact.
const INTERSECT_BUDGET: usize = 256;

/// File ids one allowance update covers, so a large set does not charge the
/// budget once per file.
const CHARGE_BLOCK: u64 = 64;

/// The bytes a set of `files` ids is charged, rounded up to a block.
fn charge_for(files: usize) -> u64 {
    (files as u64)
        .div_ceil(CHARGE_BLOCK)
        .saturating_mul(CHARGE_BLOCK)
        .saturating_mul(FILE_BYTES)
}

/// The data files a scan reads, where any column's range narrowed them.
pub(crate) struct PrunedFiles {
    /// `None` where no range narrowed the scan, which then reads every file.
    kept: Option<BTreeSet<u64>>,
    /// `None` once a cache holds the set and accounts for its bytes instead.
    memory: Option<MemoryReservation>,
}

impl PrunedFiles {
    /// Reads every file.
    fn unpruned() -> Self {
        Self {
            kept: None,
            memory: None,
        }
    }

    /// Whether this file holds no row the ranges can match.
    pub(crate) fn skips(&self, data_file_id: u64) -> bool {
        self.kept
            .as_ref()
            .is_some_and(|kept| !kept.contains(&data_file_id))
    }

    /// Whether any range narrowed the scan, so a cursor need consult it.
    pub(crate) fn prunes(&self) -> bool {
        self.kept.is_some()
    }

    /// The files the scan reads, where a range narrowed it.
    pub(crate) fn admitted(&self) -> usize {
        self.kept.as_ref().map_or(0, BTreeSet::len)
    }

    /// Releases the working-memory charge, for a cache that accounts for the
    /// set itself.
    pub(crate) fn release_charge(&mut self) {
        self.memory = None;
    }

    /// Bytes the set occupies.
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.admitted() as u64 * FILE_BYTES
    }

    /// Narrows to the files `admitted` holds too. Predicates hold together,
    /// so each column's range narrows what the ones before it left.
    fn narrow(&mut self, admitted: BTreeSet<u64>) -> Result<()> {
        let kept = match self.kept.take() {
            Some(kept) => admitted.intersection(&kept).copied().collect(),
            None => admitted,
        };
        let mut memory = match self.memory.take() {
            Some(memory) => memory,
            None => MemoryReservation::reserve(0)?,
        };
        memory.resize(charge_for(kept.len()))?;
        self.memory = Some(memory);
        self.kept = Some(kept);
        Ok(())
    }
}

/// One column's canonical bound pair as a predicate carries it. An absent
/// side is unbounded and admits every file.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct ColumnBounds {
    pub(crate) column_id: u64,
    pub(crate) lower: Option<CanonicalKey>,
    pub(crate) upper: Option<CanonicalKey>,
}

/// Bytes a probe of `columns` holds, which a cache keyed by one is charged
/// for alongside the set it admitted: a bound runs to the canonical key
/// limit, and a predicate names as many columns as the scan filters on.
pub(crate) fn probe_bytes(columns: &[ColumnBounds]) -> u64 {
    let bound =
        |side: &Option<CanonicalKey>| side.as_ref().map_or(0, CanonicalKey::retained_bytes) as u64;

    columns.iter().fold(0, |total, column| {
        total
            .saturating_add(size_of::<ColumnBounds>() as u64)
            .saturating_add(bound(&column.lower))
            .saturating_add(bound(&column.upper))
    })
}

/// Every file of `table_id` that some `columns` predicate can match: one
/// whose lowest value does not exceed that column's upper bound, or whose
/// highest value reaches its lower bound. A file with no keyable bound of
/// the side read is admitted, so no range drops a record a scan would have
/// matched.
pub(crate) async fn pruned_files(
    handle: ReadHandle<'_>,
    table_id: u64,
    columns: &[ColumnBounds],
) -> Result<PrunedFiles> {
    let mut pruned = PrunedFiles::unpruned();

    for column in columns {
        if let Some(admitted) = admitted_files(handle, table_id, column).await? {
            pruned.narrow(admitted)?;
        }
    }

    Ok(pruned)
}

/// The files one column's range admits, or `None` where it admits every
/// one: a range with neither side narrows nothing.
async fn admitted_files(
    handle: ReadHandle<'_>,
    table_id: u64,
    column: &ColumnBounds,
) -> Result<Option<BTreeSet<u64>>> {
    let column_id = column.column_id;
    let low = column
        .upper
        .as_ref()
        .map(|upper| Side::low(table_id, column_id, upper));
    let high = column
        .lower
        .as_ref()
        .map(|lower| Side::high(table_id, column_id, lower));

    match (low, high) {
        (None, None) => Ok(None),
        (Some(side), None) | (None, Some(side)) => {
            let mut reader = SideReader::open(handle, side).await?;
            while !reader.finished() {
                reader.step().await?;
            }
            Ok(Some(reader.into_files()))
        }
        // Matching needs both sides, so their intersection is exactly the
        // files that can match and either one alone is a superset of it.
        // Reading them in step takes the intersection where both are small
        // and the smaller alone where the other runs long, so the work is a
        // small multiple of the smaller side either way.
        (Some(low), Some(high)) => {
            let mut low = SideReader::open(handle, low).await?;
            let mut high = SideReader::open(handle, high).await?;
            loop {
                if !low.finished() {
                    low.step().await?;
                }
                if !high.finished() {
                    high.step().await?;
                }
                match (low.finished(), high.finished()) {
                    (true, true) => return Ok(Some(low.intersect(&high))),
                    (true, false) if high.admitted() > low.budget() => {
                        return Ok(Some(low.into_files()));
                    }
                    (false, true) if low.admitted() > high.budget() => {
                        return Ok(Some(high.into_files()));
                    }
                    _ => {}
                }
            }
        }
    }
}

/// The two ranges one side of a predicate reads: the ordered entries its
/// bound admits, and the files recording no keyable bound of that side.
struct Side {
    ordered_prefix: Vec<u8>,
    ordered_range: (Bound<Vec<u8>>, Bound<Vec<u8>>),
    unkeyed_prefix: Vec<u8>,
}

impl Side {
    /// The files whose lowest value does not exceed `upper`.
    fn low(table_id: u64, column_id: u64, upper: &CanonicalKey) -> Self {
        let at = file_bound_suffix(FileBoundKind::Low, table_id, column_id, upper);
        // Every entry carrying the bound itself extends that suffix, so the
        // incremented copy is the first key above them all.
        let end = increment_prefix(at).map_or(Bound::Unbounded, Bound::Excluded);
        Self {
            ordered_prefix: file_bound_column_prefix(FileBoundKind::Low, table_id, column_id),
            ordered_range: (Bound::Unbounded, end),
            unkeyed_prefix: file_bound_unkeyed_prefix(UnkeyedSide::Low, table_id, column_id),
        }
    }

    /// The files whose highest value reaches `lower`.
    fn high(table_id: u64, column_id: u64, lower: &CanonicalKey) -> Self {
        let at = file_bound_suffix(FileBoundKind::High, table_id, column_id, lower);
        Self {
            ordered_prefix: file_bound_column_prefix(FileBoundKind::High, table_id, column_id),
            ordered_range: (Bound::Included(at), Bound::Unbounded),
            unkeyed_prefix: file_bound_unkeyed_prefix(UnkeyedSide::High, table_id, column_id),
        }
    }
}

/// One side read an entry at a time, so two sides can be read in step and
/// the shorter taken.
struct SideReader {
    ordered: ScanIterator,
    unkeyed: ScanIterator,
    ordered_finished: bool,
    finished: bool,
    files: BTreeSet<u64>,
    memory: MemoryReservation,
}

impl SideReader {
    async fn open(handle: ReadHandle<'_>, side: Side) -> Result<Self> {
        let ordered = handle
            .scan_prefix(
                side.ordered_prefix,
                side.ordered_range,
                ScanShape::bounded().retain(),
            )
            .await?;
        let unkeyed = handle
            .scan_prefix(side.unkeyed_prefix, .., ScanShape::bounded().retain())
            .await?;
        Ok(Self {
            ordered,
            unkeyed,
            ordered_finished: false,
            finished: false,
            files: BTreeSet::new(),
            memory: MemoryReservation::reserve(0)?,
        })
    }

    /// Whether every entry of both ranges has been read.
    fn finished(&self) -> bool {
        self.finished
    }

    /// Reads one more entry, finishing once both ranges are exhausted.
    async fn step(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        if !self.ordered_finished {
            match self.ordered.next().await? {
                Some(entry) => return self.admit(&entry.key),
                None => self.ordered_finished = true,
            }
        }
        if let Some(entry) = self.unkeyed.next().await? {
            return self.admit(&entry.key);
        }
        self.finished = true;
        Ok(())
    }

    fn admit(&mut self, key: &[u8]) -> Result<()> {
        let Some(data_file_id) = file_bound_file_id(key) else {
            return Ok(());
        };
        if !self.files.insert(data_file_id) {
            return Ok(());
        }
        let charge = charge_for(self.files.len());
        if charge > self.memory.bytes() {
            let admitted = self.memory.resize(charge);
            if admitted.is_err() {
                self.files.remove(&data_file_id);
            }
            return admitted;
        }
        Ok(())
    }

    /// How many files this side has admitted so far.
    fn admitted(&self) -> usize {
        self.files.len()
    }

    /// How far the other side may run before this one answers alone.
    fn budget(&self) -> usize {
        self.admitted().max(INTERSECT_BUDGET)
    }

    /// The files both sides admit, which is exactly those that can match.
    fn intersect(&self, other: &Self) -> BTreeSet<u64> {
        self.files.intersection(&other.files).copied().collect()
    }

    fn into_files(self) -> BTreeSet<u64> {
        self.files
    }
}
