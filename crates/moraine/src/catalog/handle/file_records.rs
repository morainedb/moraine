//! A table's decoded metadata records, held whole so a later scan replays
//! them instead of walking and decoding the store again.

use std::{collections::VecDeque, ops::Range};

use futures::{StreamExt, stream};

use crate::{
    Result, TableId,
    cache::shared::Shared,
    store::{
        handle::ReadHandle,
        proto::HeadValue,
        read::{self, EntityRecord, EntityRecordKind},
    },
    transaction::operations::may_move_file_list,
};

/// The committed point a read saw: the head snapshot, and the count of
/// batches that had landed. Every batch moves the count, minting a
/// snapshot or not, so the pair moves whenever any committed state does.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadPoint {
    snapshot_id: u64,
    batch_seq: u64,
}

impl From<&HeadValue> for ReadPoint {
    fn from(head: &HeadValue) -> Self {
        Self {
            snapshot_id: head.snapshot_id,
            batch_seq: head.batch_seq,
        }
    }
}

/// Every record of one kind a table had at one read point, live and
/// ended, in the order a store cursor yields them — or, for a table with
/// more of them than the cache can hold, the finding that said so.
pub(crate) struct FileRecords {
    built_at: ReadPoint,
    bytes: u64,
    records: Option<Vec<EntityRecord>>,
    /// Where each column's records sit, in the order they are held. A kind
    /// whose records carry no column has none.
    columns: Vec<(u64, Range<usize>)>,
}

impl FileRecords {
    /// `records` as the whole of one kind, read at `built_at` and
    /// estimated by their reader at `bytes`.
    pub(crate) fn new(built_at: ReadPoint, bytes: u64, records: Vec<EntityRecord>) -> Self {
        let columns = column_runs(&records);
        Self {
            built_at,
            bytes,
            records: Some(records),
            columns,
        }
    }

    /// The stretches of the held records a scan naming `columns` replays,
    /// in the order it yields them. An empty scope, or a kind whose records
    /// carry no column, replays the records whole.
    pub(crate) fn slices(&self, columns: &[u64]) -> VecDeque<Range<usize>> {
        let held = self.records.as_deref().unwrap_or_default();
        if columns.is_empty() || self.columns.is_empty() {
            return (!held.is_empty())
                .then_some(0..held.len())
                .into_iter()
                .collect();
        }
        self.columns
            .iter()
            .filter(|(column_id, _)| columns.binary_search(column_id).is_ok())
            .map(|(_, run)| run.clone())
            .collect()
    }

    /// A table whose records outgrew the allowance when a scan at
    /// `built_at` collected them.
    pub(crate) fn outgrew_the_allowance(built_at: ReadPoint) -> Self {
        Self {
            built_at,
            bytes: 0,
            records: None,
            columns: Vec::new(),
        }
    }

    /// The records, or `None` for a table with too many to hold.
    pub(crate) fn records(&self) -> Option<&[EntityRecord]> {
        self.records.as_deref()
    }

    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.bytes
    }
}

/// Each column's stretch of `records`, which are held in key order: one
/// column's live records are one stretch and its ended ones another.
fn column_runs(records: &[EntityRecord]) -> Vec<(u64, Range<usize>)> {
    let mut runs: Vec<(u64, Range<usize>)> = Vec::new();
    for (index, record) in records.iter().enumerate() {
        let Some(column_id) = record.column() else {
            return Vec::new();
        };
        match runs.last_mut() {
            Some((last, run)) if *last == column_id && run.end == index => run.end = index + 1,
            _ => runs.push((column_id, index..index + 1)),
        }
    }
    runs
}

/// What a held list weighs beyond its records.
fn sharing_bytes() -> u64 {
    u64::try_from(Shared::<FileRecords>::overhead()).unwrap_or(u64::MAX)
}

/// Whether the catalog holds a decoded list for `kind`.
pub(crate) const fn holds_decoded_list(kind: EntityRecordKind) -> bool {
    matches!(
        kind,
        EntityRecordKind::File | EntityRecordKind::DeleteFile | EntityRecordKind::FileColumnStats
    )
}

/// The most snapshots a reader walks before rebuilding instead.
const MAX_SNAPSHOT_WALK: u64 = 64;

/// How many of those snapshots a walk reads at once.
const MAX_SNAPSHOT_WALK_CONCURRENCY: usize = 16;

/// Whether a list read at `built` is still every record `table` has at
/// `head`.
async fn still_stands(
    handle: ReadHandle<'_>,
    built: ReadPoint,
    head: ReadPoint,
    table: TableId,
) -> Result<bool> {
    // A list read past this reader's head would show it records its own
    // read point cannot see.
    let Some(minted) = head.snapshot_id.checked_sub(built.snapshot_id) else {
        return Ok(false);
    };
    if minted > MAX_SNAPSHOT_WALK {
        return Ok(false);
    }

    // A batch count that outruns the snapshots it minted holds a batch
    // that recorded no changes: maintenance, which can have taken ended
    // records the list still holds.
    if head.batch_seq.checked_sub(built.batch_seq) != Some(minted) {
        return Ok(false);
    }

    // Order does not matter: one snapshot naming the table takes the
    // list however many others do not.
    let mut gap = std::pin::pin!(
        stream::iter(
            (built.snapshot_id.saturating_add(1)..=head.snapshot_id)
                .map(|snapshot_id| read::read_snapshot(handle, snapshot_id)),
        )
        .buffer_unordered(MAX_SNAPSHOT_WALK_CONCURRENCY)
    );
    while let Some(snapshot) = gap.next().await {
        // An expired snapshot takes the records it ended with it, so what
        // the list holds is no longer what the store would yield.
        let Some(snapshot) = snapshot? else {
            return Ok(false);
        };
        if may_move_file_list(&snapshot.changes_made, table.get()) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl super::ReadOnlyCatalog {
    /// `table`'s decoded `kind` records when a held list is still every
    /// one of them at `head`, counted as a file-list hit or miss either
    /// way.
    ///
    /// # Errors
    /// Returns an error if a snapshot between the two read points cannot
    /// be read.
    pub(crate) async fn file_records(
        &self,
        handle: ReadHandle<'_>,
        table: TableId,
        kind: EntityRecordKind,
        head: ReadPoint,
    ) -> Result<Option<Shared<FileRecords>>> {
        let list = match self.retained.file_records(table, kind) {
            Some(list) if still_stands(handle, list.built_at, head, table).await? => Some(list),
            _ => None,
        };
        // A remembered refusal is not a hit: the scan reads the store
        // out, it just does not collect what it reads.
        self.cache
            .record_file_list(list.as_ref().is_some_and(|list| list.records().is_some()));
        Ok(list)
    }

    /// Holds `records` as the whole of `table`'s `kind`, at the read
    /// point they carry. A reader that took the former list keeps
    /// reading it.
    pub(crate) fn install_file_records(
        &self,
        table: TableId,
        kind: EntityRecordKind,
        records: FileRecords,
    ) {
        let bytes = usize::try_from(records.estimated_bytes().saturating_add(sharing_bytes()))
            .unwrap_or(usize::MAX);
        self.retained
            .put_file_records(table, kind, Shared::new(records), bytes);
    }

    /// Holds decoded lookups within `capacity` bytes, so a test can set
    /// what they refuse.
    #[cfg(test)]
    pub(crate) fn hold_lookups_within(&self, capacity: usize) {
        self.retained.hold_within(capacity);
    }

    /// The most a held list's records may measure, so a scan filling one
    /// stops before it builds what the cache would refuse.
    pub(crate) fn file_records_allowance(&self) -> u64 {
        self.retained
            .file_records_allowance()
            .saturating_sub(sharing_bytes())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::store::proto::{DataFileValue, FileColumnStatsValue};

    fn stats(column_id: u64, data_file_id: u64) -> EntityRecord {
        EntityRecord::FileColumnStats(Arc::new(FileColumnStatsValue {
            table_id: 1,
            column_id,
            data_file_id,
            ..Default::default()
        }))
    }

    /// Records held in key order give one stretch per column per version
    /// range, and a scan naming columns replays those stretches alone.
    #[test]
    fn a_held_list_slices_into_the_columns_a_scan_names() {
        let records = vec![
            stats(2, 1),
            stats(2, 2),
            stats(5, 1),
            stats(5, 2),
            stats(9, 1),
            // A column's ended records are a stretch of their own.
            stats(2, 1),
        ];
        let held = FileRecords::new(
            ReadPoint {
                snapshot_id: 0,
                batch_seq: 0,
            },
            0,
            records,
        );

        assert_eq!(held.slices(&[2]), vec![0..2, 5..6]);
        assert_eq!(held.slices(&[5, 9]), vec![2..4, 4..5]);
        assert_eq!(held.slices(&[7]), VecDeque::new());
        assert_eq!(held.slices(&[]), vec![0..6]);
    }

    /// A kind whose records carry no column is replayed whole, however a
    /// scan names its columns.
    #[test]
    fn a_held_list_of_files_has_no_column_stretches() {
        let held = FileRecords::new(
            ReadPoint {
                snapshot_id: 0,
                batch_seq: 0,
            },
            0,
            vec![EntityRecord::File(Arc::new(DataFileValue::default()))],
        );
        assert_eq!(held.slices(&[2]), vec![0..1]);
        assert_eq!(held.slices(&[]), vec![0..1]);
    }

    /// A table whose records outgrew the allowance has no stretches to
    /// replay, holding no records at all.
    #[test]
    fn a_list_that_outgrew_the_allowance_slices_into_nothing() {
        let held = FileRecords::outgrew_the_allowance(ReadPoint {
            snapshot_id: 0,
            batch_seq: 0,
        });
        assert_eq!(held.slices(&[2]), VecDeque::new());
        assert_eq!(held.slices(&[]), VecDeque::new());
    }
}
