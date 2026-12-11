//! How a handle has served its reads, for the diagnostics a slow attach
//! needs.

use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use tracing::info;

#[derive(Debug, Default)]
pub(super) struct ReadTally {
    head_reads: AtomicU64,
    /// Read transactions opened on the writer.
    read_transactions: AtomicU64,
    #[cfg(test)]
    materializations: AtomicU64,
    #[cfg(test)]
    materialize_micros: AtomicU64,
    #[cfg(test)]
    current_scans: AtomicU64,
    #[cfg(test)]
    bound_index_scans: AtomicU64,
}

impl ReadTally {
    /// Records a read that resolved the head from the store.
    pub(super) fn note_head_read(&self) {
        self.head_reads.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a read transaction opened on the writer.
    pub(super) fn note_read_transaction(&self) {
        self.read_transactions.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn read_transactions(&self) -> u64 {
        self.read_transactions.load(Ordering::Relaxed)
    }

    /// Records a scan of the `current` half of the shared record set.
    #[cfg(test)]
    pub(super) fn note_current_scan(&self) {
        self.current_scans.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn current_scans(&self) -> u64 {
        self.current_scans.load(Ordering::Relaxed)
    }

    /// Records a scan of the file bound entries behind one scan's ranges.
    #[cfg(test)]
    pub(super) fn note_bound_index_scan(&self) {
        self.bound_index_scans.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn bound_index_scans(&self) -> u64 {
        self.bound_index_scans.load(Ordering::Relaxed)
    }

    /// Records a full rebuild and reports it, with the running totals that
    /// make one attach's behaviour legible in a log.
    #[cfg(test)]
    pub(super) fn materialized(&self, elapsed: Duration) {
        let count = self.materializations.fetch_add(1, Ordering::Relaxed) + 1;
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let total = self.materialize_micros.fetch_add(micros, Ordering::Relaxed) + micros;
        info!(
            elapsed_ms = crate::telemetry::milliseconds(elapsed),
            materializations = count,
            total_ms = crate::telemetry::milliseconds(Duration::from_micros(total)),
            head_reads = self.head_reads.load(Ordering::Relaxed),
            "materialized the catalog from `current`"
        );
    }
}
