//! What the caches have served and what the object stores were asked,
//! as SlateDB reports it through its metrics recorder: one set of counters
//! per store and one for the process.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use slatedb::db_cache::stats;
use slatedb_common::metrics::{CounterFn, GaugeFn, HistogramFn, MetricsRecorder, UpDownCounterFn};

/// What the cache has served, by tier. [`cache_tally`] reports the
/// process's;
/// [`ReadOnlyCatalog::cache_tally`](crate::ReadOnlyCatalog::cache_tally)
/// one attach's.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheTally {
    /// Filter, index, and stats lookups the meta slot served.
    pub metadata_hits: u64,
    /// Metadata lookups not served by either cache tier.
    pub metadata_misses: u64,
    /// Data-block lookups the block slot served, from either tier.
    pub block_hits: u64,
    /// Data-block misses. Adjacent misses may share an object-store request.
    pub block_misses: u64,
    /// Of `metadata_hits`, those the disk tier served after the memory
    /// tier missed; the rest were resident in memory. Zero without a disk
    /// tier.
    pub metadata_disk_hits: u64,
    /// As [`metadata_disk_hits`](Self::metadata_disk_hits), for data blocks.
    pub block_disk_hits: u64,
    /// Table-scoped metadata scans replayed from a decoded file list the
    /// catalog cache held.
    pub file_list_hits: u64,
    /// Table-scoped metadata scans that walked the store because no
    /// decoded file list stood for them.
    pub file_list_misses: u64,
    /// Data files a scan read because one column's recorded bounds put them
    /// inside a pushed-down range, summed over scans: reading a table's file
    /// list opens one scan for the files and one for the statistics, and
    /// each admits the same files. A range that narrows nothing counts none.
    pub files_admitted: u64,
    /// Lookups the cache itself failed, which read through rather than
    /// failing the caller.
    pub errors: u64,
}

/// Current size and pressure of the process-shared caches. The disk figure
/// is a configured capacity, not live occupancy.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheStatus {
    /// Stores currently attached through the shared cache; each one's
    /// share of the block capacity is the whole divided by this.
    pub attached_stores: u64,
    /// Memory reserved for decoded SlateDB filters, indexes, and stats.
    pub metadata_capacity_bytes: u64,
    /// Memory currently occupied by those entries.
    pub metadata_occupancy_bytes: u64,
    /// Metadata entries evicted from memory since the cache was built.
    pub metadata_evictions: u64,
    /// Memory reserved for SlateDB data blocks.
    pub block_capacity_bytes: u64,
    /// Memory currently occupied by SlateDB data blocks.
    pub block_occupancy_bytes: u64,
    /// Data-block entries evicted from memory since the cache was built.
    pub block_evictions: u64,
    /// Disk capacity configured for data blocks, or `None` without a disk tier.
    pub block_disk_capacity_bytes: Option<u64>,
    /// Memory reserved for parsed Parquet metadata.
    pub parquet_metadata_capacity_bytes: u64,
    /// Memory currently occupied by parsed Parquet metadata.
    pub parquet_metadata_occupancy_bytes: u64,
    /// Parsed Parquet metadata entries evicted since the cache was built.
    pub parquet_metadata_evictions: u64,
    /// Memory reserved for process-wide lookup directories and revision
    /// results.
    pub lookup_capacity_bytes: u64,
    /// Estimated retained lookup bytes, including containers and admitted
    /// values still held by readers after eviction.
    pub lookup_occupancy_bytes: u64,
    /// The row summaries resident within the Parquet allowance, by shape.
    pub row_summaries: RowSummaryOccupancy,
}

/// Logical memory Moraine can attribute without sampling process RSS.
/// Cache occupancy is process-wide; the other fields belong to one catalog.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryTally {
    /// SlateDB's current WAL-plus-memtable bytes for this catalog.
    pub slatedb_unflushed_bytes: u64,
    /// Estimated bytes in decoded catalog state, row directories, and scoped
    /// probes.
    pub projection_bytes: u64,
    /// Process-wide decoded SlateDB metadata cache occupancy.
    pub cache_metadata_bytes: u64,
    /// Process-wide SlateDB data-block cache occupancy.
    pub cache_block_bytes: u64,
    /// Process-wide parsed Parquet metadata occupancy.
    pub parquet_metadata_bytes: u64,
    /// Equality-index entries derived by the last commit.
    pub last_commit_index_entries: u64,
    /// Encoded key and value bytes in the last commit's batch.
    pub last_commit_staged_bytes: u64,
}

/// Resident file row-id summaries by shape, and their bytes together; the
/// summary share of `parquet_metadata_occupancy_bytes`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RowSummaryOccupancy {
    /// Summaries held as one dense range.
    pub range: u64,
    /// Summaries held as a compressed bitmap.
    pub roaring: u64,
    /// Summaries held as sorted row ids.
    pub sorted: u64,
    /// Estimated resident bytes across all three.
    pub bytes: u64,
}

/// Object-store calls reported by SlateDB for one catalog, including its
/// retries. Client-internal retries and caches are not visible here. WAL
/// objects land in the `main_*` fields while the WAL shares the main store.
/// Durations sum completed request latency, so concurrent requests can exceed
/// wall-clock time. Head probes and listings are counted apart from the
/// reads that return bytes; listings stream, so they carry no duration.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectStoreTally {
    /// Reads from the main store.
    pub main_gets: u64,
    /// Time spent in completed main-store reads.
    pub main_get_duration: Duration,
    /// Writes to the main store.
    pub main_puts: u64,
    /// Time spent in completed main-store writes.
    pub main_put_duration: Duration,
    /// Deletes from the main store.
    pub main_deletes: u64,
    /// Time spent in completed main-store deletes.
    pub main_delete_duration: Duration,
    /// Reads from the WAL store.
    pub wal_gets: u64,
    /// Time spent in completed WAL-store reads.
    pub wal_get_duration: Duration,
    /// Writes to the WAL store.
    pub wal_puts: u64,
    /// Time spent in completed WAL-store writes.
    pub wal_put_duration: Duration,
    /// Deletes from the WAL store.
    pub wal_deletes: u64,
    /// Time spent in completed WAL-store deletes.
    pub wal_delete_duration: Duration,
    /// Failed request attempts across both stores, including errors SlateDB
    /// handles internally such as missing-object probes.
    pub errors: u64,
    /// Head probes of the main store: existence checks that return no bytes.
    pub main_heads: u64,
    /// Time spent in completed main-store head probes.
    pub main_head_duration: Duration,
    /// Listings of the main store.
    pub main_lists: u64,
    /// Head probes of the WAL store.
    pub wal_heads: u64,
    /// Time spent in completed WAL-store head probes.
    pub wal_head_duration: Duration,
    /// Listings of the WAL store.
    pub wal_lists: u64,
    /// Byte ranges read from the data store: Parquet footers, row-id
    /// columns, delete files, and scoped reads. A store may coalesce
    /// adjacent ranges into fewer requests.
    pub data_gets: u64,
    /// Bytes those reads returned.
    pub data_bytes: u64,
    /// Rounds the commit store behind this handle won. An unadopted log is
    /// adopted by a writer opened for it and let go, so no handle counts
    /// that round. Zero without a commit-log provider, and zero for a
    /// provider whose log cannot be raced.
    pub slots_won: u64,
    /// Rounds a peer's slot beat this process to the sequence. One commit
    /// can take several rounds, so these count rounds, not commits or
    /// requests.
    pub races_lost: u64,
}

impl CacheTally {
    #[cfg(test)]
    pub(crate) fn since(self, before: Self) -> Self {
        Self {
            metadata_hits: self.metadata_hits.saturating_sub(before.metadata_hits),
            metadata_misses: self.metadata_misses.saturating_sub(before.metadata_misses),
            block_hits: self.block_hits.saturating_sub(before.block_hits),
            block_misses: self.block_misses.saturating_sub(before.block_misses),
            metadata_disk_hits: self
                .metadata_disk_hits
                .saturating_sub(before.metadata_disk_hits),
            block_disk_hits: self.block_disk_hits.saturating_sub(before.block_disk_hits),
            file_list_hits: self.file_list_hits.saturating_sub(before.file_list_hits),
            file_list_misses: self
                .file_list_misses
                .saturating_sub(before.file_list_misses),
            files_admitted: self.files_admitted.saturating_sub(before.files_admitted),
            errors: self.errors.saturating_sub(before.errors),
        }
    }

    /// The share of metadata lookups the cache served, `None` before it
    /// has served any.
    #[must_use]
    pub fn metadata_hit_rate(&self) -> Option<f64> {
        rate(self.metadata_hits, self.metadata_misses)
    }

    /// As [`metadata_hit_rate`](Self::metadata_hit_rate), for data blocks.
    #[must_use]
    pub fn block_hit_rate(&self) -> Option<f64> {
        rate(self.block_hits, self.block_misses)
    }
}

impl ObjectStoreTally {
    #[cfg(test)]
    pub(crate) fn since(self, before: Self) -> Self {
        Self {
            main_gets: self.main_gets.saturating_sub(before.main_gets),
            main_get_duration: self
                .main_get_duration
                .saturating_sub(before.main_get_duration),
            main_puts: self.main_puts.saturating_sub(before.main_puts),
            main_put_duration: self
                .main_put_duration
                .saturating_sub(before.main_put_duration),
            main_deletes: self.main_deletes.saturating_sub(before.main_deletes),
            main_delete_duration: self
                .main_delete_duration
                .saturating_sub(before.main_delete_duration),
            wal_gets: self.wal_gets.saturating_sub(before.wal_gets),
            wal_get_duration: self
                .wal_get_duration
                .saturating_sub(before.wal_get_duration),
            wal_puts: self.wal_puts.saturating_sub(before.wal_puts),
            wal_put_duration: self
                .wal_put_duration
                .saturating_sub(before.wal_put_duration),
            wal_deletes: self.wal_deletes.saturating_sub(before.wal_deletes),
            wal_delete_duration: self
                .wal_delete_duration
                .saturating_sub(before.wal_delete_duration),
            errors: self.errors.saturating_sub(before.errors),
            main_heads: self.main_heads.saturating_sub(before.main_heads),
            main_head_duration: self
                .main_head_duration
                .saturating_sub(before.main_head_duration),
            main_lists: self.main_lists.saturating_sub(before.main_lists),
            wal_heads: self.wal_heads.saturating_sub(before.wal_heads),
            wal_head_duration: self
                .wal_head_duration
                .saturating_sub(before.wal_head_duration),
            wal_lists: self.wal_lists.saturating_sub(before.wal_lists),
            data_gets: self.data_gets.saturating_sub(before.data_gets),
            data_bytes: self.data_bytes.saturating_sub(before.data_bytes),
            slots_won: self.slots_won.saturating_sub(before.slots_won),
            races_lost: self.races_lost.saturating_sub(before.races_lost),
        }
    }

    /// The share of resolved commit-log rounds a peer won, `None` before
    /// any round resolved. A rate that stays high is mechanical contention
    /// rather than overlapping change sets.
    #[must_use]
    pub fn lost_race_rate(&self) -> Option<f64> {
        rate(self.races_lost, self.slots_won)
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a hit rate is a ratio; f64 holds counts far past any real one exactly"
)]
fn rate(hits: u64, misses: u64) -> Option<f64> {
    let total = hits.checked_add(misses).filter(|total| *total > 0)?;
    Some(hits as f64 / total as f64)
}

/// The counters SlateDB increments as the cache serves; one set per store
/// and one for the process.
#[derive(Debug, Default)]
pub(crate) struct CacheCounters {
    slatedb_unflushed_bytes: AtomicU64,
    last_commit_memory: std::sync::RwLock<(u64, u64)>,
    metadata_hits: AtomicU64,
    metadata_misses: AtomicU64,
    block_hits: AtomicU64,
    block_misses: AtomicU64,
    metadata_disk_hits: AtomicU64,
    block_disk_hits: AtomicU64,
    file_list_hits: AtomicU64,
    file_list_misses: AtomicU64,
    files_admitted: AtomicU64,
    errors: AtomicU64,
    main_gets: AtomicU64,
    main_get_nanoseconds: AtomicU64,
    main_puts: AtomicU64,
    main_put_nanoseconds: AtomicU64,
    main_deletes: AtomicU64,
    main_delete_nanoseconds: AtomicU64,
    wal_gets: AtomicU64,
    wal_get_nanoseconds: AtomicU64,
    wal_puts: AtomicU64,
    wal_put_nanoseconds: AtomicU64,
    wal_deletes: AtomicU64,
    wal_delete_nanoseconds: AtomicU64,
    main_heads: AtomicU64,
    main_head_nanoseconds: AtomicU64,
    main_lists: AtomicU64,
    wal_heads: AtomicU64,
    wal_head_nanoseconds: AtomicU64,
    wal_lists: AtomicU64,
    object_store_errors: AtomicU64,
}

impl CacheCounters {
    pub(crate) fn slatedb_unflushed_bytes(&self) -> u64 {
        self.slatedb_unflushed_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn record_commit(&self, index_entries: u64, staged_bytes: u64) {
        *self
            .last_commit_memory
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = (index_entries, staged_bytes);
    }

    pub(crate) fn last_commit_memory(&self) -> (u64, u64) {
        *self
            .last_commit_memory
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Counts one lookup the disk tier served after the memory tier missed.
    pub(crate) fn record_disk_hit(&self, metadata: bool) {
        if metadata {
            &self.metadata_disk_hits
        } else {
            &self.block_disk_hits
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one table-scoped metadata scan against the decoded file
    /// list it either replayed or had to rebuild, for this store and the
    /// process.
    pub(crate) fn record_file_list(&self, hit: bool) {
        for counters in [self, COUNTERS.as_ref()] {
            if hit {
                &counters.file_list_hits
            } else {
                &counters.file_list_misses
            }
            .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Counts the data files one scan's pushed-down ranges admitted, for
    /// this store and the process.
    pub(crate) fn record_files_admitted(&self, files: u64) {
        for counters in [self, COUNTERS.as_ref()] {
            counters.files_admitted.fetch_add(files, Ordering::Relaxed);
        }
    }

    pub(crate) fn tally(&self) -> CacheTally {
        CacheTally {
            metadata_hits: self.metadata_hits.load(Ordering::Relaxed),
            metadata_misses: self.metadata_misses.load(Ordering::Relaxed),
            block_hits: self.block_hits.load(Ordering::Relaxed),
            block_misses: self.block_misses.load(Ordering::Relaxed),
            metadata_disk_hits: self.metadata_disk_hits.load(Ordering::Relaxed),
            block_disk_hits: self.block_disk_hits.load(Ordering::Relaxed),
            file_list_hits: self.file_list_hits.load(Ordering::Relaxed),
            file_list_misses: self.file_list_misses.load(Ordering::Relaxed),
            files_admitted: self.files_admitted.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn object_store_tally(&self) -> ObjectStoreTally {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let duration = |counter: &AtomicU64| Duration::from_nanos(load(counter));

        ObjectStoreTally {
            main_gets: load(&self.main_gets),
            main_get_duration: duration(&self.main_get_nanoseconds),
            main_puts: load(&self.main_puts),
            main_put_duration: duration(&self.main_put_nanoseconds),
            main_deletes: load(&self.main_deletes),
            main_delete_duration: duration(&self.main_delete_nanoseconds),
            wal_gets: load(&self.wal_gets),
            wal_get_duration: duration(&self.wal_get_nanoseconds),
            wal_puts: load(&self.wal_puts),
            wal_put_duration: duration(&self.wal_put_nanoseconds),
            wal_deletes: load(&self.wal_deletes),
            wal_delete_duration: duration(&self.wal_delete_nanoseconds),
            errors: load(&self.object_store_errors),
            main_heads: load(&self.main_heads),
            main_head_duration: duration(&self.main_head_nanoseconds),
            main_lists: load(&self.main_lists),
            wal_heads: load(&self.wal_heads),
            wal_head_duration: duration(&self.wal_head_nanoseconds),
            wal_lists: load(&self.wal_lists),
            data_gets: 0,
            data_bytes: 0,
            slots_won: 0,
            races_lost: 0,
        }
    }

    /// Tallies one request a store moraine wraps itself made, into this
    /// store's counters and the process's, as SlateDB's own recorder
    /// would: a count under `op`, its duration where the kind has one, and
    /// the error tally when it `failed`.
    pub(crate) fn record_request(
        &self,
        store: RequestStore,
        op: RequestOp,
        elapsed: Duration,
        failed: bool,
    ) {
        let (count, duration) = match (store, op) {
            (RequestStore::Main, RequestOp::Get) => (Which::MainGet, Some(Which::MainGetDuration)),
            (RequestStore::Main, RequestOp::Head) => {
                (Which::MainHead, Some(Which::MainHeadDuration))
            }
            (RequestStore::Main, RequestOp::List) => (Which::MainList, None),
            (RequestStore::Main, RequestOp::Put) => (Which::MainPut, Some(Which::MainPutDuration)),
            (RequestStore::Main, RequestOp::Delete) => {
                (Which::MainDelete, Some(Which::MainDeleteDuration))
            }
            (RequestStore::Wal, RequestOp::Get) => (Which::WalGet, Some(Which::WalGetDuration)),
            (RequestStore::Wal, RequestOp::Head) => (Which::WalHead, Some(Which::WalHeadDuration)),
            (RequestStore::Wal, RequestOp::List) => (Which::WalList, None),
            (RequestStore::Wal, RequestOp::Put) => (Which::WalPut, Some(Which::WalPutDuration)),
            (RequestStore::Wal, RequestOp::Delete) => {
                (Which::WalDelete, Some(Which::WalDeleteDuration))
            }
        };
        let nanoseconds = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        for counters in [self, COUNTERS.as_ref()] {
            counters.of(count).fetch_add(1, Ordering::Relaxed);
            if let Some(duration) = duration {
                counters
                    .of(duration)
                    .fetch_add(nanoseconds, Ordering::Relaxed);
            }
            if failed {
                counters
                    .of(Which::ObjectStoreError)
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn of(&self, which: Which) -> &AtomicU64 {
        match which {
            Which::MetadataHit => &self.metadata_hits,
            Which::MetadataMiss => &self.metadata_misses,
            Which::BlockHit => &self.block_hits,
            Which::BlockMiss => &self.block_misses,
            Which::Error => &self.errors,
            Which::MainGet => &self.main_gets,
            Which::MainPut => &self.main_puts,
            Which::MainDelete => &self.main_deletes,
            Which::WalGet => &self.wal_gets,
            Which::WalPut => &self.wal_puts,
            Which::WalDelete => &self.wal_deletes,
            Which::ObjectStoreError => &self.object_store_errors,
            Which::MainGetDuration => &self.main_get_nanoseconds,
            Which::MainPutDuration => &self.main_put_nanoseconds,
            Which::MainDeleteDuration => &self.main_delete_nanoseconds,
            Which::WalGetDuration => &self.wal_get_nanoseconds,
            Which::WalPutDuration => &self.wal_put_nanoseconds,
            Which::WalDeleteDuration => &self.wal_delete_nanoseconds,
            Which::MainHead => &self.main_heads,
            Which::MainHeadDuration => &self.main_head_nanoseconds,
            Which::MainList => &self.main_lists,
            Which::WalHead => &self.wal_heads,
            Which::WalHeadDuration => &self.wal_head_nanoseconds,
            Which::WalList => &self.wal_lists,
        }
    }
}

/// Which of a catalog's two object stores a request went to, as the tally
/// columns split them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestStore {
    Main,
    Wal,
}

/// The kind of object-store request, as the tally columns split them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestOp {
    Get,
    Head,
    List,
    Put,
    Delete,
}

/// One counter's home in the opening store's [`CacheCounters`] and in the
/// process's, or nowhere.
struct Slot {
    store: Arc<CacheCounters>,
    process: Arc<CacheCounters>,
    which: Option<Which>,
}

#[derive(Clone, Copy)]
enum Which {
    MetadataHit,
    MetadataMiss,
    BlockHit,
    BlockMiss,
    Error,
    MainGet,
    MainPut,
    MainDelete,
    WalGet,
    WalPut,
    WalDelete,
    ObjectStoreError,
    MainGetDuration,
    MainPutDuration,
    MainDeleteDuration,
    WalGetDuration,
    WalPutDuration,
    WalDeleteDuration,
    MainHead,
    MainHeadDuration,
    MainList,
    WalHead,
    WalHeadDuration,
    WalList,
}

impl CounterFn for Slot {
    fn increment(&self, value: u64) {
        let Some(which) = self.which else {
            return;
        };
        for counters in [&self.store, &self.process] {
            counters.of(which).fetch_add(value, Ordering::Relaxed);
        }
    }
}

impl HistogramFn for Slot {
    fn record(&self, value: f64) {
        let Some(which) = self.which else {
            return;
        };
        let Ok(duration) = Duration::try_from_secs_f64(value) else {
            return;
        };
        let nanoseconds = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        for counters in [&self.store, &self.process] {
            let counter = counters.of(which);
            let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(nanoseconds))
            });
        }
    }
}

const OBJECT_STORE_REQUEST_COUNT: &str = "slatedb.object_store.request_count";

const OBJECT_STORE_ERROR_COUNT: &str = "slatedb.object_store.error_count";

const OBJECT_STORE_REQUEST_DURATION: &str = "slatedb.object_store.request_duration_seconds";

fn object_store_metric(labels: &[(&str, &str)], duration: bool) -> Option<Which> {
    let label = |key: &str| {
        labels
            .iter()
            .find_map(|(name, value)| (*name == key).then_some(*value))
    };
    // SlateDB labels every read-shaped request `get`; the `api` label tells
    // the reads that return bytes from head probes and listings.
    let api = label("api");
    let head = api == Some("head");
    let list = matches!(
        api,
        Some("list" | "list_with_offset" | "list_with_delimiter")
    );
    match (label("store_type"), label("op"), duration) {
        (Some("main"), Some("get"), false) if head => Some(Which::MainHead),
        (Some("main"), Some("get"), true) if head => Some(Which::MainHeadDuration),
        (Some("wal"), Some("get"), false) if head => Some(Which::WalHead),
        (Some("wal"), Some("get"), true) if head => Some(Which::WalHeadDuration),
        (Some("main"), Some("get"), false) if list => Some(Which::MainList),
        (Some("wal"), Some("get"), false) if list => Some(Which::WalList),
        (_, Some("get"), true) if list => None,
        (Some("main"), Some("get"), false) => Some(Which::MainGet),
        (Some("main"), Some("put"), false) => Some(Which::MainPut),
        (Some("main"), Some("delete"), false) => Some(Which::MainDelete),
        (Some("wal"), Some("get"), false) => Some(Which::WalGet),
        (Some("wal"), Some("put"), false) => Some(Which::WalPut),
        (Some("wal"), Some("delete"), false) => Some(Which::WalDelete),
        (Some("main"), Some("get"), true) => Some(Which::MainGetDuration),
        (Some("main"), Some("put"), true) => Some(Which::MainPutDuration),
        (Some("main"), Some("delete"), true) => Some(Which::MainDeleteDuration),
        (Some("wal"), Some("get"), true) => Some(Which::WalGetDuration),
        (Some("wal"), Some("put"), true) => Some(Which::WalPutDuration),
        (Some("wal"), Some("delete"), true) => Some(Which::WalDeleteDuration),
        _ => None,
    }
}

/// Routes SlateDB's cache and object-store counters into
/// [`CacheCounters`], by label, and drops everything else. An entry kind
/// SlateDB adds later lands in neither slot.
#[derive(Debug)]
struct CacheRecorder {
    store: Arc<CacheCounters>,
}

impl MetricsRecorder for CacheRecorder {
    fn register_counter(
        &self,
        name: &str,
        _description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn CounterFn> {
        let label = |key: &str| {
            labels
                .iter()
                .find_map(|(name, value)| (*name == key).then_some(*value))
        };
        let which = match name {
            OBJECT_STORE_REQUEST_COUNT => object_store_metric(labels, false),
            OBJECT_STORE_ERROR_COUNT => Some(Which::ObjectStoreError),
            stats::ERROR_COUNT => Some(Which::Error),
            stats::ACCESS_COUNT => match (label("entry_kind"), label("result")) {
                (Some("filter" | "index" | "stats"), Some("hit")) => Some(Which::MetadataHit),
                (Some("filter" | "index" | "stats"), Some("miss")) => Some(Which::MetadataMiss),
                (Some("data_block"), Some("hit")) => Some(Which::BlockHit),
                (Some("data_block"), Some("miss")) => Some(Which::BlockMiss),
                _ => None,
            },
            _ => None,
        };
        Arc::new(Slot {
            store: Arc::clone(&self.store),
            process: Arc::clone(&COUNTERS),
            which,
        })
    }

    fn register_gauge(&self, name: &str, _: &str, _: &[(&str, &str)]) -> Arc<dyn GaugeFn> {
        if name == slatedb::db_stats::TOTAL_MEM_SIZE_BYTES {
            Arc::new(MemoryGauge {
                store: Arc::clone(&self.store),
            })
        } else {
            Arc::new(Sink)
        }
    }

    fn register_up_down_counter(
        &self,
        _: &str,
        _: &str,
        _: &[(&str, &str)],
    ) -> Arc<dyn UpDownCounterFn> {
        Arc::new(Sink)
    }

    fn register_histogram(
        &self,
        name: &str,
        _: &str,
        labels: &[(&str, &str)],
        _: &[f64],
    ) -> Arc<dyn HistogramFn> {
        Arc::new(Slot {
            store: Arc::clone(&self.store),
            process: Arc::clone(&COUNTERS),
            which: (name == OBJECT_STORE_REQUEST_DURATION)
                .then(|| object_store_metric(labels, true))
                .flatten(),
        })
    }
}

/// Every instrument this crate does not read.
struct Sink;

struct MemoryGauge {
    store: Arc<CacheCounters>,
}

impl GaugeFn for MemoryGauge {
    fn set(&self, value: i64) {
        self.store
            .slatedb_unflushed_bytes
            .store(u64::try_from(value).unwrap_or_default(), Ordering::Relaxed);
    }
}

impl GaugeFn for Sink {
    fn set(&self, _: i64) {}
}

impl UpDownCounterFn for Sink {
    fn increment(&self, _: i64) {}
}

impl HistogramFn for Sink {
    fn record(&self, _: f64) {}
}

/// The counters behind the process's cache, alive from the first
/// registration so a store opened before anything reads them still counts.
static COUNTERS: std::sync::LazyLock<Arc<CacheCounters>> =
    std::sync::LazyLock::new(|| Arc::new(CacheCounters::default()));

/// The process's counters, which every store's recorder also feeds.
pub(crate) fn process_counters() -> &'static Arc<CacheCounters> {
    &COUNTERS
}

/// A fresh set of counters for one store, which the catalog holds for as
/// long as it is open.
pub(crate) fn store_counters() -> Arc<CacheCounters> {
    Arc::new(CacheCounters::default())
}

/// The recorder an opening store's builder is given: what it counts lands
/// in `store` and in the process's set together.
pub(crate) fn recorder(store: Arc<CacheCounters>) -> Arc<dyn MetricsRecorder> {
    Arc::new(CacheRecorder { store })
}

/// What the process's block cache has served since it was built, metadata
/// and data blocks counted apart. Process-wide, outliving the catalogs
/// that produced it; use it to size
/// [`CatalogOptions::cache_memory`](crate::CatalogOptions::cache_memory)
/// and [`cache_size`](crate::CatalogOptions::cache_size), and
/// [`ReadOnlyCatalog::cache_tally`](crate::ReadOnlyCatalog::cache_tally)
/// to see which attach is spending them.
///
/// ```
/// let tally = moraine::cache_tally();
/// // Nothing has read yet, so there is no rate to report.
/// assert_eq!(
///     tally.metadata_hit_rate().is_none(),
///     tally.metadata_hits == 0 && tally.metadata_misses == 0
/// );
/// ```
#[must_use]
pub fn cache_tally() -> CacheTally {
    COUNTERS.tally()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The recorder routes SlateDB's cache counters by label: the meta
    /// slot's three entry kinds tally together, data blocks apart, and an
    /// unmodelled kind lands in neither.
    #[test]
    fn the_recorder_routes_counters_by_entry_kind() {
        let counters = Arc::new(CacheCounters::default());
        let recorder = CacheRecorder {
            store: Arc::clone(&counters),
        };
        let counter = |kind: &str, result: &str| {
            recorder.register_counter(
                stats::ACCESS_COUNT,
                "",
                &[("entry_kind", kind), ("result", result)],
            )
        };

        counter("filter", "hit").increment(1);
        counter("index", "hit").increment(2);
        counter("stats", "miss").increment(3);
        counter("data_block", "hit").increment(4);
        counter("data_block", "miss").increment(5);
        counter("something_new", "hit").increment(99);
        recorder
            .register_counter(stats::ERROR_COUNT, "", &[])
            .increment(6);

        let tally = counters.tally();
        assert_eq!(tally.metadata_hits, 3);
        assert_eq!(tally.metadata_misses, 3);
        assert_eq!(tally.block_hits, 4);
        assert_eq!(tally.block_misses, 5);
        assert_eq!(tally.errors, 6);
    }

    /// SlateDB's logical WAL-plus-memtable gauge is retained per store;
    /// unrelated gauges remain ignored.
    #[test]
    fn the_recorder_retains_slatedb_unflushed_bytes() {
        let counters = Arc::new(CacheCounters::default());
        let recorder = CacheRecorder {
            store: Arc::clone(&counters),
        };

        recorder
            .register_gauge(slatedb::db_stats::TOTAL_MEM_SIZE_BYTES, "", &[])
            .set(42_000);
        recorder.register_gauge("unknown", "", &[]).set(99_000);

        assert_eq!(counters.slatedb_unflushed_bytes(), 42_000);
    }

    /// The last landed commit replaces both memory dimensions
    /// together; failed attempts never call this recorder.
    #[test]
    fn the_last_commit_memory_is_a_single_snapshot() {
        let counters = CacheCounters::default();
        counters.record_commit(12, 34_000);
        assert_eq!(counters.last_commit_memory(), (12, 34_000));

        counters.record_commit(56, 78_000);
        assert_eq!(counters.last_commit_memory(), (56, 78_000));
    }

    /// The same recorder retains SlateDB's physical object-store metrics,
    /// split between its main and WAL stores so a durable write is visible
    /// apart from metadata reads.
    #[test]
    fn the_recorder_routes_object_store_requests_and_time() {
        let counters = Arc::new(CacheCounters::default());
        let recorder = CacheRecorder {
            store: Arc::clone(&counters),
        };
        let labels = [
            ("component", "db"),
            ("store_type", "main"),
            ("op", "get"),
            ("api", "get_range"),
        ];

        recorder
            .register_counter("slatedb.object_store.request_count", "", &labels)
            .increment(3);
        recorder
            .register_histogram(
                "slatedb.object_store.request_duration_seconds",
                "",
                &labels,
                &[],
            )
            .record(0.025);

        let tally = counters.object_store_tally();
        assert_eq!(tally.main_gets, 3);
        assert_eq!(tally.main_get_duration, Duration::from_millis(25));
        assert_eq!(tally.wal_puts, 0);
    }

    /// Head probes and listings are requests of their own, apart from the
    /// reads that return bytes: an open's cost is mostly the former.
    #[test]
    fn the_recorder_splits_heads_and_listings_from_reads() {
        let counters = Arc::new(CacheCounters::default());
        let recorder = CacheRecorder {
            store: Arc::clone(&counters),
        };
        let labels = |store_type: &'static str, api: &'static str| {
            [
                ("component", "db"),
                ("store_type", store_type),
                ("op", "get"),
                ("api", api),
            ]
        };
        let count = |store_type, api, by: u64| {
            recorder
                .register_counter(
                    "slatedb.object_store.request_count",
                    "",
                    &labels(store_type, api),
                )
                .increment(by);
        };

        count("main", "get", 1);
        count("main", "head", 4);
        count("main", "list", 2);
        count("main", "list_with_delimiter", 1);
        count("wal", "head", 8);
        count("wal", "list_with_offset", 1);
        recorder
            .register_histogram(
                "slatedb.object_store.request_duration_seconds",
                "",
                &labels("main", "head"),
                &[],
            )
            .record(0.010);

        let tally = counters.object_store_tally();
        assert_eq!(tally.main_gets, 1);
        assert_eq!(tally.main_heads, 4);
        assert_eq!(tally.main_head_duration, Duration::from_millis(10));
        assert_eq!(tally.main_lists, 3);
        assert_eq!(tally.wal_heads, 8);
        assert_eq!(tally.wal_lists, 1);
        assert_eq!(tally.wal_gets, 0);
    }

    /// Two stores share the cache but not the counters; the process's set
    /// takes both.
    #[test]
    fn a_stores_counters_are_its_own() {
        let first = store_counters();
        let second = store_counters();
        let before = cache_tally().block_hits;

        recorder(Arc::clone(&first))
            .register_counter(
                stats::ACCESS_COUNT,
                "",
                &[("entry_kind", "data_block"), ("result", "hit")],
            )
            .increment(4);

        assert_eq!(first.tally().block_hits, 4);
        assert_eq!(second.tally().block_hits, 0, "one store's hits are its own");
        assert_eq!(
            cache_tally().block_hits - before,
            4,
            "and the process still counts them"
        );
    }

    /// A rate is reported only once something has been looked up, and is
    /// the served share of those lookups.
    #[test]
    fn hit_rates_need_a_lookup_to_report() {
        assert_eq!(CacheTally::default().metadata_hit_rate(), None);
        assert_eq!(CacheTally::default().block_hit_rate(), None);

        let tally = CacheTally {
            metadata_hits: 3,
            metadata_misses: 1,
            block_hits: 1,
            block_misses: 3,
            errors: 0,
            ..CacheTally::default()
        };
        assert!((tally.metadata_hit_rate().unwrap() - 0.75).abs() < f64::EPSILON);
        assert!((tally.block_hit_rate().unwrap() - 0.25).abs() < f64::EPSILON);
    }
}
