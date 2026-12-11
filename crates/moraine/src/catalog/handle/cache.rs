//! One cache for the decoded results a statement looks up more than once:
//! row and inline directories, index probes, located rows, positioned files,
//! a table's inlined deletions, a table's file list, and the files a
//! predicate admits.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use super::{
    file_records::FileRecords,
    index_probe::Probe,
    row_location::{PositionedFile, PositioningKey},
    row_lookup::{FileDirectory, InlineDirectory},
};
use crate::{
    IndexId, TableId,
    cache::{CacheConfig, eviction_config, shared::Shared},
    catalog::FileRowCandidate,
    store::read::{
        EntityRecordKind,
        file_bounds::{ColumnBounds, PrunedFiles},
    },
};

/// A catalog's entries, told apart from every other open catalog's so two
/// handles on one store never read each other's decoded results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Tenant(u64);

impl Tenant {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// The most one value of each kind may weigh. A heavier value is not
/// admitted, so no single result can flush the share.
const DIRECTORY_CEILING: usize = 64 * 1024 * 1024;
const LEDGER_CEILING: usize = 32 * 1024 * 1024;
const RESULT_CEILING: usize = 8 * 1024 * 1024;

/// The lookup a retained result answers. Every variant but a directory and
/// a file list is pinned to the store revision it was read at, so a commit
/// retires it; those two carry what they were built from and are checked
/// against it instead.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum Key {
    FileDirectory(Tenant, TableId),
    InlineDirectory(Tenant, TableId),
    IndexProbe(Tenant, u64, TableId, IndexId, Probe),
    PositionedFiles(Tenant, u64, TableId, PositioningKey),
    LocatedRows(Tenant, u64, TableId, Vec<u64>),
    InlinedDeletes(Tenant, u64, TableId, u64),
    FileRecords(Tenant, TableId, EntityRecordKind),
    PrunedFiles(Tenant, u64, TableId, Arc<Vec<ColumnBounds>>),
}

impl Key {
    fn ceiling(&self) -> usize {
        match self {
            Self::FileDirectory(..) | Self::InlineDirectory(..) | Self::FileRecords(..) => {
                DIRECTORY_CEILING
            }
            Self::InlinedDeletes(..) => LEDGER_CEILING,
            Self::IndexProbe(..)
            | Self::PositionedFiles(..)
            | Self::LocatedRows(..)
            | Self::PrunedFiles(..) => RESULT_CEILING,
        }
    }
}

/// A decoded result, shared so a reader keeps what it is reading after the
/// entry leaves.
#[derive(Clone)]
enum Held {
    FileDirectory(Shared<FileDirectory>),
    InlineDirectory(Shared<InlineDirectory>),
    Rows(Shared<Vec<u64>>),
    PositionedFiles(Shared<Vec<PositionedFile>>),
    LocatedRows(Shared<Vec<FileRowCandidate>>),
    InlinedDeletes(Shared<HashMap<u64, HashSet<u64>>>),
    FileRecords(Shared<FileRecords>),
    PrunedFiles(Shared<PrunedFiles>),
}

/// A value, what it weighs, and the tally its bytes count against until it
/// leaves the cache.
struct Entry {
    held: Held,
    weight: usize,
    retained: Arc<AtomicU64>,
    counted: AtomicBool,
}

/// Returns an entry's bytes to its catalog's tally as the entry leaves,
/// however it leaves.
struct Attribution;

impl foyer::EventListener for Attribution {
    type Key = Key;
    type Value = Entry;

    fn on_leave(&self, _: foyer::Event, _: &Key, value: &Entry) {
        if !value.counted.swap(false, Ordering::Relaxed) {
            return;
        }

        let weight = u64::try_from(value.weight).unwrap_or(u64::MAX);
        let _ = value
            .retained
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                Some(held.saturating_sub(weight))
            });
    }
}

/// The entries every catalog in the process shares, and the capacity set on
/// them.
#[derive(Clone)]
struct Entries {
    cache: foyer::Cache<Key, Entry>,
    capacity: Arc<AtomicUsize>,
}

impl Entries {
    /// Admission refuses a value heavier than its kind allows, or than the
    /// whole capacity: foyer would otherwise evict everything else and admit
    /// it anyway, holding more than the share.
    fn new(capacity: usize) -> Self {
        let capacity = Arc::new(AtomicUsize::new(capacity));
        let admit = Arc::clone(&capacity);
        Self {
            // One shard: the share is small enough that cutting it into
            // foyer's default eight would leave no shard able to hold one
            // directory.
            cache: foyer::CacheBuilder::new(capacity.load(Ordering::Relaxed))
                .with_shards(1)
                .with_eviction_config(eviction_config())
                .with_weighter(|_: &Key, value: &Entry| value.weight)
                .with_filter(move |key: &Key, value: &Entry| {
                    value.weight <= key.ceiling().min(admit.load(Ordering::Relaxed))
                })
                .with_event_listener(Arc::new(Attribution))
                .build(),
            capacity,
        }
    }

    fn get(&self, key: &Key) -> Option<Held> {
        self.cache.get(key).map(|entry| entry.held.clone())
    }

    fn insert(&self, key: Key, entry: Entry) {
        self.cache.insert(key, entry);
    }

    #[cfg(test)]
    fn clear(&self) {
        self.cache.clear();
    }

    fn resize(&self, capacity: usize) {
        if self.cache.resize(capacity).is_ok() {
            self.capacity.store(capacity, Ordering::Relaxed);
        }
    }

    fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    fn usage(&self) -> usize {
        self.cache.usage()
    }
}

static SHARED: LazyLock<Entries> =
    LazyLock::new(|| Entries::new(share_bytes(&CacheConfig::default())));

fn share_bytes(config: &CacheConfig) -> usize {
    usize::try_from(config.lookup_share()).unwrap_or(usize::MAX)
}

/// Sizes the cache from the first attach's budget, as the block and Parquet
/// slots are sized.
pub(crate) fn settle(config: &CacheConfig) {
    SHARED.resize(share_bytes(config));
}

/// The capacity in force and what the cache holds against it, across every
/// attached catalog.
pub(crate) fn occupancy() -> (u64, u64) {
    (
        u64::try_from(SHARED.capacity()).unwrap_or(u64::MAX),
        u64::try_from(SHARED.usage()).unwrap_or(u64::MAX),
    )
}

/// The decoded lookups one catalog holds: its own key space in the shared
/// entries, and its own tally of what it put there.
pub(super) struct CatalogCache {
    tenant: Tenant,
    retained: Arc<AtomicU64>,
    entries: Entries,
    /// Cleared by a test that proves a lookup is correct without retention.
    #[cfg(test)]
    retaining: AtomicBool,
}

impl Default for CatalogCache {
    /// Over the one process-wide set of entries. Tests get entries of their
    /// own instead, so a catalog's cannot be evicted by a test running
    /// beside it; [`CatalogCache::view`] covers what sharing them does.
    fn default() -> Self {
        #[cfg(test)]
        return Self::new(share_bytes(&CacheConfig::default()));
        #[cfg(not(test))]
        Self::over(SHARED.clone())
    }
}

impl CatalogCache {
    fn over(entries: Entries) -> Self {
        Self {
            tenant: Tenant::next(),
            retained: Arc::new(AtomicU64::new(0)),
            entries,
            #[cfg(test)]
            retaining: AtomicBool::new(true),
        }
    }

    /// Entries of its own, sized to `capacity`, so a test can size what it
    /// evicts from.
    #[cfg(test)]
    pub(super) fn new(capacity: usize) -> Self {
        Self::over(Entries::new(capacity))
    }

    /// Another catalog over the same entries, with a key space and a tally
    /// of its own.
    #[cfg(test)]
    fn view(&self) -> Self {
        Self::over(self.entries.clone())
    }

    /// Resizes the entries this catalog retains into, so a test can set
    /// what they refuse.
    #[cfg(test)]
    pub(super) fn hold_within(&self, capacity: usize) {
        self.entries.resize(capacity);
    }

    /// Retains nothing from here on, and drops what it holds.
    #[cfg(test)]
    pub(super) fn stop_retaining(&self) {
        self.retaining.store(false, Ordering::Relaxed);
        self.entries.clear();
    }
}

impl CatalogCache {
    /// Bytes this catalog's resident entries hold.
    pub(super) fn retained_bytes(&self) -> u64 {
        self.retained.load(Ordering::Relaxed)
    }

    /// Offers `held` at `weight` bytes. The cache refuses a value one of its
    /// kind may not weigh, returning its bytes to the tally as it does.
    fn put(&self, key: Key, held: Held, weight: usize) {
        #[cfg(test)]
        if !self.retaining.load(Ordering::Relaxed) {
            return;
        }
        self.retained
            .fetch_add(u64::try_from(weight).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.entries.insert(
            key,
            Entry {
                held,
                weight,
                retained: Arc::clone(&self.retained),
                counted: AtomicBool::new(true),
            },
        );
    }
}

/// Typed lookups. Each takes the bytes its value holds; a value too heavy
/// for its kind is dropped rather than admitted.
impl CatalogCache {
    pub(super) fn file_directory(&self, table: TableId) -> Option<Shared<FileDirectory>> {
        match self.entries.get(&Key::FileDirectory(self.tenant, table))? {
            Held::FileDirectory(directory) => Some(directory),
            _ => None,
        }
    }

    pub(super) fn put_file_directory(
        &self,
        table: TableId,
        directory: Shared<FileDirectory>,
        bytes: usize,
    ) {
        self.put(
            Key::FileDirectory(self.tenant, table),
            Held::FileDirectory(directory),
            bytes,
        );
    }

    pub(super) fn inline_directory(&self, table: TableId) -> Option<Shared<InlineDirectory>> {
        match self
            .entries
            .get(&Key::InlineDirectory(self.tenant, table))?
        {
            Held::InlineDirectory(directory) => Some(directory),
            _ => None,
        }
    }

    pub(super) fn put_inline_directory(
        &self,
        table: TableId,
        directory: Shared<InlineDirectory>,
        bytes: usize,
    ) {
        self.put(
            Key::InlineDirectory(self.tenant, table),
            Held::InlineDirectory(directory),
            bytes,
        );
    }

    pub(super) fn index_probe(
        &self,
        revision: u64,
        table: TableId,
        index: IndexId,
        probe: &Probe,
    ) -> Option<Shared<Vec<u64>>> {
        let key = Key::IndexProbe(self.tenant, revision, table, index, probe.clone());
        match self.entries.get(&key)? {
            Held::Rows(rows) => Some(rows),
            _ => None,
        }
    }

    pub(super) fn put_index_probe(
        &self,
        revision: u64,
        table: TableId,
        index: IndexId,
        probe: Probe,
        rows: Shared<Vec<u64>>,
        bytes: usize,
    ) {
        self.put(
            Key::IndexProbe(self.tenant, revision, table, index, probe),
            Held::Rows(rows),
            bytes,
        );
    }

    pub(super) fn positioned_files(
        &self,
        revision: u64,
        table: TableId,
        key: &PositioningKey,
    ) -> Option<Shared<Vec<PositionedFile>>> {
        let key = Key::PositionedFiles(self.tenant, revision, table, key.clone());
        match self.entries.get(&key)? {
            Held::PositionedFiles(files) => Some(files),
            _ => None,
        }
    }

    pub(super) fn pruned_files(
        &self,
        revision: u64,
        table: TableId,
        probe: &Arc<Vec<ColumnBounds>>,
    ) -> Option<Shared<PrunedFiles>> {
        let key = Key::PrunedFiles(self.tenant, revision, table, Arc::clone(probe));
        match self.entries.get(&key)? {
            Held::PrunedFiles(files) => Some(files),
            _ => None,
        }
    }

    pub(super) fn put_pruned_files(
        &self,
        revision: u64,
        table: TableId,
        probe: Arc<Vec<ColumnBounds>>,
        files: Shared<PrunedFiles>,
        bytes: usize,
    ) {
        self.put(
            Key::PrunedFiles(self.tenant, revision, table, probe),
            Held::PrunedFiles(files),
            bytes,
        );
    }

    pub(super) fn put_positioned_files(
        &self,
        revision: u64,
        table: TableId,
        key: PositioningKey,
        files: Shared<Vec<PositionedFile>>,
        bytes: usize,
    ) {
        self.put(
            Key::PositionedFiles(self.tenant, revision, table, key),
            Held::PositionedFiles(files),
            bytes,
        );
    }

    pub(super) fn located_rows(
        &self,
        revision: u64,
        table: TableId,
        rows: &[u64],
    ) -> Option<Shared<Vec<FileRowCandidate>>> {
        let key = Key::LocatedRows(self.tenant, revision, table, rows.to_vec());
        match self.entries.get(&key)? {
            Held::LocatedRows(located) => Some(located),
            _ => None,
        }
    }

    pub(super) fn put_located_rows(
        &self,
        revision: u64,
        table: TableId,
        rows: Vec<u64>,
        located: Shared<Vec<FileRowCandidate>>,
        bytes: usize,
    ) {
        self.put(
            Key::LocatedRows(self.tenant, revision, table, rows),
            Held::LocatedRows(located),
            bytes,
        );
    }

    pub(super) fn inlined_deletes(
        &self,
        revision: u64,
        table: TableId,
        visible_at: u64,
    ) -> Option<Shared<HashMap<u64, HashSet<u64>>>> {
        match self.entries.get(&Key::InlinedDeletes(
            self.tenant,
            revision,
            table,
            visible_at,
        ))? {
            Held::InlinedDeletes(by_file) => Some(by_file),
            _ => None,
        }
    }

    pub(super) fn put_inlined_deletes(
        &self,
        revision: u64,
        table: TableId,
        visible_at: u64,
        by_file: Shared<HashMap<u64, HashSet<u64>>>,
        bytes: usize,
    ) {
        self.put(
            Key::InlinedDeletes(self.tenant, revision, table, visible_at),
            Held::InlinedDeletes(by_file),
            bytes,
        );
    }

    pub(super) fn file_records(
        &self,
        table: TableId,
        kind: EntityRecordKind,
    ) -> Option<Shared<FileRecords>> {
        match self
            .entries
            .get(&Key::FileRecords(self.tenant, table, kind))?
        {
            Held::FileRecords(records) => Some(records),
            _ => None,
        }
    }

    /// What a value of the file-records kind may weigh and still be
    /// admitted: its ceiling, or the whole capacity when that is lower.
    pub(super) fn file_records_allowance(&self) -> u64 {
        u64::try_from(DIRECTORY_CEILING.min(self.entries.capacity())).unwrap_or(u64::MAX)
    }

    pub(super) fn put_file_records(
        &self,
        table: TableId,
        kind: EntityRecordKind,
        records: Shared<FileRecords>,
        bytes: usize,
    ) {
        self.put(
            Key::FileRecords(self.tenant, table, kind),
            Held::FileRecords(records),
            bytes,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{CatalogCache, Entries, Probe, RESULT_CEILING, Shared};
    use crate::{IndexId, TableId};

    fn probe() -> Probe {
        Probe::Many(Vec::new())
    }

    fn put(cache: &CatalogCache, revision: u64, bytes: usize) {
        cache.put_index_probe(
            revision,
            TableId::new(1),
            IndexId::new(1),
            probe(),
            Shared::new(vec![0_u64; bytes / size_of::<u64>()]),
            bytes,
        );
    }

    /// An evicted value stops counting even while a reader still reads it.
    #[test]
    fn an_evicted_value_a_reader_holds_stops_counting() {
        let cache = CatalogCache::new(4 * 1024);
        put(&cache, 1, 1024);
        let reader = cache
            .index_probe(1, TableId::new(1), IndexId::new(1), &probe())
            .expect("the first value is resident");
        assert_eq!(cache.retained_bytes(), 1024);

        for revision in 2..16 {
            put(&cache, revision, 1024);
        }

        assert!(
            cache
                .index_probe(1, TableId::new(1), IndexId::new(1), &probe())
                .is_none(),
            "the oldest entry left"
        );
        assert!(cache.retained_bytes() <= 4 * 1024);
        assert_eq!(reader.len(), 128, "its reader reads what it took");
    }

    /// A value heavier than its kind allows is dropped, not admitted.
    #[test]
    fn a_value_too_heavy_for_its_kind_is_refused() {
        let cache = CatalogCache::default();
        cache.put_index_probe(
            1,
            TableId::new(1),
            IndexId::new(1),
            probe(),
            Shared::new(Vec::new()),
            RESULT_CEILING + 1,
        );
        assert!(
            cache
                .index_probe(1, TableId::new(1), IndexId::new(1), &probe())
                .is_none()
        );
        assert_eq!(cache.retained_bytes(), 0);
    }

    /// Two catalogs over one cache evict from the same entries and never read
    /// each other's entries.
    #[test]
    fn catalogs_sharing_one_cache_compete_without_aliasing() {
        let first = CatalogCache::new(4 * 1024);
        let second = first.view();
        put(&first, 1, 1024);
        assert!(
            second
                .index_probe(1, TableId::new(1), IndexId::new(1), &probe())
                .is_none(),
            "a tenant does not read another's entry"
        );

        for revision in 2..16 {
            put(&second, revision, 1024);
        }

        assert!(
            first
                .index_probe(1, TableId::new(1), IndexId::new(1), &probe())
                .is_none(),
            "the other catalog's inserts evicted it"
        );
        assert_eq!(first.retained_bytes(), 0, "its bytes went back to it");
        assert!(second.retained_bytes() <= 4 * 1024);
    }

    /// The capacity reported is the one a resize put in force, not the one
    /// the cache was built with.
    #[test]
    fn resizing_moves_the_reported_capacity() {
        let entries = Entries::new(8 * 1024 * 1024);
        entries.resize(2 * 1024 * 1024);

        assert_eq!(entries.capacity(), 2 * 1024 * 1024);
    }

    /// A refused value displaces the entry already under its key, which is
    /// the older read of the same result, and the tally keeps up.
    #[test]
    fn a_refused_value_displaces_what_its_key_held() {
        let cache = CatalogCache::new(64 * 1024);
        put(&cache, 1, 32 * 1024);
        assert_eq!(cache.retained_bytes(), 32 * 1024);

        put(&cache, 1, 128 * 1024);
        assert_eq!(
            cache.retained_bytes(),
            0,
            "the refused value is not retained and neither is what it displaced"
        );
    }

    /// A value heavier than the whole capacity is refused, even where its
    /// kind would allow the weight. foyer would admit it after evicting
    /// everything else, leaving the cache holding more than its share.
    #[test]
    fn a_value_heavier_than_the_capacity_is_refused() {
        let cache = CatalogCache::new(64 * 1024);
        let under_the_kind_ceiling = 32 * 1024;

        put(&cache, 1, under_the_kind_ceiling);
        assert!(under_the_kind_ceiling < RESULT_CEILING);
        assert_eq!(cache.retained_bytes(), under_the_kind_ceiling as u64);

        put(&cache, 2, 128 * 1024);
        assert_eq!(
            cache.retained_bytes(),
            under_the_kind_ceiling as u64,
            "the oversized value was refused and the resident one survived"
        );
    }
}
