//! One cache for the decoded results a statement looks up more than once:
//! row and inline directories, index probes, located rows, positioned files,
//! and a table's inlined deletions.

#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use super::{
    index_probe_cache::Probe,
    row_location::{PositionedFile, PositioningKey},
    row_lookup::{FileDirectory, InlineDirectory},
};
use crate::{
    IndexId, TableId,
    cache::{CacheConfig, eviction_config, shared::Shared},
    catalog::FileRowCandidate,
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

/// The lookup a retained result answers. Every variant but a directory is
/// pinned to the store revision it was read at, so a commit retires it.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum Key {
    FileDirectory(Tenant, TableId),
    InlineDirectory(Tenant, TableId),
    IndexProbe(Tenant, u64, TableId, IndexId, Probe),
    PositionedFiles(Tenant, u64, TableId, PositioningKey),
    LocatedRows(Tenant, u64, TableId, Vec<u64>),
    InlinedDeletes(Tenant, u64, TableId, u64),
}

impl Key {
    fn ceiling(&self) -> usize {
        match self {
            Self::FileDirectory(..) | Self::InlineDirectory(..) => DIRECTORY_CEILING,
            Self::InlinedDeletes(..) => LEDGER_CEILING,
            Self::IndexProbe(..) | Self::PositionedFiles(..) | Self::LocatedRows(..) => {
                RESULT_CEILING
            }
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
}

/// A value, what it weighs, and the tally its bytes count against until it
/// leaves the cache.
#[derive(Clone)]
struct Entry {
    held: Held,
    weight: usize,
    retained: Arc<AtomicU64>,
}

/// Returns an entry's bytes to its catalog's tally as the entry leaves,
/// however it leaves.
struct Attribution;

impl foyer::EventListener for Attribution {
    type Key = Key;
    type Value = Entry;

    fn on_leave(&self, _: foyer::Event, _: &Key, value: &Entry) {
        let weight = u64::try_from(value.weight).unwrap_or(u64::MAX);
        let _ = value
            .retained
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                Some(held.saturating_sub(weight))
            });
    }
}

static SHARED: LazyLock<foyer::Cache<Key, Entry>> =
    LazyLock::new(|| build(share_bytes(&CacheConfig::default())));

/// The capacity in force. Held here because foyer reports the capacity its
/// builder was given, not the one a resize put in force.
static CAPACITY: AtomicUsize = AtomicUsize::new(0);

/// One shard: the share is small enough that cutting it into foyer's default
/// eight would leave no shard able to hold one directory.
fn build(capacity: usize) -> foyer::Cache<Key, Entry> {
    foyer::CacheBuilder::new(capacity)
        .with_shards(1)
        .with_eviction_config(eviction_config())
        .with_weighter(|_: &Key, value: &Entry| value.weight)
        .with_event_listener(Arc::new(Attribution))
        .build()
}

fn share_bytes(config: &CacheConfig) -> usize {
    usize::try_from(config.lookup_share()).unwrap_or(usize::MAX)
}

/// Sizes the cache from the first attach's budget, as the block and Parquet
/// slots are sized.
pub(crate) fn settle(config: &CacheConfig) {
    let capacity = share_bytes(config);
    if SHARED.resize(capacity).is_ok() {
        CAPACITY.store(capacity, Ordering::Relaxed);
    }
}

/// The capacity in force and what the cache holds against it, across every
/// attached catalog.
pub(crate) fn occupancy() -> (u64, u64) {
    let capacity = match CAPACITY.load(Ordering::Relaxed) {
        0 => SHARED.capacity(),
        settled => settled,
    };
    (
        u64::try_from(capacity).unwrap_or(u64::MAX),
        u64::try_from(SHARED.usage()).unwrap_or(u64::MAX),
    )
}

/// One catalog's view of the shared cache: its own key space and its own
/// byte tally.
pub(super) struct CatalogCache {
    tenant: Tenant,
    retained: Arc<AtomicU64>,
    entries: foyer::Cache<Key, Entry>,
    /// Cleared by a test that proves a lookup is correct without retention.
    #[cfg(test)]
    retaining: AtomicBool,
}

impl Default for CatalogCache {
    /// Over the one process-wide cache. Tests get one each instead, so a
    /// catalog's entries cannot be evicted by a test running beside it;
    /// [`CatalogCache::over`] covers what sharing one does.
    fn default() -> Self {
        #[cfg(test)]
        return Self::with_capacity(share_bytes(&CacheConfig::default()));
        #[cfg(not(test))]
        Self::over(SHARED.clone())
    }
}

impl CatalogCache {
    fn over(entries: foyer::Cache<Key, Entry>) -> Self {
        Self {
            tenant: Tenant::next(),
            retained: Arc::new(AtomicU64::new(0)),
            entries,
            #[cfg(test)]
            retaining: AtomicBool::new(true),
        }
    }

    /// A catalog over a cache of its own, so a test can size the pool it
    /// evicts from.
    #[cfg(test)]
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self::over(build(capacity))
    }

    /// The cache this catalog's entries live in, for a second catalog to
    /// share.
    #[cfg(test)]
    fn entries(&self) -> foyer::Cache<Key, Entry> {
        self.entries.clone()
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

    fn get(&self, key: &Key) -> Option<Held> {
        self.entries.get(key).map(|entry| entry.held.clone())
    }

    /// Retains `held` at `weight` bytes, unless one value of its kind may not
    /// weigh that much.
    fn put(&self, key: Key, held: Held, weight: usize) {
        #[cfg(test)]
        if !self.retaining.load(Ordering::Relaxed) {
            return;
        }
        if weight > key.ceiling() {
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
            },
        );
    }
}

/// Typed lookups. Each takes the bytes its value holds; a value too heavy
/// for its kind is dropped rather than admitted.
impl CatalogCache {
    pub(super) fn file_directory(&self, table: TableId) -> Option<Shared<FileDirectory>> {
        match self.get(&Key::FileDirectory(self.tenant, table))? {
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
        match self.get(&Key::InlineDirectory(self.tenant, table))? {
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
        match self.get(&key)? {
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
        match self.get(&key)? {
            Held::PositionedFiles(files) => Some(files),
            _ => None,
        }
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
        match self.get(&key)? {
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
        match self.get(&Key::InlinedDeletes(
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
}

#[cfg(test)]
mod tests {
    use super::{CacheConfig, CatalogCache, Probe, RESULT_CEILING, Shared, occupancy, settle};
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
        let cache = CatalogCache::with_capacity(4 * 1024);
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

    /// Two catalogs over one cache evict from the same pool and never read
    /// each other's entries.
    #[test]
    fn catalogs_sharing_one_cache_compete_without_aliasing() {
        let first = CatalogCache::with_capacity(4 * 1024);
        let second = CatalogCache::over(first.entries());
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

    /// The capacity reported is the one a settle put in force, not the one
    /// the cache was built with.
    #[test]
    fn settling_moves_the_reported_capacity() {
        let config = CacheConfig {
            memory: Some(16 * 1024 * 1024),
            ..CacheConfig::default()
        };
        settle(&config);

        let (capacity, _) = occupancy();
        assert_eq!(capacity, config.lookup_share());
    }
}
