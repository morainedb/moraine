//! Each store's cache of SlateDB blocks and SST metadata: one foyer
//! instance per store, sized under the process budget `crate::cache`
//! settles.
//!
//! Metadata and blocks share one instance and are separated by eviction
//! priority rather than by capacity. Blocks tier to disk when a cache
//! directory is configured.

use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use foyer::{
    CacheProperties, Event, EventListener, Hint, HybridCacheBuilder, HybridCachePolicy,
    HybridCacheProperties,
};
use slatedb::db_cache::{CacheFetch, CacheLoader, CachedEntry, CachedKey, DbCache};
use tracing::{info, warn};

use crate::cache::{self, CacheConfig, CacheCounters};

mod allocation;

const CACHE_SHARDS: usize = 8;

static METADATA_EVICTIONS: AtomicU64 = AtomicU64::new(0);

static BLOCK_EVICTIONS: AtomicU64 = AtomicU64::new(0);

/// Which cached keys hold SST metadata, and what each weighs. SlateDB
/// names an entry's kind only on the call that admits it.
static METADATA_ENTRIES: std::sync::LazyLock<std::sync::RwLock<HashMap<CachedKey, u64>>> =
    std::sync::LazyLock::new(|| std::sync::RwLock::new(HashMap::new()));

static METADATA_OCCUPANCY: AtomicU64 = AtomicU64::new(0);

/// Records an admitted metadata entry; one already recorded at the same
/// weight costs only a read lock.
fn metadata_admitted(key: &CachedKey, bytes: u64) {
    if METADATA_ENTRIES
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(key)
        == Some(&bytes)
    {
        return;
    }

    let mut entries = METADATA_ENTRIES
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(previous) = entries.insert(key.clone(), bytes) {
        subtract_metadata_occupancy(previous);
    }

    METADATA_OCCUPANCY.fetch_add(bytes, Ordering::Relaxed);
}

/// Drops a leaving entry's accounting, reporting whether it was metadata.
fn metadata_left(key: &CachedKey) -> bool {
    if !METADATA_ENTRIES
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(key)
    {
        return false;
    }

    let removed = METADATA_ENTRIES
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(key);
    match removed {
        Some(bytes) => {
            subtract_metadata_occupancy(bytes);
            true
        }
        None => false,
    }
}

fn subtract_metadata_occupancy(bytes: u64) {
    let _ = METADATA_OCCUPANCY.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_sub(bytes))
    });
}

type MemoryCache = foyer::Cache<CachedKey, CachedEntry>;

type HybridCache = foyer::HybridCache<CachedKey, CachedEntry>;

/// One store's cache of SlateDB metadata and data blocks, in whichever
/// tiering the process configured.
#[derive(Clone)]
enum Tier {
    Memory(MemoryCache),
    Hybrid(HybridCache),
}

impl Tier {
    fn usage(&self) -> usize {
        match self {
            Self::Memory(cache) => cache.usage(),
            Self::Hybrid(cache) => cache.memory().usage(),
        }
    }

    fn entries(&self) -> usize {
        match self {
            Self::Memory(cache) => cache.entries(),
            Self::Hybrid(cache) => cache.memory().entries(),
        }
    }

    fn resize(&self, capacity: u64) -> bool {
        let capacity = usize::try_from(capacity).unwrap_or(usize::MAX);
        let resized = match self {
            Self::Memory(cache) => cache.resize(capacity),
            Self::Hybrid(cache) => cache.memory().resize(capacity),
        };
        if let Err(error) = resized {
            warn!(capacity, %error, "could not resize a store's block cache");
            return false;
        }
        true
    }
}

/// A store's cache and how many attaches currently hold it. The tier lives
/// for the process: a store's disk device is opened once and never raced
/// by a re-attach.
struct StoreCache {
    tier: Tier,
    attached: AtomicU64,
    capacity: AtomicU64,
    pressure: AtomicU64,
    /// What the latest grant's entry needs admitted. A grant precedes its
    /// insert, so until usage shows it this is the floor a reclaim of
    /// unused allowance leaves the store.
    admitting: AtomicU64,
    budget: Option<u64>,
}

/// Every store's cache, by store, with the sizing in force. The first
/// attach settles the sizing; admissions borrow unused capacity under it.
struct Caches {
    config: Option<CacheConfig>,
    stores: HashMap<StoreLocation, Arc<StoreCache>>,
}

static CACHES: std::sync::LazyLock<std::sync::Mutex<Caches>> = std::sync::LazyLock::new(|| {
    std::sync::Mutex::new(Caches {
        config: None,
        stores: HashMap::new(),
    })
});

/// Serializes attaches, so a store's device is opened once and the first
/// attach's sizing is settled before a second reads it.
static OPENING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn caches() -> std::sync::MutexGuard<'static, Caches> {
    CACHES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Where a store lives: its explicit object namespace and its path within it.
/// Names the store's cache directory, so it must be stable across processes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StoreLocation {
    pub(crate) identity: crate::CacheIdentity,
    pub(crate) path: String,
}

impl StoreLocation {
    /// The directory this store's cache takes under the configured one.
    fn directory(&self) -> String {
        let name = stable_name(&format!("{}/{}", self.identity.directory(), self.path));
        format!("v2-{}", name.simple())
    }

    /// This store's namespace within a cache it may share. Derived from the
    /// same stable name its directory is, so reopening a store recovers the
    /// entries its last run persisted rather than starting cold.
    pub(crate) fn cache_id(&self) -> u64 {
        let name = stable_name(&format!("{}/{}", self.identity.directory(), self.path));
        u64::from_be_bytes(name.as_bytes()[..8].try_into().unwrap_or([0; 8]))
    }
}

/// A name for `location` that every build and process derives alike.
pub(crate) fn stable_name(location: &str) -> uuid::Uuid {
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, location.as_bytes())
}

struct EvictionCounter;

impl EventListener for EvictionCounter {
    type Key = CachedKey;
    type Value = CachedEntry;

    fn on_leave(&self, reason: Event, key: &CachedKey, _: &CachedEntry) {
        let metadata = metadata_left(key);
        if reason != Event::Evict {
            return;
        }
        if metadata {
            &METADATA_EVICTIONS
        } else {
            &BLOCK_EVICTIONS
        }
        .fetch_add(1, Ordering::Relaxed);
    }
}

/// One attach's handle on its store's cache. Metadata enters hinted
/// `Normal` and data blocks `Low`, so metadata is evicted only once every
/// data block is gone, up to [`METADATA_PRIORITY_POOL_RATIO`] of the
/// capacity.
struct BlockCache {
    store: Arc<StoreCache>,
    counters: Arc<CacheCounters>,
}

impl BlockCache {
    fn tier(&self) -> &Tier {
        &self.store.tier
    }

    fn record_disk_hit(&self, metadata: bool) {
        self.counters.record_disk_hit(metadata);
        cache::process_counters().record_disk_hit(metadata);
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        self.store.attached.fetch_sub(1, Ordering::AcqRel);
        self.store.release();
    }
}

fn as_bytes(size: usize) -> u64 {
    u64::try_from(size).unwrap_or(u64::MAX)
}

fn fill_failed(error: impl std::error::Error + Send + Sync + 'static) -> slatedb::Error {
    slatedb::Error::unavailable("cache fill failed".to_owned()).with_source(Box::new(error))
}

impl BlockCache {
    async fn fetch(
        &self,
        key: CachedKey,
        loader: CacheLoader,
        metadata: bool,
    ) -> Result<CacheFetch, slatedb::Error> {
        // Served straight off the memory tier, because foyer re-enqueues
        // a `get_or_fetch` hit to the disk tier whatever answered it, and
        // sizing that write serializes the whole entry on this task --
        // milliseconds for an SST filter. A plain memory read skips it.
        if let Tier::Hybrid(cache) = self.tier()
            && let Some(hit) = cache.memory().get(&key)
        {
            let entry = hit.value().clone();
            if metadata {
                metadata_admitted(&key, as_bytes(entry.size()));
            }
            return Ok(CacheFetch::hit(entry));
        }

        // Past the memory tier, so a hybrid fetch from here reads the disk
        // tier or runs the loader, and wants the headroom either way.
        let tiered = matches!(self.tier(), Tier::Hybrid(_));
        if tiered {
            self.store.reserve(4096);
        }
        let store = Arc::clone(&self.store);
        let fetched = Arc::new(AtomicBool::new(false));
        let loader = {
            let fetched = Arc::clone(&fetched);
            move || async move {
                fetched.store(true, Ordering::Relaxed);
                let entry = loader().await?;
                store.reserve(as_bytes(entry.size()));
                Ok::<_, slatedb::Error>(entry)
            }
        };
        let hint = if metadata { Hint::Normal } else { Hint::Low };
        let entry = match self.tier() {
            Tier::Memory(cache) => {
                // The memory tier reads its spawner from the ambient runtime
                // inside the call, so the guard must be held across the call.
                let fetch = {
                    let _guard = cache::runtime().map(|runtime| runtime.enter());
                    cache.get_or_fetch(&key, move || async move {
                        loader()
                            .await
                            .map(|entry| (entry, CacheProperties::default().with_hint(hint)))
                    })
                };

                fetch
                    .await
                    .map(|entry| entry.value().clone())
                    .map_err(fill_failed)?
            }
            Tier::Hybrid(cache) => cache
                .get_or_fetch(&key, move || async move {
                    loader()
                        .await
                        .map(|entry| (entry, HybridCacheProperties::default().with_hint(hint)))
                })
                .await
                .map(|entry| entry.value().clone())
                .map_err(fill_failed)?,
        };

        let from_store = fetched.load(Ordering::Relaxed);
        if tiered && !from_store {
            self.record_disk_hit(metadata);
        }
        if metadata {
            metadata_admitted(&key, as_bytes(entry.size()));
        }
        // The loader ran exactly when this fetch went to object storage,
        // which is what a miss is; a disk-tier read is a hit the cache
        // served.
        Ok(if from_store {
            CacheFetch::miss(entry)
        } else {
            CacheFetch::hit(entry)
        })
    }

    /// `metadata` says which of SlateDB's getters this serves: the ledger
    /// cannot say, because a key that reaches the disk tier left the ledger
    /// when it left memory.
    async fn read(
        &self,
        key: &CachedKey,
        metadata: bool,
    ) -> Result<Option<CachedEntry>, slatedb::Error> {
        match self.tier() {
            Tier::Memory(cache) => Ok(cache.get(key).map(|entry| entry.value().clone())),
            Tier::Hybrid(cache) => {
                let resident = cache.memory().contains(key);
                if !resident {
                    self.store.reserve(4096);
                }
                let entry = cache
                    .get(key)
                    .await
                    .map(|entry| entry.map(|entry| entry.value().clone()))
                    .map_err(fill_failed)?;
                if !resident && let Some(entry) = entry.as_ref() {
                    self.record_disk_hit(metadata);
                    // The read promoted it back into memory, so the ledger
                    // counts it again.
                    if metadata {
                        metadata_admitted(key, as_bytes(entry.size()));
                    }
                }
                Ok(entry)
            }
        }
    }
}

#[async_trait]
impl DbCache for BlockCache {
    async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.read(key, false).await
    }

    async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.read(key, true).await
    }

    async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.read(key, true).await
    }

    async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        self.read(key, true).await
    }

    /// SlateDB does not say what this admits, so everything arriving here
    /// is treated as a block; metadata is protected again on its next
    /// `fetch_*` read.
    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.store.reserve(as_bytes(value.size()));
        match self.tier() {
            Tier::Memory(cache) => {
                cache.insert_with_properties(
                    key,
                    value,
                    CacheProperties::default().with_hint(Hint::Low),
                );
            }
            Tier::Hybrid(cache) => {
                cache.insert_with_properties(
                    key,
                    value,
                    HybridCacheProperties::default().with_hint(Hint::Low),
                );
            }
        }
    }

    async fn remove(&self, key: &CachedKey) {
        match self.tier() {
            Tier::Memory(cache) => {
                cache.remove(key);
            }
            Tier::Hybrid(cache) => cache.remove(key),
        }
    }

    fn entry_count(&self) -> u64 {
        as_bytes(self.tier().entries())
    }

    async fn fetch_block(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch(key, loader, false).await
    }

    async fn fetch_index(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch(key, loader, true).await
    }

    async fn fetch_filter(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch(key, loader, true).await
    }

    async fn fetch_stats(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch(key, loader, true).await
    }
}

fn memory_cache(capacity: u64) -> MemoryCache {
    foyer::CacheBuilder::new(usize::try_from(capacity).unwrap_or(usize::MAX))
        .with_shards(CACHE_SHARDS)
        .with_eviction_config(cache::eviction_config())
        .with_weighter(|_: &CachedKey, value: &CachedEntry| value.size())
        .with_event_listener(Arc::new(EvictionCounter))
        .build()
}

/// The cache for the store at `location`, opened to `config` if this is
/// the process's first attach and otherwise to the sizing already in
/// force. Every attach of one store shares its cache. `None` only when
/// the cache runtime is unavailable; never an error.
pub(crate) async fn shared(
    config: &CacheConfig,
    location: StoreLocation,
    counters: Arc<CacheCounters>,
) -> Option<Arc<dyn DbCache>> {
    let _opening = OPENING.lock().await;

    let settled = settled_config(config).await;
    let existing = caches().stores.get(&location).cloned();
    let store = match existing {
        Some(store) => store,
        None => open_store_cache(&settled, location).await,
    };

    store.attached.fetch_add(1, Ordering::AcqRel);

    Some(Arc::new(BlockCache { store, counters }) as Arc<dyn DbCache>)
}

/// The sizing in force, settling `config` if this is the first attach.
async fn settled_config(config: &CacheConfig) -> CacheConfig {
    let settled = caches().config.clone();
    let Some(settled) = settled else {
        cache::settle(config).await;
        caches().config = Some(config.clone());
        return config.clone();
    };

    if settled != *config {
        warn!(
            requested_memory = config.memory,
            requested_disk_size = config.disk_size,
            requested_dir = ?config.dir,
            in_force_memory = settled.memory,
            in_force_disk_size = settled.disk_size,
            in_force_dir = ?settled.dir,
            "cache sizing is process-wide and already settled; this attach's cache options are ignored. Set them on the first attach in the process."
        );
    }
    settled
}

/// Opens the cache for a store attached for the first time in this
/// process, on disk under its own directory when one is configured.
async fn open_store_cache(settled: &CacheConfig, location: StoreLocation) -> Arc<StoreCache> {
    let (_, shared_bytes) = settled.slots();
    let initial = as_bytes(CACHE_SHARDS);
    let hybrid = match settled.dir.as_ref() {
        Some(dir) => {
            let dir = dir.join(location.directory()).join("blocks");
            let (_, disk) = settled.disk_slots();
            hybrid(&dir, initial, disk).await
        }
        None => None,
    };
    let tier = hybrid.map_or_else(|| Tier::Memory(memory_cache(initial)), Tier::Hybrid);
    // Construction needs a byte per shard; an empty store reserves no memory.
    let capacity = if tier.resize(0) { 0 } else { initial };
    info!(
        identity = ?location.identity,
        path = %location.path,
        disk = matches!(tier, Tier::Hybrid(_)),
        "opened a store's block cache"
    );

    let store = Arc::new(StoreCache {
        tier,
        attached: AtomicU64::new(0),
        capacity: AtomicU64::new(capacity),
        pressure: AtomicU64::new(0),
        admitting: AtomicU64::new(0),
        budget: Some(shared_bytes),
    });
    caches().stores.insert(location, Arc::clone(&store));
    store
}

/// A store's block cache backed by memory over a disk device at `dir`.
async fn hybrid(dir: &Path, memory: u64, disk: u64) -> Option<HybridCache> {
    let memory = HybridCacheBuilder::new()
        .with_event_listener(Arc::new(EvictionCounter))
        .with_policy(HybridCachePolicy::WriteOnInsertion)
        .memory(usize::try_from(memory).unwrap_or(usize::MAX))
        .with_shards(CACHE_SHARDS)
        .with_eviction_config(cache::eviction_config())
        .with_weighter(|_: &CachedKey, value: &CachedEntry| value.size());

    cache::disk_tier(memory, dir, disk).await
}

#[cfg(test)]
pub(crate) struct TestCache {
    pub(crate) handle: Arc<dyn DbCache>,
    /// The counters the handle attributes disk-tier hits to; pass them to
    /// the store's metrics recorder to see hits and misses beside them.
    pub(crate) counters: Arc<CacheCounters>,
    tier: Tier,
}

#[cfg(test)]
impl TestCache {
    pub(crate) async fn new(memory: u64, disk: Option<&Path>) -> Self {
        let tier = match disk {
            Some(path) => Tier::Hybrid(hybrid(path, memory, 64 * 1024 * 1024).await.unwrap()),
            None => Tier::Memory(memory_cache(memory)),
        };
        let counters = cache::store_counters();
        let handle = Arc::new(BlockCache {
            store: Arc::new(StoreCache {
                tier: tier.clone(),
                attached: AtomicU64::new(1),
                capacity: AtomicU64::new(memory),
                pressure: AtomicU64::new(0),
                admitting: AtomicU64::new(0),
                budget: None,
            }),
            counters: Arc::clone(&counters),
        });
        Self {
            handle,
            counters,
            tier,
        }
    }

    pub(crate) fn resize(&self, bytes: u64) {
        self.tier.resize(bytes);
    }

    pub(crate) fn usage(&self) -> usize {
        self.tier.usage()
    }

    /// Bytes the disk tier has written, `None` without one.
    pub(crate) fn disk_write_bytes(&self) -> Option<usize> {
        match &self.tier {
            Tier::Hybrid(cache) => Some(cache.statistics().disk_write_bytes()),
            Tier::Memory(_) => None,
        }
    }
}

#[cfg(test)]
mod allocation_tests;

/// The block cache's part of [`cache_status`](crate::cache::cache_status):
/// the sizing in force and what every store's tier holds.
pub(crate) struct BlockStatus {
    pub(crate) settled: CacheConfig,
    pub(crate) attached_stores: u64,
    /// Every tier's memory usage, metadata included.
    pub(crate) occupancy_bytes: u64,
    pub(crate) metadata_occupancy_bytes: u64,
    pub(crate) metadata_evictions: u64,
    pub(crate) block_evictions: u64,
    /// Whether any store tiers to disk.
    pub(crate) hybrid: bool,
}

/// `None` before the first attach settles the sizing.
pub(crate) fn status() -> Option<BlockStatus> {
    let caches = caches();
    let settled = caches.config.clone()?;
    let usage: usize = caches.stores.values().map(|store| store.tier.usage()).sum();
    let attached_stores = caches
        .stores
        .values()
        .map(|store| store.attached.load(Ordering::Acquire))
        .sum();
    let hybrid = caches
        .stores
        .values()
        .any(|store| matches!(store.tier, Tier::Hybrid(_)));

    Some(BlockStatus {
        settled,
        attached_stores,
        occupancy_bytes: u64::try_from(usage).unwrap_or(u64::MAX),
        metadata_occupancy_bytes: METADATA_OCCUPANCY.load(Ordering::Relaxed),
        metadata_evictions: METADATA_EVICTIONS.load(Ordering::Relaxed),
        block_evictions: BLOCK_EVICTIONS.load(Ordering::Relaxed),
        hybrid,
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn cache_directories_separate_namespace_and_path_components() {
        let location = |namespace: &str, path: &str| StoreLocation {
            identity: crate::CacheIdentity::new(namespace),
            path: path.to_owned(),
        };
        assert_eq!(
            location("endpoint-a/bucket", "catalog").directory(),
            location("endpoint-a/bucket", "catalog").directory()
        );
        assert_ne!(
            location("endpoint-a/bucket", "catalog").directory(),
            location("endpoint-b/bucket", "catalog").directory()
        );
        assert_ne!(
            location("namespace/a", "b").directory(),
            location("namespace", "a/b").directory()
        );
    }

    const RESTART_PHASE: &str = "MORAINE_CACHE_RESTART_PHASE";

    const RESTART_ROOT: &str = "MORAINE_CACHE_RESTART_ROOT";

    async fn run_restart_phase(phase: &str, root: &std::path::Path) {
        use futures::TryStreamExt;
        use object_store::{ObjectStore, ObjectStoreExt, local::LocalFileSystem};
        use slatedb::{
            Db, DbReader,
            config::{FlushOptions, FlushType, PutOptions, Settings, WriteOptions},
        };

        let store_root = root.join("store");
        let cache_root = root.join("cache");
        std::fs::create_dir_all(&store_root).unwrap();
        let object_store = Arc::new(LocalFileSystem::new_with_prefix(&store_root).unwrap());

        if phase == "seed" {
            let settings = Settings {
                flush_interval: None,
                ..Settings::default()
            };
            for (path, value) in [("a", b"catalog-a"), ("b", b"catalog-b")] {
                let db = Db::builder(path, object_store.clone())
                    .with_settings(settings.clone())
                    .build()
                    .await
                    .unwrap();
                db.put_with_options(
                    b"key",
                    value,
                    &PutOptions::default(),
                    &WriteOptions::default(),
                )
                .await
                .unwrap();
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await
                .unwrap();
                db.close().await.unwrap();

                // Leave only flushed SSTs, so a reader must go through
                // the cache rather than replay the WAL.
                let wal = object_store::path::Path::from(format!("{path}/wal"));
                let objects: Vec<_> = object_store.list(Some(&wal)).try_collect().await.unwrap();
                for object in objects {
                    object_store.delete(&object.location).await.unwrap();
                }
            }
            std::process::exit(0);
        }

        let config = CacheConfig {
            parquet_percent: None,
            memory: Some(8 * 1024 * 1024),
            dir: Some(cache_root),
            disk_size: Some(64 * 1024 * 1024),
        };
        let order = if phase == "reversed" {
            [("b", b"catalog-b"), ("a", b"catalog-a")]
        } else {
            [("a", b"catalog-a"), ("b", b"catalog-b")]
        };

        for (path, expected) in order {
            let location = StoreLocation {
                identity: crate::CacheIdentity::local(object_store.as_ref()).unwrap(),
                path: path.to_owned(),
            };
            let cache = shared(&config, location, cache::store_counters())
                .await
                .unwrap();
            let counters = cache::store_counters();
            let reader = DbReader::builder(path, object_store.clone())
                .with_db_cache(cache, 1)
                .with_metrics_recorder(cache::recorder(Arc::clone(&counters)))
                .build()
                .await
                .unwrap();
            let found = reader.get(b"key").await.unwrap().unwrap();
            assert_eq!(
                found.as_ref(),
                expected,
                "cache served {path} another store's block"
            );
            reader.close().await.unwrap();

            let tally = counters.tally();
            let (hits, misses) = (
                tally.metadata_hits + tally.block_hits,
                tally.metadata_misses + tally.block_misses,
            );
            match phase {
                "warm" => assert!(misses > 0, "{path} read no blocks: {tally:?}"),
                "probe" => {
                    assert_eq!(misses, 0, "{path} missed the recovered cache: {tally:?}");
                    assert!(hits > 0, "{path} read no blocks: {tally:?}");
                }
                _ => {}
            }
        }

        // The disk tier writes on insertion but lands the write later; a
        // phase exiting before the last block lands leaves it to the next
        // phase as a miss.
        let stores: Vec<Arc<StoreCache>> = caches().stores.values().cloned().collect();
        for store in stores {
            if let Tier::Hybrid(cache) = &store.tier {
                cache.storage().wait().await;
            }
        }
    }

    /// Blocks one process read are served from disk to the next process
    /// attaching the same stores in the same order, and a different order
    /// can only miss: each store's cache is its own directory.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_restarted_process_reads_flushed_blocks_from_disk() {
        if let Ok(phase) = std::env::var(RESTART_PHASE) {
            let root = PathBuf::from(std::env::var_os(RESTART_ROOT).unwrap());
            run_restart_phase(&phase, &root).await;
            return;
        }

        let root = std::env::temp_dir().join(format!(
            "moraine-cache-restart-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let test_name =
            "store::block_cache::tests::a_restarted_process_reads_flushed_blocks_from_disk";

        for phase in ["seed", "warm", "probe", "reversed"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test_name, "--nocapture"])
                .env(RESTART_PHASE, phase)
                .env(RESTART_ROOT, &root)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{phase} subprocess failed:\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        std::fs::remove_dir_all(root).unwrap();
    }

    /// The first store's cache config stands; a later store is served the
    /// same cache whatever it asks for.
    #[tokio::test]
    async fn a_later_attachs_cache_options_are_reported_as_ignored() {
        let first = CacheConfig {
            parquet_percent: None,
            memory: Some(4 * 1024 * 1024),
            ..CacheConfig::default()
        };
        let location = |path: &str| StoreLocation {
            identity: crate::CacheIdentity::default(),
            path: path.to_owned(),
        };
        let built = shared(&first, location("first"), cache::store_counters()).await;

        // Whatever the second asks for, it is sized by the first's config.
        let second = CacheConfig {
            parquet_percent: None,
            memory: Some(64 * 1024 * 1024),
            dir: Some(std::path::PathBuf::from("/tmp/moraine-ignored")),
            disk_size: Some(1),
        };
        let served = shared(&second, location("second"), cache::store_counters()).await;
        assert_eq!(built.is_some(), served.is_some());
        assert!(
            caches()
                .config
                .as_ref()
                .is_some_and(|settled| settled.memory != second.memory),
            "the first config must be the one in force"
        );
    }
}
