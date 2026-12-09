//! What every cache in the process shares: one memory budget split into
//! shares, the sizing the first attach settles, and the tallies read back.
//!
//! Three caches draw on it. The block cache in `store::block_cache` holds
//! SlateDB blocks and SST metadata per store. The Parquet cache in
//! `data_file::parquet_cache` holds parsed Parquet footers and row
//! summaries. Lookup retention in `catalog::handle` holds decoded results
//! at one store revision under [`budget::Budget`].

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, LruConfig, PsyncIoEngineConfig, RecoverMode,
    Spawner,
};
use tracing::{info, warn};

use crate::{data_file, store::block_cache};

pub(crate) mod budget;
pub(crate) mod tally;

pub(crate) use tally::{
    CacheCounters, RequestOp, RequestStore, process_counters, recorder, store_counters,
};
pub use tally::{
    CacheStatus, CacheTally, MemoryTally, ObjectStoreTally, RowSummaryOccupancy, cache_tally,
};

static LOOKUP_BUDGET: std::sync::OnceLock<Arc<budget::Budget>> = std::sync::OnceLock::new();

pub(crate) fn lookup_budget() -> Arc<budget::Budget> {
    Arc::clone(
        LOOKUP_BUDGET.get_or_init(|| budget::Budget::new(CacheConfig::default().lookup_share())),
    )
}

/// Memory the cache takes when no budget is configured: SlateDB's
/// single-store default (512 MiB of blocks, 128 MiB of metadata).
const DEFAULT_CACHE_MEMORY: u64 = 640 * 1024 * 1024;

/// The most of the cache SST metadata may hold under eviction protection.
const METADATA_PRIORITY_POOL_RATIO: f64 = 0.9;

/// The standing Parquet share's divisor against each budget, an
/// eightieth, when an attach asks for no share of its own.
const PARQUET_METADATA_SHARE_DIVISOR: u64 = 80;

/// Bytes of disk the block slot's device takes when no cap is configured
/// (SlateDB's own default).
pub(crate) const DEFAULT_CACHE_DISK: u64 = 16 * 1024 * 1024 * 1024;

/// The most files a store's disk device is cut into. Each block is one
/// open file for the life of the process, and one process attaches many
/// stores under one descriptor limit.
const DISK_CACHE_BLOCKS: u64 = 64;

/// The smallest block the disk device is cut into; foyer's own default,
/// and the largest entry the device can hold.
const MIN_DISK_CACHE_BLOCK: u64 = 16 * 1024 * 1024;

/// The block size for a disk device of `capacity` bytes: the capacity over
/// [`DISK_CACHE_BLOCKS`], never below [`MIN_DISK_CACHE_BLOCK`].
pub(crate) fn disk_cache_block_size(capacity: u64) -> u64 {
    (capacity / DISK_CACHE_BLOCKS).max(MIN_DISK_CACHE_BLOCK)
}

/// How the process's cache is built. The first store to open decides it;
/// later stores share what it built, whatever they ask for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CacheConfig {
    /// Memory budget across block, Parquet, and lookup retention.
    pub(crate) memory: Option<u64>,
    /// The block slot's disk device, when one is configured.
    pub(crate) dir: Option<PathBuf>,
    /// That device's byte cap.
    pub(crate) disk_size: Option<u64>,
    /// Percent of each budget the Parquet slot takes, in both memory and
    /// disk. Unset takes one eightieth of each budget.
    pub(crate) parquet_percent: Option<u32>,
}

/// The widest Parquet share a caller may ask for. The slot it competes
/// with holds SlateDB's own metadata and blocks, which a lookup needs
/// before it needs a summary.
const MAX_PARQUET_PERCENT: u32 = 50;

impl CacheConfig {
    pub(crate) fn lookup_share(&self) -> u64 {
        self.memory.unwrap_or(DEFAULT_CACHE_MEMORY).max(2) / 8
    }

    /// Bytes for scoped Parquet metadata and for the one cache SlateDB
    /// metadata and data blocks share.
    pub(crate) fn slots(&self) -> (u64, u64) {
        let budget = self.memory.unwrap_or(DEFAULT_CACHE_MEMORY).max(2);
        let parquet_metadata = self.parquet_share(budget);
        let shared = budget
            .saturating_sub(parquet_metadata)
            .saturating_sub(self.lookup_share())
            .max(1);

        (parquet_metadata, shared)
    }

    /// The Parquet slot's bytes out of `budget`: the share asked for, or
    /// the standing one an eightieth wide. Both come out of the budget, so
    /// lookup retention and the two slots always sum to it.
    fn parquet_share(&self, budget: u64) -> u64 {
        match self.parquet_percent {
            Some(percent) => {
                budget.saturating_mul(u64::from(percent.min(MAX_PARQUET_PERCENT))) / 100
            }
            None => budget / PARQUET_METADATA_SHARE_DIVISOR,
        }
    }

    /// Bytes for the one Parquet device and for each store's own, out of
    /// the configured cap. One store's two devices sum to it, so the cap is
    /// the whole size a single-store process takes.
    ///
    /// A share too small to cut into blocks is no device at all: it comes
    /// back as zero, the store keeps the whole cap, and the Parquet slot
    /// stays in memory rather than opening a device that holds less than
    /// one of its own blocks.
    pub(crate) fn disk_slots(&self) -> (u64, u64) {
        let budget = self.disk_size.unwrap_or(DEFAULT_CACHE_DISK);
        let parquet_disk = self.parquet_share(budget);
        if parquet_disk < MIN_PARQUET_DISK {
            return (0, budget);
        }

        (parquet_disk, budget.saturating_sub(parquet_disk).max(1))
    }
}

/// Bytes of `capacity` metadata holds before it is demoted to compete with
/// data blocks.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a share of a byte count; the ratio is a fixed fraction under 1"
)]
pub(crate) fn metadata_ceiling(capacity: u64) -> u64 {
    (capacity as f64 * METADATA_PRIORITY_POOL_RATIO) as u64
}

/// Bytes of a store's SST metadata a meta slot of `capacity` cannot hold,
/// or `None` when it holds all of it.
pub(crate) fn metadata_shortfall(metadata_bytes: u64, capacity: u64) -> Option<u64> {
    metadata_bytes
        .checked_sub(capacity)
        .filter(|shortfall| *shortfall > 0)
}

/// Bytes of a store's index subspace that its share of a block slot of
/// `capacity`, split evenly over `attached_stores`, cannot hold; `None`
/// when the share holds all of it.
pub(crate) fn index_share_shortfall(
    index_bytes: u64,
    capacity: u64,
    attached_stores: u64,
) -> Option<u64> {
    let share = capacity / attached_stores.max(1);
    index_bytes
        .checked_sub(share)
        .filter(|shortfall| *shortfall > 0)
}

static PARQUET_METADATA_MEMORY: AtomicU64 =
    AtomicU64::new(DEFAULT_CACHE_MEMORY / PARQUET_METADATA_SHARE_DIVISOR);

static PARQUET_METADATA_EVICTIONS: AtomicU64 = AtomicU64::new(0);

/// The process-wide allowance for parsed Parquet metadata and file row-id
/// summaries, reserved from the first attach's memory budget.
pub(crate) fn parquet_metadata_memory() -> usize {
    usize::try_from(PARQUET_METADATA_MEMORY.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
}

/// Records one Parquet cache eviction, of either kind.
pub(crate) fn parquet_evicted() {
    PARQUET_METADATA_EVICTIONS.fetch_add(1, Ordering::Relaxed);
}

/// The eviction config both tiers take. Must be LRU: it is the only policy
/// that honours the `Hint` separating metadata from blocks.
pub(crate) fn eviction_config() -> LruConfig {
    LruConfig {
        high_priority_pool_ratio: METADATA_PRIORITY_POOL_RATIO,
    }
}

/// Applies the first attach's sizing to the process: the Parquet
/// allowance, and where the Parquet cache keeps its disk tier.
pub(crate) async fn settle(config: &CacheConfig) {
    LOOKUP_BUDGET.get_or_init(|| budget::Budget::new(config.lookup_share()));
    let (parquet_metadata_bytes, shared_bytes) = config.slots();
    PARQUET_METADATA_MEMORY.store(parquet_metadata_bytes, Ordering::Relaxed);
    let (parquet_disk, _) = config.disk_slots();
    // The directory keeps its old name so an existing disk tier stays
    // readable; the suffix is the encoding's version, not the cache's.
    let parquet_dir = (parquet_disk > 0)
        .then(|| config.dir.as_deref().map(|dir| dir.join("auxiliary-v2")))
        .flatten();
    data_file::install_parquet_cache(
        usize::try_from(parquet_metadata_bytes).unwrap_or(usize::MAX),
        parquet_dir,
        parquet_disk,
    )
    .await;

    info!(
        shared_bytes,
        metadata_ceiling = metadata_ceiling(shared_bytes),
        parquet_metadata_bytes,
        disk = config.dir.is_some(),
        "settled the process's cache sizing"
    );
}

/// The least disk a Parquet device is worth opening with: four of
/// foyer's blocks, under which it holds less than it is cut into and the
/// device will not open at all.
const MIN_PARQUET_DISK: u64 = 4 * MIN_DISK_CACHE_BLOCK;

/// The runtime the cache spawns its fetch and flush tasks on. Must not be
/// an attach's runtime: the cache outlives every attach, and tokio cancels
/// a dead runtime's tasks.
static CACHE_RUNTIME: std::sync::LazyLock<Option<Arc<tokio::runtime::Runtime>>> =
    std::sync::LazyLock::new(|| build_cache_runtime().map(Arc::new));

fn build_cache_runtime() -> Option<tokio::runtime::Runtime> {
    match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("moraine-cache")
        .enable_all()
        .build()
    {
        Ok(runtime) => Some(runtime),
        Err(error) => {
            warn!(
                %error,
                "could not start the cache runtime; the block cache stays in memory"
            );
            None
        }
    }
}

/// Finishes `memory` as a hybrid cache over a disk device of `disk` bytes
/// at `dir`, recovering whatever an earlier process left there. Entries
/// are written on insertion, so a process need not shut down cleanly for
/// the next one to find them. `None` if the device or the cache runtime
/// will not open; every caller degrades to memory rather than failing.
pub(crate) async fn disk_tier<K, V>(
    memory: foyer::HybridCacheBuilderPhaseMemory<K, V, foyer::DefaultHasher>,
    dir: &Path,
    disk: u64,
) -> Option<foyer::HybridCache<K, V>>
where
    K: foyer::StorageKey,
    V: foyer::StorageValue,
{
    if let Err(error) = std::fs::create_dir_all(dir) {
        warn!(directory = %dir.display(), %error, "could not create the cache directory");
        return None;
    }
    let capacity = usize::try_from(disk).unwrap_or(usize::MAX);
    let device = match FsDeviceBuilder::new(dir).with_capacity(capacity).build() {
        Ok(device) => device,
        Err(error) => {
            warn!(directory = %dir.display(), %error, "could not open the cache device");
            return None;
        }
    };
    let spawner = Spawner::from(CACHE_RUNTIME.as_ref()?.handle().clone());

    let block_size = usize::try_from(disk_cache_block_size(disk)).unwrap_or(usize::MAX);
    let built = memory
        .storage()
        .with_recover_mode(RecoverMode::Quiet)
        .with_spawner(spawner)
        .with_io_engine_config(PsyncIoEngineConfig::new())
        .with_engine_config(BlockEngineConfig::new(device).with_block_size(block_size))
        .build()
        .await;
    match built {
        Ok(cache) => Some(cache),
        Err(error) => {
            warn!(directory = %dir.display(), %error, "could not build the hybrid cache");
            None
        }
    }
}

/// Current process-wide cache sizing and occupancy, summed over every
/// store's cache. The metadata figure is the ceiling past which metadata
/// stops being protected, not a partition; the block figure is the whole
/// budget.
#[must_use]
pub fn cache_status() -> CacheStatus {
    let Some(blocks) = block_cache::status() else {
        return CacheStatus::default();
    };
    let (_, shared_bytes) = blocks.settled.slots();
    let (parquet_capacity, parquet_usage) = data_file::parquet_occupancy();

    CacheStatus {
        attached_stores: blocks.attached_stores,
        metadata_capacity_bytes: metadata_ceiling(shared_bytes),
        metadata_occupancy_bytes: blocks.metadata_occupancy_bytes,
        metadata_evictions: blocks.metadata_evictions,
        block_capacity_bytes: shared_bytes,
        block_occupancy_bytes: blocks
            .occupancy_bytes
            .saturating_sub(blocks.metadata_occupancy_bytes),
        block_evictions: blocks.block_evictions,
        block_disk_capacity_bytes: blocks
            .hybrid
            .then(|| blocks.settled.disk_size.unwrap_or(DEFAULT_CACHE_DISK)),
        parquet_metadata_capacity_bytes: parquet_capacity,
        parquet_metadata_occupancy_bytes: parquet_usage,
        parquet_metadata_evictions: PARQUET_METADATA_EVICTIONS.load(Ordering::Relaxed),
        lookup_capacity_bytes: blocks.settled.lookup_share(),
        lookup_occupancy_bytes: lookup_budget().used(),
        row_summaries: data_file::row_summary_occupancy(),
    }
}

/// The runtime the caches spawn their fetch and flush tasks on; `None`
/// when it could not start, in which case every tier stays in memory.
pub(crate) fn runtime() -> Option<&'static Arc<tokio::runtime::Runtime>> {
    CACHE_RUNTIME.as_ref()
}

#[cfg(test)]
mod tests {
    use foyer::{CacheProperties, Hint};

    use super::*;
    use crate::store::block_cache::{StoreLocation, shared};

    /// The budget splits across both SlateDB slots and parsed Parquet
    /// metadata, with data blocks retaining the largest share.
    #[test]
    fn the_budget_includes_parquet_metadata() {
        let config = CacheConfig {
            parquet_percent: None,
            memory: Some(1_000),
            ..CacheConfig::default()
        };
        let (parquet, shared) = config.slots();
        assert_eq!(parquet + shared + config.lookup_share(), 1_000);
        assert!(parquet < shared);
    }

    /// An unset budget totals SlateDB's single-store default, with metadata
    /// free to grow into most of it.
    #[test]
    fn an_unset_budget_matches_one_stores_defaults() {
        let (parquet, shared) = CacheConfig::default().slots();
        assert_eq!(
            parquet + shared + CacheConfig::default().lookup_share(),
            DEFAULT_CACHE_MEMORY
        );
        assert_eq!(parquet, 8 * 1024 * 1024);
        assert_eq!(shared, 552 * 1024 * 1024);
        assert!(metadata_ceiling(shared) > 4 * 120 * 1024 * 1024);
    }

    /// The parsed-metadata allowance scales with the budget and is deducted
    /// from the shared slot.
    #[test]
    fn the_parquet_allowance_scales_with_the_budget() {
        let allowance = |memory: u64| {
            CacheConfig {
                parquet_percent: None,
                memory: Some(memory),
                ..CacheConfig::default()
            }
            .slots()
            .0
        };

        assert_eq!(allowance(DEFAULT_CACHE_MEMORY), 8 * 1024 * 1024);
        // A 4 GiB budget: 51.2 MiB.
        assert_eq!(allowance(4 * 1024 * 1024 * 1024), 53_687_091);
        // The share follows the budget rather than stopping at a ceiling.
        assert_eq!(
            allowance(64 * 1024 * 1024 * 1024),
            64 * 1024 * 1024 * 1024 / PARQUET_METADATA_SHARE_DIVISOR
        );
    }

    /// A disk device holds at most 64 files however large it is, and never
    /// cuts finer than foyer's 16 MiB block.
    #[test]
    fn a_disk_device_is_cut_into_at_most_sixty_four_blocks() {
        let mib = 1024 * 1024;
        assert_eq!(disk_cache_block_size(64 * mib), 16 * mib);
        assert_eq!(disk_cache_block_size(1024 * mib), 16 * mib);
        assert_eq!(disk_cache_block_size(DEFAULT_CACHE_DISK), 256 * mib);
        assert_eq!(disk_cache_block_size(100 * 1024 * mib), 1600 * mib);
        for capacity in [64 * mib, DEFAULT_CACHE_DISK, 100 * 1024 * mib] {
            assert!(capacity / disk_cache_block_size(capacity) <= DISK_CACHE_BLOCKS);
        }
    }

    /// A store's share of the block slot is the whole over the attached
    /// count; an index larger than the share is short by the difference.
    #[test]
    fn an_index_larger_than_its_block_share_reports_its_shortfall() {
        let gib = 1024 * 1024 * 1024;
        assert_eq!(index_share_shortfall(0, 0, 0), None);
        assert_eq!(index_share_shortfall(gib, 2 * gib, 1), None);
        assert_eq!(index_share_shortfall(gib, 2 * gib, 2), None);
        assert_eq!(index_share_shortfall(gib + 1, 2 * gib, 2), Some(1));
        assert_eq!(
            index_share_shortfall(3 * gib / 2, 2 * gib, 2),
            Some(gib / 2)
        );
        assert_eq!(index_share_shortfall(3 * gib / 2, 16 * gib, 4), None);
    }

    /// A meta slot smaller than the store's SST metadata reports what it
    /// cannot hold; equal is not a shortfall.
    #[test]
    fn a_meta_slot_smaller_than_the_store_reports_its_shortfall() {
        assert_eq!(metadata_shortfall(0, 0), None);
        assert_eq!(metadata_shortfall(625_189_215, 625_189_215), None);
        assert_eq!(metadata_shortfall(625_189_215, 850_604_851), None);

        // Metadata protection covers 90% of the block share after lookup retention.
        let (_, shared) = CacheConfig::default().slots();
        assert_eq!(
            metadata_shortfall(625_189_215, metadata_ceiling(shared)),
            Some(104_256_659)
        );
    }

    /// Metadata outlives every data block under pressure; this also pins
    /// the eviction algorithm to LRU, the only one honouring the hint.
    #[test]
    fn blocks_are_evicted_before_metadata() {
        // One shard: foyer divides the capacity across eight by default, and
        // a protected pool is a share of a *shard*, so a cache this small
        // would otherwise be measuring the sharding rather than the policy.
        let cache: foyer::Cache<u64, u64> = foyer::CacheBuilder::new(64)
            .with_shards(1)
            .with_eviction_config(eviction_config())
            .with_weighter(|_: &u64, _: &u64| 1)
            .build();

        cache.insert_with_properties(0, 0, CacheProperties::default().with_hint(Hint::Normal));
        for block in 1..512 {
            cache.insert_with_properties(
                block,
                block,
                CacheProperties::default().with_hint(Hint::Low),
            );
        }

        assert!(
            cache.get(&0).is_some(),
            "metadata evicted before the blocks"
        );
    }

    /// A budget too small to split still yields usable slots rather than
    /// a zero-capacity cache.
    #[test]
    fn a_tiny_budget_still_splits() {
        let config = CacheConfig {
            parquet_percent: None,
            memory: Some(1),
            ..CacheConfig::default()
        };
        let (parquet, shared) = config.slots();
        assert_eq!(parquet, 0);
        assert!(shared >= 1);
    }

    /// The public status reports the actual live memory-cache dimensions,
    /// and occupancy never exceeds the capacity enforcing it.
    #[tokio::test]
    async fn cache_status_reports_live_memory_dimensions() {
        let location = StoreLocation {
            identity: crate::CacheIdentity::default(),
            path: "status".to_owned(),
        };
        let _ = shared(&CacheConfig::default(), location, store_counters()).await;
        let status = cache_status();
        assert!(status.metadata_capacity_bytes > 0);
        assert!(status.block_capacity_bytes > 0);
        // Metadata past the ceiling is demoted rather than refused, so it is
        // bounded by the whole cache and not by its own protected share.
        assert!(status.metadata_capacity_bytes < status.block_capacity_bytes);
        assert!(status.metadata_occupancy_bytes <= status.block_capacity_bytes);
        assert!(status.block_occupancy_bytes <= status.block_capacity_bytes);
        assert!(status.parquet_metadata_occupancy_bytes <= status.parquet_metadata_capacity_bytes);
    }

    /// A Parquet share is taken out of the budget it divides, not added
    /// to it: one store's two devices sum to the configured cap, and the
    /// memory slots sum to the configured budget. Unset keeps the derived
    /// share, and a share wider than half the budget is clamped.
    #[test]
    fn an_parquet_share_comes_out_of_the_budget_it_divides() {
        let config = |percent| CacheConfig {
            memory: Some(8_000_000_000),
            dir: None,
            disk_size: Some(20 * 1024 * 1024 * 1024),
            parquet_percent: percent,
        };

        // Unset: the standing eightieth, in both tiers, summing either way.
        let derived = config(None);
        let (parquet, shared) = derived.slots();
        assert_eq!(parquet, 8_000_000_000 / 80);
        assert_eq!(parquet + shared + 1_000_000_000, 8_000_000_000);
        let (parquet_disk, store_disk) = derived.disk_slots();
        assert_eq!(parquet_disk, 20 * 1024 * 1024 * 1024 / 80);
        assert_eq!(parquet_disk + store_disk, 20 * 1024 * 1024 * 1024);

        // Asked for: the share is honoured in both tiers and still summed.
        let asked = config(Some(10));
        let (parquet, shared) = asked.slots();
        assert_eq!(parquet, 800_000_000);
        assert_eq!(parquet + shared + 1_000_000_000, 8_000_000_000);
        let (parquet_disk, store_disk) = asked.disk_slots();
        assert_eq!(parquet_disk, 2 * 1024 * 1024 * 1024);
        assert_eq!(parquet_disk + store_disk, 20 * 1024 * 1024 * 1024);

        // A cap too small to cut a Parquet device out of leaves the
        // store's own whole, which is what the e2e attach configures.
        let small = CacheConfig {
            disk_size: Some(64 * 1024 * 1024),
            ..config(None)
        };
        assert_eq!(small.disk_slots(), (0, 64 * 1024 * 1024));

        // Clamped: the slot it competes with is never starved outright.
        let (parquet, shared) = config(Some(90)).slots();
        assert_eq!(
            parquet,
            8_000_000_000 / 100 * u64::from(MAX_PARQUET_PERCENT)
        );
        assert!(shared + config(Some(90)).lookup_share() >= parquet);
    }
}
