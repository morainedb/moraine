//! Warming one table's probe ranges into the block cache.

use futures::{StreamExt, future, stream};
use slatedb::{CacheTarget, DbCacheManagerOps, VersionedManifest};
use tracing::debug;

use super::ReadOnlyCatalog;
use crate::{
    catalog::TableId,
    error::Result,
    store::{
        census,
        key::{self, IndexKind, index_index_prefix, table_probe_prefixes},
        read::{EntityCursor, EntityRecord, EntityRecordKind, Versions},
    },
};

/// Ranges one table warm keeps in flight, sized for a remote object store.
const WARM_RANGE_CONCURRENCY: usize = 8;
static WARM_SLOTS: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(WARM_RANGE_CONCURRENCY));

/// Warms the blocks `prefix` covers, and the index that plans them, in
/// every SST of its segment.
async fn warm_prefix(
    cache: &(dyn DbCacheManagerOps + Sync),
    manifest: &VersionedManifest,
    prefix: Vec<u8>,
) -> Result<()> {
    let _permit = WARM_SLOTS
        .acquire()
        .await
        .map_err(|error| crate::Error::Interrupted(format!("warming admission: {error}")))?;
    let targets = [CacheTarget::data(key::prefix_range(&prefix))];
    let ssts = census::segment_ssts(manifest, key::segment_prefix_of(&prefix));
    future::try_join_all(
        ssts.into_iter()
            .map(|sst| cache.warm_sst(sst, targets.as_slice())),
    )
    .await?;
    Ok(())
}

impl ReadOnlyCatalog {
    /// Warms the store ranges a lookup on each of `tables` probes — its
    /// indexes' entries and its inlined data — into the block cache, so a
    /// cold table pays one burst of reads rather than a round trip per probe.
    /// Attempts every range and returns the first failure so background callers
    /// can retry.
    ///
    /// # Errors
    ///
    /// Returns a store error if an index definition or probe range cannot be
    /// read.
    pub async fn warm_tables(&self, tables: &[TableId]) -> Result<()> {
        let manifest = self.store.manifest();
        let cache = self.store.block_cache();
        let session = self.begin_read().await?;
        let handle = session.handle();
        let (mut ranges, mut failed) = (0, 0);
        let mut outcome = Ok(());
        for table in tables {
            let mut cursor = EntityCursor::open(
                handle,
                EntityRecordKind::Index,
                Versions::Live,
                Some(table.get()),
                crate::read_policy::CacheAdmission::Retain,
            )
            .await?;
            let mut prefixes = table_probe_prefixes(table.get(), []);
            loop {
                let next = cursor.next().await?;
                let ended = next.is_none();
                if let Some(owner) = next
                    && let EntityRecord::Index(index) = owner.value()
                {
                    let kind = if index.unique {
                        IndexKind::Unique
                    } else {
                        IndexKind::Multi
                    };
                    prefixes.push(index_index_prefix(kind, index.index_id));
                }
                if prefixes.len() >= WARM_RANGE_CONCURRENCY || ended {
                    let mut results = stream::iter(std::mem::take(&mut prefixes))
                        .map(|prefix| warm_prefix(cache, &manifest, prefix))
                        .buffer_unordered(WARM_RANGE_CONCURRENCY);
                    while let Some(result) = results.next().await {
                        ranges += 1;
                        if result.is_err() {
                            failed += 1;
                            if outcome.is_ok() {
                                outcome = result;
                            }
                        }
                    }
                }
                if ended {
                    break;
                }
            }
        }
        debug!(
            tables = tables.len(),
            ranges, failed, "warmed table probe ranges"
        );

        session.finish();

        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::key::{InlineKey, InlineOperation, Key};

    /// The tombstones ahead of a probe range's first live entry cost a
    /// table warm no reads: it warms the blocks the range covers rather
    /// than reading up to that entry.
    #[tokio::test]
    async fn warming_a_table_reads_none_of_the_tombstones_ahead_of_a_probe_range() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let table = TableId::new(1);
        let rows = 8_000_u64;
        let row_key = |row_id| {
            Key::Inline(InlineKey::Live(InlineOperation::InlineDelete {
                table_id: table.get(),
                row_id,
            }))
            .encode()
        };

        let writer = crate::Catalog::open(
            std::sync::Arc::clone(&object_store),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        let value = vec![7_u8; 256];
        let tx = writer.begin_write_tx().unwrap();
        for row_id in 0..rows {
            tx.put(row_key(row_id), value.as_slice()).unwrap();
        }
        writer.commit_write_tx(tx).await.unwrap();
        writer.flush_memtable().await.unwrap();

        let tx = writer.begin_write_tx().unwrap();
        for row_id in 0..rows - 1 {
            tx.delete(row_key(row_id)).unwrap();
        }
        writer.commit_write_tx(tx).await.unwrap();
        writer.flush_memtable().await.unwrap();
        writer.close().await.unwrap();

        let reader = crate::Catalog::open_read_only(object_store, crate::CatalogOptions::default())
            .await
            .unwrap();

        // One index read and one covering range read per SST of each probe
        // range's segment is the whole budget.
        let manifest = reader.store.manifest();
        let budget: u64 = table_probe_prefixes(table.get(), [])
            .iter()
            .map(|prefix| {
                let segment = key::segment_prefix_of(prefix);
                2 * census::segment_ssts(&manifest, segment).len() as u64
            })
            .sum();
        assert!(budget > 0, "the probe ranges' segments hold no SST");

        let before = reader.object_store_tally().main_gets;
        reader.warm_tables(&[table]).await.unwrap();
        let gets = reader.object_store_tally().main_gets - before;
        assert!(
            gets <= budget,
            "the warm issued {gets} GETs against a budget of {budget}; it read the tombstones"
        );

        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn table_warming_does_not_decode_unrelated_catalog_records() {
        let catalog = crate::Catalog::open(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            crate::CatalogOptions::default(),
        )
        .await
        .unwrap();
        let tx = catalog.begin_write_tx().unwrap();
        tx.put(
            crate::store::key::Key::current(crate::store::key::EntityKey::View { view_id: 999 })
                .encode(),
            b"corrupt",
        )
        .unwrap();
        catalog.commit_write_tx(tx).await.unwrap();
        catalog.warm_tables(&[TableId::new(1)]).await.unwrap();
        catalog.close().await.unwrap();
    }
}
