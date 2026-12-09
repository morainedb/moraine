//! Probe results shared by read scopes at the same store revision.

use std::ops::Bound;

use crate::{IndexId, TableId, cache::shared::Shared, store::index_encoding::CanonicalKey};

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum Probe {
    Many(Vec<CanonicalKey>),
    Range(Bound<CanonicalKey>, Bound<CanonicalKey>, bool),
    Nulls(CanonicalKey, bool),
    Limited(Box<Self>, usize),
}

impl Probe {
    fn bytes(&self) -> usize {
        let bound_size = |bound: &Bound<CanonicalKey>| match bound {
            Bound::Included(key) | Bound::Excluded(key) => key.retained_bytes(),
            Bound::Unbounded => 0,
        };
        match self {
            Self::Many(keys) => {
                keys.capacity() * size_of::<CanonicalKey>()
                    + keys.iter().map(CanonicalKey::retained_bytes).sum::<usize>()
            }
            Self::Range(lower, upper, _) => bound_size(lower) + bound_size(upper),
            Self::Nulls(key, _) => key.retained_bytes(),
            Self::Limited(probe, _) => size_of::<Self>() + probe.bytes(),
        }
    }
}

impl super::ReadOnlyCatalog {
    pub(super) async fn scoped_probe(
        &self,
        table: TableId,
        index: IndexId,
        probe: Probe,
        read: impl AsyncFnOnce() -> crate::Result<Vec<u64>>,
    ) -> crate::Result<Shared<Vec<u64>>> {
        let revision = self.pinned_revision();
        if let Some(revision) = revision
            && let Some(rows) = self.retained.index_probe(revision, table, index, &probe)
        {
            tracing::debug!(
                table_id = table.get(),
                index_id = index.get(),
                reused_rows = rows.len(),
                "index probe reused"
            );
            return Ok(rows);
        }

        let rows = Shared::new(read().await?);
        tracing::debug!(
            table_id = table.get(),
            index_id = index.get(),
            "index probe resolved"
        );
        if let Some(revision) = revision {
            let bytes = probe
                .bytes()
                .saturating_add(size_of::<Vec<u64>>())
                .saturating_add(Shared::<Vec<u64>>::overhead())
                .saturating_add(rows.capacity().saturating_mul(size_of::<u64>()));
            self.retained
                .put_index_probe(revision, table, index, probe, rows.clone(), bytes);
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::{CanonicalKey, Probe};
    use crate::{IndexId, TableId, cache::shared::Shared, catalog::handle::cache::CatalogCache};

    const ROWS: usize = 8 * 1024 * 1024;

    fn put(cache: &CatalogCache, revision: u64, probe: &Probe, rows: Vec<u64>) {
        let bytes = probe.bytes() + size_of_val(rows.as_slice());
        cache.put_index_probe(
            revision,
            TableId::new(1),
            IndexId::new(1),
            probe.clone(),
            Shared::new(rows),
            bytes,
        );
    }

    /// Two hits on one probe read the same allocation.
    #[test]
    fn cache_hits_share_the_row_allocation() {
        let cache = CatalogCache::default();
        let probe = Probe::Many(vec![]);
        put(&cache, 1, &probe, vec![1, 2]);
        let first = cache
            .index_probe(1, TableId::new(1), IndexId::new(1), &probe)
            .unwrap();
        let second = cache
            .index_probe(1, TableId::new(1), IndexId::new(1), &probe)
            .unwrap();
        assert_eq!(first.as_ptr(), second.as_ptr());
    }

    /// Every probe mode is found again by an equal probe.
    #[test]
    fn every_probe_mode_is_found_again() {
        let cache = CatalogCache::default();
        let key = CanonicalKey::empty();
        let probes = [
            Probe::Many(vec![key.clone()]),
            Probe::Range(Bound::Included(key.clone()), Bound::Unbounded, false),
            Probe::Range(Bound::Excluded(key.clone()), Bound::Unbounded, false),
            Probe::Range(Bound::Included(key.clone()), Bound::Unbounded, true),
            Probe::Nulls(key.clone(), false),
            Probe::Nulls(key, true),
            Probe::Limited(Box::new(Probe::Many(vec![])), 1),
            Probe::Limited(Box::new(Probe::Many(vec![])), 2),
        ];
        for (position, probe) in probes.iter().enumerate() {
            put(&cache, 1, probe, vec![position as u64]);
        }
        for (position, probe) in probes.iter().enumerate() {
            let rows = cache
                .index_probe(1, TableId::new(1), IndexId::new(1), probe)
                .unwrap();
            assert_eq!(*rows, vec![position as u64]);
        }
    }

    /// A revision, table, index, or mode that differs is a different entry,
    /// and two catalogs over one cache do not read each other's.
    #[test]
    fn revisions_tables_modes_and_catalogs_do_not_alias() {
        let cache = CatalogCache::default();
        let table = TableId::new(1);
        let index = IndexId::new(1);
        let probe = Probe::Many(vec![]);
        put(&cache, 1, &probe, vec![7]);
        assert_eq!(
            *cache.index_probe(1, table, index, &probe).unwrap(),
            vec![7]
        );
        assert!(cache.index_probe(2, table, index, &probe).is_none());
        assert!(
            cache
                .index_probe(1, TableId::new(2), index, &probe)
                .is_none()
        );
        assert!(
            cache
                .index_probe(1, table, IndexId::new(2), &probe)
                .is_none()
        );
        assert!(
            cache
                .index_probe(
                    1,
                    table,
                    index,
                    &Probe::Range(Bound::Unbounded, Bound::Unbounded, false)
                )
                .is_none()
        );
        assert!(
            CatalogCache::default()
                .index_probe(1, table, index, &probe)
                .is_none()
        );
    }

    /// The oldest entry leaves when a later one does not fit.
    #[test]
    fn a_full_cache_evicts_its_oldest_entry() {
        let cache = CatalogCache::with_capacity(ROWS / 4);
        let table = TableId::new(1);
        let index = IndexId::new(1);
        let probe = Probe::Many(vec![]);
        put(&cache, 1, &probe, vec![0; ROWS / 64]);
        put(&cache, 2, &probe, vec![0; ROWS / 64]);
        put(&cache, 3, &probe, vec![0; ROWS / 64]);
        assert!(cache.index_probe(1, table, index, &probe).is_none());
        assert!(cache.index_probe(3, table, index, &probe).is_some());
        assert!(cache.retained_bytes() <= (ROWS / 4) as u64);
    }
}
