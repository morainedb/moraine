//! What an open leaves resident, in a binary of its own.
//!
//! One cache serves a whole process, and its budget is shared by every
//! catalog the process holds open. The integration suite opens hundreds at
//! once, and under that pressure an open's admissions are refused rather
//! than evicted, so a test asserting that the first statement after an
//! open fetches nothing cannot share a binary with it: it would fail on
//! the suite's load, not on the open's behaviour.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use futures::stream::BoxStream;
use moraine::{Catalog, CatalogOptions, ColumnDef};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory, path::Path,
};

/// An in-memory store tallying the range reads that reach SST objects.
#[derive(Debug)]
struct SstReadCounter {
    inner: Arc<InMemory>,
    sst_reads: AtomicU64,
}

impl SstReadCounter {
    fn new(inner: Arc<InMemory>) -> Self {
        Self {
            inner,
            sst_reads: AtomicU64::new(0),
        }
    }

    /// SST ranges read since the last call, and resets the tally.
    fn take_sst_reads(&self) -> u64 {
        self.sst_reads.swap(0, Ordering::SeqCst)
    }

    fn record(&self, location: &Path, ranges: u64) {
        if location.as_ref().contains("compacted/") {
            self.sst_reads.fetch_add(ranges, Ordering::SeqCst);
        }
    }
}

impl std::fmt::Display for SstReadCounter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SstReadCounter({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for SstReadCounter {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.record(location, 1);
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.record(location, ranges.len() as u64);
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn col(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        column_type: "BIGINT".into(),
        nulls_allowed: true,
        default_value: None,
        children: Vec::new(),
        ..Default::default()
    }
}

/// An open reads what the first statement needs while it validates the
/// store: the first read scope, and the first option read, fetch no table
/// bytes of their own, on a writer and on a reader alike.
#[tokio::test]
async fn an_open_leaves_the_first_statement_nothing_to_fetch() {
    let objects = Arc::new(InMemory::new());
    let seed = Catalog::open(objects.clone(), CatalogOptions::default())
        .await
        .unwrap();
    seed.commit(async |tx| {
        let schema = tx.schema_by_name("main").await.unwrap().unwrap().id;
        tx.create_table(schema, "t", &[col("a")]).await?;
        Ok(())
    })
    .await
    .unwrap();
    seed.close().await.unwrap();

    let counting = Arc::new(SstReadCounter::new(objects));
    let mut options = CatalogOptions::default();
    options.external_compaction = true;
    for read_only in [false, true] {
        let catalog = if read_only {
            Catalog::open_read_only(counting.clone(), options.clone())
                .await
                .unwrap()
        } else {
            (*Catalog::open(counting.clone(), options.clone())
                .await
                .unwrap())
            .clone()
        };
        counting.take_sst_reads();

        let view = catalog.read_scope().await.unwrap();
        assert!(!view.schemas().await.unwrap().is_empty());
        let option = moraine::ffi_support::catalog_read::global_option(&catalog, "encrypted")
            .await
            .unwrap();
        assert_eq!(option.as_deref(), Some("false"));
        assert_eq!(
            counting.take_sst_reads(),
            0,
            "the first statement fetched table bytes the open could have primed (read_only: {read_only})"
        );
        catalog.close().await.unwrap();
    }
}

/// An open consults the cache for every written segment, and a second open
/// in the same process re-fetches nothing but what the shared cache evicted
/// meanwhile.
#[tokio::test]
async fn an_open_leaves_its_reads_resident_for_the_next() {
    let object_store = Arc::new(InMemory::new()) as Arc<dyn object_store::ObjectStore>;
    let writer = Catalog::open(Arc::clone(&object_store), CatalogOptions::default())
        .await
        .unwrap();
    writer
        .commit(async |tx| {
            let schema = tx
                .schema_by_name("main")
                .await
                .unwrap()
                .expect("bootstrap")
                .id;
            for n in 0..32 {
                tx.create_table(schema, &format!("t{n}"), &[col("a")])
                    .await?;
            }
            Ok(())
        })
        .await
        .unwrap();
    writer.close().await.unwrap();

    // Two opens share a cache only under one identity; without it each
    // open gets a cache location of its own.
    let mut options = CatalogOptions::default();
    options.reader_poll_interval = std::time::Duration::from_hours(1);
    options.cache_identity = Some(moraine::CacheIdentity::new("warm-at-open"));
    let reader = Catalog::open_read_only(Arc::clone(&object_store), options.clone())
        .await
        .unwrap();
    let after_open = reader.cache_tally();
    let lookups = |tally: &moraine::CacheTally| {
        tally.metadata_hits + tally.metadata_misses + tally.block_hits + tally.block_misses
    };
    assert!(
        lookups(&after_open) > 0,
        "the open consulted the cache not at all: {after_open:?}"
    );

    // What the first open leaves resident is only as durable as a
    // process-shared cache allows: an eviction is the one thing that
    // entitles the next open to read through.
    let evicted = || {
        let status = moraine::cache_status();
        status.metadata_evictions + status.block_evictions
    };
    // The second open's own counters: the process-wide tally also moves
    // for every other catalog this test binary has open.
    let evicted_before = evicted();
    let second = Catalog::open_read_only(object_store, options)
        .await
        .unwrap();
    let after_second = second.cache_tally();
    let refetched = after_second.metadata_misses + after_second.block_misses;
    let evictions = evicted().saturating_sub(evicted_before);
    assert!(
        refetched <= evictions,
        "a second open re-read {refetched} entries the first admitted, \
         with {evictions} evicted between them: {after_second:?}"
    );
    second.close().await.unwrap();
    reader.close().await.unwrap();
}
