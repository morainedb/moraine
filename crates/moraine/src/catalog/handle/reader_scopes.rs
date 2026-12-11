//! Acquires fixed log views or shares native store readers.

use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use object_store::ObjectStore;
use slatedb::DbReader;
use tokio::{sync::Mutex, time::Instant};

use super::{CatalogOptions, commit_log_provider};
use crate::{
    Error, Result,
    cache::CacheCounters,
    store::{
        checkpoint::CheckpointReader,
        open::{READ_WINDOW, StoreBuilder},
        retry,
    },
};

const MAX_READER_GENERATIONS: usize = 8;

#[derive(Default)]
struct Readers {
    latest: Option<Arc<CheckpointReader>>,
    generations: Vec<Weak<CheckpointReader>>,
    /// When the shared reader was opened.
    opened: Option<Instant>,
    /// The reader the attach opened, held for the catalog's life so the
    /// handle has one reader to address for status and shutdown. Rotation
    /// never retires it.
    anchor: Option<Arc<CheckpointReader>>,
}

/// Whether the store turned a request away for want of permission, which
/// SlateDB reports with the object store's error in the source chain.
fn refused_a_write(error: &slatedb::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let refused = |error: &object_store::Error| {
            matches!(
                error,
                object_store::Error::PermissionDenied { .. }
                    | object_store::Error::Unauthenticated { .. }
            )
        };
        if cause
            .downcast_ref::<object_store::Error>()
            .is_some_and(refused)
            || cause
                .downcast_ref::<Arc<object_store::Error>>()
                .is_some_and(|error| refused(error))
        {
            return true;
        }
        source = cause.source();
    }
    false
}

/// The refusal a store that would not take a reader's checkpoint write
/// gets, naming the two ways in.
fn checkpoint_refused(path: &str, error: &slatedb::Error) -> Error {
    Error::Configuration(format!(
        "the store refused the read-only open ({error}); a read-only open keeps a checkpoint \
         of its own, so its credentials must allow writes under `{path}/manifest/`, the only \
         objects a reader writes, or the open must pin a checkpoint the writer minted \
         (`CatalogOptions::checkpoint`, the extension's `CHECKPOINT`)"
    ))
}

pub(crate) struct ReaderScopes {
    objects: Arc<dyn ObjectStore>,
    wal_objects: Option<Arc<dyn ObjectStore>>,
    options: CatalogOptions,
    readers: Mutex<Readers>,
    explicit: Option<Arc<CheckpointReader>>,
    /// The attach's counters; every reader opened here reports to them.
    counters: Arc<CacheCounters>,
    session: OnceLock<Option<Arc<dyn crate::ReaderSession>>>,
    /// How long a scope may share the reader its predecessor opened before
    /// opening a newer one. Zero opens one per scope.
    reuse: Duration,
}

impl ReaderScopes {
    /// `explicit` is the reader a checkpoint-pinned open holds; every scope
    /// shares it and nothing else is ever opened.
    pub(super) fn new(
        objects: Arc<dyn ObjectStore>,
        options: CatalogOptions,
        explicit: Option<Arc<DbReader>>,
        reuse: Duration,
        counters: Arc<CacheCounters>,
    ) -> Self {
        let explicit = explicit.map(CheckpointReader::external);
        Self {
            session: OnceLock::new(),
            objects: retry::Store::wrap(objects),
            wal_objects: options
                .wal_store
                .as_ref()
                .map(|wal| retry::Store::wrap(wal.object_store().clone())),
            options,
            readers: Mutex::new(Readers::default()),
            explicit,
            counters,
            reuse,
        }
    }

    pub(crate) fn captures_log(&self) -> bool {
        commit_log_provider(&self.options).is_some()
    }

    /// The builder every scope reader opens through, with the opening state
    /// the caller marks once the open succeeds, so that a store refusing the
    /// reader's credentials fails the open instead of retrying it. Its poll
    /// interval is the read window: a reader that re-pointed mid-scope would
    /// advance state a transaction had already started reading.
    fn builder(&self) -> (StoreBuilder<'_>, Arc<retry::opening::Opening>) {
        let opening = Arc::new(retry::opening::Opening::default());
        let builder = StoreBuilder::from_retrying_stores(
            &self.options.path,
            opening.wrap(self.objects.clone()),
            self.wal_objects
                .as_ref()
                .map(|wal| opening.wrap(wal.clone())),
        )
        .counters(self.counters.clone())
        .poll_interval(READ_WINDOW)
        .cache_dir(self.options.cache_dir.clone())
        .cache_identity(self.options.cache_identity)
        .cache_size(self.options.cache_size)
        .cache_memory(self.options.cache_memory)
        .cache_parquet_percent(self.options.cache_parquet_percent)
        .cache_puts(self.options.cache_puts)
        .cache_compaction_puts(self.options.cache_compaction_puts);
        (builder.reader_session(self.session().cloned()), opening)
    }

    fn session(&self) -> Option<&Arc<dyn crate::ReaderSession>> {
        self.session
            .get_or_init(|| {
                commit_log_provider(&self.options).map(|provider| {
                    let log_store = self.wal_objects.as_ref().unwrap_or(&self.objects).clone();
                    provider.reader_session(log_store, &self.options.path)
                })
            })
            .as_ref()
    }

    /// The shared reader, while it is inside the reuse window. Past it a
    /// scope opens its own, which is what makes a commit by another process
    /// visible: a reader advances only on its own manifest poll.
    fn reusable(&self, readers: &Readers) -> Option<Arc<CheckpointReader>> {
        let latest = readers.latest.as_ref()?;
        if readers.opened?.elapsed() >= self.reuse {
            return None;
        }
        Some(latest.clone())
    }

    /// Opens a reader over the latest state, keeping a checkpoint of its own
    /// so collection cannot take what it reads. A store that refuses that
    /// write refuses the open, with the ways in named.
    async fn open(
        &self,
        readers: &mut Readers,
    ) -> Result<(Arc<CheckpointReader>, Arc<CacheCounters>)> {
        readers
            .generations
            .retain(|reader| reader.strong_count() != 0);
        if readers.generations.len() >= MAX_READER_GENERATIONS {
            return Err(Error::Constraint(format!(
                "catalog read generation limit ({MAX_READER_GENERATIONS}) reached; finish an older transaction before opening another"
            )));
        }

        let unused_latest = readers
            .latest
            .as_ref()
            .is_some_and(|reader| Arc::strong_count(reader) == 1);
        if unused_latest && let Some(latest) = readers.latest.take() {
            match Arc::try_unwrap(latest) {
                Ok(latest) => latest.retire().await,
                Err(latest) => readers.latest = Some(latest),
            }
        }

        let (builder, opening) = self.builder();
        let (reader, counters) = match builder
            .reader_mode(slatedb::DbReaderMode::ManagedCheckpoint)
            .open_fixed_reader()
            .await
        {
            Ok((opened, counters)) => {
                opening.mark_opened();
                (CheckpointReader::fixed(opened), counters)
            }
            Err(Error::Store(error)) if refused_a_write(&error) => {
                return Err(checkpoint_refused(&self.options.path, &error));
            }
            Err(error) => return Err(error),
        };
        readers.opened = Some(Instant::now());
        readers.latest = Some(reader.clone());
        readers.generations.push(Arc::downgrade(&reader));
        Ok((reader, counters))
    }

    /// Opens the reader a read-only attach reads through and holds it for
    /// the catalog's life. Scopes share it under the reuse window like any
    /// other, but it counts toward no transaction limit and rotation never
    /// retires it.
    pub(super) async fn anchor(&self) -> Result<(Arc<CheckpointReader>, Arc<CacheCounters>)> {
        let mut readers = self.readers.lock().await;
        let (reader, counters) = self.open(&mut readers).await?;
        let anchored = Arc::downgrade(&reader);
        readers
            .generations
            .retain(|generation| !Weak::ptr_eq(generation, &anchored));
        readers.anchor = Some(reader.clone());
        Ok((reader, counters))
    }

    pub(crate) async fn acquire(&self) -> Result<Arc<CheckpointReader>> {
        if let Some(explicit) = &self.explicit {
            return Ok(explicit.clone());
        }
        if let Some(session) = self.session() {
            return Box::pin(self.acquire_logged(session.as_ref())).await;
        }
        let mut readers = self.readers.lock().await;
        if let Some(reader) = self.reusable(&readers) {
            return Ok(reader);
        }
        let (reader, _) = self.open(&mut readers).await?;
        Ok(reader)
    }

    async fn acquire_logged(
        &self,
        session: &dyn crate::ReaderSession,
    ) -> Result<Arc<CheckpointReader>> {
        let mut readers = self.readers.lock().await;
        if let Some(latest) = &readers.latest {
            let reader = latest.reader();
            if reader.status().close_reason.is_none() {
                if session.can_reuse(reader).await? {
                    return Ok(latest.clone());
                }
                let (builder, opening) = self.builder();
                if let Some((successor, _)) =
                    Box::pin(builder.open_incremental_reader(reader)).await?
                {
                    opening.mark_opened();
                    let successor = CheckpointReader::fixed(successor);
                    session.can_reuse(successor.reader()).await?;
                    readers.latest = Some(successor.clone());
                    return Ok(successor);
                }
            }
        }
        // Release an unused replay allocation before reserving its replacement.
        if readers
            .latest
            .as_ref()
            .is_some_and(|reader| Arc::strong_count(reader) == 1)
            && let Some(latest) = readers.latest.take()
        {
            match Arc::try_unwrap(latest) {
                Ok(latest) => latest.retire().await,
                Err(latest) => readers.latest = Some(latest),
            }
        }
        // Distinct fixed views are bounded by the replay-memory budget.
        let (builder, opening) = self.builder();
        let (reader, _) = builder.open_fixed_reader().await?;
        opening.mark_opened();
        let reader = CheckpointReader::fixed(reader);
        session.can_reuse(reader.reader()).await?;
        readers.latest = Some(reader.clone());
        Ok(reader)
    }

    /// Lets go of the shared reader and closes the attach's own, reporting
    /// whether there was one to close.
    pub(super) async fn close(&self) -> Result<bool> {
        let mut readers = self.readers.lock().await;
        readers.latest = None;
        match readers.anchor.take() {
            Some(anchor) => {
                anchor.close().await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

/// Reader acquisition against real SlateDB on an in-memory object store.
#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use futures::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory, path::Path,
    };

    use crate::{Catalog, CatalogOptions, OptionScope, ffi_support::catalog_read::global_option};

    /// Counts the writes an object store receives.
    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<InMemory>,
        writes: AtomicU64,
    }

    impl CountingStore {
        fn new(inner: Arc<InMemory>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                writes: AtomicU64::new(0),
            })
        }

        fn writes(&self) -> u64 {
            self.writes.load(Ordering::Relaxed)
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn reader_options(poll: Duration) -> CatalogOptions {
        CatalogOptions {
            reader_poll_interval: poll,
            ..CatalogOptions::default()
        }
    }

    async fn set_probe(catalog: &Catalog, value: &str) {
        catalog
            .commit_materialized(|transaction| {
                transaction.set_option(OptionScope::Global, "probe", value)
            })
            .await
            .unwrap();
    }

    /// A read-only attach writes only the checkpoint that keeps collection off
    /// what it reads: one per reader it opens, and nothing else. Under a zero
    /// reuse window every scope opens its own, beside the attach's.
    #[tokio::test]
    async fn a_read_only_attach_writes_only_its_own_checkpoints() {
        let objects = Arc::new(InMemory::new());
        let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap();
        set_probe(&catalog, "one").await;

        let counting = CountingStore::new(objects);
        let reader = Catalog::open_read_only(counting.clone(), reader_options(Duration::ZERO))
            .await
            .unwrap();
        let first = reader.index_read_scope().await.unwrap();
        assert_eq!(
            global_option(first.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("one")
        );
        set_probe(&catalog, "two").await;
        let second = reader.index_read_scope().await.unwrap();
        assert_ne!(first.identity(), second.identity());
        assert_eq!(
            global_option(second.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("two")
        );
        drop((first, second));
        reader.close().await.unwrap();
        catalog.close().await.unwrap();

        assert_eq!(
            counting.writes(),
            6,
            "three readers, each establishing and releasing a checkpoint of its own"
        );
    }

    /// A read-only attach's first scopes read through the reader the attach
    /// opened: acquiring one opens no second reader, so it writes no second
    /// checkpoint.
    #[tokio::test]
    async fn the_first_scope_shares_the_attach_reader() {
        let objects = Arc::new(InMemory::new());
        let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap();
        set_probe(&catalog, "one").await;

        let counting = CountingStore::new(objects);
        let reader =
            Catalog::open_read_only(counting.clone(), reader_options(Duration::from_hours(1)))
                .await
                .unwrap();
        let attached = counting.writes();
        assert_eq!(attached, 1, "the attach keeps one checkpoint of its own");

        let scope = reader.index_read_scope().await.unwrap();
        assert_eq!(
            global_option(scope.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("one")
        );
        assert_eq!(
            global_option(&reader, "probe").await.unwrap().as_deref(),
            Some("one")
        );
        assert_eq!(
            counting.writes(),
            attached,
            "the scopes opened no reader of their own"
        );
        drop(scope);
        reader.close().await.unwrap();
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_shared_reader_is_reused_inside_the_interval() {
        let objects = Arc::new(InMemory::new());
        let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap();
        set_probe(&catalog, "one").await;

        let reader = Catalog::open_read_only(objects, reader_options(Duration::from_hours(1)))
            .await
            .unwrap();
        let first = reader.index_read_scope().await.unwrap();
        set_probe(&catalog, "two").await;
        let second = reader.index_read_scope().await.unwrap();
        assert_eq!(first.identity(), second.identity());
        assert_eq!(
            global_option(second.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("one")
        );
        drop((first, second));
        reader.close().await.unwrap();
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn readers_see_the_last_commit_of_a_closed_writer() {
        let objects = Arc::new(InMemory::new());
        let catalog = Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap();
        set_probe(&catalog, "final").await;
        catalog.close().await.unwrap();

        let reader = Catalog::open_read_only(objects, reader_options(Duration::ZERO))
            .await
            .unwrap();
        let scope = reader.index_read_scope().await.unwrap();
        assert_eq!(
            global_option(scope.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("final")
        );
        drop(scope);
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_committer_opens_a_reader_past_its_own_commit() {
        use super::super::index_read_scope::PinnedRead;
        use crate::store::{checkpoint::CheckpointReader, handle::OwnedReadHandle};

        let objects = Arc::new(InMemory::new());
        Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        // The peer's commits wait out a poll of its reader; the committer under
        // test never commits, so its interval only governs how long its scopes
        // may share one reader.
        let provider = Arc::new(crate::commit_log::test_log::TestProvider::default());
        let peer = Catalog::open(
            objects.clone(),
            CatalogOptions {
                commit_log: Some(provider.clone()),
                ..reader_options(Duration::from_millis(10))
            },
        )
        .await
        .unwrap();
        set_probe(&peer, "one").await;
        let committer = Catalog::open(
            objects,
            CatalogOptions {
                commit_log: Some(Arc::new(provider.sharing())),
                ..reader_options(Duration::from_mins(1))
            },
        )
        .await
        .unwrap();

        // A committer's scope is never an interval behind the store: the one
        // after a commit reads past the one before it.
        let scopes = committer.reader_scopes.as_ref().unwrap();
        let first = scopes.acquire().await.unwrap();
        set_probe(&peer, "two").await;
        let second = scopes.acquire().await.unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        let pinned_to = |reader: &Arc<CheckpointReader>| {
            let mut reads = (*committer).clone();
            reads.pinned = Some(Arc::new(PinnedRead {
                handle: OwnedReadHandle::Checkpoint(reader.clone()),
                revision: reader.revision,
            }));
            reads
        };
        assert_eq!(
            global_option(&pinned_to(&first), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("one")
        );
        assert_eq!(
            global_option(&pinned_to(&second), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("two")
        );
        drop((first, second));
        committer.close().await.unwrap();
        peer.close().await.unwrap();
    }

    /// Refuses every write, as a store reached with read-only credentials does.
    #[derive(Debug)]
    struct ReadOnlyStore {
        inner: Arc<InMemory>,
    }

    impl std::fmt::Display for ReadOnlyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ReadOnlyStore")
        }
    }

    fn refused(path: &Path) -> object_store::Error {
        object_store::Error::PermissionDenied {
            path: path.to_string(),
            source: "read-only credentials".into(),
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ReadOnlyStore {
        async fn put_opts(
            &self,
            location: &Path,
            _payload: PutPayload,
            _opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            Err(refused(location))
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            _opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            Err(refused(location))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            _to: &Path,
            _options: CopyOptions,
        ) -> object_store::Result<()> {
            Err(refused(from))
        }
    }

    /// A writer that commits and then vanishes, as a crash leaves a store.
    async fn store_left_by_a_vanished_writer() -> Arc<InMemory> {
        let objects = Arc::new(InMemory::new());
        let writer = Catalog::open(objects.clone(), CatalogOptions::default())
            .await
            .unwrap();
        set_probe(&writer, "survives").await;
        drop(writer);
        objects
    }

    /// A reader protects what it reads with a checkpoint of its own.
    #[tokio::test]
    async fn a_reader_keeps_a_checkpoint_of_its_own() {
        let objects = store_left_by_a_vanished_writer().await;
        let reader =
            Catalog::open_read_only(objects.clone(), reader_options(Duration::from_secs(1)))
                .await
                .unwrap();
        let scope = reader.index_read_scope().await.unwrap();
        assert_eq!(
            global_option(scope.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("survives")
        );
        let admin = slatedb::admin::AdminBuilder::new("", objects.clone()).build();
        let own = admin.list_checkpoints(None).await.unwrap();
        assert!(
            !own.is_empty(),
            "the reader protects its view with a checkpoint"
        );
        assert!(
            own.iter()
                .all(|checkpoint| checkpoint.expire_time.is_some())
        );
        drop(scope);
        reader.close().await.unwrap();
    }

    /// A reader whose credentials cannot write a checkpoint is refused, with
    /// the manifest grant and the pinned attach named as the ways in.
    #[tokio::test]
    async fn a_reader_that_cannot_write_a_checkpoint_is_refused_with_guidance() {
        let objects = store_left_by_a_vanished_writer().await;
        let read_only: Arc<dyn ObjectStore> = Arc::new(ReadOnlyStore {
            inner: objects.clone(),
        });
        let refused = Catalog::open_read_only(read_only, reader_options(Duration::from_secs(1)))
            .await
            .expect_err("a reader that cannot keep a checkpoint is refused");
        let message = refused.to_string();
        assert!(message.contains("manifest/"), "{message}");
        assert!(message.contains("checkpoint"), "{message}");
        let admin = slatedb::admin::AdminBuilder::new("", objects.clone()).build();
        assert!(admin.list_checkpoints(None).await.unwrap().is_empty());
    }

    /// Refuses or fails writes on cue, once a reader is already open over it.
    #[derive(Debug)]
    struct FaultedWrites {
        inner: Arc<InMemory>,
        refuse: AtomicBool,
        failures: AtomicUsize,
        writes: AtomicU64,
    }

    impl FaultedWrites {
        fn new(inner: Arc<InMemory>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                refuse: AtomicBool::new(false),
                failures: AtomicUsize::new(0),
                writes: AtomicU64::new(0),
            })
        }

        fn writes(&self) -> u64 {
            self.writes.load(Ordering::SeqCst)
        }

        /// Counts the write, refusing it while refusals are on and failing it
        /// while failures remain.
        fn admit(&self, location: &Path) -> object_store::Result<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.refuse.load(Ordering::SeqCst) {
                return Err(refused(location));
            }
            let failing = self
                .failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if failing {
                return Err(object_store::Error::Generic {
                    store: "FaultedWrites",
                    source: "connection reset".into(),
                });
            }
            Ok(())
        }
    }

    impl std::fmt::Display for FaultedWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultedWrites")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FaultedWrites {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.admit(location)?;
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.admit(location)?;
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.admit(from)?;
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A reader generation opened after the attach is refused its checkpoint
    /// on the store's first answer: a refusal is terminal, not retried.
    #[tokio::test]
    async fn a_later_reader_generation_is_refused_a_checkpoint_without_a_retry() {
        let faulted = FaultedWrites::new(store_left_by_a_vanished_writer().await);
        let reader = Catalog::open_read_only(faulted.clone(), reader_options(Duration::ZERO))
            .await
            .unwrap();

        faulted.refuse.store(true, Ordering::SeqCst);
        let before = faulted.writes();
        let refused = reader
            .index_read_scope()
            .await
            .expect_err("a reader that cannot keep a checkpoint is refused");

        assert!(refused.to_string().contains("manifest/"), "{refused}");
        assert_eq!(
            faulted.writes() - before,
            1,
            "the refusal is terminal on the store's first answer"
        );
        faulted.refuse.store(false, Ordering::SeqCst);
        reader.close().await.unwrap();
    }

    /// A reader generation open outlasts transient write failures, as every
    /// other operation on an opened catalog does.
    #[tokio::test]
    async fn a_reader_generation_open_outlasts_transient_write_failures() {
        let faulted = FaultedWrites::new(store_left_by_a_vanished_writer().await);
        let reader = Catalog::open_read_only(faulted.clone(), reader_options(Duration::ZERO))
            .await
            .unwrap();

        faulted.failures.store(3, Ordering::SeqCst);
        let scope = reader
            .index_read_scope()
            .await
            .expect("three failed writes are within an opened catalog's patience");

        assert_eq!(
            global_option(scope.reads(), "probe")
                .await
                .unwrap()
                .as_deref(),
            Some("survives")
        );
        drop(scope);
        reader.close().await.unwrap();
    }

    /// Providers that do not opt into reuse still open distinct protected
    /// views.
    #[tokio::test]
    async fn log_view_reuse_is_opt_in() {
        let objects = Arc::new(InMemory::new());
        let catalog = Catalog::open(
            objects,
            CatalogOptions {
                commit_log: Some(Arc::new(
                    crate::commit_log::test_log::TestProvider::default(),
                )),
                ..CatalogOptions::default()
            },
        )
        .await
        .unwrap();
        let scopes = catalog.reader_scopes.as_ref().unwrap();
        let first = scopes.acquire().await.unwrap();
        assert!(Arc::ptr_eq(
            scopes.readers.lock().await.latest.as_ref().unwrap(),
            &first
        ));
        let second = scopes.acquire().await.unwrap();
        assert!(Arc::ptr_eq(
            scopes.readers.lock().await.latest.as_ref().unwrap(),
            &second
        ));
        assert!(!Arc::ptr_eq(&first, &second));
        drop((first, second));
        catalog.close().await.unwrap();
    }
}
