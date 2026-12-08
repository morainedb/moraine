//! Whether the stores an attach reaches are answering, for the statement
//! timeout that ends a wait on storage the layers below retry without bound.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use futures::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart, path::Path,
};

/// What every store an attach reaches reports: requests in flight, the
/// last one answered, and the failures since. Shared by the catalog, log,
/// and data stores of one attach.
#[derive(Debug, Default)]
pub(crate) struct StorageHealth {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// When each request still waiting on the store began.
    in_flight: BTreeMap<u64, Instant>,
    next_request: u64,
    last_success: Option<Instant>,
    /// Open since the first failure after the last success.
    outage: Option<Outage>,
}

#[derive(Debug)]
struct Outage {
    since: Instant,
    last_failure: String,
}

/// A stretch during which storage answered nothing a caller was waiting on.
#[derive(Debug)]
pub(crate) struct StorageStall {
    /// How long the caller has waited without an answer.
    pub(crate) waited: Duration,
    /// Requests still waiting on the store.
    pub(crate) pending: usize,
    /// The most recent failure, when the store failed rather than hung.
    pub(crate) last_failure: Option<String>,
}

impl std::fmt::Display for StorageStall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.waited.as_secs() {
            0 => write!(f, "storage unavailable for {}ms", self.waited.as_millis())?,
            seconds => write!(f, "storage unavailable for {seconds}s")?,
        }
        match &self.last_failure {
            Some(failure) => write!(f, ": {failure}"),
            None => write!(
                f,
                ": {} request{} pending, none answered",
                self.pending,
                if self.pending == 1 { "" } else { "s" }
            ),
        }
    }
}

impl StorageHealth {
    /// Reports every request through `inner` here, without retrying or
    /// changing any of them.
    pub(crate) fn observe(self: &Arc<Self>, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Store {
            inner,
            health: Arc::clone(self),
        })
    }

    /// The stall a caller waiting since `since` is in, if a request is
    /// unanswered or an outage is open: measured from the later of `since`
    /// and the earliest of those. A request begun before the last answer
    /// is slow, not a stall.
    pub(crate) fn stall(&self, since: Instant) -> Option<StorageStall> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let answered = state.last_success;
        let oldest_unanswered = state
            .in_flight
            .values()
            .filter(|began| answered.is_none_or(|answered| **began > answered))
            .min()
            .copied();
        let unresolved = match (oldest_unanswered, state.outage.as_ref()) {
            (Some(began), Some(outage)) => began.min(outage.since),
            (Some(began), None) => began,
            (None, Some(outage)) => outage.since,
            (None, None) => return None,
        };

        Some(StorageStall {
            waited: Instant::now().saturating_duration_since(unresolved.max(since)),
            pending: state.in_flight.len(),
            last_failure: state
                .outage
                .as_ref()
                .map(|outage| outage.last_failure.clone()),
        })
    }

    fn begin(self: &Arc<Self>) -> InFlight {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let id = state.next_request;
        state.next_request += 1;
        state.in_flight.insert(id, Instant::now());
        InFlight {
            health: Arc::clone(self),
            id,
        }
    }

    async fn request<T>(
        self: &Arc<Self>,
        request: impl Future<Output = object_store::Result<T>>,
    ) -> object_store::Result<T> {
        let flight = self.begin();
        let result = request.await;
        flight.settle(result.as_ref().err());
        result
    }

    fn stream<T: Send + 'static>(
        self: &Arc<Self>,
        stream: BoxStream<'static, object_store::Result<T>>,
    ) -> BoxStream<'static, object_store::Result<T>> {
        Observed {
            inner: stream,
            health: Arc::clone(self),
            waiting: None,
            ended: false,
        }
        .boxed()
    }
}

/// A stream whose every item, and whose end, is an answer from storage;
/// each wait for one is a request in flight.
struct Observed<T> {
    inner: BoxStream<'static, object_store::Result<T>>,
    health: Arc<StorageHealth>,
    waiting: Option<InFlight>,
    ended: bool,
}

impl<T> futures::Stream for Observed<T> {
    type Item = object_store::Result<T>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.ended {
            return self.inner.poll_next_unpin(context);
        }
        if self.waiting.is_none() {
            self.waiting = Some(self.health.begin());
        }
        let next = std::task::ready!(self.inner.poll_next_unpin(context));
        self.ended = next.is_none();
        if let Some(waiting) = self.waiting.take() {
            waiting.settle(next.as_ref().and_then(|result| result.as_ref().err()));
        }
        std::task::Poll::Ready(next)
    }
}

/// A request in flight until settled or dropped.
struct InFlight {
    health: Arc<StorageHealth>,
    id: u64,
}

impl InFlight {
    /// Records the answer; dropping the flight unanswered, as a cancelled
    /// call does, only takes it out of flight.
    fn settle(self, failure: Option<&object_store::Error>) {
        self.health
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record(failure);
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.health
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .in_flight
            .remove(&self.id);
    }
}

impl State {
    fn record(&mut self, failure: Option<&object_store::Error>) {
        match failure {
            None => {
                self.last_success = Some(Instant::now());
                self.outage = None;
            }
            Some(error) => {
                let last_failure = error.to_string();
                match &mut self.outage {
                    Some(outage) => outage.last_failure = last_failure,
                    None => {
                        self.outage = Some(Outage {
                            since: Instant::now(),
                            last_failure,
                        });
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
struct Store {
    inner: Arc<dyn ObjectStore>,
    health: Arc<StorageHealth>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.inner, f)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.health
            .request(self.inner.put_opts(location, payload, options))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self
            .health
            .request(self.inner.put_multipart_opts(location, options))
            .await?;
        Ok(Box::new(Upload {
            inner,
            health: Arc::clone(&self.health),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.health
            .request(self.inner.get_opts(location, options))
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.health.stream(self.inner.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.health.stream(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.health
            .stream(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.health
            .request(self.inner.list_with_delimiter(prefix))
            .await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.health
            .request(self.inner.copy_opts(from, to, options))
            .await
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    health: Arc<StorageHealth>,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        let part = self.inner.put_part(payload);
        let health = Arc::clone(&self.health);
        Box::pin(async move { health.request(part).await })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.health.request(self.inner.complete()).await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.health.request(self.inner.abort()).await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    };

    use futures::{StreamExt, stream::BoxStream};
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
        path::Path,
    };

    use super::StorageHealth;

    /// A store whose reads hang until released, or refuse, as the test
    /// directs; writes land in memory.
    #[derive(Debug)]
    pub(crate) struct Unanswering {
        inner: InMemory,
        refusing: AtomicBool,
    }

    impl Unanswering {
        pub(crate) fn hanging() -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                refusing: AtomicBool::new(false),
            })
        }

        pub(crate) fn refusing() -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                refusing: AtomicBool::new(true),
            })
        }
    }

    impl std::fmt::Display for Unanswering {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Unanswering")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Unanswering {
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
            _location: &Path,
            _options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if self.refusing.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "Unanswering",
                    source: "connection refused".into(),
                });
            }
            std::future::pending().await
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
            if self.refusing.load(Ordering::SeqCst) {
                return self.inner.list(prefix);
            }
            futures::stream::pending().boxed()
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
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn location() -> Path {
        Path::from("object")
    }

    /// Storage that has answered nothing is not a stall until a caller is
    /// waiting on it.
    #[tokio::test]
    async fn idle_storage_is_not_stalled() {
        let health = Arc::new(StorageHealth::default());
        assert!(health.stall(Instant::now()).is_none());

        let store = health.observe(Unanswering::hanging());
        store
            .put(&location(), PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(health.stall(Instant::now()).is_none());
    }

    /// A read that never returns is a stall measured from when it began,
    /// and the stall names the requests pending.
    #[tokio::test]
    async fn an_unanswered_request_stalls_from_when_it_began() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::hanging());
        let since = Instant::now();
        let read = tokio::spawn(async move { store.get(&location()).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let stall = health.stall(since).expect("a hanging read is a stall");
        assert_eq!(stall.pending, 1);
        assert!(stall.last_failure.is_none());
        assert!(stall.waited >= Duration::from_millis(20), "{stall:?}");
        assert!(
            stall
                .to_string()
                .ends_with("1 request pending, none answered"),
            "{stall}"
        );
        read.abort();
    }

    /// A request dropped unanswered, as a cancelled call drops its own,
    /// is no longer in flight; otherwise it would stall a later caller.
    #[tokio::test]
    async fn a_dropped_request_leaves_nothing_in_flight() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::hanging());
        let since = Instant::now();
        let listing = Arc::clone(&store);
        let read = tokio::spawn(async move { store.get(&location()).await });
        let listed = tokio::spawn(async move { listing.list(None).next().await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(health.stall(since).unwrap().pending, 2);

        read.abort();
        listed.abort();
        let _ = read.await;
        let _ = listed.await;
        assert!(health.stall(since).is_none());
    }

    /// A failure opens an outage that lasts until the next answer, and the
    /// stall carries the failure's text.
    #[tokio::test]
    async fn a_failure_opens_an_outage_that_an_answer_closes() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::refusing());
        let since = Instant::now();
        store.get(&location()).await.unwrap_err();

        let stall = health.stall(since).expect("a refusal is a stall");
        assert_eq!(stall.pending, 0);
        assert!(
            stall
                .last_failure
                .as_deref()
                .is_some_and(|failure| failure.contains("refused")),
            "{stall:?}"
        );
        assert!(stall.to_string().contains("refused"), "{stall}");

        store
            .put(&location(), PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(health.stall(since).is_none(), "an answer ends the outage");
    }

    /// A caller that starts waiting during an outage waits its own span,
    /// not the outage's whole length.
    #[tokio::test]
    async fn a_stall_is_measured_from_the_caller_if_later() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::refusing());
        store.get(&location()).await.unwrap_err();
        tokio::time::sleep(Duration::from_millis(30)).await;

        let stall = health.stall(Instant::now()).expect("the outage is open");
        assert!(stall.waited < Duration::from_millis(30), "{stall:?}");
    }

    /// A request still pending from before the last answer is slow, not an
    /// outage: storage is answering.
    #[tokio::test]
    async fn a_slow_request_beside_answers_is_not_a_stall() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::hanging());
        let since = Instant::now();
        let slow = Arc::clone(&store);
        let read = tokio::spawn(async move { slow.get(&location()).await });
        tokio::time::sleep(Duration::from_millis(5)).await;

        store
            .put(&location(), PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(health.stall(since).is_none());
        read.abort();
    }

    /// A listing that yields nothing is a request in flight, as the first
    /// request an open makes.
    #[tokio::test]
    async fn a_listing_that_hangs_stalls_like_a_request() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::hanging());
        let since = Instant::now();
        let listing = tokio::spawn(async move { store.list(None).next().await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let stall = health.stall(since).expect("a hanging listing is a stall");
        assert_eq!(stall.pending, 1);
        listing.abort();
    }

    /// A listing's answers count like a request's, an empty one included.
    #[tokio::test]
    async fn a_listing_answers_for_storage() {
        let health = Arc::new(StorageHealth::default());
        let store = health.observe(Unanswering::refusing());
        let since = Instant::now();
        store.get(&location()).await.unwrap_err();
        assert!(health.stall(since).is_some());

        let listed: Vec<_> = futures::TryStreamExt::try_collect(store.list(None))
            .await
            .unwrap();
        assert!(listed.is_empty());
        assert!(health.stall(since).is_none());
    }
}
