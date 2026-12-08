//! Object stores that fail on cue, for pinning which layer retries what.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use futures::{StreamExt, stream, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    memory::InMemory, path::Path,
};

/// What [`DroppedBodies::written`] and [`FailingRequests::written`] store.
pub(crate) const PAYLOAD: &[u8] = b"the body the transport drops halfway through";

/// A store that answers its first `failures` reads with a partial body:
/// one chunk, then either the error a dropped connection raises or, when
/// `silent`, a clean end short of what it served.
#[derive(Debug)]
pub(crate) struct DroppedBodies {
    inner: Arc<dyn ObjectStore>,
    failures: AtomicUsize,
    reads: AtomicUsize,
    silent: bool,
}

impl DroppedBodies {
    pub(crate) fn new(failures: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            failures: AtomicUsize::new(failures),
            reads: AtomicUsize::new(0),
            silent: false,
        })
    }

    /// Bodies that stop early without raising anything.
    pub(crate) fn silent(failures: usize) -> Arc<Self> {
        Arc::new(Self {
            silent: true,
            ..Arc::into_inner(Self::new(failures)).expect("the arc is unshared")
        })
    }

    pub(crate) fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    /// Stores [`PAYLOAD`] beneath the faults and returns its path.
    pub(crate) async fn written(&self) -> Path {
        let path = Path::from("body");
        self.inner
            .put(&path, PutPayload::from_static(PAYLOAD))
            .await
            .expect("the in-memory write cannot fail");
        path
    }
}

impl std::fmt::Display for DroppedBodies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DroppedBodies({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for DroppedBodies {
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
        self.reads.fetch_add(1, Ordering::SeqCst);
        let result = crate::telemetry::storage::get(self.inner.as_ref(), location, options).await?;
        let dropping = self
            .failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if !dropping {
            return Ok(result);
        }

        let first = Ok(Bytes::copy_from_slice(&PAYLOAD[..1]));
        let body: Vec<object_store::Result<Bytes>> = if self.silent {
            vec![first]
        } else {
            vec![
                first,
                Err(object_store::Error::Generic {
                    store: "DroppedBodies",
                    source: "connection closed before the body ended".into(),
                }),
            ]
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter(body).boxed()),
            ..result
        })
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

/// A store whose first `failures` requests fail before any body, as a
/// transport that cannot reach the store does. Reads and writes both count.
#[derive(Debug)]
pub(crate) struct FailingRequests {
    inner: Arc<dyn ObjectStore>,
    failures: AtomicUsize,
    requests: AtomicUsize,
}

impl FailingRequests {
    pub(crate) fn new(failures: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            failures: AtomicUsize::new(failures),
            requests: AtomicUsize::new(0),
        })
    }

    pub(crate) fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// Stores [`PAYLOAD`] beneath the faults and returns its path.
    pub(crate) async fn written(&self) -> Path {
        let path = Path::from("body");
        self.inner
            .put(&path, PutPayload::from_static(PAYLOAD))
            .await
            .expect("the in-memory write cannot fail");
        path
    }

    /// Counts the request and fails it while failures remain.
    fn admit(&self) -> object_store::Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let failing = self
            .failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if failing {
            return Err(object_store::Error::Generic {
                store: "FailingRequests",
                source: "connection refused".into(),
            });
        }
        Ok(())
    }
}

impl std::fmt::Display for FailingRequests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingRequests({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingRequests {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.admit()?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.admit()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.admit()?;
        self.inner.get_opts(location, options).await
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
