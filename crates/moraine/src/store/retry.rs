//! Reads taken again when their body dies under them.
//!
//! The store's own client retries a request that fails before any body
//! arrives, so nothing here does: a second owner of that failure would
//! multiply its budget. A body that dies or ends short after the headers
//! arrived is the one failure that client never sees, and [`retrying`]
//! takes such a read again. A caller that owns its own reads, a data
//! file's, calls it directly; the store SlateDB is handed does not, so
//! [`Store`] wraps it.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::{StreamExt, stream, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};
use tracing::warn;

pub(crate) mod opening;
#[cfg(test)]
pub(crate) mod test_stores;

/// Attempts one read is given before its error surfaces; the first is not
/// a retry.
const MAX_READ_ATTEMPTS: u32 = 6;

/// Delay before a read's second attempt; each further one doubles it, up
/// to [`MAX_READ_DELAY`].
const BASE_READ_DELAY: Duration = Duration::from_millis(100);

/// Ceiling on one retry's delay.
const MAX_READ_DELAY: Duration = Duration::from_secs(2);

/// Where a read attempt failed, which decides whose failure it is.
#[derive(Debug)]
pub(crate) enum Failure {
    /// Before any body arrived. The store's own client retries these, so
    /// the error surfaces as it came.
    Request(object_store::Error),
    /// While the body streamed, or in a body that ended short of what the
    /// store said it served. Nothing below sees that, so the read is taken
    /// again.
    Body(object_store::Error),
}

impl Failure {
    fn into_error(self) -> object_store::Error {
        match self {
            Self::Request(error) | Self::Body(error) => error,
        }
    }
}

/// Runs `attempt` until it succeeds, fails on its request, fails its body
/// terminally, or spends [`MAX_READ_ATTEMPTS`]. `what` names the read in
/// the retry warnings.
pub(crate) async fn retrying<T, F, Fut>(
    what: &str,
    location: &Path,
    attempt: F,
) -> object_store::Result<T>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, Failure>>,
{
    let started = Instant::now();
    for spent in 1..MAX_READ_ATTEMPTS {
        match attempt().await {
            Ok(read) => return Ok(read),
            Err(Failure::Body(error)) if transient(&error) => {
                let delay = read_backoff(spent);
                warn!(
                    %location,
                    attempt = spent,
                    delay_ms = delay.as_millis(),
                    error = %error,
                    "{what} lost its body partway; taking it again"
                );
                tokio::time::sleep(delay).await;
            }
            Err(failure) => return Err(failure.into_error()),
        }
    }
    attempt().await.map_err(|failure| {
        let error = failure.into_error();
        warn!(
            %location,
            attempts = MAX_READ_ATTEMPTS,
            elapsed_ms = started.elapsed().as_millis(),
            error = %error,
            "{what} spent every attempt; reporting the last error"
        );
        error
    })
}

/// Drains `result`'s body as one read attempt: a body that fails partway,
/// or that ends short of the range the store said it was serving, is a
/// [`Failure::Body`].
pub(crate) async fn body(result: GetResult, location: &Path) -> Result<Bytes, Failure> {
    let served = result.range.end.saturating_sub(result.range.start);
    let bytes = result.bytes().await.map_err(Failure::Body)?;

    // Nothing below reports a body that simply stopped early: the
    // collector takes the served length as a capacity hint alone.
    if bytes.len() as u64 != served {
        return Err(Failure::Body(object_store::Error::Generic {
            store: "moraine",
            source: format!(
                "read of {location} ended after {} of the {served} bytes it served",
                bytes.len()
            )
            .into(),
        }));
    }
    Ok(bytes)
}

/// How long to wait after a read's `spent`th attempt: exponential from
/// [`BASE_READ_DELAY`] to [`MAX_READ_DELAY`].
fn read_backoff(spent: u32) -> Duration {
    let doublings = spent.saturating_sub(1).min(31);
    BASE_READ_DELAY
        .saturating_mul(1 << doublings)
        .min(MAX_READ_DELAY)
}

/// Whether a body failure is worth another attempt: everything except the
/// terminal answers a store gives about the object itself, the operation,
/// or the credentials.
fn transient(error: &object_store::Error) -> bool {
    if slatedb_common::retry::NonRetryable::find(error).is_some() {
        return false;
    }
    !matches!(
        error,
        object_store::Error::NotFound { .. }
            | object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotModified { .. }
            | object_store::Error::NotImplemented { .. }
            | object_store::Error::NotSupported { .. }
            | object_store::Error::InvalidPath { .. }
            | object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. }
            | object_store::Error::UnknownConfigurationKey { .. }
    )
}

/// An object store that takes an unranged read again when its body dies
/// partway, so the bytes arrive whole or not at all.
///
/// For the store SlateDB is handed, and shaped to complement the retries
/// SlateDB wraps it in: those drain a ranged read's body inside the
/// attempt but leave an unranged one, the manifest read every commit
/// takes, to be drained after the attempt returns, where a dying body is
/// nobody's retry. Ranged and metadata-only reads pass straight through,
/// and so does every failure before a body, which the layer above retries.
#[derive(Debug)]
pub(crate) struct Store {
    inner: Arc<dyn ObjectStore>,
}

impl Store {
    /// Wraps `inner`, so that its reads retry.
    pub(crate) fn wrap(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Self { inner })
    }

    /// One read attempt, body included, so that a body failing partway
    /// fails this attempt rather than the caller's read.
    async fn read(&self, location: &Path, options: GetOptions) -> Result<GetResult, Failure> {
        let result = crate::telemetry::storage::get(self.inner.as_ref(), location, options)
            .await
            .map_err(Failure::Request)?;

        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let bytes = body(result, location).await?;

        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes,
            extensions,
        })
    }
}

/// The caches key on the store's name, so the wrapper answers with the
/// name of the store it wraps.
impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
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
        if options.head || options.range.is_some() {
            return crate::telemetry::storage::get(self.inner.as_ref(), location, options).await;
        }
        retrying("a read", location, || self.read(location, options.clone())).await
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

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::{GetOptions, ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};

    use super::{
        MAX_READ_ATTEMPTS, Store,
        test_stores::{DroppedBodies, FailingRequests, PAYLOAD},
    };

    /// A body that dies mid-stream is re-read, not reported.
    #[tokio::test(start_paused = true)]
    async fn a_read_whose_body_dies_partway_is_taken_again() {
        let flaky = DroppedBodies::new(2);
        let path = flaky.written().await;
        let store = Store::wrap(Arc::clone(&flaky) as Arc<dyn ObjectStore>);

        let read = store.get(&path).await.expect("the read must survive");
        let bytes = read.bytes().await.expect("the body must survive");

        assert_eq!(bytes, Bytes::from_static(PAYLOAD));
        assert_eq!(flaky.reads(), 3, "two dropped bodies, then the whole one");
    }

    /// A body that never settles surfaces its own error, once the budget
    /// is spent.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_never_settles_surfaces_its_error() {
        let flaky = DroppedBodies::new(usize::MAX);
        let path = flaky.written().await;
        let store = Store::wrap(Arc::clone(&flaky) as Arc<dyn ObjectStore>);

        let error = store.get(&path).await.expect_err("the body never settles");

        assert!(
            error.to_string().contains("connection closed"),
            "the store's own error must survive the retries: {error}"
        );
        assert_eq!(flaky.reads(), MAX_READ_ATTEMPTS as usize);
    }

    /// A failure before any body arrives is the layer below's to retry:
    /// the wrapper reports it as it came, after one attempt.
    #[tokio::test(start_paused = true)]
    async fn a_failure_before_the_body_is_left_to_the_layer_below() {
        let failing = FailingRequests::new(usize::MAX);
        let path = failing.written().await;
        let store = Store::wrap(Arc::clone(&failing) as Arc<dyn ObjectStore>);

        let error = store
            .get(&path)
            .await
            .expect_err("the request never succeeds");

        assert!(
            error.to_string().contains("connection refused"),
            "the store's own error must surface: {error}"
        );
        assert_eq!(
            failing.requests(),
            1,
            "a failure before the body is not this layer's to retry"
        );
    }

    /// A missing object is an answer, not a failure: it is not retried.
    #[tokio::test(start_paused = true)]
    async fn a_missing_object_is_reported_without_a_retry() {
        let flaky = DroppedBodies::new(0);
        let store = Store::wrap(Arc::clone(&flaky) as Arc<dyn ObjectStore>);

        let error = store
            .get(&Path::from("absent"))
            .await
            .expect_err("a missing object cannot be read");

        assert!(
            matches!(error, object_store::Error::NotFound { .. }),
            "a missing object must surface as such: {error}"
        );
        assert_eq!(flaky.reads(), 1, "a terminal answer is not retried");
    }

    /// A body that ends short of what the store said it was serving is
    /// read again: nothing under the wrapper reports it.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_ends_short_is_taken_again() {
        let flaky = DroppedBodies::silent(2);
        let path = flaky.written().await;
        let store = Store::wrap(Arc::clone(&flaky) as Arc<dyn ObjectStore>);

        let read = store.get(&path).await.expect("the read must survive");
        let bytes = read.bytes().await.expect("the body must survive");

        assert_eq!(bytes, Bytes::from_static(PAYLOAD));
        assert_eq!(flaky.reads(), 3, "two short bodies, then the whole one");
    }

    /// A ranged read passes through: the layer above drains those inside
    /// its own retries, and taking them again here would double them.
    #[tokio::test(start_paused = true)]
    async fn a_ranged_read_is_left_to_the_layer_above() {
        let flaky = DroppedBodies::new(usize::MAX);
        let path = flaky.written().await;
        let store = Store::wrap(Arc::clone(&flaky) as Arc<dyn ObjectStore>);

        let read = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some((0..4).into()),
                    ..GetOptions::default()
                },
            )
            .await
            .expect("the headers arrive");
        read.bytes().await.expect_err("the body still dies");

        assert_eq!(flaky.reads(), 1, "the wrapper took the read once");
    }

    /// The caches key on the store's name, so wrapping must not rename it.
    #[test]
    fn the_wrapper_answers_with_the_name_of_the_store_it_wraps() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = inner.to_string();

        assert_eq!(Store::wrap(inner).to_string(), name);
    }
}
