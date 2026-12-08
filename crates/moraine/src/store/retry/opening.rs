//! Auth failures on real storage operations are terminal until an open
//! completes.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use futures::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart, path::Path,
};
use slatedb_common::retry::NonRetryable;

/// Shared by one open's catalog and WAL stores; never reset for later readers.
#[derive(Debug, Default)]
pub(crate) struct Opening {
    opened: AtomicBool,
}

impl Opening {
    /// Adds auth handling without issuing requests or adding retries.
    pub(crate) fn wrap(self: &Arc<Self>, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Store {
            inner,
            opening: self.clone(),
        })
    }

    /// Restores normal retries after the caller finishes initialization.
    pub(crate) fn mark_opened(&self) {
        self.opened.store(true, Ordering::Relaxed);
    }

    fn classify(&self, error: object_store::Error) -> object_store::Error {
        if !self.opened.load(Ordering::Relaxed) && refuses_auth(&error) {
            object_store::Error::Generic {
                store: "moraine",
                source: Box::new(NonRetryable(Box::new(error))),
            }
        } else {
            error
        }
    }

    fn stream<T: Send + 'static>(
        self: &Arc<Self>,
        stream: BoxStream<'static, object_store::Result<T>>,
    ) -> BoxStream<'static, object_store::Result<T>> {
        let opening = self.clone();
        stream
            .map(move |result| result.map_err(|error| opening.classify(error)))
            .boxed()
    }
}

/// Whether the store refused the request's credentials.
///
/// `object_store`'s S3 client maps a 401 or 403 to `Unauthenticated` or
/// `PermissionDenied` for most requests, but reports a list as `Generic`
/// around its private request error. That error's status is not public, so
/// it is read from the message the status-carrying variant prints.
fn refuses_auth(error: &object_store::Error) -> bool {
    match error {
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => true,
        object_store::Error::Generic { source, .. } => {
            let mut current: Option<&(dyn std::error::Error + 'static)> = Some(source.as_ref());
            while let Some(error) = current {
                let message = error.to_string();
                if ["401", "403"].iter().any(|status| {
                    message.starts_with(&format!("Server returned non-2xx status code: {status} "))
                }) {
                    return true;
                }
                current = error.source();
            }
            false
        }
        _ => false,
    }
}

#[derive(Debug)]
struct Store {
    inner: Arc<dyn ObjectStore>,
    opening: Arc<Opening>,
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
        self.inner
            .put_opts(location, payload, options)
            .await
            .map_err(|error| self.opening.classify(error))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self
            .inner
            .put_multipart_opts(location, options)
            .await
            .map_err(|error| self.opening.classify(error))?;
        Ok(Box::new(Upload {
            inner,
            opening: self.opening.clone(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut result = self
            .inner
            .get_opts(location, options)
            .await
            .map_err(|error| self.opening.classify(error))?;
        if let GetResultPayload::Stream(body) = result.payload {
            result.payload = GetResultPayload::Stream(self.opening.stream(body));
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.opening.stream(self.inner.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.opening.stream(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.opening
            .stream(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner
            .list_with_delimiter(prefix)
            .await
            .map_err(|error| self.opening.classify(error))
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner
            .copy_opts(from, to, options)
            .await
            .map_err(|error| self.opening.classify(error))
    }
}

#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    opening: Arc<Opening>,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        let part = self.inner.put_part(payload);
        let opening = self.opening.clone();
        Box::pin(async move { part.await.map_err(|error| opening.classify(error)) })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.inner
            .complete()
            .await
            .map_err(|error| self.opening.classify(error))
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner
            .abort()
            .await
            .map_err(|error| self.opening.classify(error))
    }
}
