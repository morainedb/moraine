//! A store whose memory filled while object storage stalled takes commits
//! again once storage answers. Its own process: the store budget is global.

use std::{sync::Arc, time::Duration};

use futures::stream::BoxStream;
use moraine::{Catalog, CatalogOptions, MemoryBudgets, configure_memory};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use tokio::sync::watch;

/// Holds every write while `stalled` is set.
#[derive(Debug)]
struct StallingStore {
    inner: InMemory,
    stalled: watch::Sender<bool>,
}

impl StallingStore {
    async fn pass(&self) {
        let mut stalled = self.stalled.subscribe();
        let _ = stalled.wait_for(|stalled| !*stalled).await;
    }
}

impl std::fmt::Display for StallingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StallingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for StallingStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.pass().await;
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.pass().await;
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Creates a schema whose name alone is `bytes` long.
async fn create(catalog: &Catalog, name: &str, bytes: usize) -> moraine::Result<()> {
    let name = format!("{name}{}", "x".repeat(bytes));
    catalog
        .commit(async |tx| tx.create_schema(&name).await.map(|_| ()))
        .await
        .map(|_| ())
}

/// The clock is paused, so the five minutes a commit waits on a full store
/// pass at once.
#[tokio::test(start_paused = true)]
async fn commits_resume_after_a_stall_that_filled_the_store() {
    assert!(configure_memory(MemoryBudgets {
        store: Some(64 * 1024),
        ..MemoryBudgets::default()
    }));
    let store = Arc::new(StallingStore {
        inner: InMemory::new(),
        stalled: watch::Sender::new(false),
    });
    let catalog = Catalog::open(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        CatalogOptions::default(),
    )
    .await
    .unwrap();
    create(&catalog, "before", 0).await.unwrap();

    store.stalled.send_replace(true);
    let filling = create(&catalog, "filling", 128 * 1024);
    let abandoned = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let error = create(&catalog, "abandoned", 0).await.unwrap_err();
        store.stalled.send_replace(false);
        error
    };
    let (filled, error) = tokio::join!(filling, abandoned);
    filled.unwrap();
    assert!(
        matches!(error, moraine::Error::CommitOutcomeUnknown(_)),
        "{error}"
    );

    create(&catalog, "after", 0).await.unwrap();
    catalog.close().await.unwrap();
}
