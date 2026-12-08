//! Attach auth failures are terminal only while the catalog initializes.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use futures::stream::BoxStream;
use moraine::{Catalog, CatalogOptions};
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    BareManifest,
    ListPermission,
    ListAuthentication,
    WritePermission,
    TransientList,
    None,
    ReadBodyPermission,
}

#[derive(Debug)]
struct RestrictedStore {
    inner: Arc<InMemory>,
    fault: Mutex<Fault>,
    refusals: AtomicUsize,
}

impl RestrictedStore {
    fn new(inner: Arc<InMemory>, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fault: Mutex::new(fault),
            refusals: AtomicUsize::new(0),
        })
    }

    fn refuse(&self, path: &Path) -> object_store::Error {
        self.refusals.fetch_add(1, Ordering::SeqCst);
        object_store::Error::PermissionDenied {
            path: path.to_string(),
            source: "permission fault".into(),
        }
    }
}

impl std::fmt::Display for RestrictedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RestrictedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RestrictedStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if *self.fault.lock().unwrap() == Fault::WritePermission {
            return Err(self.refuse(path));
        }
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if *self.fault.lock().unwrap() == Fault::BareManifest && path.as_ref() == "lake/manifest" {
            return Err(object_store::Error::PermissionDenied {
                path: path.to_string(),
                source: "policy permits manifest/*, not the bare manifest key".into(),
            });
        }
        let mut result = self.inner.get_opts(path, options).await?;
        if *self.fault.lock().unwrap() == Fault::ReadBodyPermission {
            let error = self.refuse(path);
            result.payload =
                object_store::GetResultPayload::Stream(Box::pin(futures::stream::once(async {
                    Err(error)
                })));
        }
        Ok(result)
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
        let fault = *self.fault.lock().unwrap();
        if matches!(fault, Fault::ListPermission | Fault::ListAuthentication) {
            let path = prefix.cloned().unwrap_or_default();
            let error = if fault == Fault::ListPermission {
                self.refuse(&path)
            } else {
                self.refusals.fetch_add(1, Ordering::SeqCst);
                object_store::Error::Unauthenticated {
                    path: path.to_string(),
                    source: "authentication fault".into(),
                }
            };
            return Box::pin(futures::stream::once(async { Err(error) }));
        }
        if fault == Fault::TransientList && self.refusals.fetch_add(1, Ordering::SeqCst) == 0 {
            return Box::pin(futures::stream::once(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "temporary transport failure".into(),
                })
            }));
        }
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

fn options() -> CatalogOptions {
    let mut options = CatalogOptions::default();
    options.path = "lake".into();
    options
}

async fn seeded() -> Arc<dyn ObjectStore> {
    let inner = Arc::new(InMemory::new());
    let catalog = Catalog::open(inner.clone(), options()).await.unwrap();
    catalog.close().await.unwrap();
    assert!(matches!(
        inner.head(&Path::from("lake/manifest")).await,
        Err(object_store::Error::NotFound { .. })
    ));
    RestrictedStore::new(inner, Fault::BareManifest)
}

#[tokio::test]
async fn writer_opens_without_bare_manifest_key_permission() {
    let catalog = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Catalog::open(seeded().await, options()),
    )
    .await
    .unwrap()
    .expect("all real catalog objects are authorized");
    assert_eq!(
        catalog
            .read_scope()
            .await
            .unwrap()
            .schemas()
            .await
            .unwrap()
            .len(),
        1
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn reader_opens_without_bare_manifest_key_permission() {
    let catalog = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Catalog::open_read_only(seeded().await, options()),
    )
    .await
    .unwrap()
    .expect("all real catalog objects are authorized");
    assert_eq!(
        catalog
            .read_scope()
            .await
            .unwrap()
            .schemas()
            .await
            .unwrap()
            .len(),
        1
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn opening_stops_on_real_list_auth_errors() {
    for fault in [Fault::ListPermission, Fault::ListAuthentication] {
        let store = RestrictedStore::new(Arc::new(InMemory::new()), fault);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            Catalog::open(store.clone(), options()),
        )
        .await
        .expect("auth failure must finish opening");
        assert!(result.is_err());
        assert_eq!(store.refusals.load(Ordering::SeqCst), 1);
        *store.fault.lock().unwrap() = Fault::None;
        let catalog = Catalog::open(store.clone(), options()).await.unwrap();
        catalog.close().await.unwrap();
        store.refusals.store(0, Ordering::SeqCst);
        *store.fault.lock().unwrap() = fault;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            Catalog::open_read_only(store.clone(), options()),
        )
        .await
        .expect("reader auth failure must finish opening");
        assert!(result.is_err());
        assert_eq!(store.refusals.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn opening_stops_on_a_write_refused_after_successful_reads() {
    let store = RestrictedStore::new(Arc::new(InMemory::new()), Fault::WritePermission);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        Catalog::open(store.clone(), options()),
    )
    .await
    .expect("a refused write must finish opening");
    assert!(result.is_err());
    assert_eq!(store.refusals.load(Ordering::SeqCst), 1);
    *store.fault.lock().unwrap() = Fault::None;
    let catalog = Catalog::open(store, options()).await.unwrap();
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn opening_stops_on_auth_errors_from_a_separate_wal_store() {
    let wal = RestrictedStore::new(Arc::new(InMemory::new()), Fault::WritePermission);
    let mut options = options();
    options.wal_store = Some(moraine::WalStore::new("test-wal", wal.clone()));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        Catalog::open(Arc::new(InMemory::new()), options),
    )
    .await
    .expect("WAL auth failure must finish opening");
    assert!(result.is_err());
    assert!(wal.refusals.load(Ordering::SeqCst) > 0);
    drop(result);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while Arc::strong_count(&wal) != 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("failed initialization releases its WAL store");
}

#[tokio::test]
async fn opening_retries_a_transient_transport_error() {
    let store = RestrictedStore::new(Arc::new(InMemory::new()), Fault::TransientList);
    let catalog = Catalog::open(store.clone(), options()).await.unwrap();
    assert!(store.refusals.load(Ordering::SeqCst) > 1);
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn an_open_writer_recovers_when_write_permissions_return() {
    let store = RestrictedStore::new(Arc::new(InMemory::new()), Fault::None);
    let catalog = Catalog::open(store.clone(), options()).await.unwrap();
    *store.fault.lock().unwrap() = Fault::WritePermission;
    let mut other = options();
    other.path = "other".into();
    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        Catalog::open(store.clone(), other),
    )
    .await
    .unwrap();
    assert!(refused.is_err());
    let after_attach = store.refusals.load(Ordering::SeqCst);
    let repair = async {
        while store.refusals.load(Ordering::SeqCst) < after_attach + 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        *store.fault.lock().unwrap() = Fault::None;
    };
    let commit = catalog.commit(async |tx| tx.create_schema("after_repair").await.map(|_| ()));
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(commit, repair)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(
        catalog
            .read_scope()
            .await
            .unwrap()
            .schema_by_name("after_repair")
            .await
            .unwrap()
            .is_some()
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn opening_does_not_retry_an_auth_error_in_a_read_body() {
    let inner = Arc::new(InMemory::new());
    let catalog = Catalog::open(inner.clone(), options()).await.unwrap();
    catalog.close().await.unwrap();
    let store = RestrictedStore::new(inner, Fault::ReadBodyPermission);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        Catalog::open(store.clone(), options()),
    )
    .await
    .expect("body auth failure must finish opening");
    let error = result.unwrap_err();
    assert!(format!("{error:?}").contains("permission fault"));
    assert_eq!(store.refusals.load(Ordering::SeqCst), 1);
}

/// Serves `status` to every request, as an S3 endpoint does to a request
/// signed with a key it refuses, and counts the requests.
async fn refusing_endpoint(status: &'static str) -> (String, Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = requests.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let counted = counted.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => request.extend_from_slice(&buffer[..read]),
                    }
                }
                counted.fetch_add(1, Ordering::SeqCst);
                let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                    <Error><Code>SignatureDoesNotMatch</Code></Error>";
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    (endpoint, requests)
}

/// `object_store`'s S3 client reports a refused list as `Generic`, not
/// `PermissionDenied` or `Unauthenticated`, and a fresh store's open
/// begins with a list.
#[tokio::test]
async fn opening_stops_when_s3_refuses_a_list() {
    for status in ["403 Forbidden", "401 Unauthorized"] {
        let (endpoint, requests) = refusing_endpoint(status).await;
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_endpoint(endpoint)
                .with_allow_http(true)
                .with_bucket_name("lake")
                .with_region("us-east-1")
                .with_access_key_id("key")
                .with_secret_access_key("refused")
                .build()
                .unwrap(),
        );
        for read_only in [false, true] {
            let opened = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                if read_only {
                    Catalog::open_read_only(store.clone(), options())
                        .await
                        .map(drop)
                } else {
                    Catalog::open(store.clone(), options()).await.map(drop)
                }
            })
            .await;
            let Ok(result) = opened else {
                panic!(
                    "{status}: opening (read_only: {read_only}) retried a refused list; \
                     {} requests",
                    requests.load(Ordering::SeqCst)
                );
            };
            assert!(result.is_err(), "{status}: a refused store must not open");
        }
    }
}
