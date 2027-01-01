use slatedb::config::{CloseOptions, Settings};

use super::*;

/// Opens a real store whose WAL is flushed only by an explicit request.
async fn manual_flush_store(object_store: Arc<InMemory>) -> Db {
    Db::builder("", object_store)
        .with_settings(Settings {
            flush_interval: None,
            ..Settings::default()
        })
        .build()
        .await
        .unwrap()
}

/// A commit visible in memory stays pending until its WAL reaches storage.
#[tokio::test]
async fn durable_commit_waits_for_wal_flush() {
    let object_store = Arc::new(InMemory::new());
    let db = manual_flush_store(Arc::clone(&object_store)).await;
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    tx.put(b"key", b"value").unwrap();
    let mut commit = Box::pin(commit_durable(
        tx,
        "test",
        StagedBytes::default(),
        &CommitDurability::OnFlushInterval,
    ));

    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut commit)
            .await
            .is_err(),
        "a commit must not acknowledge an unflushed write"
    );
    assert_eq!(db.get(b"key").await.unwrap().unwrap().as_ref(), b"value");

    db.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), commit)
            .await
            .unwrap()
            .unwrap()
            .is_some()
    );
    let reader = DbReader::builder("", object_store).build().await.unwrap();
    assert_eq!(
        reader.get(b"key").await.unwrap().unwrap().as_ref(),
        b"value"
    );
    reader.close().await.unwrap();
    db.close().await.unwrap();
}

/// Closing without a flush fails a pending durability wait.
#[tokio::test]
async fn durable_commit_reports_close_before_flush() {
    let db = manual_flush_store(Arc::new(InMemory::new())).await;
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    tx.put(b"key", b"value").unwrap();
    let mut commit = Box::pin(commit_durable(
        tx,
        "test",
        StagedBytes::default(),
        &CommitDurability::OnFlushInterval,
    ));

    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut commit)
            .await
            .is_err()
    );
    assert!(db.get(b"key").await.unwrap().is_some());
    db.close_with_options(CloseOptions { flush_type: None })
        .await
        .unwrap();

    let error = tokio::time::timeout(Duration::from_secs(5), commit)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error.kind(), slatedb::ErrorKind::Closed(_)));
}

/// An empty commit needs no durability handle or WAL flush.
#[tokio::test]
async fn empty_durable_commit_completes_without_flush() {
    let db = manual_flush_store(Arc::new(InMemory::new())).await;
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        commit_durable(
            tx,
            "test",
            StagedBytes::default(),
            &CommitDurability::OnFlushInterval,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.is_none());
    db.close().await.unwrap();
}

/// Opens a catalog whose second commit stays applied but not durable for
/// two seconds, and returns it with that commit still in the air.
async fn catalog_with_pending_commit() -> (crate::Catalog, tokio::task::JoinHandle<()>) {
    let options = crate::CatalogOptions {
        flush_interval: Duration::from_secs(20),
        ..crate::CatalogOptions::default()
    };
    let catalog = crate::Catalog::open(Arc::new(InMemory::new()), options)
        .await
        .unwrap();
    // Waits out the pacing left over from the open's own commit.
    catalog
        .commit(async |tx| tx.create_schema("durable").await.map(|_| ()))
        .await
        .unwrap();
    let writer = catalog.clone();
    let pending = tokio::spawn(async move {
        let _ = writer
            .commit(async |tx| tx.create_schema("pending").await.map(|_| ()))
            .await;
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    (catalog, pending)
}

async fn sees(catalog: &crate::Catalog, name: &str) -> bool {
    let scope = catalog.read_scope().await.unwrap();
    scope.schema_by_name(name).await.unwrap().is_some()
}

/// A read is served the newest durable state at once, without the commit
/// still in the air.
#[tokio::test]
async fn a_read_skips_a_pending_commit_without_waiting() {
    let (catalog, pending) = catalog_with_pending_commit().await;
    let started = std::time::Instant::now();
    assert!(!sees(&catalog, "pending").await);
    assert!(
        sees(&catalog, "durable").await,
        "an acknowledged commit is visible"
    );
    assert!(started.elapsed() < Duration::from_millis(500));
    pending.await.unwrap();
    assert!(sees(&catalog, "pending").await, "visible once durable");
}

/// A commit refused over a pending one is answered once that one is
/// durable, so a retry from a new read observes it.
#[tokio::test]
async fn a_refusal_waits_for_the_commit_that_caused_it() {
    let options = crate::CatalogOptions {
        flush_interval: Duration::from_secs(5),
        ..crate::CatalogOptions::default()
    };
    let catalog = crate::Catalog::open(Arc::new(InMemory::new()), options)
        .await
        .unwrap();
    let dropped = std::cell::Cell::new(None);
    catalog
        .commit(async |tx| {
            dropped.set(Some(tx.create_schema("dropped").await?));
            Ok(())
        })
        .await
        .unwrap();
    let create = crate::RequestOperation::CreateSchema {
        placeholder: crate::Placeholder::new(0),
        name: "created".into(),
        identity: None,
        parent: None,
    };
    let drop = crate::RequestOperation::DropSchema {
        schema: dropped.get().unwrap(),
    };
    for (operation, name, exists) in [(create, "created", true), (drop, "dropped", false)] {
        let baseline = catalog.read_scope().await.unwrap().current_snapshot().id;
        let request = crate::CommitRequest {
            baseline,
            operations: vec![operation],
        };
        let losing = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(sees(&catalog, name).await, !exists, "{name} is pending");
            let refused = catalog.commit_request(&request).await;
            assert!(refused.is_err(), "{name}: {refused:?}");
            assert_eq!(sees(&catalog, name).await, exists, "{name}: {refused:?}");
        };
        let (won, ()) = tokio::join!(catalog.commit_request(&request), losing);
        won.unwrap();
    }
    catalog.close().await.unwrap();
}

/// A cancelled commit leaves nobody to flush it; a waiting read does.
#[tokio::test]
async fn a_waiting_read_flushes_what_a_cancelled_commit_left() {
    let db = manual_flush_store(Arc::new(InMemory::new())).await;
    let pacer = FlushPacer::new(db.clone(), Duration::from_millis(10));
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    tx.put(b"key", b"value").unwrap();
    drop(tx.commit().await.unwrap());
    let snapshot = tokio::time::timeout(Duration::from_secs(5), pacer.read_snapshot())
        .await
        .unwrap()
        .unwrap();
    assert!(db.status().durable_seq >= snapshot.seq());
    db.close().await.unwrap();
}

/// A writer that reads applied state observes the pending commit, and
/// settling its scope waits for exactly that commit.
#[tokio::test]
async fn an_applied_scope_settles_once_what_it_read_is_durable() {
    let (catalog, pending) = catalog_with_pending_commit().await;
    assert!(crate::ffi_support::commit_pending(&catalog).unwrap());
    let durable = catalog.index_read_scope().await.unwrap();
    let applied = crate::ffi_support::applied(&catalog)
        .index_read_scope()
        .await
        .unwrap();
    let view = applied.reads().read_scope().await.unwrap();
    assert!(view.schema_by_name("pending").await.unwrap().is_some());

    let started = std::time::Instant::now();
    crate::ffi_support::settle_scope(durable.reads(), false)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(!sees(&catalog, "pending").await, "still in the air");

    crate::ffi_support::settle_scope(applied.reads(), false)
        .await
        .unwrap();
    assert!(sees(&catalog, "pending").await, "settled, so durable");
    pending.await.unwrap();
}

/// A request from a transaction that reads applied state is refused at once:
/// its retry observes the commit it lost to, durable or not.
#[tokio::test]
async fn a_refusal_over_applied_state_does_not_wait() {
    let (catalog, pending) = catalog_with_pending_commit().await;
    let baseline = catalog.read_scope().await.unwrap().current_snapshot().id;
    let request = crate::CommitRequest {
        baseline,
        operations: vec![crate::RequestOperation::CreateSchema {
            placeholder: crate::Placeholder::new(0),
            name: "pending".into(),
            identity: None,
            parent: None,
        }],
    };
    let writer = crate::ffi_support::applied(&catalog);
    let refused = writer.commit_request(&request).await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        !sees(&catalog, "pending").await,
        "answered before the commit it lost to is durable"
    );
    assert!(sees(&writer, "pending").await, "a retry observes it");
    pending.await.unwrap();
}
