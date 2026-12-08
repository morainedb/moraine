use std::sync::Arc;

use super::Admission;

#[tokio::test]
async fn background_io_leaves_room_for_foreground_and_cancel_releases_permits() {
    let admission = Arc::new(Admission::new(2));
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let mut tasks = Vec::new();
    for request in 0..2 {
        let admission = Arc::clone(&admission);
        let started = started.clone();
        tasks.push(tokio::spawn(async move {
            admission
                .run(true, async {
                    started.send(request).unwrap();
                    std::future::pending::<object_store::Result<()>>().await
                })
                .await
        }));
    }
    assert_eq!(starts.recv().await, Some(0));
    tokio::task::yield_now().await;
    assert!(starts.try_recv().is_err());
    assert_eq!(admission.run(false, async { Ok(42) }).await.unwrap(), 42);
    tasks[0].abort();
    assert_eq!(starts.recv().await, Some(1));
    tasks[1].abort();
    for task in tasks {
        let _ = task.await;
    }
    assert_eq!(admission.all.available_permits(), 2);
    assert_eq!(admission.background.available_permits(), 1);
}

mod retries {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::{ObjectStore, path::Path};

    use crate::{
        data_file::DataStore,
        store::retry::test_stores::{DroppedBodies, FailingRequests, PAYLOAD},
    };

    fn over(store: Arc<impl ObjectStore>) -> DataStore {
        DataStore::new(store as Arc<dyn ObjectStore>)
    }

    /// A data-file read whose body dies partway is taken again.
    #[tokio::test(start_paused = true)]
    async fn a_data_file_read_takes_a_dropped_body_again() {
        let flaky = DroppedBodies::new(2);
        let path = flaky.written().await;

        let bytes = over(Arc::clone(&flaky))
            .read_range(&path, 0..PAYLOAD.len() as u64)
            .await
            .expect("the read must survive");

        assert_eq!(bytes, Bytes::from_static(PAYLOAD));
        assert_eq!(flaky.reads(), 3, "two dropped bodies, then the whole one");
    }

    /// A data-file read that fails before any body arrives is reported
    /// once: the store's own client owns that retry.
    #[tokio::test(start_paused = true)]
    async fn a_data_file_read_leaves_a_request_failure_to_the_store() {
        let failing = FailingRequests::new(usize::MAX);
        let path = failing.written().await;

        let error = over(Arc::clone(&failing))
            .read_range(&path, 0..4)
            .await
            .expect_err("the request never succeeds");

        assert!(error.to_string().contains("connection refused"), "{error}");
        assert_eq!(failing.requests(), 1);
    }

    /// A range batch whose body dies partway is taken again, one request
    /// per coalesced range.
    #[tokio::test(start_paused = true)]
    async fn a_range_batch_takes_a_dropped_body_again() {
        let flaky = DroppedBodies::new(2);
        let path = flaky.written().await;

        let bytes = over(Arc::clone(&flaky))
            .read_ranges(&path, &[0..4, 4..8])
            .await
            .expect("the batch must survive");

        assert_eq!(
            bytes,
            vec![
                Bytes::from_static(&PAYLOAD[0..4]),
                Bytes::from_static(&PAYLOAD[4..8]),
            ]
        );
        assert_eq!(
            flaky.reads(),
            3,
            "two dropped bodies, then the whole one, over one coalesced request"
        );
    }

    /// A range batch that fails before any body arrives is reported once.
    #[tokio::test(start_paused = true)]
    async fn a_range_batch_leaves_a_request_failure_to_the_store() {
        let failing = FailingRequests::new(usize::MAX);
        let path = failing.written().await;

        over(Arc::clone(&failing))
            .read_ranges(&path, &[0..4, 4..8])
            .await
            .expect_err("the request never succeeds");

        assert_eq!(failing.requests(), 1);
    }

    /// A sidecar write is one request: the store's client owns transport
    /// retries, and nothing above it repeats a write.
    #[tokio::test(start_paused = true)]
    async fn a_sidecar_write_is_one_request() {
        let failing = FailingRequests::new(usize::MAX);

        over(Arc::clone(&failing))
            .write(&Path::from("sidecar"), Bytes::from_static(b"x"))
            .await
            .expect_err("the write never succeeds");

        assert_eq!(failing.requests(), 1);
    }
}
