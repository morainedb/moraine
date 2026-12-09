use super::*;

fn request(table: u64, file: u64) -> BackgroundRequest {
    BackgroundRequest::commit(
        vec![(TableId::new(table), crate::DataFileId::new(file))],
        SnapshotId::new(file),
    )
    .unwrap()
}

#[tokio::test]
async fn coalescing_warming_preserves_every_publication() {
    let work = BackgroundWork::default();
    work.push(request(1, 1));
    work.push(request(1, 2));
    work.push(request(2, 3));
    let Job::Warm(warm) = work.warming.next().await else {
        panic!("warming job")
    };
    assert_eq!(warm.tables, [1, 2].map(TableId::new).into());
    assert!(work.warming.jobs.lock().unwrap().is_empty());
    for file in 1..=3 {
        let Job::Publish(job) = work.commits.next().await else {
            panic!("publication job")
        };
        assert_eq!(job.files[0].1.get(), file);
    }
}

#[tokio::test]
async fn started_warming_cannot_absorb_new_work() {
    let work = BackgroundWork::default();
    work.push(request(1, 1));
    {
        let jobs = work.warming.jobs.lock().unwrap();
        let Job::Warm(job) = jobs.front().unwrap() else {
            panic!("warming job")
        };
        *job.progress.try_lock().unwrap() = Some(Warming::new(&job.tables));
    }
    work.push(request(2, 2));
    assert_eq!(work.warming.jobs.lock().unwrap().len(), 2);
}

/// An attach queues a backfill and no warming: the open warmed the store
/// already, and the tables to warm are a commit's.
#[tokio::test]
async fn an_attach_queues_a_backfill_alone() {
    let work = BackgroundWork::default();
    work.push(request(1, 1));
    work.push(BackgroundRequest::attach());
    let Job::Warm(job) = work.warming.next().await else {
        panic!("warming job")
    };
    assert_eq!(job.tables, [1].map(TableId::new).into());
    assert!(work.warming.jobs.lock().unwrap().is_empty());
    assert!(matches!(work.backfill.next().await, Job::Backfill(_)));
    assert!(matches!(work.commits.next().await, Job::Publish(_)));
    let attach_only = BackgroundWork::default();
    attach_only.push(BackgroundRequest::attach());
    assert!(attach_only.warming.jobs.lock().unwrap().is_empty());
    assert!(matches!(
        attach_only.backfill.next().await,
        Job::Backfill(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn retries_rotate_without_losing_progress() {
    let work = Arc::new(BackgroundWork::default());
    work.push(request(1, 1));
    let queue = work.clone();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = attempts.clone();
    let task = tokio::spawn(async move {
        queue
            .commits
            .run_with(
                &|job| {
                    let attempt = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    send.send(job).unwrap();
                    async move {
                        match attempt {
                            0 => Outcome::Failed,
                            1 => std::future::pending().await,
                            _ => Outcome::Completed,
                        }
                    }
                },
                &Semaphore::new(1),
                Policy {
                    deadline: Duration::from_secs(5),
                    retry_initial: Duration::from_secs(1),
                    retry_maximum: Duration::from_secs(2),
                },
                None,
            )
            .await;
    });
    let Job::Publish(first) = receive.recv().await.unwrap() else {
        panic!("publication")
    };
    work.push(request(2, 2));
    let Job::Publish(second) = receive.recv().await.unwrap() else {
        panic!("publication")
    };
    assert_eq!(second.files[0].0, TableId::new(2));
    let Job::Publish(retry) = receive.recv().await.unwrap() else {
        panic!("publication")
    };
    assert!(Arc::ptr_eq(&first.progress, &retry.progress));
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn stalled_warming_and_backfill_do_not_block_commits_and_abort_releases_work() {
    let work = Arc::new(BackgroundWork::default());
    work.push(BackgroundRequest::attach());
    work.push(request(1, 1));
    let queue = work.clone();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        queue
            .run_with(|job| {
                let send = send.clone();
                async move {
                    send.send(job.kind()).unwrap();
                    std::future::pending::<Outcome>().await
                }
            })
            .await;
    });
    let mut kinds = BTreeSet::new();
    for _ in 0..3 {
        // The backfill lane waits out the settle period first.
        kinds.insert(
            tokio::time::timeout(BACKFILL_SETTLE * 3, receive.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(kinds, ["warming", "publication", "backfill"].into());
    task.abort();
    let _ = task.await;
    assert_eq!(Arc::strong_count(&work), 1);
}

#[tokio::test]
async fn bounded_queue_refuses_overflow_and_wakes_for_new_work() {
    let work = BackgroundWork::default();
    for file in 1..=MAX_PENDING_JOBS as u64 {
        work.push(request(1, file));
    }
    work.push(request(1, 999));
    assert_eq!(work.commits.jobs.lock().unwrap().len(), MAX_PENDING_JOBS);
    for file in 1..=MAX_PENDING_JOBS as u64 {
        let Job::Publish(job) = work.commits.next().await else {
            panic!("publication")
        };
        assert_eq!(job.files[0].1.get(), file);
    }
    let next = tokio::time::timeout(Duration::from_secs(1), work.commits.next());
    let schedule = async {
        tokio::task::yield_now().await;
        work.push(request(2, 2));
    };
    let (job, ()) = tokio::join!(next, schedule);
    assert!(matches!(job.unwrap(), Job::Publish(_)));
}

#[tokio::test]
async fn attach_jobs_read_a_real_catalog_without_an_extension() {
    let objects = Arc::new(object_store::memory::InMemory::new());
    let catalog = crate::Catalog::open(objects.clone(), crate::CatalogOptions::default())
        .await
        .unwrap();
    let work = BackgroundWork::default();
    work.push(BackgroundRequest::attach());
    assert_eq!(
        work.backfill
            .next()
            .await
            .run(
                &catalog,
                Some(&DataStore::new(objects)),
                "",
                &work.foreground
            )
            .await,
        Outcome::Completed
    );
    drop(work);
    catalog.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_producers_preserve_every_file_batch() {
    let work = Arc::new(BackgroundWork::default());
    let mut producers = Vec::new();
    for table in 1..=64 {
        let work = work.clone();
        producers.push(tokio::spawn(async move {
            work.push(request(table, table));
        }));
    }
    for producer in producers {
        producer.await.unwrap();
    }
    let mut tables = BTreeSet::new();
    for _ in 1..=64 {
        let Job::Publish(job) = work.commits.next().await else {
            panic!("publication")
        };
        tables.insert(job.files[0].0);
    }
    assert_eq!(tables, (1..=64).map(TableId::new).collect());
}

#[tokio::test]
async fn admission_slots_are_released_on_cancellation() {
    let slots = Arc::new(Semaphore::new(1));
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let mut tasks = Vec::new();
    for table in [1, 2] {
        let slots = slots.clone();
        let send = send.clone();
        tasks.push(tokio::spawn(async move {
            let work = BackgroundWork::default();
            work.push(request(table, table));
            work.commits
                .run_with(
                    &|_| {
                        send.send(table).unwrap();
                        std::future::pending::<Outcome>()
                    },
                    &slots,
                    Policy::default(),
                    None,
                )
                .await;
        }));
    }
    assert_eq!(receive.recv().await, Some(1));
    tokio::task::yield_now().await;
    assert!(receive.try_recv().is_err());
    tasks[0].abort();
    assert_eq!(receive.recv().await, Some(2));
    tasks[1].abort();
    for task in tasks {
        let _ = task.await;
    }
    assert_eq!(slots.available_permits(), 1);
}

/// The backfill lane starts only after the catalog has been quiet for the
/// settle period, and an open transaction holds it back.
#[tokio::test(start_paused = true)]
async fn the_backfill_lane_waits_for_a_quiet_catalog() {
    let foreground = Arc::new(Foreground::default());
    let work = Arc::new(BackgroundWork::yielding_to(Arc::clone(&foreground)));
    work.push(BackgroundRequest::attach());
    let open = foreground.enter();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let queue = Arc::clone(&work);
    let task = tokio::spawn(async move {
        queue
            .run_with(|job| {
                let send = send.clone();
                async move {
                    send.send(job.kind()).unwrap();
                    Outcome::Completed
                }
            })
            .await;
    });

    tokio::time::sleep(BACKFILL_SETTLE * 10).await;
    assert!(
        receive.try_recv().is_err(),
        "a backfill must not start while a transaction is open"
    );

    drop(open);
    tokio::time::sleep(BACKFILL_SETTLE / 2).await;
    assert!(
        receive.try_recv().is_err(),
        "the catalog has to stay quiet for the whole settle period"
    );
    tokio::time::sleep(BACKFILL_SETTLE).await;
    assert_eq!(receive.try_recv(), Ok("backfill"));
    task.abort();
    let _ = task.await;
}

/// A yielded attempt resumes after the next quiet period without a retry
/// delay and without counting as a failure.
#[tokio::test(start_paused = true)]
async fn a_yielded_backfill_resumes_without_a_retry_delay() {
    let foreground = Arc::new(Foreground::default());
    let work = Arc::new(BackgroundWork::yielding_to(Arc::clone(&foreground)));
    work.push(BackgroundRequest::attach());
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&attempts);
    let queue = Arc::clone(&work);
    let gate = Arc::clone(&foreground);
    let task = tokio::spawn(async move {
        queue
            .backfill
            .run_with(
                &|_| {
                    let attempt = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let gate = Arc::clone(&gate);
                    async move {
                        if attempt == 0 {
                            // A transaction opened mid-pass and stays open
                            // for a while.
                            let open = gate.enter();
                            tokio::spawn(async move {
                                tokio::time::sleep(BACKFILL_SETTLE * 3).await;
                                drop(open);
                            });
                            Outcome::Yielded
                        } else {
                            Outcome::Completed
                        }
                    }
                },
                &Semaphore::new(1),
                Policy {
                    deadline: Duration::from_secs(5),
                    retry_initial: Duration::from_mins(1),
                    retry_maximum: Duration::from_mins(1),
                },
                Some(&foreground),
            )
            .await;
    });

    tokio::time::sleep(BACKFILL_SETTLE * 2).await;
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    tokio::time::sleep(BACKFILL_SETTLE * 4).await;
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the pass resumes once the transaction closes and the catalog settles"
    );
    task.abort();
    let _ = task.await;
}

/// Guards count open transactions, and the count returns to idle when the
/// last one drops.
#[test]
fn foreground_counts_open_transactions() {
    let foreground = Foreground::default();
    assert!(!foreground.is_busy());
    let first = foreground.enter();
    let second = foreground.enter();
    assert!(foreground.is_busy());
    drop(first);
    assert!(foreground.is_busy());
    drop(second);
    assert!(!foreground.is_busy());
}
