//! Staged commits riding the batch: concurrent data-only commits land
//! together, rebased onto one another, and only a true conflict is refused.

use super::*;

/// A catalog holding tables 1 and 2, empty, at snapshot 1 with file ids
/// allocated from 1.
async fn catalog_with_two_tables() -> Catalog {
    let catalog = open().await;
    seed_two_tables(&catalog).await;
    catalog
}

async fn seed_two_tables(catalog: &Catalog) {
    let mut tx = StagedTransaction::begin_at_head(catalog, None, String::new())
        .await
        .unwrap();
    for (table_id, name) in [(1, "t"), (2, "u")] {
        tx.stage(RowOperation::Insert {
            table: TableKind::Table,
            cells: table_row(table_id, 0, name, 1, None),
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::Column,
            cells: column_row(table_id, 1, "v", 0),
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::TableStats,
            cells: table_stats_row(table_id, 0, 0, 0),
        });
    }
    tx.stage(RowOperation::Insert {
        table: TableKind::Snapshot,
        cells: snapshot_row_allocating(1, 3, 1),
    });
    tx.stage(RowOperation::Insert {
        table: TableKind::SnapshotChanges,
        cells: snapshot_changes_row(1, r#"created_table:"main"."t",created_table:"main"."u""#),
    });
    tx.commit().await.unwrap();
}

/// One file of ten rows appended to `table_id`, authored against head
/// `head` with file ids allocated from `next_file_id` and rows from
/// `next_row_id` — exactly what DuckLake stamps.
fn stage_append(
    tx: &mut StagedTransaction,
    table_id: u64,
    head: u64,
    next_file_id: u64,
    next_row_id: u64,
) {
    let mut file = data_file_row(next_file_id, table_id, head + 1);
    file[11] = Cell::U64(next_row_id);
    tx.stage(RowOperation::Insert {
        table: TableKind::DataFile,
        cells: file,
    });
    tx.stage(RowOperation::Insert {
        table: TableKind::TableStats,
        cells: table_stats_row(
            table_id,
            next_row_id + 10,
            next_row_id + 10,
            (next_row_id + 10) * 100,
        ),
    });
    tx.stage(RowOperation::Insert {
        table: TableKind::Snapshot,
        cells: snapshot_row_allocating(head + 1, 3, next_file_id + 1),
    });
    tx.stage(RowOperation::Insert {
        table: TableKind::SnapshotChanges,
        cells: snapshot_changes_row(head + 1, &format!("inserted_into_table:{table_id}")),
    });
}

fn begin(catalog: &Catalog) -> StagedTransaction {
    let db_tx = catalog.begin_write_tx().unwrap();
    StagedTransaction::begin_detached_on(catalog, db_tx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_appends_to_disjoint_tables_both_land() {
    let catalog = catalog_with_two_tables().await;
    let (mut a, mut b) = (begin(&catalog), begin(&catalog));
    stage_append(&mut a, 1, 1, 1, 0);
    stage_append(&mut b, 2, 1, 1, 0);

    let (a, b) = tokio::join!(a.commit(), b.commit());
    let mut ids = vec![a.unwrap().get(), b.unwrap().get()];
    ids.sort_unstable();
    assert_eq!(
        ids,
        [2, 3],
        "each mints a snapshot of its own, consecutively"
    );

    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.snapshot.snapshot_id, 3);
    assert_eq!(
        head.snapshot.next_file_id, 3,
        "two files allocated across the two"
    );
    let files_of = |table_id: u64| -> Vec<u64> {
        head.data_files
            .get(&table_id)
            .map(|files| files.keys().copied().collect())
            .unwrap_or_default()
    };
    let mut all: Vec<u64> = files_of(1).into_iter().chain(files_of(2)).collect();
    all.sort_unstable();
    assert_eq!(all, [1, 2], "the loser's file id moved above the winner's");
    assert_eq!(head.table_stats.get(&1).unwrap().record_count, 10);
    assert_eq!(head.table_stats.get(&2).unwrap().record_count, 10);
}

/// Differential: the same two appends landing concurrently leave the
/// table exactly as the second one would have if it had been authored
/// after the first — row ids dense, counters advanced, stats summed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_appends_to_one_table_rebase_row_ids_and_stats() {
    let concurrent = catalog_with_two_tables().await;
    let (mut a, mut b) = (begin(&concurrent), begin(&concurrent));
    stage_append(&mut a, 1, 1, 1, 0);
    stage_append(&mut b, 1, 1, 1, 0);
    let (a, b) = tokio::join!(a.commit(), b.commit());
    a.unwrap();
    b.unwrap();

    let sequential = catalog_with_two_tables().await;
    let mut first = begin(&sequential);
    stage_append(&mut first, 1, 1, 1, 0);
    first.commit().await.unwrap();
    let mut second = begin(&sequential);
    stage_append(&mut second, 1, 2, 2, 10);
    second.commit().await.unwrap();

    let (concurrent, sequential) = (
        concurrent.materialized().await.unwrap(),
        sequential.materialized().await.unwrap(),
    );
    assert_eq!(concurrent.snapshot.snapshot_id, 3);
    assert_eq!(concurrent.data_files.get(&1), sequential.data_files.get(&1));
    assert_eq!(
        concurrent.table_stats.get(&1),
        sequential.table_stats.get(&1)
    );
    assert_eq!(
        concurrent.snapshot.next_file_id,
        sequential.snapshot.next_file_id
    );
    let starts: Vec<Option<u64>> = concurrent.data_files[&1]
        .values()
        .map(|file| file.row_id_start)
        .collect();
    assert_eq!(
        starts,
        [Some(0), Some(10)],
        "row ids stay dense across the race"
    );
}

#[tokio::test]
async fn an_append_begun_before_a_landed_append_rebases_onto_it() {
    let catalog = catalog_with_two_tables().await;
    let mut early = begin(&catalog);
    stage_append(&mut early, 1, 1, 1, 0);

    let mut landed = begin(&catalog);
    stage_append(&mut landed, 1, 1, 1, 0);
    assert_eq!(landed.commit().await.unwrap().get(), 2);

    assert_eq!(early.commit().await.unwrap().get(), 3);
    let head = catalog.materialized().await.unwrap();
    let starts: Vec<Option<u64>> = head.data_files[&1]
        .values()
        .map(|file| file.row_id_start)
        .collect();
    assert_eq!(starts, [Some(0), Some(10)]);
    assert_eq!(head.table_stats[&1].next_row_id, 20);
}

/// Two deletes against one table meet at table grain, which is a true
/// conflict: one lands, the other is refused with the text DuckLake
/// re-drives on, and the batch the winner rode is not aborted by the loser.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_members_decline_the_batch_rather_than_aborting_it() {
    let catalog = catalog_with_two_tables().await;
    let mut seed = begin(&catalog);
    stage_append(&mut seed, 1, 1, 1, 0);
    seed.commit().await.unwrap();

    let stage_delete = |tx: &mut StagedTransaction, head: u64, next_file_id: u64| {
        tx.stage(RowOperation::Insert {
            table: TableKind::DeleteFile,
            cells: vec![
                Cell::U64(next_file_id),
                Cell::U64(1),
                Cell::U64(head + 1),
                Cell::Null,
                Cell::U64(1),
                Cell::Str("delete.parquet".into()),
                Cell::Bool(true),
                Cell::Str("parquet".into()),
                Cell::U64(1),
                Cell::U64(64),
                Cell::U64(16),
                Cell::Null,
                Cell::Null,
            ],
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::Snapshot,
            cells: snapshot_row_allocating(head + 1, 3, next_file_id + 1),
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::SnapshotChanges,
            cells: snapshot_changes_row(head + 1, "deleted_from_table:1"),
        });
    };
    let (mut a, mut b) = (begin(&catalog), begin(&catalog));
    stage_delete(&mut a, 2, 2);
    stage_delete(&mut b, 2, 2);

    let (a, b) = tokio::join!(a.commit(), b.commit());
    let (winner, loser) = match (a, b) {
        (Ok(id), Err(err)) | (Err(err), Ok(id)) => (id, err),
        other => panic!("exactly one delete may land: {other:?}"),
    };
    assert_eq!(winner.get(), 3);
    assert!(
        matches!(loser, Error::CommitConflict(_)) && loser.to_string().contains("conflict"),
        "{loser}"
    );
    assert_eq!(
        catalog.materialized().await.unwrap().snapshot.snapshot_id,
        3
    );
}

/// A burst wider than the sandbox has cores, every member a stats-bearing
/// append to a table of its own, twice over: all land, none is abandoned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_sixty_four_members_all_land() {
    const WRITERS: u64 = 64;

    let catalog = open().await;
    let db_tx = catalog.begin_write_tx().unwrap();
    let mut tx = StagedTransaction::begin_detached_on(&catalog, db_tx);
    let mut created = Vec::new();
    for table_id in 1..=WRITERS {
        tx.stage(RowOperation::Insert {
            table: TableKind::Table,
            cells: table_row(table_id, 0, &format!("t{table_id}"), 1, None),
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::Column,
            cells: column_row(table_id, 1, "v", 0),
        });
        tx.stage(RowOperation::Insert {
            table: TableKind::TableStats,
            cells: table_stats_row(table_id, 0, 0, 0),
        });
        created.push(format!(r#"created_table:"main"."t{table_id}""#));
    }
    tx.stage(RowOperation::Insert {
        table: TableKind::Snapshot,
        cells: snapshot_row_allocating(1, WRITERS + 1, 1),
    });
    tx.stage(RowOperation::Insert {
        table: TableKind::SnapshotChanges,
        cells: snapshot_changes_row(1, &created.join(",")),
    });
    tx.commit().await.unwrap();

    for round in 0..3u64 {
        let head = catalog.materialized().await.unwrap().snapshot.snapshot_id;
        let mut members = Vec::new();
        for table_id in 1..=WRITERS {
            let mut tx = begin(&catalog);
            stage_append(&mut tx, table_id, head, head, round * 10);
            members.push(tx.commit());
        }
        // A commit the batch refuses lands alone in the middle of the
        // burst, as a table create does.
        let lone = async {
            let table_id = WRITERS + 1 + round;
            let name = format!("lone{round}");
            let mut tx = begin(&catalog);
            tx.stage(RowOperation::Insert {
                table: TableKind::Table,
                cells: table_row(table_id, 0, &name, head + 1, None),
            });
            tx.stage(RowOperation::Insert {
                table: TableKind::Snapshot,
                cells: snapshot_row_allocating(head + 1, table_id + 1, head + 1),
            });
            tx.stage(RowOperation::Insert {
                table: TableKind::SnapshotChanges,
                cells: snapshot_changes_row(head + 1, &format!(r#"created_table:"main"."{name}""#)),
            });
            tx.commit().await
        };
        let (outcomes, lone) = tokio::join!(futures::future::join_all(members), lone);
        let failed: Vec<String> = outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().err().map(ToString::to_string))
            .collect();
        assert!(failed.is_empty(), "round {round}: {failed:?}");
        // The lone commit either landed or lost its race, never more.
        if let Err(err) = lone {
            assert!(matches!(err, Error::CommitConflict(_)), "{err}");
        }
    }
    let head = catalog.materialized().await.unwrap();
    assert!(head.snapshot.snapshot_id > 3 * WRITERS);
}

/// A head-preserving commit derives nothing from the head, so a race it
/// loses is moraine's own to re-drive: it lands behind the winner rather
/// than surfacing a conflict for DuckLake to retry into a session that
/// never stops committing.
#[tokio::test]
async fn a_head_preserving_commit_re_drives_its_own_lost_race() {
    let catalog = catalog_with_two_tables().await;

    // Opened before the winner lands.
    let mut maintenance = begin(&catalog);
    maintenance.stage(RowOperation::Insert {
        table: TableKind::FilesScheduledForDeletion,
        cells: vec![
            Cell::U64(77),
            Cell::Str("gone.parquet".to_string()),
            Cell::Bool(true),
            Cell::I64(7),
        ],
    });

    let mut winner = begin(&catalog);
    stage_append(&mut winner, 1, 1, 1, 0);
    assert_eq!(winner.commit().await.unwrap().get(), 2);

    assert_eq!(
        maintenance.commit().await.unwrap().get(),
        2,
        "head-preserving: it lands on the head it finds"
    );
    let head = catalog.materialized().await.unwrap();
    assert_eq!(head.scheduled_deletions().len(), 1);
    assert!(
        head.data_files[&1].contains_key(&1),
        "the winner's file is untouched"
    );
}

/// A commit the batch cannot take loses its race and goes back to DuckLake
/// for a retry; the batch yields to that retry, holding its own arrivals,
/// or a session committing without pause would beat it every time.
#[tokio::test]
async fn the_batch_yields_to_a_commit_it_could_not_take_after_it_lost() {
    let catalog = catalog_with_two_tables().await;

    // DDL, authored against head 1, on a transaction opened at head 1.
    let mut ddl = begin(&catalog);
    ddl.stage(RowOperation::Insert {
        table: TableKind::Table,
        cells: table_row(3, 0, "w", 2, None),
    });
    ddl.stage(RowOperation::Insert {
        table: TableKind::Snapshot,
        cells: snapshot_row_allocating(2, 4, 1),
    });
    ddl.stage(RowOperation::Insert {
        table: TableKind::SnapshotChanges,
        cells: snapshot_changes_row(2, r#"created_table:"main"."w""#),
    });

    let mut winner = begin(&catalog);
    stage_append(&mut winner, 1, 1, 1, 0);
    assert_eq!(winner.commit().await.unwrap().get(), 2);
    assert!(matches!(
        ddl.commit().await.unwrap_err(),
        Error::CommitConflict(_)
    ));

    // The next data commit waits out the yield before it stages.
    let started = std::time::Instant::now();
    let mut next = begin(&catalog);
    stage_append(&mut next, 2, 2, 2, 0);
    assert_eq!(next.commit().await.unwrap().get(), 3);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(200),
        "the batch yielded only {:?}",
        started.elapsed()
    );

    // The same DDL on a transaction opened after the winner: its rows read
    // as a lost race before anything is staged, and the batch yields to
    // that too.
    let mut late = begin(&catalog);
    late.stage(RowOperation::Insert {
        table: TableKind::Table,
        cells: table_row(3, 0, "w", 3, None),
    });
    late.stage(RowOperation::Insert {
        table: TableKind::Snapshot,
        cells: snapshot_row_allocating(3, 4, 2),
    });
    late.stage(RowOperation::Insert {
        table: TableKind::SnapshotChanges,
        cells: snapshot_changes_row(3, r#"created_table:"main"."w""#),
    });
    assert!(matches!(
        late.commit().await.unwrap_err(),
        Error::CommitConflict(_)
    ));
    let started = std::time::Instant::now();
    let mut next = begin(&catalog);
    stage_append(&mut next, 1, 3, 3, 10);
    assert_eq!(next.commit().await.unwrap().get(), 4);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(200),
        "the batch yielded only {:?} to a loss found while staging",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coalesced_log_appends_rebase_against_pending_members() {
    let objects = Arc::new(InMemory::new());
    Catalog::open(objects.clone(), CatalogOptions::default())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let catalog = Catalog::open(
        objects,
        CatalogOptions {
            commit_log: Some(Arc::new(
                crate::commit_log::test_log::TestProvider::default(),
            )),
            reader_poll_interval: std::time::Duration::from_millis(10),
            ..CatalogOptions::default()
        },
    )
    .await
    .unwrap();
    seed_two_tables(&catalog).await;
    let mut first = StagedTransaction::begin_at_head(&catalog, None, String::new())
        .await
        .unwrap();
    let mut second = StagedTransaction::begin_at_head(&catalog, None, String::new())
        .await
        .unwrap();
    stage_append(&mut first, 1, 1, 1, 0);
    stage_append(&mut second, 1, 1, 1, 0);
    let (first, second) = tokio::join!(first.commit(), second.commit());
    first.unwrap();
    second.unwrap();
    let view = catalog.materialized().await.unwrap();
    assert_eq!(view.snapshot.snapshot_id, 3);
    assert_eq!(view.data_files[&1].len(), 2);
    assert_eq!(view.table_stats[&1].next_row_id, 20);
    assert_eq!(view.table_stats[&1].record_count, 20);
    catalog.close().await.unwrap();
}
