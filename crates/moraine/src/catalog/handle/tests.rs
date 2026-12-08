use std::sync::{Arc, Mutex};

use object_store::memory::InMemory;

use crate::{
    catalog::{Catalog, CatalogOptions, ColumnDef, InlineChunk, TableId, projection},
    store::{
        key::{InlineKey, InlineOperation, Key},
        proto, value,
    },
};

async fn open() -> Catalog {
    Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
        .await
        .unwrap()
}

#[tokio::test]
async fn catalog_version_updates_do_not_read_unrelated_entities() {
    use crate::store::key::EntityKey;

    let catalog = open().await;
    let write = catalog.begin_write_tx().unwrap();
    write
        .put(
            Key::current(EntityKey::Table { table_id: 999 }).encode(),
            b"unrelated invalid record",
        )
        .unwrap();
    write
        .put(
            Key::current(EntityKey::Option {
                scope_kind: 0,
                scope_id: 0,
            })
            .encode(),
            value::encode_value(&proto::OptionScopeValue {
                options: [
                    ("version".into(), crate::CATALOG_VERSION.into()),
                    ("keep".into(), "value".into()),
                ]
                .into(),
            }),
        )
        .unwrap();
    catalog.commit_write_tx(write).await.unwrap();
    let dry = catalog.raise_catalog_version(true).await.unwrap();
    assert_eq!(dry.from, crate::CATALOG_VERSION);
    let raised = catalog.raise_catalog_version(false).await.unwrap();
    assert_eq!(raised.to, crate::MAX_CATALOG_VERSION);
    let read = catalog.begin_read().await.unwrap();
    let options = crate::store::read::read_global_options(read.handle())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        options.options.get("keep").map(String::as_str),
        Some("value")
    );
    assert_eq!(
        options.options.get("version").map(String::as_str),
        Some(crate::MAX_CATALOG_VERSION)
    );
    read.finish();
    catalog.close().await.unwrap();
}

fn column(name: &str) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        column_type: "BIGINT".to_string(),
        nulls_allowed: true,
        ..Default::default()
    }
}

/// A table under `main`.
async fn seed_table(catalog: &Catalog) -> TableId {
    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let schema = match tx.schema_by_name("main").await? {
                Some(schema) => schema.id,
                None => tx.create_schema("main").await?,
            };
            let table = tx
                .create_table(schema, "orders", &[column("a"), column("b")])
                .await?;
            *created.lock().unwrap() = Some(table);
            Ok(())
        })
        .await
        .unwrap();
    created.into_inner().unwrap().unwrap()
}

/// A version-0 chunk of `row_count` rows carrying `body`.
fn chunk(body: &[u8], row_count: u64) -> InlineChunk {
    InlineChunk {
        schema_version: 0,
        arrow_schema: b"schema".to_vec(),
        arrow_body: body.to_vec(),
        row_count,
    }
}

/// The first `recent_rows` walk verifies the chunk directory and remembers
/// it; the next serves from it. The proof is divergence: a chunk planted
/// without a locator is visible only to a body scan, so a read that misses
/// it read the directory.
#[tokio::test]
async fn recent_rows_serves_from_a_directory_verified_complete() {
    let catalog = open().await;
    let table = seed_table(&catalog).await;
    let inserted = catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema").await?;
            tx.inline_insert_at(table, &chunk(b"chunk", 2), 0).await?;
            Ok(())
        })
        .await
        .unwrap();

    let rows = catalog.recent_rows(table).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        projection::inline_directory_complete(catalog.projections(), table.get()),
        "the first walk must verify and remember a complete directory"
    );

    // The divergence: a chunk with no locator, behind the memo's back.
    let tx = catalog.begin_write_tx().unwrap();
    tx.put(
        Key::Inline(InlineKey::Live(InlineOperation::Insert {
            table_id: table.get(),
            schema_version: 0,
            begin_snapshot: inserted.get(),
            chunk_seq: 5,
        }))
        .encode(),
        value::encode_value(&proto::InlineChunkValue {
            body: b"rogue".to_vec().into(),
            row_id_start: 10,
            row_count: 2,
            data_file_id: None,
        }),
    )
    .unwrap();
    tx.commit().await.unwrap();

    let rows = catalog.recent_rows(table).await.unwrap();
    let row_ids: Vec<u64> = rows.iter().map(|row| row.row_id).collect();
    assert_eq!(
        row_ids,
        [0, 1],
        "a directory-served read must not see a chunk only a body scan finds"
    );
    assert_eq!(rows[0].chunk_body.as_slice(), b"chunk");
    assert_eq!(rows[0].arrow_schema.as_slice(), b"schema");

    catalog.close().await.unwrap();
}

/// Two live chunks of one table can end at the same row id: an UPDATE
/// re-inlines a row that another chunk's range still ends on. A locator is
/// keyed by its range end alone, so the second chunk overwrites the first's
/// locator and takes the first's other rows out of every directory-served
/// read — and both completeness checks compare *sets* of ends, so the
/// truncated directory is declared complete and never healed. Regression.
#[tokio::test]
async fn two_chunks_ending_at_one_row_id_keep_both_locators() {
    let catalog = open().await;
    let table = seed_table(&catalog).await;
    catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema").await?;
            tx.inline_insert_at(table, &chunk(b"chunk-a", 3), 5).await?;
            Ok(())
        })
        .await
        .unwrap();

    // The re-inlined row 7: its own chunk, ending where chunk A ends.
    catalog
        .commit(async |tx| {
            tx.inline_insert_at(table, &chunk(b"chunk-b", 1), 7).await?;
            Ok(())
        })
        .await
        .unwrap();

    // The first walk verifies the directory and remembers it; the next
    // serves from it, so the two must agree.
    let walked: Vec<u64> = catalog
        .recent_rows(table)
        .await
        .unwrap()
        .iter()
        .map(|row| row.row_id)
        .collect();
    let served: Vec<u64> = catalog
        .recent_rows(table)
        .await
        .unwrap()
        .iter()
        .map(|row| row.row_id)
        .collect();

    assert_eq!(
        walked, served,
        "a directory-served read lost rows the body scan found"
    );
    assert!(
        served.contains(&5) && served.contains(&6),
        "a colliding locator took chunk A's other rows out: {served:?}"
    );
    // The point of keying a locator by chunk identity: both chunks are
    // named, so the directory is complete rather than merely declining to
    // claim completeness.
    assert!(
        projection::inline_directory_complete(catalog.projections(), table.get()),
        "both chunks must keep their own locator"
    );

    catalog.close().await.unwrap();
}

/// A directory-served `recent_rows` point-reads only the chunks its live
/// rows reference: a chunk whose rows are all tombstoned is never fetched.
/// The proof deletes that chunk's body out from under its locator — a
/// fetch would report corruption, so a clean read never issued one.
#[tokio::test]
async fn recent_rows_reads_only_the_chunks_live_rows_reference() {
    let catalog = open().await;
    let table = seed_table(&catalog).await;
    let first = catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema").await?;
            tx.inline_insert_at(table, &chunk(b"chunk-a", 2), 0).await?;
            Ok(())
        })
        .await
        .unwrap();
    catalog
        .commit(async |tx| {
            tx.inline_insert_at(table, &chunk(b"chunk-b", 2), 2).await?;
            Ok(())
        })
        .await
        .unwrap();
    catalog
        .commit(async |tx| {
            tx.inline_delete(table, 0).await?;
            tx.inline_delete(table, 1).await?;
            Ok(())
        })
        .await
        .unwrap();

    let rows = catalog.recent_rows(table).await.unwrap();
    assert_eq!(rows.len(), 2, "chunk-a's rows are tombstoned");
    assert!(
        projection::inline_directory_complete(catalog.projections(), table.get()),
        "the first walk must verify and remember a complete directory"
    );

    // Remove the dead chunk's body, leaving its locator: only a read that
    // skips unreferenced chunks survives this.
    let tx = catalog.begin_write_tx().unwrap();
    tx.delete(
        Key::Inline(InlineKey::Live(InlineOperation::Insert {
            table_id: table.get(),
            schema_version: 0,
            begin_snapshot: first.get(),
            chunk_seq: 0,
        }))
        .encode(),
    )
    .unwrap();
    tx.commit().await.unwrap();

    let rows = catalog.recent_rows(table).await.unwrap();
    let row_ids: Vec<u64> = rows.iter().map(|row| row.row_id).collect();
    assert_eq!(row_ids, [2, 3]);
    assert_eq!(rows[0].chunk_body.as_slice(), b"chunk-b");

    catalog.close().await.unwrap();
}

#[tokio::test]
async fn index_queries_observe_later_commits_without_retaining_views() {
    use std::{cell::Cell, ops::Bound};

    use crate::{ColumnDef, IndexDef};

    let catalog = open().await;
    let ids = Cell::new(None);
    catalog
        .commit_materialized(|tx| {
            let schema = tx.create_schema("s")?;
            let table = tx.create_table(
                schema,
                "t",
                &[ColumnDef {
                    name: "value".into(),
                    column_type: "BIGINT".into(),
                    nulls_allowed: true,
                    default_value: None,
                    children: Vec::new(),
                    ..Default::default()
                }],
            )?;
            let column = tx.columns_of(table)[0].id;
            let index = tx.create_index(
                table,
                &IndexDef {
                    name: "by_value".into(),
                    columns: vec![column],
                    unique: true,
                },
                &[],
            )?;
            ids.set(Some((table, index)));
            Ok(())
        })
        .await
        .unwrap();
    let (table, index) = ids.get().unwrap();
    let corrupt_key =
        crate::store::key::Key::current(crate::store::key::EntityKey::View { view_id: 999 })
            .encode();
    let transaction = catalog.begin_write_tx().unwrap();
    transaction.put(&corrupt_key, [0xff]).unwrap();
    catalog.commit_write_tx(transaction).await.unwrap();

    for operation in 0..4 {
        projection::invalidate_current_state(catalog.projections());
        for _ in 0..2 {
            let rows = match operation {
                0 => catalog
                    .index_lookup(
                        table,
                        index,
                        &[crate::IndexKeyValue::Int {
                            value: 1,
                            width: crate::IntWidth::I64,
                        }],
                    )
                    .await
                    .unwrap(),
                1 => catalog.index_lookup_many(table, index, &[]).await.unwrap(),
                2 => catalog
                    .index_range(table, index, Bound::Unbounded, Bound::Unbounded, false)
                    .await
                    .unwrap(),
                _ => catalog
                    .index_nulls(table, index, vec![None], false)
                    .await
                    .unwrap(),
            };
            assert!(rows.is_empty());
            assert_eq!(catalog.memory_tally().projection_bytes, 0);
        }
    }
    let transaction = catalog.begin_write_tx().unwrap();
    transaction.delete(&corrupt_key).unwrap();
    catalog.commit_write_tx(transaction).await.unwrap();
    let held = catalog.materialized().await.unwrap();
    catalog
        .commit_materialized(|tx| tx.drop_index(index))
        .await
        .unwrap();
    assert!(held.index_by_id(table, index).is_some());
    assert!(matches!(
        catalog.index_lookup_many(table, index, &[]).await,
        Err(crate::Error::NotFound(_))
    ));
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn a_late_read_view_cannot_replace_a_committed_view() {
    let catalog = open().await;
    let epoch = projection::cache_epoch(catalog.projections());
    let session = catalog.begin_read().await.unwrap();
    let old = catalog.load_head_view(session.handle()).await.unwrap();

    catalog
        .commit_materialized(|tx| tx.create_schema("new").map(|_| ()))
        .await
        .unwrap();
    let committed = catalog.materialized().await.unwrap();
    let late = catalog.head_view(session.handle(), epoch).await.unwrap();
    session.finish();

    assert_eq!(late.current_snapshot().id, old.current_snapshot().id);
    assert!(late.schema_by_name("new").is_none());
    assert!(committed.schema_by_name("new").is_some());
    assert_eq!(
        committed.current_snapshot().id,
        catalog.materialized().await.unwrap().current_snapshot().id
    );
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn recent_row_does_not_fetch_unrequested_live_chunks() {
    let catalog = open().await;
    let table = seed_table(&catalog).await;
    let inserted = catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema").await?;
            tx.inline_insert_at(table, &chunk(b"wanted", 128), 0)
                .await?;
            tx.inline_insert_at(table, &chunk(b"unrelated", 128), 128)
                .await?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        catalog
            .recent_row(table, 1)
            .await
            .unwrap()
            .unwrap()
            .offset_in_chunk,
        1
    );
    let tx = catalog.begin_write_tx().unwrap();
    tx.delete(
        Key::Inline(InlineKey::Live(InlineOperation::Insert {
            table_id: table.get(),
            schema_version: 0,
            begin_snapshot: inserted.get(),
            chunk_seq: 1,
        }))
        .encode(),
    )
    .unwrap();
    tx.commit().await.unwrap();
    let row = catalog.recent_row(table, 1).await.unwrap().unwrap();
    assert_eq!(row.chunk_body.as_slice(), b"wanted");
    assert!(catalog.recent_row(table, 999).await.unwrap().is_none());
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn requested_inline_rows_follow_updates_and_wider_chunks() {
    let catalog = open().await;
    let table = seed_table(&catalog).await;
    let first = catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema").await?;
            tx.inline_insert_at(table, &chunk(b"old", 2), 10).await?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        catalog
            .recent_row(table, 10)
            .await
            .unwrap()
            .unwrap()
            .chunk_body
            .as_slice(),
        b"old"
    );
    let replaced = catalog
        .commit(async |tx| {
            tx.inline_delete(table, 10).await?;
            tx.inline_delete(table, 11).await?;
            tx.inline_insert_at(table, &chunk(b"replacement", 1024), 0)
                .await?;
            Ok(())
        })
        .await
        .unwrap();
    let requested = catalog
        .requested_inline_row_ids(table, &[10, 1000, 10, u64::MAX], None)
        .await
        .unwrap();
    assert_eq!(requested, [10, 1000].into_iter().collect());
    let row = catalog.recent_row(table, 10).await.unwrap().unwrap();
    assert_eq!(row.begin_snapshot, replaced);
    assert_eq!(row.chunk_body.as_slice(), b"replacement");
    catalog
        .commit(async |tx| tx.inline_delete(table, 10).await)
        .await
        .unwrap();
    assert!(catalog.recent_row(table, 10).await.unwrap().is_none());
    assert!(
        !catalog
            .requested_inline_row_ids(table, &[10], None)
            .await
            .unwrap()
            .contains(&10)
    );
    assert_eq!(catalog.recent_rows_at(table, first).await.unwrap().len(), 2);
    catalog.close().await.unwrap();
}

/// Forgetting the head view sends the next read back to the store, and the
/// head it resolves there is the same one the commit left behind.
///
/// Only a commit refreshes that cache, so a caller refused before it reaches
/// one would otherwise keep deciding against the head it first read.
#[tokio::test]
async fn forgetting_the_head_view_resolves_it_from_the_store_again() {
    let catalog = open().await;
    catalog
        .commit_materialized(|tx| {
            tx.create_schema("forgettable")?;
            Ok(())
        })
        .await
        .unwrap();

    let installed = catalog.materialized().await.unwrap();
    catalog.forget_head_view();
    let snapshot = catalog.materialized().await.unwrap();
    assert_eq!(
        snapshot.current_snapshot().id,
        installed.current_snapshot().id,
        "the head read from the store must match the one the commit left"
    );
    catalog.close().await.unwrap();
}

/// A version this build cannot order is a newer build's: raising refuses it
/// rather than lowering the shape the store serves.
#[tokio::test]
async fn raising_refuses_a_catalog_version_this_build_does_not_serve() {
    let catalog = open().await;
    catalog
        .commit_materialized(|tx| {
            tx.set_catalog_version("1.2");
            Ok(())
        })
        .await
        .unwrap();

    let error = catalog.raise_catalog_version(false).await.unwrap_err();
    assert!(
        matches!(&error, crate::Error::Migration(message) if message.contains("1.2")),
        "the refusal names the version the store records, got: {error}"
    );

    // A dry run refuses too: there is no move to report.
    assert!(catalog.raise_catalog_version(true).await.is_err());
    assert_eq!(
        catalog
            .materialized()
            .await
            .unwrap()
            .option(crate::catalog::OptionScope::Global, "version")
            .as_deref(),
        Some("1.2"),
        "a refused raise leaves the recorded version alone"
    );
    catalog.close().await.unwrap();
}

/// The objects under the store's compactions prefix, which only a
/// compaction coordinator writes.
async fn compactions_objects(object_store: &Arc<InMemory>, path: &str) -> usize {
    use futures::TryStreamExt;
    use object_store::ObjectStore;

    object_store
        .list(Some(&object_store::path::Path::from(format!(
            "{path}/compactions"
        ))))
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .len()
}

/// A writer under external compaction leaves compaction to another
/// process: it never starts a coordinator, so nothing of one reaches the
/// store, where a default writer's coordinator claims the store at open.
#[tokio::test]
async fn external_compaction_starts_no_coordinator() {
    let object_store = Arc::new(InMemory::new());
    let options = CatalogOptions {
        path: "external".to_string(),
        external_compaction: true,
        ..CatalogOptions::default()
    };
    let catalog = Catalog::open(object_store.clone(), options.clone())
        .await
        .unwrap();
    catalog
        .commit_materialized(|tx| tx.create_schema("sales").map(|_| ()))
        .await
        .unwrap();
    catalog.close().await.unwrap();
    assert_eq!(compactions_objects(&object_store, "external").await, 0);

    let options = CatalogOptions {
        path: "default".to_string(),
        ..CatalogOptions::default()
    };
    let catalog = Catalog::open(object_store.clone(), options).await.unwrap();
    catalog.close().await.unwrap();
    assert!(compactions_objects(&object_store, "default").await > 0);
}

/// A provider may declare that its deployment compacts elsewhere; a writer
/// opened over it starts no coordinator, like one asked to on its options.
#[tokio::test]
async fn a_provider_can_declare_external_compaction() {
    use crate::commit_log::test_log::TestProvider;

    let object_store = Arc::new(InMemory::new());
    let options = CatalogOptions {
        path: "declared".to_string(),
        commit_log: Some(Arc::new(TestProvider::default().externally_compacted())),
        reader_poll_interval: std::time::Duration::from_millis(10),
        ..CatalogOptions::default()
    };
    let catalog = Catalog::open(object_store.clone(), options).await.unwrap();
    catalog.close().await.unwrap();
    assert_eq!(compactions_objects(&object_store, "declared").await, 0);

    let options = CatalogOptions {
        path: "undeclared".to_string(),
        commit_log: Some(Arc::new(TestProvider::default())),
        reader_poll_interval: std::time::Duration::from_millis(10),
        ..CatalogOptions::default()
    };
    let catalog = Catalog::open(object_store.clone(), options).await.unwrap();
    catalog.close().await.unwrap();
    assert!(compactions_objects(&object_store, "undeclared").await > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_snapshots_are_independent_and_agree() {
    let catalog = open().await;
    catalog
        .commit_materialized(|tx| {
            for id in 0..1000 {
                tx.create_schema(&format!("schema_{id}"))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    catalog.forget_head_view();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let catalog = catalog.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            catalog.materialized().await.unwrap()
        }));
    }
    let snapshots = futures::future::join_all(tasks).await;
    let first = snapshots[0].as_ref().unwrap();
    for snapshot in &snapshots[1..] {
        assert!(!Arc::ptr_eq(first, snapshot.as_ref().unwrap()));
        assert_eq!(
            first.current_snapshot().id,
            snapshot.as_ref().unwrap().current_snapshot().id
        );
    }
    catalog.close().await.unwrap();
}

#[tokio::test]
async fn decoded_snapshots_are_owned_only_by_the_caller() {
    let catalog = open().await;
    let view = catalog.materialized().await.unwrap();
    let weak = Arc::downgrade(&view);
    drop(view);
    assert!(weak.upgrade().is_none());
    assert_eq!(catalog.memory_tally().projection_bytes, 0);
    catalog
        .commit_materialized(|tx| tx.create_schema("uncached").map(|_| ()))
        .await
        .unwrap();
    assert_eq!(catalog.memory_tally().projection_bytes, 0);
    catalog.close().await.unwrap();
}
