//! Exact inline-version deletion preserves other rows and their lifetimes.

use super::*;

/// Inlines `values` into `table` from row id `start`, in a commit of its own.
async fn insert(catalog: &Catalog, table: TableId, start: u64, values: &[i64]) -> SnapshotId {
    let chunk = bigint_chunk(values);
    catalog
        .commit(async |tx| tx.inline_insert_at(table, &chunk, start).await.map(|_| ()))
        .await
        .unwrap()
}

async fn versions(catalog: &Catalog, table: TableId) -> Vec<(u64, u64, Option<u64>, i64)> {
    let (rows, chunks) = catalog
        .select_inline_rows(table.get(), InlineScanKind::ForFlush, u64::MAX, 0, None)
        .await
        .unwrap();
    let (schema, _) = bigint_batch(&[]);
    let mut result = Vec::new();
    for row in rows {
        let entries = crate::data_file::inline_batch_entries(
            Arc::new(schema.clone()),
            &chunks[row.chunk].1,
            &[0],
            row.row_id - row.offset_in_chunk,
            None,
        )
        .unwrap();
        let value = &entries[usize::try_from(row.offset_in_chunk).unwrap()].values[0];
        let Some(crate::store::index_encoding::IndexKeyValue::Int { value, .. }) = value else {
            panic!("expected integer: {value:?}")
        };
        result.push((
            row.row_id,
            row.begin_snapshot,
            row.end_snapshot,
            i64::try_from(*value).unwrap(),
        ));
    }
    result.sort_unstable();
    result
}

async fn prune(catalog: &Catalog, table: TableId, schema_version: u64, rows: Vec<(u64, u64)>) {
    commit_planner(
        catalog,
        vec![RowOperation::InlineRowsDelete {
            table_id: table.get(),
            schema_version,
            rows,
        }],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn pruning_splits_a_chunk_without_removing_other_versions() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10, 11, 12, 13, 14])
        .await
        .get();
    let second = insert(&catalog, table, 1, &[21]).await.get();
    prune(&catalog, table, 0, vec![(1, first), (3, first)]).await;
    assert_eq!(
        versions(&catalog, table).await,
        vec![
            (0, first, None, 10),
            (1, second, None, 21),
            (2, first, None, 12),
            (4, first, None, 14)
        ]
    );
}

#[tokio::test]
async fn repeated_pruning_preserves_locators_and_deduplicates_selections() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let inlined = insert(&catalog, table, 0, &[10, 11, 12, 13, 14]).await;
    let begun = inlined.get();
    // Populate the directory before rewriting its chunks.
    assert_eq!(versions(&catalog, table).await.len(), 5);
    prune(&catalog, table, 0, vec![(1, begun), (3, begun), (1, begun)]).await;
    assert_eq!(versions(&catalog, table).await.len(), 3);
    prune(&catalog, table, 0, vec![(2, begun)]).await;
    assert_eq!(
        versions(&catalog, table).await,
        vec![(0, begun, None, 10), (4, begun, None, 14)]
    );
    catalog
        .commit(async |tx| {
            tx.flush_inlined_data_at(table, 0, inlined, &[])
                .await
                .map(|_| ())
        })
        .await
        .unwrap();
    assert!(versions(&catalog, table).await.is_empty());
}

#[tokio::test]
async fn missing_inline_version_rolls_back_snapshot_and_row_deletions() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10, 11, 12]).await.get();
    insert(&catalog, table, 3, &[13]).await;
    let before = versions(&catalog, table).await;
    let mut tx = StagedTransaction::begin_detached(&catalog, catalog.begin_write_tx().unwrap());
    tx.stage(RowOperation::Delete {
        table: TableKind::Snapshot,
        cells: vec![Cell::U64(first)],
    });
    tx.stage(RowOperation::InlineRowsDelete {
        table_id: table.get(),
        schema_version: 0,
        rows: vec![(1, first), (99, first)],
    });
    assert!(
        tx.commit()
            .await
            .unwrap_err()
            .to_string()
            .contains("no inline row version")
    );
    assert_eq!(versions(&catalog, table).await, before);
    let tx = StagedTransaction::begin_detached(&catalog, catalog.begin_write_tx().unwrap());
    assert!(
        tx.visible_snapshots()
            .await
            .unwrap()
            .iter()
            .any(|snapshot| snapshot.snapshot_id == first)
    );
}

#[tokio::test]
async fn exact_deletions_staged_twice_in_one_commit_are_combined_before_splitting() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10, 11, 12]).await.get();
    let second = insert(&catalog, table, 3, &[13, 14, 15]).await.get();
    let mut tx = StagedTransaction::begin_detached(&catalog, catalog.begin_write_tx().unwrap());
    tx.stage(RowOperation::InlineRowsDelete {
        table_id: table.get(),
        schema_version: 0,
        rows: vec![(1, first), (4, second)],
    });
    tx.stage(RowOperation::InlineRowsDelete {
        table_id: table.get(),
        schema_version: 0,
        rows: vec![(4, second)],
    });
    tx.commit().await.unwrap();
    assert_eq!(
        versions(&catalog, table).await,
        vec![
            (0, first, None, 10),
            (2, first, None, 12),
            (3, second, None, 13),
            (5, second, None, 15)
        ]
    );
}

#[tokio::test]
async fn pruning_preserves_tombstones_used_by_another_schema_version() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10]).await.get();
    let mut newer = bigint_chunk(&[20]);
    newer.schema_version = 1;
    let second = catalog
        .commit(async |tx| tx.inline_insert_at(table, &newer, 0).await.map(|_| ()))
        .await
        .unwrap()
        .get();
    let deleted = catalog
        .commit(async |tx| tx.inline_delete(table, 0).await)
        .await
        .unwrap()
        .get();
    prune(&catalog, table, 0, vec![(0, first)]).await;
    assert_eq!(
        versions(&catalog, table).await,
        vec![(0, second, Some(deleted), 20)]
    );
    let read = catalog.begin_write_tx().unwrap();
    assert_eq!(
        store_inline::scan_inline_deletes(ReadHandle::Tx(&read), table.get())
            .await
            .unwrap()
            .len(),
        1
    );
    read.rollback();
    prune(&catalog, table, 1, vec![(0, second)]).await;
    let read = catalog.begin_write_tx().unwrap();
    assert!(
        store_inline::scan_inline_deletes(ReadHandle::Tx(&read), table.get())
            .await
            .unwrap()
            .is_empty()
    );
    read.rollback();
}

#[tokio::test]
async fn splitting_a_chunk_does_not_overwrite_its_neighbors_sequence() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let chunk = bigint_chunk(&[10, 11, 12, 13, 14]);
    let neighbor = bigint_chunk(&[15, 16]);
    let begun = catalog
        .commit(async |tx| {
            tx.inline_insert_at(table, &chunk, 0).await?;
            tx.inline_insert_at(table, &neighbor, 5).await?;
            Ok(())
        })
        .await
        .unwrap()
        .get();
    prune(&catalog, table, 0, vec![(1, begun), (3, begun)]).await;
    assert_eq!(
        versions(&catalog, table).await,
        vec![
            (0, begun, None, 10),
            (2, begun, None, 12),
            (4, begun, None, 14),
            (5, begun, None, 15),
            (6, begun, None, 16)
        ]
    );
}
