//! Inline version lifetimes across updates, deletion, and flush.

use super::*;

/// One change to row 0's inline version within a commit.
#[derive(Clone, Copy)]
enum Version {
    /// Re-inlines row 0 under `schema_version`, with `tag` as its body.
    Insert { tag: u64, schema_version: u64 },
    /// Tombstones row 0.
    Delete,
}

fn insertion(tag: u64) -> Version {
    Version::Insert {
        tag,
        schema_version: 0,
    }
}

async fn commit_inline(catalog: &Catalog, table: TableId, operations: &[Version]) -> SnapshotId {
    catalog
        .commit(async |tx| {
            for operation in operations {
                match *operation {
                    Version::Insert {
                        tag,
                        schema_version,
                    } => {
                        let chunk = InlineChunk {
                            schema_version,
                            arrow_schema: b"schema".to_vec(),
                            arrow_body: tag.to_be_bytes().to_vec(),
                            row_count: 1,
                        };
                        tx.inline_insert_at(table, &chunk, 0).await?;
                    }
                    Version::Delete => tx.inline_delete(table, 0).await?,
                }
            }
            Ok(())
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn repeated_inline_updates_preserve_each_versions_lifetime() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let mut begun = vec![commit_inline(&catalog, table, &[insertion(1)]).await];
    for tag in [2, 3] {
        begun.push(commit_inline(&catalog, table, &[Version::Delete, insertion(tag)]).await);
    }
    let ended = commit_inline(&catalog, table, &[Version::Delete]).await;

    // The first pass verifies the directory; the second reads its locators.
    for _ in 0..2 {
        for (version, snapshot) in begun.iter().enumerate() {
            let tag = u64::try_from(version).unwrap() + 1;
            let next = begun.get(version + 1).copied().unwrap_or(ended);
            let (rows, chunks) = catalog
                .select_inline_rows(table.get(), InlineScanKind::Table, snapshot.get(), 0, None)
                .await
                .unwrap();
            assert_eq!(rows.len(), 1, "snapshot {snapshot}");
            assert_eq!(rows[0].begin_snapshot, snapshot.get());
            assert_eq!(rows[0].end_snapshot, Some(next.get()));
            assert_eq!(chunks[rows[0].chunk].1.as_ref(), tag.to_be_bytes());

            let (deleted, _) = catalog
                .select_inline_rows(
                    table.get(),
                    InlineScanKind::Deletions,
                    next.get(),
                    next.get(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(deleted.len(), 1);
            assert_eq!(deleted[0].begin_snapshot, snapshot.get());
        }
        let (head, _) = catalog
            .select_inline_rows(table.get(), InlineScanKind::Table, ended.get(), 0, None)
            .await
            .unwrap();
        assert!(head.is_empty());
    }
}

#[tokio::test]
async fn an_inline_versions_end_can_precede_its_next_inline_version() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    commit_inline(&catalog, table, &[insertion(1)]).await;
    let deleted = commit_inline(&catalog, table, &[Version::Delete]).await;
    commit_inline(&catalog, table, &[insertion(3)]).await;
    commit_inline(&catalog, table, &[Version::Delete, insertion(4)]).await;

    let (rows, _) = catalog
        .select_inline_rows(table.get(), InlineScanKind::Table, deleted.get(), 0, None)
        .await
        .unwrap();
    assert!(
        rows.is_empty(),
        "a row moved out of inline storage stays absent"
    );
}

#[tokio::test]
async fn flushing_one_schema_preserves_the_other_versions_tombstone() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    commit_inline(&catalog, table, &[insertion(1)]).await;
    commit_inline(&catalog, table, &[Version::Delete, insertion(2)]).await;
    commit_inline(
        &catalog,
        table,
        &[
            Version::Delete,
            Version::Insert {
                tag: 3,
                schema_version: 1,
            },
        ],
    )
    .await;
    let ended = commit_inline(&catalog, table, &[Version::Delete]).await;

    for (schema_version, expected) in [(0, vec![ended.get()]), (1, vec![])] {
        catalog
            .commit(async |tx| {
                tx.flush_inlined_data_at(table, schema_version, ended, &[])
                    .await
                    .map(|_| ())
            })
            .await
            .unwrap();
        let read = catalog.begin_write_tx().unwrap();
        let ends: Vec<u64> = store_inline::scan_inline_deletes(ReadHandle::Tx(&read), table.get())
            .await
            .unwrap()
            .into_iter()
            .map(|(_, value)| value.end_snapshot)
            .collect();
        read.rollback();
        assert_eq!(ends, expected);
        let (head, _) = catalog
            .select_inline_rows(table.get(), InlineScanKind::Table, ended.get(), 0, None)
            .await
            .unwrap();
        assert!(head.is_empty());
    }
}
