//! Inline write translations landed snapshot-preserving: schema drops and
//! collapses, the inlined-deletion table's drop, exact version pruning,
//! version lifetimes across updates, and updates over still-inlined rows.

use std::{sync::Arc, time::Duration};

use super::*;
use crate::{
    catalog::{Catalog, InlineChunk, SnapshotId, TableId, inline::InlineScanKind},
    store::handle::ReadHandle,
    transaction::{
        commit::{SnapshotPreservingAttempt, commit_snapshot_preserving},
        fixtures::*,
    },
};

/// Lands the writes `plan` produces against the head without minting a
/// snapshot.
async fn commit_writes<F>(catalog: &Catalog, plan: F) -> Result<()>
where
    F: AsyncFnMut(&SnapshotPreservingAttempt<'_>) -> Result<Vec<commit::StagedWrite>>,
{
    commit_snapshot_preserving(
        &catalog.store(),
        catalog.folded_head(),
        &catalog.cache_counters(),
        catalog.commits(),
        plan,
    )
    .await
}

/// Deregisters `schema_version` of `table`'s inlined data table.
async fn drop_inline_schema(catalog: &Catalog, table: TableId, schema_version: u64) {
    commit_writes(catalog, async |attempt| {
        let mut writes = Vec::new();
        translate_inline_schema_drop(attempt.session, table.get(), schema_version, &mut writes)
            .await?;
        Ok(writes)
    })
    .await
    .unwrap();
}

/// Registers `arrow_schema` as `table`'s inline schema at `schema_version`.
async fn register_inline_schema(
    catalog: &Catalog,
    table: TableId,
    schema_version: u64,
    arrow_schema: &[u8],
) {
    catalog
        .commit(async |tx| {
            tx.register_inline_table(table, schema_version, arrow_schema)
                .await
        })
        .await
        .unwrap();
}

/// A schema drop marks only the named schema version dropped, retaining
/// its `inline/schema` record and leaving a different schema version's
/// record (and its chunks) untouched.
#[tokio::test]
async fn an_inline_schema_drop_marks_only_the_named_schema_version() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    catalog
        .commit(async |tx| {
            tx.register_inline_table(table, 0, b"schema-v0").await?;
            tx.register_inline_table(table, 1, b"schema-v1").await?;
            tx.inline_insert(
                table,
                &InlineChunk {
                    schema_version: 1,
                    arrow_schema: b"schema-v1".to_vec(),
                    arrow_body: b"chunk".to_vec(),
                    row_count: 1,
                },
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    drop_inline_schema(&catalog, table, 0).await;

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let dropped = store_inline::scan_inline_dropped_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let chunks = store_inline::scan_inline_chunks(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    assert_eq!(
        schemas,
        vec![
            (
                0,
                proto::InlineSchemaValue {
                    arrow_schema: b"schema-v0".to_vec().into(),
                    same_as_version: None,
                }
            ),
            (
                1,
                proto::InlineSchemaValue {
                    arrow_schema: b"schema-v1".to_vec().into(),
                    same_as_version: None,
                }
            )
        ],
        "a dropped version's columns stay resolvable"
    );
    assert_eq!(dropped, vec![0]);
    assert_eq!(chunks.len(), 1, "schema_version 1's chunk must survive");
}

/// Registering an inline table at a version that was dropped clears the
/// drop marker in the same batch, so a version is never both registered
/// and marked.
#[tokio::test]
async fn re_registering_an_inline_table_at_a_dropped_version_clears_its_marker() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    register_inline_schema(&catalog, table, 0, b"schema-v0").await;
    drop_inline_schema(&catalog, table, 0).await;

    register_inline_schema(&catalog, table, 0, b"schema-v0").await;

    let tx = catalog.begin_write_tx().unwrap();
    let dropped = store_inline::scan_inline_dropped_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    assert!(dropped.is_empty());
}

/// The collapse decision, over the record shapes a table can hold. A
/// duplicate collapses onto the lowest version with its bytes; that
/// version, unique bytes, a record that is already a reference, and a
/// record another reference resolves through do not.
#[test]
fn a_schema_version_collapses_only_onto_its_lowest_unreferenced_twin() {
    fn bytes(arrow_schema: &[u8]) -> proto::InlineSchemaValue {
        proto::InlineSchemaValue {
            arrow_schema: arrow_schema.to_vec().into(),
            same_as_version: None,
        }
    }
    fn reference(same_as_version: u64) -> proto::InlineSchemaValue {
        proto::InlineSchemaValue {
            arrow_schema: bytes::Bytes::new(),
            same_as_version: Some(same_as_version),
        }
    }

    let twins = [
        (0, bytes(b"same")),
        (1, bytes(b"same")),
        (2, bytes(b"same")),
    ];
    assert_eq!(inline_schema_collapse_target(&twins, 1), Some(0));
    assert_eq!(inline_schema_collapse_target(&twins, 2), Some(0));
    // The lowest twin is what the others collapse onto, so it stays whole
    // even when it is dropped against the same state as they are.
    assert_eq!(inline_schema_collapse_target(&twins, 0), None);

    let distinct = [(0, bytes(b"first")), (1, bytes(b"second"))];
    assert_eq!(inline_schema_collapse_target(&distinct, 0), None);

    // Already a reference: collapsing again would chain.
    let collapsed = [(0, reference(1)), (1, bytes(b"same"))];
    assert_eq!(inline_schema_collapse_target(&collapsed, 0), None);

    // Version 1 is what version 0 resolves through, so its bytes stay
    // even though version 2 carries the same ones.
    let referenced = [(0, reference(1)), (1, bytes(b"same")), (2, bytes(b"same"))];
    assert_eq!(inline_schema_collapse_target(&referenced, 1), None);
    assert_eq!(inline_schema_collapse_target(&referenced, 2), Some(1));

    assert_eq!(inline_schema_collapse_target(&twins, 9), None);
}

/// Collapsing a duplicate schema keeps the format at its existing floor.
#[tokio::test]
async fn a_collapsing_deregistration_preserves_the_format_floor() {
    for (versions, collapses) in [
        ([(0u64, b"same".as_slice()), (1, b"same".as_slice())], true),
        ([(0, b"first".as_slice()), (1, b"second".as_slice())], false),
    ] {
        let catalog = open().await;
        let table = seed_bigint_table(&catalog).await;
        for (schema_version, arrow_schema) in versions {
            register_inline_schema(&catalog, table, schema_version, arrow_schema).await;
        }

        drop_inline_schema(&catalog, table, 1).await;

        let tx = catalog.begin_write_tx().unwrap();
        let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
            .await
            .unwrap();
        let format = crate::store::read::read_format(ReadHandle::Tx(&tx))
            .await
            .unwrap()
            .map_or(commit::FORMAT_VERSION, |stamp| stamp.format_version);
        tx.rollback();

        assert_eq!(schemas[1].1.same_as_version.is_some(), collapses);
        assert_eq!(
            format,
            commit::MAX_FORMAT_VERSION,
            "a schema reference must not lower the current format"
        );
    }
}

/// A collapsed version still resolves to the bytes it was registered
/// with: the reference is a storage shape, not a change of answer.
#[tokio::test]
async fn a_collapsed_version_still_resolves_to_its_bytes() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    for schema_version in [0, 1] {
        register_inline_schema(&catalog, table, schema_version, b"same").await;
    }

    drop_inline_schema(&catalog, table, 1).await;

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let resolved = store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();

    assert_eq!(schemas[1].1.same_as_version, Some(0));
    assert!(schemas[1].1.arrow_schema.is_empty());
    assert_eq!(
        resolved,
        vec![
            (0, bytes::Bytes::from_static(b"same")),
            (1, bytes::Bytes::from_static(b"same"))
        ]
    );
}

/// Twin versions deregistered in one commit, each planned against the
/// state before it as a flush plans them, all still resolve: the lowest
/// keeps its bytes and the others reference it.
#[tokio::test]
async fn twin_versions_dropped_in_one_commit_all_resolve() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    // Each version holds a row, so registering the next leaves it listed
    // and the drops below are the first.
    for schema_version in [1, 3, 5, 7] {
        catalog
            .commit(async |tx| {
                tx.register_inline_table(table, schema_version, b"same")
                    .await?;
                tx.inline_insert(
                    table,
                    &InlineChunk {
                        schema_version,
                        arrow_schema: b"same".to_vec(),
                        arrow_body: b"chunk".to_vec(),
                        row_count: 1,
                    },
                )
                .await
                .map(|_| ())
            })
            .await
            .unwrap();
    }

    commit_writes(&catalog, async |attempt| {
        let mut writes = Vec::new();
        for schema_version in [1, 3, 5, 7] {
            let mut own = Vec::new();
            translate_inline_schema_drop(attempt.session, table.get(), schema_version, &mut own)
                .await?;
            writes.extend(own);
        }
        Ok(writes)
    })
    .await
    .unwrap();

    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    let resolved = store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();

    let references: Vec<_> = schemas
        .iter()
        .map(|(version, value)| (*version, value.same_as_version))
        .collect();
    assert_eq!(
        references,
        vec![(1, None), (3, Some(1)), (5, Some(1)), (7, Some(1))]
    );
    assert!(
        resolved.iter().all(|(_, bytes)| bytes.as_ref() == b"same"),
        "{resolved:?}"
    );
}

/// References that resolve to no bytes are repaired: one reaching bytes
/// through another reference is pointed at them, and a cycle among
/// versions without rows is removed, so the table reads again.
#[tokio::test]
async fn the_repair_makes_every_schema_reference_resolve_in_one_hop() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    for schema_version in [1, 3, 5, 7, 9] {
        register_inline_schema(&catalog, table, schema_version, b"same").await;
    }
    // As a flush once left them: 1 and 3 chose each other, 5 and 7 chose
    // 1, and 9 stayed whole.
    commit_writes(&catalog, async |_| {
        let mut writes = Vec::new();
        for (schema_version, target) in [(1, 3), (3, 1), (5, 1), (7, 1)] {
            writes.push(inline_schema_drop_write(table.get(), schema_version));
            writes.push(inline_schema_reference_write(
                table.get(),
                schema_version,
                target,
            ));
        }
        Ok(writes)
    })
    .await
    .unwrap();
    let tx = catalog.begin_write_tx().unwrap();
    let broken = store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get()).await;
    tx.rollback();
    assert!(matches!(broken, Err(Error::Corruption(_))), "{broken:?}");

    let repaired = catalog.repair_inline_schema_references().await.unwrap();

    assert_eq!(
        repaired,
        vec![
            (table.get(), 1),
            (table.get(), 3),
            (table.get(), 5),
            (table.get(), 7)
        ]
    );
    let tx = catalog.begin_write_tx().unwrap();
    let resolved = store_inline::scan_inline_schemas_resolved(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    assert_eq!(resolved, vec![(9, bytes::Bytes::from_static(b"same"))]);
    assert!(
        catalog
            .repair_inline_schema_references()
            .await
            .unwrap()
            .is_empty(),
        "a second pass finds nothing"
    );
}

/// A reference that reaches bytes through another reference is rewritten
/// to name those bytes directly, and a version that still holds rows under
/// an unresolvable reference is left for the log rather than deleted.
#[tokio::test]
async fn the_repair_rewrites_a_chained_reference_and_keeps_a_version_with_rows() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    for schema_version in [1, 3, 5, 7] {
        register_inline_schema(&catalog, table, schema_version, b"same").await;
    }
    catalog
        .commit(async |tx| {
            tx.inline_insert(
                table,
                &InlineChunk {
                    schema_version: 7,
                    arrow_schema: b"same".to_vec(),
                    arrow_body: b"chunk".to_vec(),
                    row_count: 1,
                },
            )
            .await
            .map(|_| ())
        })
        .await
        .unwrap();
    commit_writes(&catalog, async |_| {
        Ok(vec![
            // 3 reaches 1's bytes through 5, itself a reference.
            inline_schema_drop_write(table.get(), 3),
            inline_schema_reference_write(table.get(), 3, 5),
            inline_schema_drop_write(table.get(), 5),
            inline_schema_reference_write(table.get(), 5, 1),
            // 7 names a version that was never registered, and holds rows.
            inline_schema_drop_write(table.get(), 7),
            inline_schema_reference_write(table.get(), 7, 11),
        ])
    })
    .await
    .unwrap();

    let repaired = catalog.repair_inline_schema_references().await.unwrap();

    assert_eq!(repaired, vec![(table.get(), 3)]);
    let tx = catalog.begin_write_tx().unwrap();
    let schemas = store_inline::scan_inline_schemas(ReadHandle::Tx(&tx), table.get())
        .await
        .unwrap();
    tx.rollback();
    let references: Vec<_> = schemas
        .iter()
        .map(|(version, value)| (*version, value.same_as_version))
        .collect();
    assert_eq!(
        references,
        vec![(1, None), (3, Some(1)), (5, Some(1)), (7, Some(11))]
    );
}

/// A commit whose schema writes would leave a reference naming a version
/// without bytes is refused before it lands, over the records the store
/// already holds.
#[tokio::test]
async fn a_commit_leaving_an_unresolvable_schema_reference_is_refused() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    for schema_version in [1, 3] {
        register_inline_schema(&catalog, table, schema_version, b"same").await;
    }
    let cycle = vec![
        inline_schema_reference_write(table.get(), 1, 3),
        inline_schema_reference_write(table.get(), 3, 1),
    ];
    let chained = vec![inline_schema_reference_write(table.get(), 5, 3)];
    let sound = vec![
        inline_schema_drop_write(table.get(), 3),
        inline_schema_reference_write(table.get(), 3, 1),
    ];

    let tx = catalog.begin_write_tx().unwrap();
    let session = CommitSession::direct(tx);
    let refused = refuse_unresolvable_schema_references(&session, &cycle).await;
    assert!(matches!(refused, Err(Error::Constraint(_))), "{refused:?}");
    // Version 3 is whole in the store, so a new reference to it is sound,
    // but not once this commit also collapses it.
    refuse_unresolvable_schema_references(&session, &chained)
        .await
        .unwrap();
    let both: Vec<_> = chained.iter().chain(&sound).cloned().collect();
    assert!(
        refuse_unresolvable_schema_references(&session, &both)
            .await
            .is_err()
    );
    refuse_unresolvable_schema_references(&session, &sound)
        .await
        .unwrap();
    refuse_unresolvable_schema_references(&session, &[])
        .await
        .unwrap();
    session.rollback();
}

/// Dropping `ducklake_inlined_delete_<t>` takes its records and the
/// existence marker, so the name stops resolving; a flush empties a table
/// that still exists.
#[tokio::test]
async fn dropping_the_inlined_deletion_table_takes_its_records_and_marker() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let file = register_file(&catalog, table, "data.parquet").await;
    catalog
        .commit(async |tx| tx.inline_file_delete(table, file, &[3]).await)
        .await
        .unwrap();

    commit_writes(&catalog, async |attempt| {
        let mut writes = Vec::new();
        translate_inline_file_delete_table_drop(attempt.session, table.get(), &mut writes).await?;
        Ok(writes)
    })
    .await
    .unwrap();

    assert!(
        inlined_file_deletes(&catalog, table).await.is_empty(),
        "the drop removes every record the table projects"
    );
    assert!(
        !inlined_delete_table_exists(&catalog, table).await,
        "and the marker with them, so the name no longer binds"
    );
    catalog.close().await.unwrap();
}

/// Inlines `values` into `table` from row id `start`, in a commit of its own.
async fn insert(catalog: &Catalog, table: TableId, start: u64, values: &[i64]) -> SnapshotId {
    let chunk = bigint_chunk(values);
    catalog
        .commit(async |tx| tx.inline_insert_at(table, &chunk, start).await.map(|_| ()))
        .await
        .unwrap()
}

/// Every inline version of `table` as `(row_id, begin, end, value)`,
/// sorted.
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

/// The `(schema_version, row_id, begin_snapshot)` selection naming `rows`
/// as `(row_id, begin_snapshot)` under `schema_version`.
fn selection(schema_version: u64, rows: &[(u64, u64)]) -> BTreeSet<(u64, u64, u64)> {
    rows.iter()
        .map(|&(row_id, begin_snapshot)| (schema_version, row_id, begin_snapshot))
        .collect()
}

/// Removes the exact versions `rows` of `table` under `schema_version`.
async fn prune(catalog: &Catalog, table: TableId, schema_version: u64, rows: &[(u64, u64)]) {
    let selected = selection(schema_version, rows);
    commit_writes(catalog, async |attempt| {
        pruning::translate(
            attempt.session,
            catalog.folded_head(),
            table.get(),
            &selected,
        )
        .await
    })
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
    prune(&catalog, table, 0, &[(1, first), (3, first)]).await;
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
    prune(&catalog, table, 0, &[(1, begun), (3, begun), (1, begun)]).await;
    assert_eq!(versions(&catalog, table).await.len(), 3);
    prune(&catalog, table, 0, &[(2, begun)]).await;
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

/// A selection naming a version the table does not hold fails the whole
/// batch: the rows that were found stay, and so does every other write
/// planned alongside the pruning.
#[tokio::test]
async fn missing_inline_version_rolls_back_snapshot_and_row_deletions() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10, 11, 12]).await.get();
    insert(&catalog, table, 3, &[13]).await;
    let before = versions(&catalog, table).await;

    let selected = selection(0, &[(1, first), (99, first)]);
    let error = commit_writes(&catalog, async |attempt| {
        let mut writes = vec![(Key::Snapshot { snapshot_id: first }.encode(), None)];
        writes.extend(
            pruning::translate(
                attempt.session,
                catalog.folded_head(),
                table.get(),
                &selected,
            )
            .await?,
        );
        Ok(writes)
    })
    .await
    .unwrap_err();

    assert!(error.to_string().contains("no inline row version"));
    assert_eq!(versions(&catalog, table).await, before);
    assert!(
        crate::ffi_support::dump_snapshots(&catalog)
            .await
            .unwrap()
            .iter()
            .any(|snapshot| snapshot.snapshot_id == first)
    );
}

/// One selection spanning two chunks rewrites each around its removed
/// row.
#[tokio::test]
async fn a_selection_spanning_two_chunks_splits_each() {
    let catalog = open().await;
    let table = seed_bigint_table(&catalog).await;
    let first = insert(&catalog, table, 0, &[10, 11, 12]).await.get();
    let second = insert(&catalog, table, 3, &[13, 14, 15]).await.get();
    prune(&catalog, table, 0, &[(1, first), (4, second)]).await;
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
    prune(&catalog, table, 0, &[(0, first)]).await;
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
    prune(&catalog, table, 1, &[(0, second)]).await;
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
    prune(&catalog, table, 0, &[(1, begun), (3, begun)]).await;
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

/// Four 1,000-row chunks, one per commit, so an update's targets span
/// several chunks the way an hour of small commits does.
async fn inline_four_chunks(catalog: &Catalog) {
    for chunk in 0..4 {
        let start = u64::try_from(chunk * 1_000).unwrap();
        let values: Vec<i64> = (0..1_000)
            .map(|offset| i64::try_from(start).unwrap() + offset)
            .collect();
        inline_insert(catalog, start, &values).await;
    }
}

/// The re-insert runs a located update stages: consecutive ids form one
/// chunk, a skipped id starts the next.
fn preserved_runs(selected: &[u64]) -> Vec<(u64, Vec<i64>)> {
    let mut runs = Vec::new();
    let mut start = 0;
    while start < selected.len() {
        let mut end = start + 1;
        while end < selected.len() && selected[end] == selected[start] + (end - start) as u64 {
            end += 1;
        }
        let values = selected[start..end]
            .iter()
            .map(|&row_id| i64::try_from(row_id).unwrap())
            .collect();
        runs.push((selected[start], values));
        start = end;
    }
    runs
}

/// Commits an update over still-inlined rows the way DuckLake does: one
/// commit tombstones every row in `selected` and re-inserts it under its
/// preserved id. Fails if the commit takes over a minute.
async fn commit_update(catalog: &Catalog, selected: &[u64], tombstones: bool, reinserts: bool) {
    let runs: Vec<(u64, InlineChunk)> = preserved_runs(selected)
        .into_iter()
        .map(|(row_id_start, values)| (row_id_start, bigint_chunk(&values)))
        .collect();
    let commit = catalog.commit(async |tx| {
        if tombstones {
            for &row_id in selected {
                tx.inline_delete(TableId::new(1), row_id).await?;
            }
        }
        if reinserts {
            for (row_id_start, chunk) in &runs {
                tx.inline_insert_at(TableId::new(1), chunk, *row_id_start)
                    .await?;
            }
        }
        Ok(())
    });

    tokio::time::timeout(Duration::from_mins(1), commit)
        .await
        .expect("the located update's commit stalled")
        .unwrap();
}

/// The commit lands in bounded time and leaves one live entry per row:
/// the tombstoned versions' entries go, the re-inserted versions' come
/// back under the same ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn located_update_over_inlined_rows_commits_in_bounded_time() {
    let (catalog, index_id) = catalog_with_indexed_inline_table(true).await;
    inline_four_chunks(&catalog).await;
    assert_eq!(index_entry_count(&catalog, true, index_id).await, 4_000);

    let selected: Vec<u64> = (0..4_000).filter(|row_id| row_id % 77 != 5).collect();
    commit_update(&catalog, &selected, true, true).await;

    assert_eq!(index_entry_count(&catalog, true, index_id).await, 4_000);
    catalog.close().await.unwrap();
}

/// The tombstone half alone: removals derive against chunks that stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tombstones_alone_commit() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    inline_four_chunks(&catalog).await;
    let selected: Vec<u64> = (0..4_000).filter(|row_id| row_id % 77 != 5).collect();
    commit_update(&catalog, &selected, true, false).await;
    catalog.close().await.unwrap();
}

/// The re-insert half alone: additions under ids the chunks still hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reinserts_alone_commit() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    inline_four_chunks(&catalog).await;
    let selected: Vec<u64> = (0..4_000).filter(|row_id| row_id % 77 != 5).collect();
    commit_update(&catalog, &selected, false, true).await;
    catalog.close().await.unwrap();
}

/// A mixed update small enough that derivation never runs ahead of the
/// deletion phase commits the same way a large one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_mixed_update_commits() {
    let (catalog, _) = catalog_with_indexed_inline_table(true).await;
    inline_four_chunks(&catalog).await;
    let selected: Vec<u64> = (0..300).filter(|row_id| row_id % 77 != 5).collect();
    commit_update(&catalog, &selected, true, true).await;
    catalog.close().await.unwrap();
}
