//! Requested inline IDs selected before chunk bodies or row objects are
//! materialized.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::{InlineDirectory, Intervals};
use crate::{
    cache::shared::Shared,
    catalog::{
        ReadOnlyCatalog, RecentRow, TableId, folded_head, handle::inline_scan::InlineRowSource,
        inline::InlineRow,
    },
    error::Result,
    store::{
        handle::{ReadHandle, ReadSession},
        inline::{self as store_inline, InlineChunkLocator, stream::InlineTombstones},
        key::InlineOperation,
        proto::{HeadValue, InlineChunkValue},
        read,
    },
    transaction::commit,
};

type ScannedChunks = Vec<(InlineOperation, InlineChunkValue)>;

impl ReadOnlyCatalog {
    async fn inline_lookup_directory(
        &self,
        handle: ReadHandle<'_>,
        table: TableId,
        head: HeadValue,
    ) -> Result<(Shared<InlineDirectory>, Option<ScannedChunks>)> {
        let cached = self
            .inline_directory(table)
            .filter(|held| held.head == head);
        if let Some(directory) = cached {
            return Ok((directory, None));
        }

        // The writer folds every batch's locator writes, so its set already
        // stands at this head: rebuilt from memory, with no scan at all.
        if let Some(locators) =
            folded_head::folded_inline_locators(&self.folded_head, table.get(), &head)
        {
            let directory = Shared::new(InlineDirectory {
                head,
                ranges: Intervals::new(
                    locators
                        .values()
                        .map(|locator| (locator.row_id_start(), locator.row_id_end(), *locator)),
                ),
            });
            self.install_inline_directory(table, directory.clone());
            return Ok((directory, None));
        }
        self.row_lookups.note_inline_directory_built();
        let mut scanned = None;
        let locators = if folded_head::inline_directory_complete(&self.folded_head, table.get()) {
            store_inline::scan_inline_chunk_locators(handle, table.get()).await?
        } else {
            let chunks = store_inline::scan_inline_chunks(handle, table.get()).await?;
            let locators: Vec<_> = chunks
                .iter()
                .map(|(operation, chunk)| InlineChunkLocator::from_chunk(*operation, chunk))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect();
            self.verify_inline_directory(handle, table, &locators)
                .await?;
            if !handle.is_isolated() {
                scanned = Some(chunks);
            }
            locators
        };
        // Seeded so every later batch folds it forward instead of sending
        // the next lookup back to the store.
        folded_head::seed_inline_locators(
            &self.folded_head,
            table.get(),
            &head,
            locators
                .iter()
                .map(|locator| (locator.operation(), *locator))
                .collect(),
        );
        let directory = Shared::new(InlineDirectory {
            head,
            ranges: Intervals::new(
                locators
                    .into_iter()
                    .map(|locator| (locator.row_id_start(), locator.row_id_end(), locator)),
            ),
        });
        Ok((directory, scanned))
    }

    /// Selects the requested rows live at `visible_at` (the head when
    /// `None`) from the directory built at `head`.
    async fn requested_inline_rows(
        &self,
        handle: ReadHandle<'_>,
        table: TableId,
        requested: &[u64],
        head: HeadValue,
        visible_at: Option<u64>,
    ) -> Result<(InlineRowSource, Vec<InlineRow>, Shared<InlineDirectory>)> {
        let (directory, scanned) = self.inline_lookup_directory(handle, table, head).await?;
        let visible_at = visible_at.unwrap_or(head.snapshot_id);
        let mut selected = Vec::new();
        let mut locators = Vec::new();
        let mut chunks = BTreeMap::new();
        let rows: BTreeSet<u64> = requested.iter().copied().collect();
        // One scan over the whole requested span, resolved as the loop walks
        // ascending; a scan per row is a store round trip per row.
        let mut tombstones = match (rows.first(), rows.last()) {
            (Some(&first), Some(&last)) => {
                self.row_lookups.note_inline_tombstone_scan();
                Some(InlineTombstones::open(handle, table.get(), first, last).await?)
            }
            _ => None,
        };
        for row in rows {
            let mut matches = Vec::new();
            directory
                .ranges
                .visit(row, |locator| matches.push(*locator));
            if matches.is_empty() {
                continue;
            }
            let deletion = match tombstones.as_mut() {
                Some(tombstones) => tombstones.latest_at(row, visible_at).await?,
                None => None,
            };
            for locator in matches {
                let InlineOperation::Insert { begin_snapshot, .. } = locator.operation() else {
                    continue;
                };
                if begin_snapshot > visible_at || deletion.is_some_and(|end| begin_snapshot < end) {
                    continue;
                }
                let chunk = *chunks.entry(locator.operation()).or_insert_with(|| {
                    let index = locators.len();
                    locators.push(locator);
                    index
                });
                selected.push(InlineRow {
                    row_id: row,
                    begin_snapshot,
                    end_snapshot: None,
                    chunk,
                    offset_in_chunk: row - locator.row_id_start(),
                });
            }
        }
        selected.sort_unstable_by_key(|row| (row.row_id, row.begin_snapshot));
        let source = if let Some(scanned) = scanned {
            let mut referenced: Vec<_> = scanned
                .into_iter()
                .filter_map(|(operation, body)| {
                    chunks
                        .get(&operation)
                        .map(|index| (*index, (operation, body)))
                })
                .collect();
            referenced.sort_unstable_by_key(|(index, _)| *index);
            InlineRowSource::Chunks(referenced.into_iter().map(|(_, chunk)| chunk).collect())
        } else {
            InlineRowSource::Locators(locators)
        };
        Ok((source, selected, directory))
    }

    /// Selects and resolves rows from one stable manifest state, visible at
    /// `visible_at` (the head when `None`). `held_head` is the writer's
    /// held stamp; without one the head is read under the session's guard.
    async fn lookup_inline<T>(
        &self,
        handle: ReadHandle<'_>,
        held_head: Option<HeadValue>,
        table: TableId,
        requested: &[u64],
        visible_at: Option<u64>,
        finish: impl AsyncFn(InlineRowSource, Vec<InlineRow>) -> Result<T>,
    ) -> Result<T> {
        let (result, directory) = match held_head {
            Some(head) => {
                let (source, rows, directory) = self
                    .requested_inline_rows(handle, table, requested, head, visible_at)
                    .await?;
                (finish(source, rows).await?, directory)
            }
            None => {
                read::consistent(handle, || async {
                    let head = commit::read_head_value(handle).await?;
                    let (source, rows, directory) = self
                        .requested_inline_rows(handle, table, requested, head, visible_at)
                        .await?;
                    finish(source, rows).await.map(|result| (result, directory))
                })
                .await?
            }
        };
        self.install_inline_directory(table, directory);
        Ok(result)
    }

    /// The ids among `requested` that are live inlined rows at `visible_at`
    /// (the head when `None`).
    #[cfg(test)]
    pub(in crate::catalog::handle) async fn requested_inline_row_ids(
        &self,
        table: TableId,
        requested: &[u64],
        visible_at: Option<u64>,
    ) -> Result<HashSet<u64>> {
        if requested.is_empty() {
            return Ok(HashSet::new());
        }
        let session = self.begin_read().await?;
        let outcome = self
            .lookup_inline(
                session.handle(),
                None,
                table,
                requested,
                visible_at,
                live_row_ids,
            )
            .await;
        session.finish();
        outcome
    }

    /// Inline membership at the same read point as file candidate scans.
    pub(in crate::catalog::handle) async fn requested_inline_row_ids_at(
        &self,
        handle: ReadHandle<'_>,
        table: TableId,
        requested: &[u64],
    ) -> Result<HashSet<u64>> {
        self.lookup_inline(handle, None, table, requested, None, live_row_ids)
            .await
    }

    /// The requested rows live at `visible_at` (the head when `None`), with
    /// only their chunks' bodies read.
    pub(in crate::catalog::handle) async fn requested_inline_recent_rows(
        &self,
        table: TableId,
        requested: &[u64],
        visible_at: Option<u64>,
    ) -> Result<Vec<RecentRow>> {
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let session = self.begin_read().await?;
        let outcome = self
            .lookup_inline(
                session.handle(),
                None,
                table,
                requested,
                visible_at,
                async |source, rows| {
                    let (rows, chunks) =
                        source.resolve_chunks(session.handle(), table, rows).await?;
                    self.recent_rows_from_chunks(session.handle(), table, rows, chunks)
                        .await
                },
            )
            .await;
        session.finish();
        outcome
    }

    pub(in crate::catalog::handle) async fn scan_recent_row(
        &self,
        session: &ReadSession,
        table: TableId,
        row: u64,
    ) -> Result<Option<RecentRow>> {
        self.lookup_inline(
            session.handle(),
            None,
            table,
            &[row],
            None,
            async |source, rows| {
                let (rows, chunks) = source.resolve_chunks(session.handle(), table, rows).await?;
                Ok(self
                    .recent_rows_from_chunks(session.handle(), table, rows, chunks)
                    .await?
                    .into_iter()
                    .next())
            },
        )
        .await
    }
}

/// The ids of the selected rows, their chunks left unread.
async fn live_row_ids(_: InlineRowSource, rows: Vec<InlineRow>) -> Result<HashSet<u64>> {
    Ok(rows.into_iter().map(|row| row.row_id).collect())
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc, time::Duration};

    use object_store::{ObjectStore, memory::InMemory};
    use slatedb::DbReader;

    use crate::{
        Catalog, CatalogOptions, ColumnDef, InlineChunk, TableId,
        store::{
            handle::{ReadHandle, ReadSession},
            key::{InlineKey, InlineOperation, Key, SysKey},
            open::StoreBuilder,
            value,
        },
        transaction::commit,
    };

    /// A session over a reader that follows the manifest every `poll`, so a
    /// writer's batch lands under it mid-read: the shape the retries below
    /// recover from. A catalog's own sessions pin one revision instead.
    async fn following_session(
        store: &Arc<InMemory>,
        poll: Duration,
    ) -> (ReadSession, Arc<DbReader>) {
        let objects: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
        let (reader, _) = StoreBuilder::new("", objects)
            .poll_interval(poll)
            .open_reader()
            .await
            .unwrap();
        let reader = Arc::new(reader);
        (ReadSession::Reader(Arc::clone(&reader)), reader)
    }

    async fn fixture() -> (Arc<InMemory>, TableId) {
        let store = Arc::new(InMemory::new());
        let catalog = Catalog::open(store.clone(), CatalogOptions::default())
            .await
            .unwrap();
        let table = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let id = tx.create_table(
                    schema,
                    "inline_lookup",
                    &[ColumnDef {
                        name: "a".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                table.set(Some(id));
                for body in [b"first".to_vec(), b"second".to_vec(), b"third".to_vec()] {
                    tx.inline_insert_fixture(
                        id,
                        &InlineChunk {
                            schema_version: 0,
                            row_count: 2,
                            arrow_schema: b"schema".to_vec(),
                            arrow_body: body,
                        },
                        &[],
                    )?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let table = table.get().unwrap();
        catalog
            .commit_materialized(|tx| tx.inline_delete_fixture(table, 2, &[]))
            .await
            .unwrap();
        catalog.close().await.unwrap();
        (store, table)
    }

    #[tokio::test]
    async fn inline_lookups_preserve_tombstones_without_directory_retention() {
        let (store, table) = fixture().await;
        let catalog = Catalog::open(store, CatalogOptions::default())
            .await
            .unwrap();
        catalog.stop_retaining_directories();
        for _ in 0..2 {
            assert!(catalog.recent_row(table, 1).await.unwrap().is_some());
            assert!(catalog.recent_row(table, 2).await.unwrap().is_none());
            assert!(catalog.recent_row(table, 4).await.unwrap().is_some());
            assert!(catalog.inline_directory(table).is_none());
        }
        catalog.close().await.unwrap();
    }

    /// The writer scans a table's chunks once and folds every batch after it
    /// into the set that scan seeded, so no later lookup goes back to the
    /// store -- not for an unrelated table's commit, not for a row delete, and
    /// not for a chunk the fold has to add.
    #[tokio::test]
    async fn a_writer_scans_a_table_once_and_folds_every_batch_after_it() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let chunk = InlineChunk {
            schema_version: 0,
            row_count: 2,
            arrow_schema: b"schema".to_vec(),
            arrow_body: b"body".to_vec(),
        };
        let tables = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let column = ColumnDef {
                    name: "a".into(),
                    column_type: "BIGINT".into(),
                    ..Default::default()
                };
                let looked_up =
                    tx.create_table(schema, "looked_up", std::slice::from_ref(&column))?;
                let unrelated =
                    tx.create_table(schema, "unrelated", std::slice::from_ref(&column))?;
                tx.inline_insert_fixture(looked_up, &chunk, &[])?;
                tables.set(Some((looked_up, unrelated)));
                Ok(())
            })
            .await
            .unwrap();
        let (looked_up, unrelated) = tables.get().unwrap();
        let builds = || catalog.row_lookups.inline_directory_builds();

        assert!(catalog.recent_row(looked_up, 1).await.unwrap().is_some());
        assert_eq!(builds(), 1);

        catalog
            .commit_materialized(|tx| tx.inline_insert_fixture(unrelated, &chunk, &[]).map(|_| ()))
            .await
            .unwrap();
        assert!(catalog.recent_row(looked_up, 1).await.unwrap().is_some());
        assert_eq!(builds(), 1, "an unrelated commit rebuilt the directory");

        // A tombstone moves no range: the directory stands, and the row is
        // still resolved as dead from the tombstone beside it.
        catalog
            .commit_materialized(|tx| tx.inline_delete_fixture(looked_up, 1, &[]))
            .await
            .unwrap();
        assert!(catalog.recent_row(looked_up, 1).await.unwrap().is_none());
        assert_eq!(
            builds(),
            1,
            "a row delete sent the lookup back to the store"
        );

        // A chunk arriving moves ranges, and the fold carries it: the row it
        // holds resolves, from a directory rebuilt without a scan.
        catalog
            .commit_materialized(|tx| tx.inline_insert_fixture(looked_up, &chunk, &[]).map(|_| ()))
            .await
            .unwrap();
        assert!(catalog.recent_row(looked_up, 2).await.unwrap().is_some());
        assert_eq!(
            builds(),
            1,
            "a folded chunk sent the lookup back to the store"
        );
        catalog.close().await.unwrap();
    }

    /// Rows requested together resolve their deletions at the head and at an
    /// earlier snapshot, with unrequested deleted rows between them. The
    /// fixture holds rows 0 to 5 with row 2 deleted.
    #[tokio::test]
    async fn requested_rows_resolve_deletions_across_skipped_tombstones() {
        let (store, table) = fixture().await;
        let catalog = Catalog::open(store, CatalogOptions::default())
            .await
            .unwrap();
        let before_deletes = catalog.materialized().await.unwrap().snapshot.snapshot_id;
        for row in [3, 4] {
            catalog
                .commit_materialized(|tx| tx.inline_delete_fixture(table, row, &[]))
                .await
                .unwrap();
        }

        let requested = [0, 1, 3, 4, 5, 2, 99];
        let live = catalog
            .requested_inline_row_ids(table, &requested, None)
            .await
            .unwrap();
        let mut live: Vec<_> = live.into_iter().collect();
        live.sort_unstable();
        assert_eq!(live, vec![0, 1, 5]);

        let live = catalog
            .requested_inline_row_ids(table, &requested, Some(before_deletes))
            .await
            .unwrap();
        let mut live: Vec<_> = live.into_iter().collect();
        live.sort_unstable();
        assert_eq!(live, vec![0, 1, 3, 4, 5]);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn manifest_reader_caches_only_a_stable_inline_directory() {
        let (store, table) = fixture().await;
        let reader = Catalog::open_read_only(store, CatalogOptions::default())
            .await
            .unwrap();
        for _ in 0..2 {
            let row = reader.recent_row(table, 3).await.unwrap().unwrap();
            assert_eq!(row.offset_in_chunk, 1);
            assert_eq!(row.chunk_body.as_slice(), b"second");
            assert!(reader.recent_row(table, 2).await.unwrap().is_none());
            assert!(reader.recent_row(table, 999).await.unwrap().is_none());
        }
        assert!(reader.inline_directory(table).is_some());
        reader.close().await.unwrap();
    }
    async fn remove_middle_chunk(
        writer: &Catalog,
        session: &crate::store::handle::ReadSession,
        table: TableId,
    ) {
        let tx = writer.begin_write_tx().unwrap();
        let mut head = commit::read_head_value(ReadHandle::Tx(&tx)).await.unwrap();
        head.batch_seq += 1;
        tx.delete(
            Key::Inline(InlineKey::Live(InlineOperation::Insert {
                table_id: table.get(),
                schema_version: 0,
                begin_snapshot: 1,
                chunk_seq: 1,
            }))
            .encode(),
        )
        .unwrap();
        tx.delete(
            Key::Inline(InlineKey::ChunkLocator {
                table_id: table.get(),
                row_id_end: 3,
                schema_version: 0,
                begin_snapshot: 1,
                chunk_seq: 1,
            })
            .encode(),
        )
        .unwrap();
        tx.put(Key::Sys(SysKey::Head).encode(), value::encode_value(&head))
            .unwrap();
        tx.commit().await.unwrap();
        writer.close().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while commit::read_head_value(session.handle()).await.unwrap() != head {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn manifest_lookup_retries_a_chunk_removed_by_a_maintenance_batch() {
        let (store, table) = fixture().await;
        let options = CatalogOptions {
            reader_poll_interval: std::time::Duration::from_millis(10),
            ..Default::default()
        };
        let reader = Catalog::open_read_only(store.clone(), options.clone())
            .await
            .unwrap();
        assert!(reader.recent_row(table, 3).await.unwrap().is_some());
        let (session, following) = following_session(&store, options.reader_poll_interval).await;
        let writer = Catalog::open(store, options).await.unwrap();
        let attempts = Cell::new(0);
        let rows = reader
            .lookup_inline(
                session.handle(),
                None,
                table,
                &[3],
                None,
                async |source, rows| {
                    attempts.set(attempts.get() + 1);
                    if attempts.get() == 1 {
                        remove_middle_chunk(&writer, &session, table).await;
                    }
                    let (rows, _) = source.resolve_chunks(session.handle(), table, rows).await?;
                    Ok(rows)
                },
            )
            .await
            .unwrap();
        assert!(rows.is_empty());
        assert_eq!(attempts.get(), 2);
        session.finish();
        following.close().await.unwrap();
        reader.close().await.unwrap();
    }
    #[tokio::test]
    async fn consistent_read_retries_errors_from_a_changed_manifest() {
        let (store, table) = fixture().await;
        let options = CatalogOptions {
            reader_poll_interval: std::time::Duration::from_millis(10),
            ..Default::default()
        };
        let reader = Catalog::open_read_only(store.clone(), options.clone())
            .await
            .unwrap();
        assert!(reader.recent_row(table, 3).await.unwrap().is_some());
        let (session, following) = following_session(&store, options.reader_poll_interval).await;
        let writer = Catalog::open(store, options).await.unwrap();
        let attempts = Cell::new(0);
        let rows = crate::store::read::consistent(session.handle(), || async {
            let head = commit::read_head_value(session.handle()).await?;
            let (source, rows, _) = reader
                .requested_inline_rows(session.handle(), table, &[3], head, None)
                .await?;
            attempts.set(attempts.get() + 1);
            if attempts.get() == 1 {
                remove_middle_chunk(&writer, &session, table).await;
            }
            let (rows, _) = source.resolve_chunks(session.handle(), table, rows).await?;
            Ok(rows)
        })
        .await
        .unwrap();
        assert!(rows.is_empty());
        assert_eq!(attempts.get(), 2);
        session.finish();
        following.close().await.unwrap();
        reader.close().await.unwrap();
    }
    #[tokio::test]
    async fn full_inline_scan_retries_after_maintenance_removes_selected_rows() {
        let (store, table) = fixture().await;
        let options = CatalogOptions {
            reader_poll_interval: std::time::Duration::from_millis(10),
            ..Default::default()
        };
        let reader = Catalog::open_read_only(store.clone(), options.clone())
            .await
            .unwrap();
        let (session, following) = following_session(&store, options.reader_poll_interval).await;
        let writer = Catalog::open(store, options).await.unwrap();
        let attempts = Cell::new(0);
        let rows = reader
            .with_inline_rows(session.handle(), table, async |source, rows| {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    remove_middle_chunk(&writer, &session, table).await;
                }
                let live = crate::catalog::inline::InlineScanKind::Table.select(&rows, 2, 0);
                let (live, chunks) = source.resolve_chunks(session.handle(), table, live).await?;
                reader
                    .recent_rows_from_chunks(session.handle(), table, live, chunks)
                    .await
            })
            .await
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
            vec![0, 1, 4, 5]
        );
        assert_eq!(attempts.get(), 2);
        session.finish();
        following.close().await.unwrap();
        reader.close().await.unwrap();
    }

    /// One confirmation opens one tombstone scan however many rows it asks
    /// about, so its cost does not grow a store round trip per row.
    #[tokio::test]
    async fn a_confirmation_opens_one_tombstone_scan_whatever_it_asks_about() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let table = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let id = tx.create_table(
                    schema,
                    "inline_scale",
                    &[ColumnDef {
                        name: "a".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                table.set(Some(id));
                tx.inline_insert_fixture(
                    id,
                    &InlineChunk {
                        schema_version: 0,
                        row_count: 64,
                        arrow_schema: b"schema".to_vec(),
                        arrow_body: b"body".to_vec(),
                    },
                    &[],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        let table = table.get().unwrap();
        catalog
            .commit_materialized(|tx| tx.inline_delete_fixture(table, 7, &[]))
            .await
            .unwrap();

        let requested: Vec<u64> = (0..64).collect();
        let scans = || catalog.row_lookups.inline_tombstone_scans();
        let before = scans();
        let live = catalog
            .requested_inline_row_ids(table, &requested, None)
            .await
            .unwrap();

        assert_eq!(live.len(), 63, "every row but the deleted one is live");
        assert!(!live.contains(&7), "the deleted row resolved as live");
        assert_eq!(
            scans() - before,
            1,
            "the confirmation opened a scan per row rather than one for the span"
        );
        catalog.close().await.unwrap();
    }
}
