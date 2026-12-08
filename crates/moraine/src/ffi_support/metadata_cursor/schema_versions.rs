//! Bounded schema-version projection, including legacy rows and file floors.

use crate::{
    Error, MemoryReservation, Result,
    ffi_support::SchemaVersionRow,
    store::{
        handle::OwnedReadHandle,
        read::{
            EntityRecord, EntityRecordKind, OwnedEntityCursor, OwnedSnapshotCursor, Versions,
            schema_versions::{self, SchemaVersionCursor},
        },
    },
    transaction::commit::FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS,
};

enum Phase {
    Stored,
    Legacy,
    Floors,
    Done,
}

struct LegacyRows {
    snapshot: u64,
    version: u64,
    tables: std::vec::IntoIter<u64>,
    _memory: MemoryReservation,
}

pub(super) struct Cursor {
    handle: OwnedReadHandle,
    table: Option<u64>,
    stored: SchemaVersionCursor,
    snapshots: Option<OwnedSnapshotCursor>,
    legacy: Option<LegacyRows>,
    files: Option<FileFloors>,
    phase: Phase,
    missing_legacy: bool,
    current_version: Option<u64>,
    schema_versions_complete: bool,
}

impl Cursor {
    pub(super) async fn open(handle: OwnedReadHandle, table: Option<u64>) -> Result<Self> {
        let stored = match table {
            Some(table) => SchemaVersionCursor::open_table(handle.clone(), table).await?,
            None => SchemaVersionCursor::open(handle.clone()).await?,
        };
        let schema_versions_complete = crate::store::read::read_format(handle.borrow())
            .await?
            .is_some_and(|format| format.format_version >= FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS);
        Ok(Self {
            handle,
            table,
            stored,
            snapshots: None,
            legacy: None,
            files: None,
            phase: Phase::Stored,
            missing_legacy: false,
            schema_versions_complete,
            current_version: None,
        })
    }

    pub(super) async fn next(&mut self) -> Result<Option<(SchemaVersionRow, MemoryReservation)>> {
        loop {
            match self.phase {
                Phase::Stored => {
                    if let Some((table_id, begin_snapshot, schema_version, memory)) =
                        self.stored.next().await?
                    {
                        return Ok(Some((
                            SchemaVersionRow {
                                begin_snapshot,
                                schema_version,
                                table_id,
                            },
                            memory,
                        )));
                    }
                    if self.schema_versions_complete {
                        self.files = Some(FileFloors::open(self.handle.clone(), self.table).await?);
                        self.phase = Phase::Floors;
                        continue;
                    }
                    self.snapshots =
                        Some(OwnedSnapshotCursor::open(self.handle.clone(), None).await?);
                    self.phase = Phase::Legacy;
                }
                Phase::Legacy => {
                    if let Some(row) = self.next_legacy().await? {
                        return Self::admit(row);
                    }
                    self.snapshots = None;
                    self.files = Some(FileFloors::open(self.handle.clone(), self.table).await?);
                    self.phase = Phase::Floors;
                }
                Phase::Floors => {
                    let files = self.files.as_mut().ok_or_else(|| {
                        Error::Corruption("schema-version floor cursor is missing".into())
                    })?;
                    let Some((table_id, begin_snapshot)) = files.next().await? else {
                        self.files = None;
                        self.phase = Phase::Done;
                        continue;
                    };
                    if let Some(row) = self.floor(table_id, begin_snapshot).await? {
                        return Self::admit(row);
                    }
                }
                Phase::Done => return Ok(None),
            }
        }
    }

    fn admit(row: SchemaVersionRow) -> Result<Option<(SchemaVersionRow, MemoryReservation)>> {
        Ok(Some((
            row,
            MemoryReservation::reserve(size_of::<SchemaVersionRow>() as u64)?,
        )))
    }

    async fn next_legacy(&mut self) -> Result<Option<SchemaVersionRow>> {
        loop {
            if let Some(legacy) = &mut self.legacy {
                for table_id in legacy.tables.by_ref() {
                    if self.table.is_some_and(|table| table != table_id) {
                        continue;
                    }
                    if !schema_versions::exists(self.handle.borrow(), table_id, legacy.snapshot)
                        .await?
                    {
                        self.missing_legacy = true;
                        return Ok(Some(SchemaVersionRow {
                            table_id,
                            begin_snapshot: legacy.snapshot,
                            schema_version: legacy.version,
                        }));
                    }
                }
            }
            self.legacy = None;
            let snapshots = self.snapshots.as_mut().ok_or_else(|| {
                Error::Corruption("schema-version snapshot cursor is missing".into())
            })?;
            let Some((mut snapshot, memory)) = snapshots.next().await? else {
                return Ok(None);
            };
            self.current_version = Some(snapshot.schema_version);
            snapshot.schema_changed_table_ids.sort_unstable();
            snapshot.schema_changed_table_ids.dedup();
            self.legacy = Some(LegacyRows {
                snapshot: snapshot.snapshot_id,
                version: snapshot.schema_version,
                tables: snapshot.schema_changed_table_ids.into_iter(),
                _memory: memory,
            });
        }
    }

    async fn floor(
        &mut self,
        table_id: u64,
        begin_snapshot: u64,
    ) -> Result<Option<SchemaVersionRow>> {
        let mut first = schema_versions::first(self.handle.borrow(), table_id).await?;
        if first.is_some_and(|(begin, _)| begin <= begin_snapshot) {
            return Ok(None);
        }
        // Legacy catalogs can carry a schema row only inside a snapshot.
        if self.missing_legacy {
            let mut snapshots = OwnedSnapshotCursor::open(self.handle.clone(), None).await?;
            while let Some((snapshot, _memory)) = snapshots.next().await? {
                if snapshot.schema_changed_table_ids.contains(&table_id) {
                    if first.is_none_or(|(begin, _)| snapshot.snapshot_id < begin) {
                        first = Some((snapshot.snapshot_id, snapshot.schema_version));
                    }
                    break;
                }
            }
        }
        if first.is_some_and(|(begin, _)| begin <= begin_snapshot) {
            return Ok(None);
        }
        if first.is_none() && self.schema_versions_complete && self.current_version.is_none() {
            // A file without any surviving schema row needs the current version.
            let mut snapshots = OwnedSnapshotCursor::open(self.handle.clone(), None).await?;
            let mut current_version = 0;
            while let Some((snapshot, _memory)) = snapshots.next().await? {
                current_version = snapshot.schema_version;
            }
            self.current_version = Some(current_version);
        }
        Ok(Some(SchemaVersionRow {
            table_id,
            begin_snapshot,
            schema_version: first.map_or(self.current_version.unwrap_or(0), |(_, version)| version),
        }))
    }
}

struct FileFloors {
    cursors: [OwnedEntityCursor; 2],
    pending: [Option<(u64, u64)>; 2],
    ended: [bool; 2],
}

impl FileFloors {
    async fn open(handle: OwnedReadHandle, table: Option<u64>) -> Result<Self> {
        Ok(Self {
            cursors: [
                OwnedEntityCursor::open(
                    handle.clone(),
                    EntityRecordKind::File,
                    Versions::Live,
                    table,
                    crate::read_policy::CacheAdmission::ReuseOnly,
                )
                .await?,
                OwnedEntityCursor::open_ended(handle, EntityRecordKind::File, table).await?,
            ],
            pending: [None, None],
            ended: [false, false],
        })
    }

    async fn fill(&mut self, index: usize) -> Result<()> {
        if self.pending[index].is_some() || self.ended[index] {
            return Ok(());
        }
        match self.cursors[index].next().await? {
            Some(record_owner) => {
                let EntityRecord::File(file) = record_owner.value().clone() else {
                    return Err(Error::Corruption(
                        "file floor cursor returned a different entity".into(),
                    ));
                };
                self.pending[index] = Some((file.table_id, file.begin_snapshot));
            }
            None => self.ended[index] = true,
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<(u64, u64)>> {
        self.fill(0).await?;
        self.fill(1).await?;
        let Some(table_id) = self.pending.iter().flatten().map(|(table, _)| *table).min() else {
            return Ok(None);
        };
        let mut oldest = u64::MAX;
        for index in 0..2 {
            while let Some((table, begin)) = self.pending[index] {
                if table != table_id {
                    break;
                }
                oldest = oldest.min(begin);
                self.pending[index] = None;
                self.fill(index).await?;
            }
        }
        Ok(Some((table_id, oldest)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{
        Catalog, CatalogOptions,
        ffi_support::{self, TableKind, metadata_cursor::MetadataCursor},
        store::{
            key::{EntityKey, Key, SysKey},
            proto::{DataFileValue, FormatValue, SchemaVersionValue, SnapshotValue},
            read::read_format,
            value::encode_value,
        },
        transaction::commit::{FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS, MAX_FORMAT_VERSION},
    };

    /// Writes 70 snapshots, two of which name tables in
    /// `schema_changed_table_ids`, stored rows at snapshot 5, and data files
    /// whose floors predate them; `complete` selects the format-14 read path.
    async fn seed(complete: bool) -> Catalog {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        write
            .put(
                Key::Sys(SysKey::Format).encode(),
                encode_value(&FormatValue {
                    format_version: if complete {
                        FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS
                    } else {
                        13
                    },
                    writer_version: String::new(),
                    commit_log_batch_origin: None,
                }),
            )
            .unwrap();
        for snapshot_id in 1..=70 {
            let ids = match snapshot_id {
                2 => vec![2],
                5 => vec![1, 1, 4],
                _ => Vec::new(),
            };
            write
                .put(
                    Key::Snapshot { snapshot_id }.encode(),
                    encode_value(&SnapshotValue {
                        snapshot_id,
                        schema_version: snapshot_id,
                        schema_changed_table_ids: ids,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        for table_id in std::iter::once(1).chain(100..300) {
            write
                .put(
                    Key::SchemaVersion {
                        table_id,
                        begin_snapshot: 5,
                    }
                    .encode(),
                    encode_value(&SchemaVersionValue { schema_version: 99 }),
                )
                .unwrap();
        }
        for (table_id, begin_snapshot, end_snapshot) in
            [(1, 1, None), (1, 0, Some(1)), (2, 1, None), (3, 5, None)]
        {
            let entity = EntityKey::File {
                table_id,
                data_file_id: begin_snapshot,
            };
            let key =
                end_snapshot.map_or_else(|| Key::current(entity), |end| Key::history(entity, end));
            write
                .put(
                    key.encode(),
                    encode_value(&DataFileValue {
                        table_id,
                        data_file_id: begin_snapshot,
                        begin_snapshot,
                        end_snapshot,
                        ..Default::default()
                    }),
                )
                .unwrap();
        }
        catalog.commit_write_tx(write).await.unwrap();
        catalog
    }

    async fn scoped_rows(catalog: &Catalog, table_id: u64) -> Vec<(u64, u64)> {
        let mut cursor =
            MetadataCursor::open(catalog, TableKind::SchemaVersions, Some(table_id), None)
                .await
                .unwrap();
        let mut rows: Vec<_> = cursor
            .schema_versions()
            .await
            .unwrap()
            .records
            .into_iter()
            .map(|row| (row.begin_snapshot, row.schema_version))
            .collect();
        rows.sort_unstable();
        rows
    }

    async fn assert_table_scope(
        catalog: &Catalog,
        table_id: u64,
        expected: &[ffi_support::SchemaVersionRow],
    ) {
        let mut scoped =
            MetadataCursor::open(catalog, TableKind::SchemaVersions, Some(table_id), None)
                .await
                .unwrap();
        let mut rows = scoped.schema_versions().await.unwrap().records;
        assert!(scoped.schema_versions().await.unwrap().records.is_empty());
        rows.sort_by_key(|row| row.begin_snapshot);
        assert_eq!(
            rows,
            expected
                .iter()
                .filter(|row| row.table_id == table_id)
                .copied()
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn stored_pages_do_not_materialize_files_or_later_rows() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let write = catalog.begin_write_tx().unwrap();
        for table_id in 0..130 {
            write
                .put(
                    Key::SchemaVersion {
                        table_id,
                        begin_snapshot: 1,
                    }
                    .encode(),
                    encode_value(&SchemaVersionValue { schema_version: 1 }),
                )
                .unwrap();
        }
        write
            .put(
                Key::current(EntityKey::File {
                    table_id: 1,
                    data_file_id: 1,
                })
                .encode(),
                [0xff],
            )
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::SchemaVersions, None, None)
            .await
            .unwrap();
        assert_eq!(cursor.schema_versions().await.unwrap().records.len(), 64);
        assert_eq!(cursor.schema_versions().await.unwrap().records.len(), 64);
        assert!(matches!(
            cursor.schema_versions().await,
            Err(crate::Error::Corruption(_))
        ));
        let mut scoped = MetadataCursor::open(&catalog, TableKind::SchemaVersions, Some(0), None)
            .await
            .unwrap();
        let rows = scoped.schema_versions().await.unwrap().records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].table_id, 0);
        assert!(scoped.schema_versions().await.unwrap().records.is_empty());
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn pages_merge_stored_legacy_and_file_floor_rows() {
        let catalog = seed(false).await;
        let expected = ffi_support::dump_schema_versions(&catalog).await.unwrap();
        let mut cursor = MetadataCursor::open(&catalog, TableKind::SchemaVersions, None, None)
            .await
            .unwrap();
        let mut actual = Vec::new();
        loop {
            let page = cursor.schema_versions().await.unwrap();
            assert!(page.records.len() <= 64);
            if page.records.is_empty() {
                break;
            }
            actual.extend(page.records);
        }
        actual.sort_by_key(|row| (row.table_id, row.begin_snapshot));
        assert_eq!(actual, expected);
        for table_id in [1, 2, 3, 4, 100] {
            assert_table_scope(&catalog, table_id, &expected).await;
        }
        assert_eq!(
            actual
                .iter()
                .filter(|row| row.table_id == 1)
                .map(|row| (row.begin_snapshot, row.schema_version))
                .collect::<Vec<_>>(),
            [(0, 99), (5, 99)]
        );
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_bootstrapped_store_records_complete_schema_versions() {
        let catalog = Catalog::open(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )
        .await
        .unwrap();
        let read = catalog.begin_write_tx().unwrap();
        let format = read_format(crate::store::handle::ReadHandle::Tx(&read))
            .await
            .unwrap()
            .unwrap();
        read.rollback();
        assert_eq!(format.format_version, MAX_FORMAT_VERSION);
        assert!(format.format_version >= FORMAT_WITH_COMPLETE_SCHEMA_VERSIONS);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn complete_schema_versions_do_not_read_snapshot_values() {
        let catalog = seed(true).await;
        let write = catalog.begin_write_tx().unwrap();
        write
            .put(Key::Snapshot { snapshot_id: 1 }.encode(), [0xff])
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();
        assert_eq!(scoped_rows(&catalog, 1).await, [(0, 99), (5, 99)]);
        assert_eq!(scoped_rows(&catalog, 100).await, [(5, 99)]);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_complete_store_reads_stored_rows_and_floors_without_snapshot_rows() {
        let legacy = seed(false).await;
        let complete = seed(true).await;

        assert_eq!(scoped_rows(&legacy, 1).await, [(0, 99), (5, 99)]);
        assert_eq!(scoped_rows(&complete, 1).await, [(0, 99), (5, 99)]);
        assert_eq!(scoped_rows(&legacy, 2).await, [(1, 2), (2, 2)]);
        assert_eq!(scoped_rows(&complete, 2).await, [(1, 70)]);
        assert_eq!(scoped_rows(&legacy, 4).await, [(5, 5)]);
        assert!(scoped_rows(&complete, 4).await.is_empty());
        assert_eq!(scoped_rows(&complete, 100).await, [(5, 99)]);

        legacy.close().await.unwrap();
        complete.close().await.unwrap();
    }
}
