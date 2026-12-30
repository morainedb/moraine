//! Scoped option and index mutations.

use std::cell::Cell;

use crate::{
    Catalog, ColumnOrder, DataStore, Error, IndexDef, IndexId, IndexMaintenance, OptionScope,
    Result, SnapshotId, TableId,
    transaction::{commit, scoped::CommitRead, table_read::TableRead},
};

impl Catalog {
    /// Sets one option without reading unrelated catalog entities.
    ///
    /// # Errors
    /// Returns an error for a missing scope, reserved option, or failed commit.
    pub async fn set_option(
        &self,
        scope: OptionScope,
        key: &str,
        value: &str,
    ) -> Result<SnapshotId> {
        self.commit_scoped(CommitRead::Options(scope), |tx| {
            tx.set_option(scope, key, value)
        })
        .await
    }

    /// Records the data path once, accepting an already recorded matching path.
    ///
    /// # Errors
    /// Returns a constraint error for a different recorded path, or a store
    /// error.
    pub async fn adopt_data_path(&self, path: &str) -> Result<()> {
        self.commit_scoped(CommitRead::Options(OptionScope::Global), |tx| {
            if let Some(recorded) = tx.option(OptionScope::Global, "data_path") {
                if recorded.trim_end_matches('/') != path.trim_end_matches('/') {
                    return Err(Error::Constraint(
                        "the catalog already records a different data path".into(),
                    ));
                }
                return Ok(());
            }
            tx.set_option(OptionScope::Global, "data_path", path)
        })
        .await
        .map(|_| ())
    }

    /// Replaces the recorded data root after copying data to a new location.
    /// Relative paths, including historical files, resolve under the new root;
    /// absolute paths are unchanged. Quiesce readers and writers before
    /// calling.
    ///
    /// # Errors
    /// Returns a constraint error for an empty root or a recorded root that
    /// differs from `old_root` (ignoring trailing slashes), or a commit error.
    pub async fn rewrite_data_path(&self, old_root: &str, new_root: &str) -> Result<SnapshotId> {
        if old_root.trim().is_empty() || new_root.trim().is_empty() {
            return Err(Error::Constraint("data roots must not be empty".into()));
        }
        self.commit_scoped(CommitRead::Options(OptionScope::Global), |tx| {
            let recorded = tx.option(OptionScope::Global, "data_path");
            if recorded.as_deref().map(|path| path.trim_end_matches('/'))
                != Some(old_root.trim_end_matches('/'))
            {
                return Err(Error::Constraint(
                    "the recorded data path does not match the expected old root".into(),
                ));
            }
            tx.set_option(OptionScope::Global, "data_path", new_root)
        })
        .await
    }

    /// Drops an index by its schema-level name, using case-insensitive index
    /// matching.
    ///
    /// # Errors
    /// Returns an error for an absent or ambiguous name, unless `if_exists`
    /// tolerates absence.
    pub async fn drop_index(&self, schema: &str, name: &str, if_exists: bool) -> Result<()> {
        self.commit_scoped(CommitRead::IndexName { schema, name }, |tx| {
            let Some(schema) = tx.schema_by_name(schema) else {
                return if if_exists {
                    Ok(())
                } else {
                    Err(Error::NotFound(format!("schema {schema}")))
                };
            };
            match tx.index_by_schema_name(schema.id, name)? {
                Some(index) => tx.drop_index(index.id),
                None if if_exists => Ok(()),
                None => Err(Error::NotFound(format!("index {name}"))),
            }
        })
        .await
        .map(|_| ())
    }

    /// Backfills and creates an index atomically from one fixed read revision.
    /// Use a staged build when the derived entries exceed the working-memory
    /// budget.
    ///
    /// # Errors
    /// Returns an error for an invalid definition, unreadable data, or an
    /// unsuccessful commit.
    pub async fn create_index(
        &self,
        table: TableId,
        definition: &IndexDef,
        orders: &[ColumnOrder],
        maintenance: IndexMaintenance,
        data_store: Option<DataStore>,
        data_prefix: &str,
    ) -> Result<IndexId> {
        let applied = self.applied();
        for _ in 0..commit::MAX_COMMIT_ATTEMPTS {
            let scope = applied.index_read_scope().await?;
            let reads = scope.reads();
            let session = reads.begin_read().await?;
            super::index_build::require_data_store_at(
                session.handle(),
                table,
                data_store.is_some(),
            )
            .await?;
            let head = commit::read_head_value(session.handle()).await?;
            session.finish();
            let files = async {
                match &data_store {
                    Some(store) => {
                        reads
                            .scoped_backfill(store.clone(), data_prefix, table, &definition.columns)
                            .await
                    }
                    None => Ok((Vec::new(), Vec::new())),
                }
            };
            let ((mut backfill, file_bounds), inline) = tokio::try_join!(
                files,
                reads.inline_backfill_entries(table, &definition.columns)
            )?;
            backfill.extend(inline);
            let index = Cell::new(None);
            let result = applied
                .commit_table(table, TableRead::IndexCreation, |tx| {
                    if tx.current_snapshot().id.get() != head.snapshot_id
                        || tx.batch_seq != head.batch_seq
                    {
                        return Err(Error::CommitConflict(
                            "catalog changed during index derivation".into(),
                        ));
                    }
                    index.set(Some(tx.create_index_derived(
                        table,
                        definition,
                        orders,
                        maintenance,
                        &backfill,
                    )?));
                    for (data_file_id, bounds) in &file_bounds {
                        tx.put_row_id_bounds(table.get(), *data_file_id, *bounds);
                    }
                    Ok(())
                })
                .await;
            match result {
                Err(Error::CommitConflict(_)) => {}
                Err(error) => return Err(error),
                Ok(_) => {
                    return index.get().ok_or_else(|| {
                        Error::Corruption("index creation returned no index ID".into())
                    });
                }
            }
        }
        Err(Error::RetryBudgetExhausted(
            "catalog changed repeatedly during index derivation".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;
    use crate::{
        CatalogOptions, ColumnDef,
        store::key::{EntityKey, Key},
    };

    #[tokio::test]
    async fn scoped_mutations_ignore_unrelated_statistics_and_preserve_options() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                tx.create_table(
                    schema,
                    "t",
                    &[ColumnDef {
                        name: "a".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        let view = catalog.materialized().await.unwrap();
        let schema = view.schema_by_name("main").unwrap().id;
        let table = view.table_by_name(schema, "t").unwrap().id;
        let column = view.columns_of(table)[0].id;
        drop(view);
        let write = catalog.begin_write_tx().unwrap();
        write
            .put(
                Key::current(EntityKey::FileColumnStats {
                    table_id: 999,
                    data_file_id: 999,
                    column_id: 1,
                })
                .encode(),
                b"unrelated invalid record",
            )
            .unwrap();
        catalog.commit_write_tx(write).await.unwrap();

        catalog
            .set_option(OptionScope::Global, "keep", "value")
            .await
            .unwrap();
        catalog.adopt_data_path("/lake/").await.unwrap();
        catalog.adopt_data_path("/lake").await.unwrap();
        assert!(matches!(
            catalog.adopt_data_path("/other/").await,
            Err(Error::Constraint(_))
        ));
        assert_eq!(
            crate::ffi_support::catalog_read::global_option(&catalog, "keep")
                .await
                .unwrap()
                .as_deref(),
            Some("value")
        );
        catalog
            .set_option(OptionScope::Table(table), "key", "table")
            .await
            .unwrap();
        assert!(matches!(
            catalog
                .set_option(OptionScope::Table(TableId::new(999)), "key", "missing")
                .await,
            Err(Error::NotFound(_))
        ));
        let definition = IndexDef {
            name: "by_a".into(),
            columns: vec![column],
            unique: false,
        };
        Box::pin(catalog.create_index(
            table,
            &definition,
            &[],
            IndexMaintenance::Synchronous,
            None,
            "",
        ))
        .await
        .unwrap();
        catalog.drop_index("main", "BY_A", false).await.unwrap();
        catalog.drop_index("main", "by_a", true).await.unwrap();
        assert!(matches!(
            catalog.drop_index("main", "by_a", false).await,
            Err(Error::NotFound(_))
        ));
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn rewrite_data_path_checks_old_root_and_persists_new_root() {
        let store = Arc::new(InMemory::new());
        let options = CatalogOptions {
            data_path: Some("s3://source/data/".into()),
            ..Default::default()
        };
        let catalog = Catalog::open(store.clone(), options).await.unwrap();
        assert!(
            catalog
                .rewrite_data_path("s3://wrong/data", "s3://copy/data")
                .await
                .is_err()
        );
        assert!(
            catalog
                .rewrite_data_path("s3://source/data", "")
                .await
                .is_err()
        );
        assert_eq!(
            catalog.materialized().await.unwrap().data_path().as_deref(),
            Some("s3://source/data/")
        );
        catalog
            .rewrite_data_path("s3://source/data", "s3://copy/data/")
            .await
            .unwrap();
        catalog.close().await.unwrap();
        let catalog = Catalog::open(store, CatalogOptions::default())
            .await
            .unwrap();
        assert_eq!(
            catalog.materialized().await.unwrap().data_path().as_deref(),
            Some("s3://copy/data/")
        );
        assert!(
            catalog
                .rewrite_data_path("s3://source/data", "s3://other/data")
                .await
                .is_err()
        );
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn rewrite_data_path_requires_a_recorded_root() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        assert!(matches!(
            catalog
                .rewrite_data_path("s3://source/data", "s3://copy/data")
                .await,
            Err(Error::Constraint(_))
        ));
        assert_eq!(catalog.materialized().await.unwrap().data_path(), None);
        catalog.close().await.unwrap();
    }
}
