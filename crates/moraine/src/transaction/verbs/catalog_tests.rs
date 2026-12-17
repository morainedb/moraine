//! The typed verbs against a live catalog: what each lands and what it
//! refuses.

use std::sync::Mutex;

use crate::{
    Error,
    catalog::{
        Catalog, ColumnDef, ColumnId, FileColumnStats, FileVariantStats, FlushedDataFile,
        MacroImplementationDef, MergedSource, PartitionColumnDef, RewrittenFile, SchemaId, TableId,
    },
    transaction::fixtures::*,
};

/// The sizes DuckLake records for the fixture files.
fn recorded_size() -> ParquetSize {
    ParquetSize {
        file: 1024,
        footer: 64,
    }
}

/// Merging a partitioned table takes the sources' partition values with
/// their rows: the `ducklake_file_partition_value` surface carries only
/// the output's.
#[tokio::test]
async fn a_merge_on_a_partitioned_table_drops_the_sources_partition_values() {
    let catalog = open().await;

    let seeded = Mutex::new(None);
    let registered = catalog
        .commit(async |tx| {
            let table = tx
                .create_table(SchemaId::new(0), "t", &[bigint_column("part_key")])
                .await?;
            let column = tx.columns_of(table).await?[0].id;
            tx.set_partitioning(
                table,
                &[PartitionColumnDef {
                    column,
                    transform: "identity".to_string(),
                }],
            )
            .await?;
            let mut file = parquet_file("source.parquet", 10, recorded_size());
            file.partition_values.push("7".to_string());
            let source = tx.register_data_file(table, file).await?;
            *seeded.lock().unwrap() = Some((table, source));
            Ok(())
        })
        .await
        .unwrap();
    let (table, source) = seeded.into_inner().unwrap().unwrap();

    let merged = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let mut file = parquet_file("merged.parquet", 10, recorded_size());
            file.partition_values.push("7".to_string());
            let outputs = tx
                .merge_data_files(
                    table,
                    &[MergedSource {
                        id: source,
                        path: "source.parquet".to_string(),
                        path_is_relative: true,
                    }],
                    &[FlushedDataFile {
                        file,
                        row_id_start: 0,
                        begin_snapshot: registered,
                        partial_max: None,
                    }],
                )
                .await?;
            *merged.lock().unwrap() = Some(outputs[0]);
            Ok(())
        })
        .await
        .unwrap();
    let merged = merged.into_inner().unwrap().unwrap();

    let values = crate::ffi_support::dump_file_partition_value_rows(&catalog)
        .await
        .unwrap();
    assert_eq!(
        values.len(),
        1,
        "the source's value went with its row: {values:?}"
    );
    assert_eq!(values[0].data_file_id, merged.get());
    assert_eq!(values[0].partition_value, "7");
    let files = crate::ffi_support::dump_data_files(&catalog).await.unwrap();
    assert_eq!(
        files.iter().map(|f| f.data_file_id).collect::<Vec<_>>(),
        vec![merged.get()],
        "the source left no history mirror"
    );
    catalog.close().await.unwrap();
}

/// A merge takes the inlined deletions against its sources with the
/// sources: a removed file leaves no `inline/file_delete` records behind.
#[tokio::test]
async fn a_merge_removes_the_inlined_deletions_against_its_sources() {
    let catalog = open().await;
    let (table, _) = seed_table(&catalog).await;
    let source = register_file(&catalog, table, "source.parquet").await;
    let kept = register_file(&catalog, table, "kept.parquet").await;
    catalog
        .commit(async |tx| {
            tx.inline_file_delete(table, source, &[1, 2]).await?;
            tx.inline_file_delete(table, kept, &[3]).await?;
            Ok(())
        })
        .await
        .unwrap();
    let registered = catalog.materialized().await.unwrap().current_snapshot().id;
    assert_eq!(
        inlined_file_deletes(&catalog, table).await,
        [(source.get(), 1), (source.get(), 2), (kept.get(), 3)]
    );

    catalog
        .commit(async |tx| {
            tx.merge_data_files(
                table,
                &[MergedSource {
                    id: source,
                    path: "source.parquet".to_string(),
                    path_is_relative: true,
                }],
                &[FlushedDataFile {
                    file: parquet_file("merged.parquet", 10, recorded_size()),
                    row_id_start: 0,
                    begin_snapshot: registered,
                    partial_max: None,
                }],
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        inlined_file_deletes(&catalog, table).await,
        [(kept.get(), 3)],
        "only the kept file's deletion remains"
    );
    catalog.close().await.unwrap();
}

/// A parameterless macro implementation of `macro_type`.
fn macro_implementation(sql: &str, macro_type: &str) -> MacroImplementationDef {
    MacroImplementationDef {
        dialect: "duckdb".into(),
        sql: sql.into(),
        macro_type: macro_type.into(),
        parameters: Vec::new(),
    }
}

/// A macro needs at least one implementation.
#[tokio::test]
async fn a_macro_without_implementations_is_rejected() {
    let catalog = open().await;
    let err = catalog
        .commit(async |tx| {
            tx.create_macro(SchemaId::new(0), "m", &[]).await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    assert!(err.to_string().contains("implementation"), "{err}");
    catalog.close().await.unwrap();
}

/// Every implementation of one macro carries the same macro type.
#[tokio::test]
async fn mixed_macro_implementation_types_are_rejected() {
    let catalog = open().await;
    let err = catalog
        .commit(async |tx| {
            tx.create_macro(
                SchemaId::new(0),
                "m",
                &[
                    macro_implementation("1", "scalar"),
                    macro_implementation("SELECT 1", "table"),
                ],
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");
    assert!(err.to_string().contains("macro_type"), "{err}");
    catalog.close().await.unwrap();
}

/// A commit whose only change is a name mapping mints a snapshot and lands
/// the mapping.
#[tokio::test]
async fn a_name_mapping_alone_mints_a_snapshot() {
    let catalog = open().await;
    let (table, column) = seed_table(&catalog).await;
    let seeded = catalog.materialized().await.unwrap().current_snapshot().id;

    let created = Mutex::new(None);
    let mapped_at = catalog
        .commit(async |tx| {
            let mapping = tx
                .create_name_mapping(
                    table,
                    &[crate::catalog::NameMappingDef {
                        column_id: 0,
                        source_name: "alpha".into(),
                        target_field_id: column.get(),
                        parent_column: None,
                        is_partition: false,
                    }],
                )
                .await?;
            *created.lock().unwrap() = Some(mapping);
            Ok(())
        })
        .await
        .unwrap();
    let mapping = created.into_inner().unwrap().unwrap();

    assert!(mapped_at > seeded, "{mapped_at} after {seeded}");
    let head = catalog.materialized().await.unwrap();
    let stored = &head.mappings[&table.get()][&mapping.get()];
    assert_eq!(stored.name_mappings[0].source_name, "alpha");
}

/// A name mapping lands with its entries in order, a file registered
/// through it carries its `mapping_id`, and the record is served at a
/// time-travel target that predates it.
#[tokio::test]
async fn a_name_mapping_lands_and_serves_time_travel() {
    let catalog = open().await;
    let (table, mapping, mapped_at) = seed_mapped_table(&catalog).await;
    let registered = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let file = tx
                .register_data_file_mapped(
                    table,
                    parquet_file("mapped.parquet", 10, recorded_size()),
                    Some(mapping),
                )
                .await?;
            *registered.lock().unwrap() = Some(file);
            Ok(())
        })
        .await
        .unwrap();
    let file = registered.into_inner().unwrap().unwrap();

    let head = catalog.materialized().await.unwrap();
    let stored = &head.mappings[&table.get()][&mapping.get()];
    assert_eq!(stored.map_type, "map_by_name");
    assert_eq!(stored.name_mappings.len(), 3);
    assert_eq!(stored.name_mappings[0].source_name, "payload");
    assert_eq!(stored.name_mappings[1].parent_column, Some(0));
    assert!(stored.name_mappings[2].is_partition);
    assert_eq!(
        head.data_files[&table.get()][&file.get()].mapping_id,
        Some(mapping.get())
    );

    // Unversioned: a view from before the file still serves the mapping.
    let past = catalog.materialized_at(mapped_at).await.unwrap();
    assert_eq!(
        past.mappings[&table.get()][&mapping.get()]
            .name_mappings
            .len(),
        3
    );
    assert!(
        past.data_files
            .get(&table.get())
            .is_none_or(|files| !files.contains_key(&file.get())),
        "the file must not predate its registration"
    );
    catalog.close().await.unwrap();
}

/// A plain registration keeps the shredded-field statistics its column
/// statistics carry, as a rewrite does.
#[tokio::test]
async fn a_registered_file_keeps_its_variant_statistics() {
    let catalog = open().await;
    let table = variant_table(&catalog).await;

    let mut file = parquet_file("data.parquet", 10, recorded_size());
    file.column_stats = vec![variant_column_stats(&["$.b", "$.a"])];
    let registered = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let id = tx.register_data_file(table, file.clone()).await?;
            *registered.lock().unwrap() = Some(id);
            Ok(())
        })
        .await
        .unwrap();
    let registered = registered.into_inner().unwrap().unwrap();

    let rows = crate::ffi_support::dump_file_variant_stats_rows(&catalog)
        .await
        .unwrap();
    let paths: Vec<&str> = rows.iter().map(|row| row.variant_path.as_str()).collect();
    assert_eq!(paths, ["$.b", "$.a"]);
    assert!(rows.iter().all(|row| row.data_file_id == registered.get()
        && row.table_id == table.get()
        && row.column_id == 1));
    catalog.close().await.unwrap();
}

/// A table `t` with one `VARIANT` column `v`.
async fn variant_table(catalog: &Catalog) -> TableId {
    let created = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let table = tx
                .create_table(
                    SchemaId::new(0),
                    "t",
                    &[ColumnDef {
                        name: "v".to_string(),
                        column_type: "VARIANT".to_string(),
                        nulls_allowed: true,
                        ..Default::default()
                    }],
                )
                .await?;
            *created.lock().unwrap() = Some(table);
            Ok(())
        })
        .await
        .unwrap();
    created.into_inner().unwrap().unwrap()
}

/// Column 1's statistics with one shredded `BIGINT` field per path.
fn variant_column_stats(paths: &[&str]) -> FileColumnStats {
    FileColumnStats {
        column_id: ColumnId::new(1),
        column_size_bytes: 64,
        value_count: Some(2),
        null_count: Some(0),
        min_value: None,
        max_value: None,
        contains_nan: None,
        extra_stats: None,
        min_is_exact: None,
        max_is_exact: None,
        variant_stats: paths
            .iter()
            .map(|path| FileVariantStats {
                variant_path: (*path).to_string(),
                shredded_type: "BIGINT".to_string(),
                column_size_bytes: 16,
                value_count: Some(2),
                null_count: Some(0),
                min_value: Some("1".to_string()),
                max_value: Some("9".to_string()),
                contains_nan: Some(false),
                extra_stats: None,
            })
            .collect(),
    }
}

/// A `VARIANT` column's file statistics land with their shredded-field
/// entries in registration order.
#[tokio::test]
async fn a_variant_column_lands_with_its_field_statistics() {
    let catalog = open().await;
    let table = variant_table(&catalog).await;
    let source = register_file(&catalog, table, "data.parquet").await;

    let mut file = parquet_file("rewritten.parquet", 10, recorded_size());
    file.column_stats = vec![variant_column_stats(&["$.b", "$.a"])];
    let rewritten = Mutex::new(None);
    catalog
        .commit(async |tx| {
            let ids = tx
                .rewrite_data_files(
                    table,
                    &[source],
                    &[RewrittenFile {
                        file: file.clone(),
                        row_id_start: None,
                    }],
                )
                .await?;
            *rewritten.lock().unwrap() = Some(ids[0]);
            Ok(())
        })
        .await
        .unwrap();
    let rewritten = rewritten.into_inner().unwrap().unwrap();

    let rows = crate::ffi_support::dump_file_variant_stats_rows(&catalog)
        .await
        .unwrap();
    let paths: Vec<&str> = rows.iter().map(|row| row.variant_path.as_str()).collect();
    assert_eq!(
        paths,
        ["$.b", "$.a"],
        "entries keep the order they were registered in"
    );
    assert!(rows.iter().all(|row| row.data_file_id == rewritten.get()
        && row.table_id == table.get()
        && row.column_id == 1
        && row.shredded_type == "BIGINT"
        && row.min_value.as_deref() == Some("1")));
    catalog.close().await.unwrap();
}

/// A column tag edits the live column record in place: no version
/// transition, no history row.
#[tokio::test]
async fn column_tags_ride_the_column_record_without_a_version_transition() {
    let catalog = open().await;
    let (table, column) = seed_table(&catalog).await;
    let created = catalog.materialized().await.unwrap().current_snapshot().id;

    catalog
        .commit(async |tx| {
            tx.set_column_tag(table, column, "comment", "col comment")
                .await
        })
        .await
        .unwrap();

    let columns = crate::ffi_support::dump_columns(&catalog).await.unwrap();
    let rows: Vec<_> = columns
        .iter()
        .filter(|c| c.table_id == table.get() && c.column_id == column.get())
        .collect();
    assert_eq!(rows.len(), 1, "a tag change must not mint a column version");
    assert_eq!(rows[0].begin_snapshot, created.get());
    assert!(rows[0].end_snapshot.is_none());
    assert_eq!(rows[0].tags.len(), 1);
    assert_eq!(rows[0].tags[0].value, "col comment");
    catalog.close().await.unwrap();
}

/// A column version transition (rename) carries the prior version's tag
/// entries onto the new current record.
#[tokio::test]
async fn column_alter_carries_tags_forward() {
    let catalog = open().await;
    let (table, column) = seed_table(&catalog).await;

    catalog
        .commit(async |tx| tx.set_column_tag(table, column, "comment", "kept").await)
        .await
        .unwrap();
    catalog
        .commit(async |tx| tx.rename_column(table, column, "renamed").await)
        .await
        .unwrap();

    let head = catalog.materialized().await.unwrap();
    let renamed = &head.columns[&table.get()][&column.get()];
    assert_eq!(renamed.column_name, "renamed");
    assert_eq!(renamed.tags.len(), 1);
    assert_eq!(renamed.tags[0].value, "kept");
    catalog.close().await.unwrap();
}

/// A preserved inline row id in DuckLake's transaction-local range was
/// never allocated, so the commit refuses it rather than store it.
#[tokio::test]
async fn an_inline_insert_refuses_a_transaction_local_row_id() {
    let catalog = open().await;
    let (table, _) = seed_table(&catalog).await;
    let chunk = bigint_chunk(&[7]);

    let err = catalog
        .commit(async |tx| {
            tx.inline_insert_at(table, &chunk, 1_000_000_000_000_000_000)
                .await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Constraint(_)), "{err}");

    let head = catalog.materialized().await.unwrap();
    let stats = head.table_stats(table).unwrap();
    assert_eq!(stats.next_row_id, 0, "a refused insert moves no counter");
    catalog.close().await.unwrap();
}
