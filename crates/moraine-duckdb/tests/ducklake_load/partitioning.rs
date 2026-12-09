use crate::helpers::*;

/// Partitioning end to end: `SET PARTITIONED BY` lands a spec through
/// the staged-row path, inserted files carry the spec id and their
/// partition values, DuckLake's planner prunes by the served values,
/// repartitioning ends the old spec while files keep the spec they
/// were written under, and `RESET PARTITIONED BY` clears it.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn ducklake_partitioning_specs_values_and_pruning() {
    let dir = TempDir::new("partition-store");
    let data_dir = TempDir::new("partition-data");
    let (store, data) = (dir.path(), data_dir.path());

    run_ducklake_sql(
        store,
        data,
        "CREATE TABLE lake.main.events(part_key INTEGER, ts TIMESTAMP, v VARCHAR);",
    );
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.events SET PARTITIONED BY (part_key);",
    );

    // 100 rows exceeds the inlining limit, so this lands as real
    // Parquet, split by partition value.
    run_ducklake_sql(
        store,
        data,
        "INSERT INTO lake.main.events \
         SELECT i % 2, TIMESTAMP '2024-06-01 00:00:00', concat('v', i) FROM range(100) t(i);",
    );

    // One live spec with one identity column on part_key (field id 1).
    let live_specs = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_partition_info WHERE end_snapshot IS NULL;",
    );
    assert_eq!(csv_rows(&live_specs), vec![vec!["1".to_string()]]);
    let spec_columns = run_standalone_sql(
        store,
        "SELECT partition_key_index, column_id FROM m.ducklake_partition_column;",
    );
    assert_eq!(
        csv_rows(&spec_columns),
        vec![vec!["0".to_string(), "1".to_string()]]
    );

    // Every live file names the spec and carries one value per spec
    // column; two distinct partition values exist.
    let files = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_data_file \
         WHERE end_snapshot IS NULL AND partition_id IS NOT NULL;",
    );
    let file_count: u64 = csv_rows(&files)[0][0].parse().expect("file count");
    assert!(
        file_count >= 2,
        "expected at least one file per partition value, got {file_count}"
    );
    let values = run_standalone_sql(
        store,
        "SELECT count(DISTINCT partition_value) FROM m.ducklake_file_partition_value;",
    );
    assert_eq!(csv_rows(&values), vec![vec!["2".to_string()]]);

    // DuckLake's planner prunes by the served values.
    let plan = run_ducklake_sql(
        store,
        data,
        "EXPLAIN ANALYZE SELECT count(*) FROM lake.main.events WHERE part_key = 1;",
    );
    assert!(plan.contains("Total Files Read: 1"), "not pruned:\n{plan}");

    // Repartition: the old spec ends, files keep the spec they were
    // written under.
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.events SET PARTITIONED BY (year(ts));",
    );
    let ended = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_partition_info WHERE end_snapshot IS NOT NULL;",
    );
    assert_eq!(csv_rows(&ended), vec![vec!["1".to_string()]]);
    let stale_files = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_data_file \
         WHERE end_snapshot IS NULL AND partition_id IS NOT NULL;",
    );
    assert_eq!(
        csv_rows(&stale_files)[0][0].parse::<u64>().expect("count"),
        file_count
    );

    // Clear: DuckLake writes RESET PARTITIONED BY as a set-to-empty —
    // the old spec ends and a new spec with zero columns lands live.
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.events RESET PARTITIONED BY;",
    );
    let cleared = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_partition_info WHERE end_snapshot IS NULL;",
    );
    assert_eq!(csv_rows(&cleared), vec![vec!["1".to_string()]]);
    let cleared_columns = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_partition_column pc \
         JOIN m.ducklake_partition_info pi USING (partition_id) \
         WHERE pi.end_snapshot IS NULL;",
    );
    assert_eq!(csv_rows(&cleared_columns), vec![vec!["0".to_string()]]);

    // Time travel still reads data written under the first spec
    // (snapshots: 1 = CREATE, 2 = SET PARTITIONED BY, 3 = INSERT).
    let travel = csv_rows(&run_ducklake_sql(
        store,
        data,
        "SELECT count(*) FROM lake.main.events AT (VERSION => 3);",
    ));
    assert_eq!(travel, vec![vec!["100".to_string()]]);
}

/// The schema-evolution boundary around a partitioned or sorted column.
/// Dropping one is refused by DuckLake's own binder, before anything
/// reaches the catalog. Rename is allowed, and a partition spec survives
/// it untouched because it references its column by field id, never by
/// name. A sort spec names its column inside a verbatim expression
/// string, so a rename commits a *new* sort-spec version carrying the
/// rewritten text and leaves the old one in history — which is why a
/// stale live sort expression never arises for moraine to serve.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn ducklake_partitioned_and_sorted_columns_resist_drop_but_allow_rename() {
    let dir = TempDir::new("evolve-store");
    let data_dir = TempDir::new("evolve-data");
    let (store, data) = (dir.path(), data_dir.path());

    run_ducklake_sql(
        store,
        data,
        "CREATE TABLE lake.main.p (region VARCHAR, v INTEGER);",
    );
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.p SET PARTITIONED BY (region);",
    );
    run_ducklake_sql(store, data, "INSERT INTO lake.main.p VALUES ('EU', 1);");

    // Dropping the partitioned column is refused, and the message says why.
    let err =
        run_ducklake_sql_expect_err(store, data, "ALTER TABLE lake.main.p DROP COLUMN region;");
    assert!(
        err.contains("partitioned by this column"),
        "expected DuckLake's partitioned-column drop refusal, got:\n{err}"
    );

    // Rename is allowed, and the spec still resolves to the same field id.
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.p RENAME COLUMN region TO reg;",
    );
    assert_eq!(
        csv_rows(&run_standalone_sql(
            store,
            "SELECT pc.column_id, c.column_name \
             FROM m.ducklake_partition_column pc \
             JOIN m.ducklake_column c ON c.column_id = pc.column_id \
             WHERE c.end_snapshot IS NULL AND c.table_id = pc.table_id;",
        )),
        vec![vec!["1".to_string(), "reg".to_string()]],
        "a partition spec must survive a rename by field id"
    );
    assert_eq!(
        csv_rows(&run_ducklake_sql(
            store,
            data,
            "SELECT count(*) FROM lake.main.p;",
        )),
        vec![vec!["1".to_string()]]
    );

    // A type change on the partitioned column is allowed too — only the
    // drop is refused.
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.p ALTER COLUMN reg SET DATA TYPE VARCHAR;",
    );

    // The sorted case: drop refused likewise, rename rewrites the
    // expression into a new spec version rather than leaving a stale one.
    run_ducklake_sql(
        store,
        data,
        "CREATE TABLE lake.main.s (a VARCHAR, b INTEGER);",
    );
    run_ducklake_sql(store, data, "ALTER TABLE lake.main.s SET SORTED BY (a);");
    run_ducklake_sql(store, data, "INSERT INTO lake.main.s VALUES ('x', 1);");

    let err = run_ducklake_sql_expect_err(store, data, "ALTER TABLE lake.main.s DROP COLUMN a;");
    assert!(
        err.contains("sorted by this column"),
        "expected DuckLake's sorted-column drop refusal, got:\n{err}"
    );

    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.s RENAME COLUMN a TO a2;",
    );
    assert_eq!(
        csv_rows(&run_standalone_sql(
            store,
            "SELECT expression FROM m.ducklake_sort_expression ORDER BY expression;",
        )),
        vec![vec!["a".to_string()], vec!["a2".to_string()]],
        "the rename must add a rewritten expression, keeping the old in history"
    );
}

/// Sorting end to end: `SET SORTED BY` lands a spec whose expression,
/// direction, and null order are stored verbatim; inserts under a
/// live spec succeed (DuckLake's writer sorts — moraine only serves
/// the spec); changing the spec ends the old one; `RESET SORTED BY`
/// clears it; and dropping a table with historical sort specs is
/// clean.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn ducklake_sort_specs_round_trip_and_reset() {
    let dir = TempDir::new("sort-store");
    let data_dir = TempDir::new("sort-data");
    let (store, data) = (dir.path(), data_dir.path());

    run_ducklake_sql(
        store,
        data,
        "CREATE TABLE lake.main.items(k INTEGER, v VARCHAR);",
    );
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.items SET SORTED BY (v DESC NULLS FIRST);",
    );

    // Direction and null order stored verbatim.
    let expressions = run_standalone_sql(
        store,
        "SELECT sort_key_index, sort_direction, null_order FROM m.ducklake_sort_expression;",
    );
    assert_eq!(
        csv_rows(&expressions),
        vec![vec![
            "0".to_string(),
            "DESC".to_string(),
            "NULLS_FIRST".to_string()
        ]]
    );

    // Inserts under a live spec succeed.
    run_ducklake_sql(
        store,
        data,
        "INSERT INTO lake.main.items SELECT i, concat('v', i % 7) FROM range(100) t(i);",
    );
    let count = csv_rows(&run_ducklake_sql(
        store,
        data,
        "SELECT count(*) FROM lake.main.items;",
    ));
    assert_eq!(count, vec![vec!["100".to_string()]]);

    // Change ends the old spec; reset ends the replacement.
    run_ducklake_sql(
        store,
        data,
        "ALTER TABLE lake.main.items SET SORTED BY (k ASC);",
    );
    run_ducklake_sql(store, data, "ALTER TABLE lake.main.items RESET SORTED BY;");
    let live = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_sort_info WHERE end_snapshot IS NULL;",
    );
    assert_eq!(csv_rows(&live), vec![vec!["0".to_string()]]);
    let ended = run_standalone_sql(
        store,
        "SELECT count(*) FROM m.ducklake_sort_info WHERE end_snapshot IS NOT NULL;",
    );
    assert_eq!(csv_rows(&ended), vec![vec!["2".to_string()]]);

    // DROP TABLE with historical sort specs is clean.
    run_ducklake_sql(store, data, "DROP TABLE lake.main.items;");
}

/// A sort order set and inserted under in one session sorts the insert.
/// The alteration advances the schema version, so DuckLake plans the
/// insert from a table entry that carries the order rather than from the
/// one it cached before the `ALTER`.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn ducklake_sort_order_applies_to_an_insert_in_the_same_session() {
    let dir = TempDir::new("sort-session-store");
    let data_dir = TempDir::new("sort-session-data");
    let (store, data) = (dir.path(), data_dir.path());

    // Three row groups' worth of rows whose sort column is scattered, so
    // an unsorted file's every row group spans the whole range.
    run_ducklake_sql(
        store,
        data,
        "CREATE TABLE lake.main.items(k INTEGER, v INTEGER); \
         ALTER TABLE lake.main.items SET SORTED BY (k); \
         INSERT INTO lake.main.items \
         SELECT (hash(i) % 1000)::INTEGER, i FROM range(300000) t(i);",
    );

    let versions = run_standalone_sql(
        store,
        "SELECT schema_version FROM m.ducklake_snapshot ORDER BY snapshot_id;",
    );
    let versions: Vec<u64> = csv_rows(&versions)
        .iter()
        .map(|row| row[0].parse().expect("schema version"))
        .collect();
    assert_eq!(
        versions,
        vec![0, 1, 2, 2],
        "the sort change advances the schema version and the insert keeps it"
    );

    for file in parquet_files_under(data) {
        let bounds = run_unattached(&format!(
            "SELECT stats_min, stats_max FROM parquet_metadata('{}') \
             WHERE path_in_schema = 'k' ORDER BY row_group_id;",
            file.display()
        ));
        let bounds = assert_session_ok(bounds, "parquet_metadata", "row group bounds");
        let bounds: Vec<(i64, i64)> = csv_rows(&bounds)
            .iter()
            .map(|row| {
                (
                    row[0].parse().expect("stats_min"),
                    row[1].parse().expect("stats_max"),
                )
            })
            .collect();
        assert!(
            bounds.len() >= 2,
            "expected several row groups, got {bounds:?}"
        );
        for pair in bounds.windows(2) {
            assert!(
                pair[0].1 <= pair[1].0,
                "row groups overlap on the sort column: {bounds:?}"
            );
        }
    }
}

/// Bucket equality pruning survives the typed file-list path.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn bucket_file_lists_prune_before_opening_parquet() {
    let store = TempDir::new("typed-bucket-files");
    let data = TempDir::new("typed-bucket-data");
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CALL lake.set_option('data_inlining_row_limit', 0);
         CREATE TABLE lake.main.items(id BIGINT);
         ALTER TABLE lake.main.items SET PARTITIONED BY (bucket(8, id));
         INSERT INTO lake.main.items SELECT range FROM range(1000);",
    );
    let plan = run_ducklake_sql(
        store.path(),
        data.path(),
        "EXPLAIN ANALYZE SELECT id FROM lake.main.items WHERE id = 500;",
    );
    assert!(plan.contains("Total Files Read: 1"), "not pruned:\n{plan}");
    assert_eq!(
        csv_rows(&run_ducklake_sql(
            store.path(),
            data.path(),
            "SELECT id FROM lake.main.items WHERE id = 500;"
        )),
        vec![vec!["500"]]
    );
}
