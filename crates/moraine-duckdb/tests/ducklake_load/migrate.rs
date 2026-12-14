//! `moraine_migrate`: the operator's SQL surface for a structural format
//! migration.
//!
//! Every other function here runs against an attached catalog. This one
//! must not, and that is the property under test: a store below the
//! binary's format floor, or one an interrupted run left carrying a
//! migration marker, is refused by ATTACH — that refusal is what keeps
//! readers off a keyspace in motion. So the stores the verb exists to
//! repair are exactly the ones no session can attach, and a surface
//! reachable only through an attached catalog would be reachable only for
//! stores that never needed it.

use crate::helpers::*;

/// The verb reaches a store no session has attached, reports what it did,
/// and re-runs as a no-op for a freshly created store.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged extension"]
fn migrate_reaches_a_store_without_attaching_it() {
    let store = TempDir::new("migrate-store");
    let data = TempDir::new("migrate-data");

    // Create the store through an ordinary attach, then leave it alone.
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT);",
    );

    let sql = format!(
        "SELECT from_format, to_format, resumed, units_run FROM moraine_migrate('{}');",
        store.path().display()
    );
    let first = assert_session_ok(run_unattached(&sql), "migrate", &sql);
    let rows = csv_rows(&first);
    assert_eq!(
        rows,
        vec![vec![
            "16".to_string(),
            "16".to_string(),
            "false".to_string(),
            String::new(),
        ]],
        "a store already at the newest format reports it and rewrites nothing"
    );

    // Running it again changes nothing: there is no marker to resume and
    // the format is already the target.
    let second = assert_session_ok(run_unattached(&sql), "migrate re-run", &sql);
    assert_eq!(csv_rows(&second), rows, "the verb is idempotent");

    // The store is still perfectly attachable afterwards.
    let after = run_ducklake_sql(
        store.path(),
        data.path(),
        "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake';",
    );
    assert!(
        after.contains('t'),
        "migrate left the store attachable: {after}"
    );
}

/// The migration commits through its own writer, so running it inside an
/// explicit transaction would deadlock against the caller's. It refuses
/// instead, the way maintenance does.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged extension"]
fn migrate_refuses_an_explicit_transaction() {
    let store = TempDir::new("migrate-txn-store");
    let data = TempDir::new("migrate-txn-data");
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT);",
    );

    let output = run_unattached(&format!(
        "BEGIN; SELECT * FROM moraine_migrate('{}');",
        store.path().display()
    ));
    let combined = combined_output(&output);
    assert!(
        combined.contains("cannot run inside an explicit transaction"),
        "expected the transaction refusal, got: {combined}"
    );
}

/// A lake whose log lives on its own store is migrated only by a call that
/// names it, and the refusal names the store the catalog records.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged extension"]
fn migrate_needs_the_log_store_the_catalog_records() {
    let store = TempDir::new("migrate-wal-store");
    let data = TempDir::new("migrate-wal-data");
    let log = TempDir::new("migrate-wal-log");

    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT);",
    );
    let moved = format!(
        "SELECT moved FROM moraine_move_wal('{}', wal_path => '{}');",
        store.path().display(),
        log.path().display()
    );
    assert_eq!(
        csv_rows(&assert_session_ok(
            run_unattached(&moved),
            "move_wal",
            &moved
        )),
        vec![vec!["true".to_string()]]
    );

    let bare = format!(
        "SELECT to_format FROM moraine_migrate('{}');",
        store.path().display()
    );
    let refused = run_unattached(&bare);
    assert!(
        !refused.status.success(),
        "a migration omitting the log store must be refused"
    );
    let text = combined_output(&refused);
    assert!(
        text.contains("write-ahead log") && text.contains(&log.path().display().to_string()),
        "the refusal names the log store the catalog records, got: {text}"
    );

    let named = format!(
        "SELECT to_format FROM moraine_migrate('{}', wal_path => '{}');",
        store.path().display(),
        log.path().display()
    );
    assert_eq!(
        csv_rows(&assert_session_ok(
            run_unattached(&named),
            "migrate naming the log store",
            &named
        )),
        vec![vec!["16".to_string()]]
    );
}
