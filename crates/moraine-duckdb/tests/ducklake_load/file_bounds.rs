//! A query's pushed-down filters reaching the catalog's file bound index.
//!
//! Every fixture turns data inlining off: bounds are recorded per data
//! file, so a table whose rows are inlined has none to prune by.
//!
//! The excluded counts are exact and doubled, because reading one table's
//! file list opens two pruned scans — the data file records and the
//! statistics rows the filters name.

use crate::helpers::*;

/// A filter one file's bounds hold excludes the files that cannot match it,
/// and the query still answers with every row that does.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_selective_filter_excludes_the_files_its_bounds_rule_out() {
    let output = pruning_session(
        "selective-filter",
        "SELECT 'rows', count(*), sum(a) FROM lake.main.t WHERE a BETWEEN 22 AND 24;
         SELECT 'pruned', excluded();",
    );

    assert!(
        has_line(&output, "rows,3,69"),
        "the matching rows are every one of them:\n{output}"
    );
    // Two files lie below the range and one above it.
    assert!(
        has_line(&output, "pruned,6"),
        "the files the bounds rule out were still read:\n{output}"
    );
}

/// A filter every file's bounds overlap excludes none of them.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_range_no_file_falls_outside_excludes_nothing() {
    let output = pruning_session(
        "unpruned-filter",
        "SELECT 'rows', count(*) FROM lake.main.t WHERE a >= 0;
         SELECT 'kept', excluded();",
    );

    assert!(has_line(&output, "rows,40"), "every row is read:\n{output}");
    assert!(
        has_line(&output, "kept,0"),
        "a range nothing falls outside excluded a file:\n{output}"
    );
}

/// A filter the derivation cannot read, and one spanning an `IN` list's
/// constants, exclude no file — and both answer with every matching row.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_filter_the_bounds_cannot_read_excludes_no_file() {
    let output = pruning_session(
        "unreadable-filter",
        "SELECT 'modulo', count(*) FROM lake.main.t WHERE a % 10 = 5;
         SELECT 'modulo-kept', excluded();
         SELECT 'in', count(*) FROM lake.main.t WHERE a IN (5, 35);
         SELECT 'in-kept', excluded();",
    );

    assert!(
        has_line(&output, "modulo,4"),
        "a predicate the bounds cannot express dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "modulo-kept,0"),
        "a predicate the bounds cannot express excluded a file:\n{output}"
    );
    assert!(
        has_line(&output, "in,2"),
        "an IN list dropped a row:\n{output}"
    );
    // The range spans 5 to 35, which every file's bounds meet.
    assert!(
        has_line(&output, "in-kept,0"),
        "an IN list excluded a file between its constants:\n{output}"
    );
}

/// Two columns' ranges hold together: what the second excludes adds to what
/// the first left, and the rows both admit are still read.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn two_columns_ranges_hold_together() {
    let output = pruning_session(
        "two-column-ranges",
        "SELECT 'first', count(*) FROM lake.main.t WHERE a > 15;
         SELECT 'first-pruned', excluded();
         SELECT 'both', count(*) FROM lake.main.t WHERE a > 15 AND b < 5;
         SELECT 'both-pruned', excluded();",
    );

    // Only the first file lies below `a > 15`, while `b` is `a % 20`, so the
    // second and fourth hold no `b` below 5.
    assert!(
        has_line(&output, "first,24"),
        "one column's filter dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "first-pruned,2"),
        "one column's range excluded the wrong files:\n{output}"
    );
    assert!(
        has_line(&output, "both,5"),
        "the rows both ranges admit were dropped:\n{output}"
    );
    assert!(
        has_line(&output, "both-pruned,6"),
        "the second column's range excluded no further file:\n{output}"
    );
}

/// Text bounds prune like any other: DuckLake records them exact, so a
/// range over them keys and the files outside it are excluded.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_text_filter_prunes_on_its_recorded_bounds() {
    let output = pruning_session(
        "text-filter",
        "SELECT 'one', count(*) FROM lake.main.t WHERE label = 'row35';
         SELECT 'one-pruned', excluded();
         SELECT 'range', count(*) FROM lake.main.t WHERE label >= 'row35' AND label < 'row4';
         SELECT 'range-pruned', excluded();",
    );

    assert!(
        has_line(&output, "one,1"),
        "an equality on text dropped its row:\n{output}"
    );
    assert!(
        has_line(&output, "one-pruned,4"),
        "a text equality excluded the wrong files:\n{output}"
    );
    // 'row35' through 'row39' sort below 'row4'.
    assert!(
        has_line(&output, "range,5"),
        "a text range dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "range-pruned,4"),
        "a text range excluded the wrong files:\n{output}"
    );
}

/// A file's bounds do not change, so pruning a scan at an older snapshot
/// drops no row that snapshot held.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_historical_scan_prunes_only_the_files_its_snapshot_held() {
    let output = pruning_session(
        "historical-pruning",
        // The totals pin the versions, so a different numbering fails here
        // rather than letting the pruned counts pass for the wrong reason.
        "SELECT 'total-before', count(*) FROM lake.main.t AT (VERSION => 3);
         SELECT 'before', count(*) FROM lake.main.t AT (VERSION => 3) WHERE a BETWEEN 22 AND 24;
         SELECT 'total-after', count(*) FROM lake.main.t AT (VERSION => 4);
         SELECT 'after', count(*) FROM lake.main.t AT (VERSION => 4) WHERE a BETWEEN 22 AND 24;",
    );

    assert!(
        has_line(&output, "total-before,20"),
        "the snapshot before the third file held other rows:\n{output}"
    );
    assert!(
        has_line(&output, "before,0"),
        "a snapshot before the third file read its rows:\n{output}"
    );
    assert!(
        has_line(&output, "total-after,30"),
        "the snapshot holding the third file held other rows:\n{output}"
    );
    assert!(
        has_line(&output, "after,3"),
        "a snapshot holding the third file lost its rows:\n{output}"
    );
}

/// Runs `sql` over four files of ten rows each, one commit apiece so each
/// lands its own bounds: `a` spans `0..=9`, `10..=19`, `20..=29` and
/// `30..=39`, `b` is `a % 20`, and `label` is `a` as text.
///
/// `excluded()` is a macro for the files excluded since the statement
/// before it, so each case reads its own pruning rather than a running
/// total.
fn pruning_session(name: &str, sql: &str) -> String {
    let directory = TempDir::new(name);
    let data = TempDir::new(&format!("{name}-data"));
    let inserts = (0..4)
        .map(|file: u64| {
            let low = file * 10;
            format!(
                "INSERT INTO lake.main.t SELECT i, i % 20, 'row' || i FROM range({low}, {}) r(i);",
                low + 10
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let tally = "(SELECT files_excluded FROM moraine_cache_tally('lake'))";
    let sql = sql.replace(
        "excluded();",
        &format!("{tally} - getvariable('seen');\nSET VARIABLE seen = {tally};"),
    );
    run_ducklake_sql_with_options(
        directory.path(),
        data.path(),
        // Bounds are recorded per data file, so inlined rows have none.
        ", DATA_INLINING_ROW_LIMIT 0",
        &format!(
            "CREATE TABLE lake.main.t (a BIGINT, b BIGINT, label VARCHAR);\n{inserts}\n\
             SET VARIABLE seen = {tally};\n{sql}"
        ),
    )
}
