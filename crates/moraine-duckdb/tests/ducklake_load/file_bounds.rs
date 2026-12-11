//! A query's pushed-down filters reaching the catalog's file bound index.
//!
//! Every fixture turns data inlining off: bounds are recorded per data
//! file, so a table whose rows are inlined has none to prune by.
//!
//! The admitted counts are exact and doubled, because reading one table's
//! file list opens two pruned scans — the data file records and the
//! statistics rows the filters name — and each admits the same files. A
//! filter that narrows nothing at all admits none rather than every file:
//! there is no range to read, so no scan is narrowed to count.

use crate::helpers::*;

/// A filter one file's bounds hold reads that file alone, and the query
/// still answers with every row that matches.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_selective_filter_reads_only_the_files_its_bounds_admit() {
    let output = pruning_session(
        "selective-filter",
        "SELECT 'rows', count(*), sum(a) FROM lake.main.t WHERE a BETWEEN 22 AND 24;
         SELECT 'pruned', admitted();",
    );

    assert!(
        has_line(&output, "rows,3,69"),
        "the matching rows are every one of them:\n{output}"
    );
    // Only the 20..29 file can hold a row between 22 and 24.
    assert!(
        has_line(&output, "pruned,2"),
        "the files the bounds rule out were still read:\n{output}"
    );
}

/// A filter every file's bounds overlap admits all of them. The bound is
/// inside the lowest file rather than at its floor: a range the table's own
/// statistics prove total is elided before any filter is pushed down.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_range_no_file_falls_outside_admits_every_file() {
    let output = pruning_session(
        "unpruned-filter",
        "SELECT 'rows', count(*) FROM lake.main.t WHERE a >= 5;
         SELECT 'kept', admitted();",
    );

    assert!(
        has_line(&output, "rows,35"),
        "every matching row is read:\n{output}"
    );
    assert!(
        has_line(&output, "kept,8"),
        "a range nothing falls outside ruled a file out:\n{output}"
    );
}

/// A filter the derivation cannot read narrows nothing at all, and one
/// spanning an `IN` list's constants admits every file — and both answer
/// with every matching row.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_filter_the_bounds_cannot_read_prunes_no_file() {
    let output = pruning_session(
        "unreadable-filter",
        "SELECT 'modulo', count(*) FROM lake.main.t WHERE a % 10 = 5;
         SELECT 'modulo-kept', admitted();
         SELECT 'in', count(*) FROM lake.main.t WHERE a IN (5, 35);
         SELECT 'in-kept', admitted();",
    );

    assert!(
        has_line(&output, "modulo,4"),
        "a predicate the bounds cannot express dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "modulo-kept,0"),
        "a predicate the bounds cannot express narrowed a scan:\n{output}"
    );
    assert!(
        has_line(&output, "in,2"),
        "an IN list dropped a row:\n{output}"
    );
    // The range spans 5 to 35, which every file's bounds meet.
    assert!(
        has_line(&output, "in-kept,8"),
        "an IN list ruled out a file between its constants:\n{output}"
    );
}

/// Two columns' ranges hold together: the second narrows what the first
/// left, and the rows both admit are still read.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn two_columns_ranges_hold_together() {
    let output = pruning_session(
        "two-column-ranges",
        "SELECT 'first', count(*) FROM lake.main.t WHERE a > 15;
         SELECT 'first-pruned', admitted();
         SELECT 'both', count(*) FROM lake.main.t WHERE a > 15 AND b < 5;
         SELECT 'both-pruned', admitted();",
    );

    // Only the first file lies below `a > 15`, while `b` is `a % 20`, so the
    // second and fourth hold no `b` below 5.
    assert!(
        has_line(&output, "first,24"),
        "one column's filter dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "first-pruned,6"),
        "one column's range admitted the wrong files:\n{output}"
    );
    assert!(
        has_line(&output, "both,5"),
        "the rows both ranges admit were dropped:\n{output}"
    );
    assert!(
        has_line(&output, "both-pruned,2"),
        "the second column's range narrowed no further:\n{output}"
    );
}

/// Text bounds prune like any other: DuckLake records them exact, so a
/// range over them keys and only the files it admits are read. The bounds
/// order lexically, so `row35` sits inside `row0`..`row9` as well as
/// `row30`..`row39`.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_text_filter_prunes_on_its_recorded_bounds() {
    let output = pruning_session(
        "text-filter",
        "SELECT 'one', count(*) FROM lake.main.t WHERE label = 'row35';
         SELECT 'one-pruned', admitted();
         SELECT 'range', count(*) FROM lake.main.t WHERE label >= 'row35' AND label < 'row4';
         SELECT 'range-pruned', admitted();",
    );

    assert!(
        has_line(&output, "one,1"),
        "an equality on text dropped its row:\n{output}"
    );
    assert!(
        has_line(&output, "one-pruned,4"),
        "a text equality admitted the wrong files:\n{output}"
    );
    // 'row35' through 'row39' sort below 'row4'.
    assert!(
        has_line(&output, "range,5"),
        "a text range dropped a row:\n{output}"
    );
    assert!(
        has_line(&output, "range-pruned,4"),
        "a text range admitted the wrong files:\n{output}"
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
/// `admitted()` is a macro for the files admitted since the statement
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
    let tally = "(SELECT files_admitted FROM moraine_cache_tally('lake'))";
    let sql = sql.replace(
        "admitted();",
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
