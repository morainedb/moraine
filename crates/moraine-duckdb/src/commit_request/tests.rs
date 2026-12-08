use std::{
    ffi::c_void,
    ptr,
    sync::atomic::{AtomicUsize, Ordering},
};

use moraine::OptionScope;

use super::*;
use crate::{
    abi::moraine_detach,
    error::codes,
    test_support::{
        StrArena, TempDir, attach_ok, attach_with_data_path, attached, bool_cell, null_cell,
        u64_cell,
    },
};

/// The error's message, or an empty string when the call wrote none.
fn message(err: &MoraineError) -> String {
    if err.message.is_null() {
        return String::new();
    }
    // SAFETY: a failed call wrote a NUL-terminated message.
    unsafe { std::ffi::CStr::from_ptr(err.message) }
        .to_string_lossy()
        .into_owned()
}

fn new_request() -> *mut MoraineCommitRequestHandle {
    let mut request: *mut MoraineCommitRequestHandle = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: valid local output slots.
    let code = unsafe { moraine_commit_request_new(&raw mut request, &raw mut err) };
    assert_eq!(code, codes::OK);
    request
}

fn add(request: *mut MoraineCommitRequestHandle, kind: i32, cells: &[MoraineCell]) -> i32 {
    let mut err = MoraineError::default();
    // SAFETY: `request` is live; `cells` is a valid slice for the call.
    unsafe { moraine_commit_request_add(request, kind, cells.as_ptr(), cells.len(), &raw mut err) }
}

fn add_detail(request: *mut MoraineCommitRequestHandle, kind: i32, cells: &[MoraineCell]) -> i32 {
    let mut err = MoraineError::default();
    // SAFETY: as `add`.
    unsafe {
        moraine_commit_request_add_detail(request, kind, cells.as_ptr(), cells.len(), &raw mut err)
    }
}

fn submit(
    handle: *mut MoraineCatalogHandle,
    request: *mut MoraineCommitRequestHandle,
    baseline: u64,
) -> (i32, MoraineCommitReceipt, MoraineError) {
    let mut receipt = MoraineCommitReceipt::default();
    let mut err = MoraineError::default();
    // SAFETY: both handles are live; outputs are valid local slots.
    let code = unsafe {
        moraine_commit_request_submit(
            handle,
            request,
            baseline,
            &raw mut receipt,
            None,
            ptr::null_mut(),
            &raw mut err,
        )
    };
    (code, receipt, err)
}

/// The head snapshot id, through a no-op verb commit.
fn head(handle: *mut MoraineCatalogHandle) -> u64 {
    let handle_ref = attached(handle);
    handle_ref
        .block_on(async { handle_ref.catalog.writer()?.commit(async |_| Ok(())).await })
        .unwrap()
        .get()
}

/// Commits `sales.orders(id BIGINT)` through a request; the table's id.
fn seed_table(handle: *mut MoraineCatalogHandle, arena: &mut StrArena) -> u64 {
    let seed = new_request();
    assert_eq!(add(seed, 0, &[u64_cell(1), arena.cell("sales")]), codes::OK);
    let mut cells = vec![u64_cell(2)];
    cells.extend(created(1));
    cells.push(arena.cell("orders"));
    assert_eq!(add(seed, 2, &cells), codes::OK);
    let column = [
        arena.cell("id"),
        arena.cell("BIGINT"),
        bool_cell(true),
        null_cell(),
        u64_cell(0),
    ];
    assert_eq!(add_detail(seed, 0, &column), codes::OK);
    let (code, mut receipt, err) = submit(handle, seed, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let table_id = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) }
        .iter()
        .find(|entry| entry.kind == 1)
        .map(|entry| entry.id)
        .expect("table id");
    // SAFETY: freed once each.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(seed);
    }
    table_id
}

/// Adds one nullable BIGINT column detail to the operation added last.
fn add_bigint_column(request: *mut MoraineCommitRequestHandle, arena: &mut StrArena, name: &str) {
    let column = [
        arena.cell(name),
        arena.cell("BIGINT"),
        bool_cell(true),
        null_cell(),
        u64_cell(0),
    ];
    assert_eq!(add_detail(request, 0, &column), codes::OK);
}

fn existing(id: u64) -> [MoraineCell; 2] {
    [u64_cell(0), u64_cell(id)]
}

fn created(placeholder: u64) -> [MoraineCell; 2] {
    [u64_cell(1), u64_cell(placeholder)]
}

/// Operations and details build one request whose receipt maps every
/// placeholder, and the committed catalog holds the result.
#[test]
fn a_request_creates_a_table_with_a_file_and_reports_ids() {
    let lake = TempDir::new("commit-request-create");
    let handle = attach_ok(lake.path());
    let baseline = head(handle);
    let mut arena = StrArena::new();
    let request = new_request();

    assert_eq!(
        add(request, 0, &[u64_cell(1), arena.cell("sales")]),
        codes::OK
    );
    let mut cells = vec![u64_cell(2)];
    cells.extend(created(1));
    cells.push(arena.cell("orders"));
    assert_eq!(add(request, 2, &cells), codes::OK);
    for name in ["id", "amount"] {
        let column = [
            arena.cell(name),
            arena.cell("BIGINT"),
            bool_cell(true),
            null_cell(),
            u64_cell(0),
        ];
        assert_eq!(add_detail(request, 0, &column), codes::OK);
    }
    let mut cells = vec![u64_cell(3)];
    cells.extend(created(2));
    cells.extend([
        arena.cell("orders-1.parquet"),
        bool_cell(true),
        arena.cell("parquet"),
        u64_cell(10),
        u64_cell(1_000),
        u64_cell(100),
        null_cell(),
    ]);
    assert_eq!(add(request, 19, &cells), codes::OK);
    let mut cells = Vec::new();
    cells.extend(created(2));
    cells.extend([u64_cell(10), u64_cell(1_000)]);
    assert_eq!(add(request, 23, &cells), codes::OK);
    let mut cells = Vec::new();
    cells.extend(created(2));
    cells.extend([u64_cell(2), u64_cell(2), u64_cell(0)]);
    for _ in 0..2 {
        cells.extend([
            bool_cell(false),
            null_cell(),
            arena.cell("1"),
            arena.cell("10"),
            null_cell(),
            bool_cell(true),
            bool_cell(true),
        ]);
    }
    assert_eq!(add(request, 24, &cells), codes::OK);

    let (code, receipt, err) = submit(handle, request, baseline);
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert!(receipt.has_snapshot);
    assert_eq!(receipt.snapshot_id, baseline + 1);
    // SAFETY: the receipt's arrays were written by the submit above.
    let created_ids = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) };
    assert_eq!(created_ids.len(), 3);
    let table = created_ids
        .iter()
        .find(|entry| entry.placeholder == 2)
        .expect("table placeholder");
    assert_eq!(table.kind, 1);
    assert_eq!(table.columns_len, 2);
    let table_id = moraine::TableId::new(table.id);

    let handle_ref = attached(handle);
    handle_ref
        .block_on(async {
            handle_ref
                .catalog
                .writer()?
                .commit(async |tx| {
                    assert_eq!(tx.data_files_of(table_id).await?.len(), 1);
                    assert_eq!(
                        tx.table_by_id(table_id).await?.map(|info| info.name),
                        Some("orders".to_string())
                    );
                    Ok(())
                })
                .await
        })
        .unwrap();

    let mut receipt = receipt;
    // SAFETY: freed exactly once; request freed exactly once; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// A conflicting commit above the baseline surfaces as the conflict code,
/// and the same request can be re-submitted at a fresh baseline.
#[test]
fn a_conflict_above_the_baseline_is_reported_and_resubmittable() {
    let lake = TempDir::new("commit-request-conflict");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();

    let seed = new_request();
    assert_eq!(add(seed, 0, &[u64_cell(1), arena.cell("sales")]), codes::OK);
    let mut cells = vec![u64_cell(2)];
    cells.extend(created(1));
    cells.push(arena.cell("orders"));
    assert_eq!(add(seed, 2, &cells), codes::OK);
    assert_eq!(
        add_detail(
            seed,
            0,
            &[
                arena.cell("id"),
                arena.cell("BIGINT"),
                bool_cell(true),
                null_cell(),
                u64_cell(0)
            ]
        ),
        codes::OK
    );
    let (code, mut receipt, err) = submit(handle, seed, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let table_id = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) }
        .iter()
        .find(|entry| entry.kind == 1)
        .map(|entry| entry.id)
        .expect("table id");
    let baseline = receipt.snapshot_id;
    // SAFETY: freed once each.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(seed);
    }

    // A column lands above the baseline.
    let handle_ref = attached(handle);
    handle_ref
        .block_on(async {
            handle_ref
                .catalog
                .writer()?
                .commit(async |tx| {
                    tx.add_column(
                        moraine::TableId::new(table_id),
                        &moraine::ColumnDef {
                            name: "extra".into(),
                            column_type: "BIGINT".into(),
                            nulls_allowed: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .map(|_| ())
                })
                .await
        })
        .unwrap();

    let request = new_request();
    let mut cells = vec![u64_cell(7)];
    cells.extend(existing(table_id));
    cells.extend([
        arena.cell("orders-1.parquet"),
        bool_cell(true),
        arena.cell("parquet"),
        u64_cell(10),
        u64_cell(1_000),
        u64_cell(100),
        null_cell(),
    ]);
    assert_eq!(add(request, 19, &cells), codes::OK);
    let (code, _, err) = submit(handle, request, baseline);
    assert_eq!(code, codes::COMMIT_CONFLICT, "{}", message(&err));
    assert!(message(&err).contains("conflict"));

    let (code, mut receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert!(receipt.has_snapshot);
    // SAFETY: freed once each; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// Inline rows cross as bytes and land as live rows.
#[test]
fn inline_rows_cross_the_boundary() {
    let lake = TempDir::new("commit-request-inline");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();

    let request = new_request();
    assert_eq!(
        add(request, 0, &[u64_cell(1), arena.cell("sales")]),
        codes::OK
    );
    let mut cells = vec![u64_cell(2)];
    cells.extend(created(1));
    cells.push(arena.cell("orders"));
    assert_eq!(add(request, 2, &cells), codes::OK);
    assert_eq!(
        add_detail(
            request,
            0,
            &[
                arena.cell("id"),
                arena.cell("BIGINT"),
                bool_cell(true),
                null_cell(),
                u64_cell(0)
            ]
        ),
        codes::OK
    );
    let schema = b"arrow-schema";
    let body = b"arrow-body";
    let mut err = MoraineError::default();
    // SAFETY: the request is live; byte slices are valid for the call.
    let code = unsafe {
        moraine_commit_request_inline_insert(
            request,
            1,
            2,
            0,
            schema.as_ptr(),
            schema.len(),
            body.as_ptr(),
            body.len(),
            3,
            false,
            0,
            &raw mut err,
        )
    };
    assert_eq!(code, codes::OK, "{}", message(&err));
    let (code, mut receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let table_id = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) }
        .iter()
        .find(|entry| entry.kind == 1)
        .map(|entry| entry.id)
        .expect("table id");
    let snapshot = receipt.snapshot_id;
    let handle_ref = attached(handle);
    let rows = handle_ref
        .block_on(moraine::ffi_support::inline::inline_net_row_count(
            handle_ref.catalog.reads(),
            table_id,
            0,
            snapshot,
        ))
        .unwrap();
    assert_eq!(rows, 3);
    // SAFETY: freed once each; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// An options-only request reports no snapshot and lands its option.
#[test]
fn an_options_only_request_reports_no_snapshot() {
    let lake = TempDir::new("commit-request-options");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let table_id = seed_table(handle, &mut arena);
    let handle_ref = attached(handle);

    let options = new_request();
    assert_eq!(
        add(
            options,
            27,
            &[
                u64_cell(2),
                u64_cell(table_id),
                arena.cell("data_inlining_row_limit"),
                arena.cell("5")
            ]
        ),
        codes::OK
    );
    let (code, mut receipt, err) = submit(handle, options, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert!(!receipt.has_snapshot);
    assert_eq!(receipt.created_len, 0);
    let value = handle_ref
        .block_on(async {
            handle_ref
                .catalog
                .writer()?
                .commit(async |tx| {
                    assert_eq!(
                        tx.option(
                            OptionScope::Table(moraine::TableId::new(table_id)),
                            "data_inlining_row_limit"
                        )
                        .await?
                        .as_deref(),
                        Some("5")
                    );
                    Ok(())
                })
                .await
        })
        .is_ok();
    assert!(value);
    // SAFETY: freed once each; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(options);
        moraine_detach(handle);
    }
}

/// A submit cancelled after it began may still land, so it reports an
/// unknown outcome rather than a plain interrupt.
#[test]
fn a_submit_cancelled_after_it_began_reports_an_unknown_outcome() {
    unsafe extern "C" fn from_the_third_poll(context: *mut c_void) -> bool {
        // SAFETY: the test passes a live counter.
        unsafe { &*context.cast::<AtomicUsize>() }.fetch_add(1, Ordering::SeqCst) >= 2
    }

    let lake = TempDir::new("commit-request-cancelled");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let table_id = seed_table(handle, &mut arena);

    let options = new_request();
    assert_eq!(
        add(
            options,
            27,
            &[
                u64_cell(2),
                u64_cell(table_id),
                arena.cell("data_inlining_row_limit"),
                arena.cell("5")
            ]
        ),
        codes::OK
    );
    let polls = AtomicUsize::new(0);
    crate::abi::moraine_fault_stall_next_commit(5_000);
    let mut receipt = MoraineCommitReceipt::default();
    let mut err = MoraineError::default();
    // SAFETY: both handles are live; outputs are valid local slots; the
    // probe context outlives the call.
    let code = unsafe {
        moraine_commit_request_submit(
            handle,
            options,
            head(handle),
            &raw mut receipt,
            Some(from_the_third_poll),
            (&raw const polls).cast_mut().cast(),
            &raw mut err,
        )
    };
    assert_eq!(code, codes::COMMIT_OUTCOME_UNKNOWN, "{}", message(&err));
    // SAFETY: freed once each; detached once.

    unsafe {
        crate::abi::moraine_error_free(err.message);
        moraine_commit_request_free(options);
        moraine_detach(handle);
    }
}

/// Malformed records are refused when added, naming the operation.
#[test]
fn malformed_records_are_invalid_arguments() {
    let request = new_request();
    let mut arena = StrArena::new();
    assert_eq!(add(request, 0, &[u64_cell(1)]), codes::INVALID_ARGUMENT);
    assert_eq!(add(request, 99, &[]), codes::INVALID_ARGUMENT);
    assert_eq!(
        add_detail(
            request,
            0,
            &[
                arena.cell("id"),
                arena.cell("BIGINT"),
                bool_cell(true),
                null_cell(),
                u64_cell(0)
            ]
        ),
        codes::INVALID_ARGUMENT,
        "a column detail needs a table operation before it"
    );
    assert_eq!(
        add(request, 5, &[arena.cell("not a number")]),
        codes::INVALID_ARGUMENT
    );
    // SAFETY: freed once.
    unsafe { moraine_commit_request_free(request) };
}

/// Commit information and inline file deletions cross as records 31 and 32.
#[test]
fn commit_info_and_inline_file_deletes_cross_the_boundary() {
    let lake = TempDir::new("commit-request-file-deletes");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let table_id = seed_table(handle, &mut arena);

    let request = new_request();
    assert_eq!(
        add(request, 31, &[arena.cell("alex"), null_cell(), null_cell()]),
        codes::OK
    );
    let mut cells = vec![u64_cell(7)];
    cells.extend(existing(table_id));
    cells.extend([
        arena.cell("orders-1.parquet"),
        bool_cell(true),
        arena.cell("parquet"),
        u64_cell(10),
        u64_cell(1_000),
        u64_cell(100),
        null_cell(),
    ]);
    assert_eq!(add(request, 19, &cells), codes::OK);
    let mut cells = Vec::new();
    cells.extend(existing(table_id));
    cells.extend(created(7));
    cells.extend([u64_cell(2), u64_cell(5)]);
    assert_eq!(add(request, 32, &cells), codes::OK);
    let (code, mut receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let file_id = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) }
        .iter()
        .find(|entry| entry.kind == 5)
        .map(|entry| entry.id)
        .expect("file id");
    let snapshot = receipt.snapshot_id;

    let handle_ref = attached(handle);
    let deletes = handle_ref
        .block_on(moraine::ffi_support::inline::inline_file_deletes(
            handle_ref.catalog.reads(),
            table_id,
        ))
        .unwrap();
    assert_eq!(
        deletes,
        vec![(file_id, 2, snapshot), (file_id, 5, snapshot)]
    );
    // SAFETY: freed once each; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// A table's identity, a column's initial default, and a file's provisional
/// column ids cross as trailing cells and a column-reference detail.
#[test]
fn identity_initial_default_and_column_refs_cross_the_boundary() {
    let lake = TempDir::new("commit-request-identity");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let seeded = seed_table(handle, &mut arena);

    let request = new_request();
    let mut cells = vec![u64_cell(1)];
    cells.extend(existing(0));
    cells.extend([
        arena.cell("events"),
        arena.cell("0190f5a0-0000-7000-8000-000000000042"),
        arena.cell("custom/events/"),
        bool_cell(true),
    ]);
    assert_eq!(add(request, 2, &cells), codes::OK);
    add_bigint_column(request, &mut arena, "id");
    add_bigint_column(request, &mut arena, "amount");
    let mut cells = vec![u64_cell(2)];
    cells.extend(existing(seeded));
    assert_eq!(add(request, 6, &cells), codes::OK);
    let column = [
        arena.cell("c"),
        arena.cell("BIGINT"),
        bool_cell(true),
        arena.cell("7"),
        u64_cell(0),
        arena.cell("literal"),
        null_cell(),
        arena.cell("7"),
    ];
    assert_eq!(add_detail(request, 0, &column), codes::OK);
    let mut cells = vec![u64_cell(3)];
    cells.extend(created(1));
    cells.extend([
        arena.cell("events-1.parquet"),
        bool_cell(true),
        arena.cell("parquet"),
        u64_cell(10),
        u64_cell(1_000),
        u64_cell(100),
        null_cell(),
    ]);
    assert_eq!(add(request, 19, &cells), codes::OK);
    let stats = [
        u64_cell(900),
        u64_cell(10),
        u64_cell(10),
        u64_cell(0),
        arena.cell("1"),
        arena.cell("9"),
        null_cell(),
        null_cell(),
    ];
    assert_eq!(add_detail(request, 6, &stats), codes::OK);
    assert_eq!(
        add_detail(
            request,
            8,
            &[u64_cell(900), u64_cell(2), u64_cell(1), u64_cell(1)]
        ),
        codes::OK
    );

    let (code, mut receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let created_ids = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) };
    let table = created_ids
        .iter()
        .find(|entry| entry.placeholder == 1)
        .expect("table");
    assert_eq!(table.columns_len, 2);
    // SAFETY: the column array was written with the receipt.
    let amount = unsafe { std::slice::from_raw_parts(table.columns, table.columns_len) }[1];
    let events = moraine::TableId::new(table.id);

    let handle_ref = attached(handle);
    handle_ref
        .block_on(async {
            let scope = handle_ref.catalog.reads().read_scope().await?;
            let info = scope.table_by_id(events).await?.expect("events");
            assert_eq!(info.name, "events");
            let mut stats = moraine::ffi_support::metadata_cursor::MetadataCursor::open(
                handle_ref.catalog.reads(),
                moraine::ffi_support::staged::TableKind::FileColumnStats,
                Some(events.get()),
                None,
            )
            .await?;
            let records = stats.file_column_stats().await?.records;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].column_id, amount);
            Ok::<_, moraine::Error>(())
        })
        .unwrap();
    // SAFETY: freed once each; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// A view's identity cells and a column tag cross the boundary.
#[test]
fn view_identity_and_column_tags_cross_the_boundary() {
    let lake = TempDir::new("commit-request-view-identity");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let seeded = seed_table(handle, &mut arena);

    let request = new_request();
    let mut cells = vec![u64_cell(1)];
    cells.extend(existing(0));
    cells.extend([
        arena.cell("recent"),
        arena.cell("duckdb"),
        arena.cell("SELECT 1 AS x"),
        arena.cell("0190f5a0-0000-7000-8000-00000000beef"),
        arena.cell("\"x\""),
    ]);
    assert_eq!(add(request, 14, &cells), codes::OK);
    let mut cells = vec![u64_cell(2)];
    cells.extend(existing(0));
    cells.push(arena.cell("items"));
    assert_eq!(add(request, 2, &cells), codes::OK);
    add_bigint_column(request, &mut arena, "id");
    let mut cells = Vec::new();
    cells.extend(created(2));
    cells.extend([u64_cell(2), u64_cell(2), u64_cell(0)]);
    cells.extend([arena.cell("comment"), arena.cell("the id")]);
    assert_eq!(add(request, 35, &cells), codes::OK);
    let _ = seeded;

    let (code, mut receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    // SAFETY: written by the submit above.
    let created_ids = unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) };
    assert!(
        created_ids
            .iter()
            .any(|created| created.placeholder == 1 && created.kind == 3),
        "the view placeholder resolves to a view id"
    );
    // SAFETY: freed exactly once; request freed exactly once; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// Registers `path` against `table` through a request; the minted snapshot
/// and the file's id. A `mapping` placeholder, when given, is created in
/// the same request and the file is read through it.
fn register_file(
    handle: *mut MoraineCatalogHandle,
    arena: &mut StrArena,
    table: u64,
    path: &str,
    mapping: Option<u64>,
) -> (u64, MoraineCommitReceipt) {
    let request = new_request();
    if let Some(placeholder) = mapping {
        let mut cells = vec![u64_cell(placeholder)];
        cells.extend(existing(table));
        assert_eq!(add(request, 40, &cells), codes::OK);
        // One entry: the file's `alpha` column maps onto column 1.
        let entry = [
            u64_cell(1),
            arena.cell("alpha"),
            u64_cell(0),
            u64_cell(1),
            u64_cell(0),
            null_cell(),
            bool_cell(false),
        ];
        assert_eq!(add_detail(request, 12, &entry), codes::OK);
    }
    let mut cells = vec![u64_cell(9)];
    cells.extend(existing(table));
    cells.extend([
        arena.cell(path),
        bool_cell(true),
        arena.cell("parquet"),
        u64_cell(10),
        u64_cell(1_000),
        u64_cell(100),
        null_cell(),
    ]);
    if let Some(placeholder) = mapping {
        cells.extend(created(placeholder));
    }
    assert_eq!(add(request, 19, &cells), codes::OK);
    let (code, receipt, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert!(receipt.has_snapshot);
    // SAFETY: freed exactly once.
    unsafe { moraine_commit_request_free(request) };
    (receipt.snapshot_id, receipt)
}

/// The id the receipt assigned to `placeholder`.
fn created_id(receipt: &MoraineCommitReceipt, placeholder: u64) -> u64 {
    // SAFETY: the receipt's arrays were written by a successful submit.
    unsafe { std::slice::from_raw_parts(receipt.created, receipt.created_len) }
        .iter()
        .find(|entry| entry.placeholder == placeholder)
        .map(|entry| entry.id)
        .expect("placeholder resolved")
}

/// Every committed `ducklake_snapshot` id, through a fresh cursor.
fn snapshot_ids(handle: *mut MoraineCatalogHandle) -> Vec<u64> {
    use crate::metadata_cursor::{
        MoraineMetadataCursor, moraine_metadata_cursor_free, moraine_metadata_cursor_open,
        moraine_metadata_cursor_snapshots,
    };
    let mut cursor: *mut MoraineMetadataCursor = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: `handle` is attached; outputs are valid local slots.
    let code = unsafe {
        moraine_metadata_cursor_open(
            handle,
            0,
            u64::MAX,
            u64::MAX,
            &raw mut cursor,
            None,
            ptr::null_mut(),
            &raw mut err,
        )
    };
    assert_eq!(code, codes::OK);
    let mut ids = Vec::new();
    loop {
        let mut rows: *mut crate::dumps::MoraineSnapshotRow = ptr::null_mut();
        let mut len: usize = 0;
        // SAFETY: `cursor` is open; outputs are valid local slots.
        let code = unsafe {
            moraine_metadata_cursor_snapshots(
                cursor,
                &raw mut rows,
                &raw mut len,
                None,
                ptr::null_mut(),
                &raw mut err,
            )
        };
        assert_eq!(code, codes::OK);
        if len == 0 {
            break;
        }
        // SAFETY: `rows` holds `len` rows the call just wrote.
        ids.extend(
            unsafe { std::slice::from_raw_parts(rows, len) }
                .iter()
                .map(|row| row.snapshot_id),
        );
        // SAFETY: freed exactly once.
        unsafe { crate::dumps::moraine_dump_snapshots_free(rows, len) };
    }
    // SAFETY: the cursor is freed exactly once.
    unsafe { moraine_metadata_cursor_free(cursor) };
    ids
}

/// An expiry request prunes the named snapshots without minting one, and
/// its receipt names the mappings that died with their table.
#[test]
fn an_expiry_request_crosses_the_boundary_and_reports_reclaimed_mappings() {
    let lake = TempDir::new("commit-request-expire");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let table = seed_table(handle, &mut arena);
    let (mapped, mut registered) = register_file(handle, &mut arena, table, "m.parquet", Some(1));
    let mapping = created_id(&registered, 1);
    let drop = new_request();
    assert_eq!(add(drop, 5, &[u64_cell(table)]), codes::OK);
    let (code, mut dropped, err) = submit(handle, drop, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    let kept = dropped.snapshot_id;
    let dead: Vec<u64> = snapshot_ids(handle)
        .into_iter()
        .filter(|id| *id < kept)
        .collect();
    assert!(dead.contains(&mapped));

    let expire = new_request();
    let cells: Vec<MoraineCell> = dead.iter().copied().map(u64_cell).collect();
    assert_eq!(add(expire, 45, &cells), codes::OK);
    let (code, mut receipt, err) = submit(handle, expire, kept);
    assert_eq!(code, codes::OK, "{}", message(&err));

    assert!(!receipt.has_snapshot, "expiry mints no snapshot");
    // SAFETY: written by the submit above.
    let reclaimed = unsafe {
        std::slice::from_raw_parts(receipt.reclaimed_mappings, receipt.reclaimed_mappings_len)
    };
    assert_eq!(reclaimed, [mapping]);
    assert_eq!(snapshot_ids(handle), vec![kept]);

    // SAFETY: each receipt and request freed exactly once; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut registered);
        moraine_commit_receipt_free(&raw mut dropped);
        moraine_commit_receipt_free(&raw mut receipt);
        assert!(receipt.reclaimed_mappings.is_null());
        moraine_commit_request_free(drop);
        moraine_commit_request_free(expire);
        moraine_detach(handle);
    }
}

/// Scheduled deletions this handle's catalog holds, as file ids.
fn scheduled_files(handle: *mut MoraineCatalogHandle) -> Vec<u64> {
    let handle_ref = attached(handle);
    handle_ref
        .block_on(async {
            Ok::<_, moraine::Error>(
                handle_ref
                    .catalog
                    .reads()
                    .read_scope()
                    .await?
                    .scheduled_deletions()
                    .await?
                    .iter()
                    .map(|scheduled| scheduled.data_file_id)
                    .collect(),
            )
        })
        .unwrap()
}

/// A remove-scheduled-files request takes the named schedule rows and
/// keeps the head.
#[test]
fn a_remove_scheduled_files_request_crosses_the_boundary() {
    let lake = TempDir::new("commit-request-cleanup");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let table = seed_table(handle, &mut arena);
    let (_, mut registered) = register_file(handle, &mut arena, table, "f.parquet", None);
    let file = created_id(&registered, 9);
    let drop = new_request();
    assert_eq!(add(drop, 20, &[u64_cell(table), u64_cell(file)]), codes::OK);
    let (code, mut dropped, err) = submit(handle, drop, head(handle));
    assert_eq!(code, codes::OK, "{}", message(&err));
    let kept = dropped.snapshot_id;
    // Expiring the snapshots that saw the file schedules it for removal.
    let expire = new_request();
    let dead: Vec<MoraineCell> = snapshot_ids(handle)
        .into_iter()
        .filter(|id| *id < kept)
        .map(u64_cell)
        .collect();
    assert_eq!(add(expire, 45, &dead), codes::OK);
    let (code, mut expired, err) = submit(handle, expire, kept);
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert_eq!(scheduled_files(handle), vec![file]);

    let remove = new_request();
    assert_eq!(add(remove, 46, &[u64_cell(file)]), codes::OK);
    let (code, mut receipt, err) = submit(handle, remove, kept);
    assert_eq!(code, codes::OK, "{}", message(&err));
    assert!(!receipt.has_snapshot);
    assert!(scheduled_files(handle).is_empty());
    assert_eq!(snapshot_ids(handle), vec![kept]);

    // SAFETY: each receipt and request freed exactly once; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut registered);
        moraine_commit_receipt_free(&raw mut dropped);
        moraine_commit_receipt_free(&raw mut expired);
        moraine_commit_receipt_free(&raw mut receipt);
        moraine_commit_request_free(drop);
        moraine_commit_request_free(expire);
        moraine_commit_request_free(remove);
        moraine_detach(handle);
    }
}

/// Maintenance shares a request with nothing else.
#[test]
fn a_request_mixing_maintenance_with_other_operations_is_refused() {
    let lake = TempDir::new("commit-request-mixed");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let request = new_request();
    assert_eq!(
        add(request, 0, &[u64_cell(1), arena.cell("sales")]),
        codes::OK
    );
    assert_eq!(add(request, 45, &[u64_cell(1)]), codes::OK);

    let (code, _, err) = submit(handle, request, head(handle));
    assert_eq!(code, codes::CONSTRAINT, "{}", message(&err));

    // SAFETY: freed exactly once each.
    unsafe {
        crate::abi::moraine_error_free(err.message);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}

/// A commit that registers data files warms the tables it touched.
#[test]
fn a_commit_registering_data_files_warms_those_tables() {
    let lake = TempDir::new("commit-request-warm");
    let data = TempDir::new("commit-request-warm-data");
    let handle = attach_with_data_path(lake.path(), data.path());
    let mut arena = StrArena::new();
    let table = seed_table(handle, &mut arena);
    // Drained first, so what remains at the end is the commit's own.
    attached(handle).finish_warming();

    let (_, mut registered) = register_file(handle, &mut arena, table, "w.parquet", None);

    assert_eq!(
        attached(handle).finish_warming(),
        1,
        "the commit spawned no warming pass"
    );
    // SAFETY: freed exactly once; detached once.
    unsafe {
        moraine_commit_receipt_free(&raw mut registered);
        moraine_detach(handle);
    }
}

/// A commit that registers no data files spawns no warming.
#[test]
fn a_commit_registering_no_data_files_warms_nothing() {
    let lake = TempDir::new("commit-request-warm-none");
    let data = TempDir::new("commit-request-warm-none-data");
    let handle = attach_with_data_path(lake.path(), data.path());
    attached(handle).finish_warming();

    let mut arena = StrArena::new();
    seed_table(handle, &mut arena);

    assert_eq!(attached(handle).finish_warming(), 0);
    // SAFETY: detached once.
    unsafe { moraine_detach(handle) };
}

/// An armed acknowledgement drop lands the commit and reports its outcome
/// as unknown, as a commit whose acknowledgement was lost does.
#[test]
fn a_dropped_acknowledgement_lands_the_commit_and_reports_it_unknown() {
    let lake = TempDir::new("commit-request-dropped-ack");
    let handle = attach_ok(lake.path());
    let mut arena = StrArena::new();
    let before = head(handle);
    let request = new_request();
    assert_eq!(
        add(request, 0, &[u64_cell(1), arena.cell("sales")]),
        codes::OK
    );
    crate::abi::moraine_fault_drop_next_commit_ack();

    let (code, _, err) = submit(handle, request, before);
    assert_eq!(code, codes::COMMIT_OUTCOME_UNKNOWN);
    assert!(
        message(&err).contains("commit outcome unknown"),
        "the fixed unknown-outcome message must be reported: {}",
        message(&err)
    );
    assert_eq!(
        head(handle),
        before + 1,
        "the commit landed although it was reported unknown"
    );

    // SAFETY: freed exactly once each.
    unsafe {
        crate::abi::moraine_error_free(err.message);
        moraine_commit_request_free(request);
        moraine_detach(handle);
    }
}
