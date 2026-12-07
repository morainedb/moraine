//! Shared scaffolding for the crate's FFI unit tests: temp directories,
//! attach drivers, row seeding, and request cell constructors.

use std::{
    ffi::{CStr, CString},
    path::{Path, PathBuf},
    ptr,
    sync::atomic::{AtomicU64, Ordering},
};

use moraine::ffi_support::staged::{
    Cell, RowOperation, StagedTransaction, TableKind, staged_begin,
};

use crate::{
    abi::moraine_attach_with_wal_store,
    commit_request::MoraineCell,
    error::{MoraineError, codes},
    runtime::MoraineCatalogHandle,
};

/// A directory under the OS temp dir, unique per call, removed on drop.
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new(tag: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("moraine-duckdb-{tag}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("test setup: create temp dir");
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    pub(crate) fn c_path(&self) -> CString {
        CString::new(self.0.to_str().expect("test path is UTF-8")).expect("no NUL in path")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Attaches read-write to `dir` with defaults and asserts success.
pub(crate) fn attach_ok(dir: &Path) -> *mut MoraineCatalogHandle {
    attach_mode(dir, false)
}

pub(crate) fn attach_mode(dir: &Path, read_only: bool) -> *mut MoraineCatalogHandle {
    let c_path = CString::new(dir.to_str().expect("test path is UTF-8")).expect("no NUL in path");
    let mut handle: *mut MoraineCatalogHandle = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: `c_path` is a valid C string; outputs are valid local slots.
    let code = unsafe {
        moraine_attach_with_wal_store(
            c_path.as_ptr(),
            ptr::null(),
            read_only,
            false,
            0,
            false,
            ptr::null(),
            0,
            0,
            0,
            false,
            false,
            ptr::null(),
            ptr::null(),
            ptr::null(),
            0,
            None,
            ptr::null_mut(),
            &raw mut handle,
            &raw mut err,
        )
    };
    // SAFETY: `err.message` is null or a NUL-terminated string the call
    // above wrote, alive until freed.
    let err_message = unsafe {
        err.message
            .as_ref()
            .map(|c| CStr::from_ptr(c).to_string_lossy())
    };
    assert_eq!(code, codes::OK, "attach failed: {err_message:?}");
    assert!(!handle.is_null());
    handle
}

/// Attaches read-write to `dir` with `data_dir` as `META_DATA_PATH`, so
/// the handle carries the store a scoped read needs, and asserts success.
pub(crate) fn attach_with_data_path(dir: &Path, data_dir: &Path) -> *mut MoraineCatalogHandle {
    let c_path = CString::new(dir.to_str().expect("test path is UTF-8")).expect("no NUL in path");
    let c_data =
        CString::new(data_dir.to_str().expect("test path is UTF-8")).expect("no NUL in path");
    let mut handle: *mut MoraineCatalogHandle = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: both C strings are valid; outputs are valid local slots.
    let code = unsafe {
        moraine_attach_with_wal_store(
            c_path.as_ptr(),
            ptr::null(),
            false,
            false,
            0,
            false,
            ptr::null(),
            0,
            0,
            0,
            false,
            false,
            c_data.as_ptr(),
            ptr::null(),
            ptr::null(),
            0,
            None,
            ptr::null_mut(),
            &raw mut handle,
            &raw mut err,
        )
    };
    // SAFETY: `err.message` is null or a NUL-terminated string the call
    // above wrote, alive until freed.
    let err_message = unsafe {
        err.message
            .as_ref()
            .map(|c| CStr::from_ptr(c).to_string_lossy())
    };
    assert_eq!(code, codes::OK, "attach failed: {err_message:?}");
    assert!(!handle.is_null());
    handle
}

/// Borrows the catalog behind a handle one of the attach helpers above
/// returned. The borrow must end before the handle is detached.
pub(crate) fn attached<'handle>(
    handle: *mut MoraineCatalogHandle,
) -> &'handle MoraineCatalogHandle {
    // SAFETY: the attach helpers above return a live handle or fail the test,
    // and the caller detaches only after its last use of the borrow.
    unsafe { &*handle }
}

/// Opens a row-staging transaction on the attached catalog's writer, for
/// seeding rows the request route does not author.
pub(crate) fn begin(handle: *mut MoraineCatalogHandle) -> StagedTransaction {
    let handle_ref = attached(handle);
    let files = handle_ref
        .data_files()
        .expect("test setup: resolve the data path");
    let writer = handle_ref
        .catalog
        .writer()
        .expect("test setup: a read-write attach");
    handle_ref
        .block_on(staged_begin(writer, files.store, files.prefix, None))
        .expect("test setup: begin a staged transaction")
}

/// Stages one row operation and asserts success.
pub(crate) fn stage_operation(tx: &mut StagedTransaction, operation: RowOperation) {
    tx.try_stage(operation).expect("test setup: stage a row");
}

/// Stages one row of `table_kind` (`TableKind`'s discriminant order) as an
/// insert (`0`), delete (`1`), end-snapshot update (`2`), or
/// begin-snapshot update (`3`).
pub(crate) fn stage(
    tx: &mut StagedTransaction,
    table_kind: i32,
    operation_kind: i32,
    cells: &[MoraineCell],
) {
    let table = TableKind::try_from(table_kind).expect("test setup: known table kind");
    let cells: Vec<Cell> = cells
        .iter()
        .map(|cell| match cell.kind {
            0 => Cell::Null,
            1 => Cell::U64(cell.u64_value),
            2 => Cell::I64(cell.i64_value),
            3 => Cell::Bool(cell.bool_value),
            4 => {
                // SAFETY: test cells carry NUL-terminated strings from `StrArena`.
                Cell::Str(
                    unsafe { CStr::from_ptr(cell.str_value) }
                        .to_str()
                        .unwrap()
                        .to_owned(),
                )
            }
            other => panic!("test setup: unknown cell kind {other}"),
        })
        .collect();
    let operation = match operation_kind {
        0 => RowOperation::Insert { table, cells },
        1 => RowOperation::Delete { table, cells },
        2 => RowOperation::UpdateSetEnd { table, cells },
        3 => RowOperation::UpdateSetBegin { table, cells },
        other => panic!("test setup: unknown operation kind {other}"),
    };
    stage_operation(tx, operation);
}

/// Commits seeded rows on the handle's runtime, asserting success and
/// returning the minted snapshot id.
pub(crate) fn commit(handle: *mut MoraineCatalogHandle, tx: StagedTransaction) -> u64 {
    let handle_ref = attached(handle);
    handle_ref
        .block_on(tx.commit_reporting())
        .expect("test setup: commit the seeded rows")
        .snapshot_id
        .get()
}

pub(crate) fn u64_cell(v: u64) -> MoraineCell {
    MoraineCell {
        kind: 1,
        u64_value: v,
        i64_value: 0,
        bool_value: false,
        str_value: ptr::null(),
    }
}

pub(crate) fn i64_cell(v: i64) -> MoraineCell {
    MoraineCell {
        kind: 2,
        u64_value: 0,
        i64_value: v,
        bool_value: false,
        str_value: ptr::null(),
    }
}

pub(crate) fn bool_cell(v: bool) -> MoraineCell {
    MoraineCell {
        kind: 3,
        u64_value: 0,
        i64_value: 0,
        bool_value: v,
        str_value: ptr::null(),
    }
}

pub(crate) fn null_cell() -> MoraineCell {
    MoraineCell {
        kind: 0,
        u64_value: 0,
        i64_value: 0,
        bool_value: false,
        str_value: ptr::null(),
    }
}

/// Owns the `CString`s a string cell borrows from, so the cells stay
/// valid for the request call that reads them.
pub(crate) struct StrArena(Vec<CString>);

impl StrArena {
    pub(crate) fn new() -> Self {
        Self(Vec::new())
    }

    pub(crate) fn cell(&mut self, s: &str) -> MoraineCell {
        let c = CString::new(s).expect("test string has no NUL");
        let ptr = c.as_ptr();
        self.0.push(c);
        MoraineCell {
            kind: 4,
            u64_value: 0,
            i64_value: 0,
            bool_value: false,
            str_value: ptr,
        }
    }
}
