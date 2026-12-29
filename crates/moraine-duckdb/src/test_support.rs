//! Shared scaffolding for the crate's FFI unit tests: temp directories,
//! attach drivers, commit-request drivers, and cell constructors.

use std::{
    ffi::{CStr, CString},
    path::{Path, PathBuf},
    ptr,
    sync::atomic::{AtomicU64, Ordering},
};

use crate::{
    abi::{moraine_attach_with_options, moraine_attach_with_wal_store},
    commit_request::{
        MoraineCell, MoraineCommitReceipt, MoraineCommitRequestHandle, moraine_commit_receipt_free,
        moraine_commit_request_add, moraine_commit_request_add_detail, moraine_commit_request_free,
        moraine_commit_request_new, moraine_commit_request_submit,
    },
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

/// Attaches read-write to `dir` with `milliseconds` as the storage timeout,
/// and asserts success.
pub(crate) fn attach_with_storage_timeout(
    dir: &Path,
    milliseconds: u64,
) -> *mut MoraineCatalogHandle {
    let c_path = CString::new(dir.to_str().expect("test path is UTF-8")).expect("no NUL in path");
    let mut handle: *mut MoraineCatalogHandle = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: `c_path` is a valid C string; outputs are valid local slots.
    let code = unsafe {
        moraine_attach_with_options(
            c_path.as_ptr(),
            ptr::null(),
            false,
            false,
            0,
            false,
            0,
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
            milliseconds,
            false,
            None,
            ptr::null_mut(),
            &raw mut handle,
            &raw mut err,
        )
    };
    assert_eq!(code, codes::OK, "attach failed: {}", message(&err));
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

/// The error's message, or an empty string when the call wrote none.
pub(crate) fn message(err: &MoraineError) -> String {
    if err.message.is_null() {
        return String::new();
    }
    // SAFETY: a failed call wrote a NUL-terminated message.
    unsafe { std::ffi::CStr::from_ptr(err.message) }
        .to_string_lossy()
        .into_owned()
}

pub(crate) fn new_request() -> *mut MoraineCommitRequestHandle {
    let mut request: *mut MoraineCommitRequestHandle = ptr::null_mut();
    let mut err = MoraineError::default();
    // SAFETY: valid local output slots.
    let code = unsafe { moraine_commit_request_new(&raw mut request, &raw mut err) };
    assert_eq!(code, codes::OK);
    request
}

pub(crate) fn add(
    request: *mut MoraineCommitRequestHandle,
    kind: i32,
    cells: &[MoraineCell],
) -> i32 {
    let mut err = MoraineError::default();
    // SAFETY: `request` is live; `cells` is a valid slice for the call.
    unsafe { moraine_commit_request_add(request, kind, cells.as_ptr(), cells.len(), &raw mut err) }
}

pub(crate) fn add_detail(
    request: *mut MoraineCommitRequestHandle,
    kind: i32,
    cells: &[MoraineCell],
) -> i32 {
    let mut err = MoraineError::default();
    // SAFETY: as `add`.
    unsafe {
        moraine_commit_request_add_detail(request, kind, cells.as_ptr(), cells.len(), &raw mut err)
    }
}

pub(crate) fn submit(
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
pub(crate) fn head(handle: *mut MoraineCatalogHandle) -> u64 {
    let handle_ref = attached(handle);
    handle_ref
        .block_on(async { handle_ref.catalog.writer()?.commit(async |_| Ok(())).await })
        .unwrap()
        .get()
}

/// Commits `sales.orders(id BIGINT)` through a request; the table's id.
pub(crate) fn seed_table(handle: *mut MoraineCatalogHandle, arena: &mut StrArena) -> u64 {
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
pub(crate) fn add_bigint_column(
    request: *mut MoraineCommitRequestHandle,
    arena: &mut StrArena,
    name: &str,
) {
    let column = [
        arena.cell(name),
        arena.cell("BIGINT"),
        bool_cell(true),
        null_cell(),
        u64_cell(0),
    ];
    assert_eq!(add_detail(request, 0, &column), codes::OK);
}

pub(crate) fn existing(id: u64) -> [MoraineCell; 2] {
    [u64_cell(0), u64_cell(id)]
}

pub(crate) fn created(placeholder: u64) -> [MoraineCell; 2] {
    [u64_cell(1), u64_cell(placeholder)]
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
