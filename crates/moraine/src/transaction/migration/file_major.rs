//! The file column statistics key order a store below the rekey holds: the
//! ids trailing the kind prefix as table, then data file, then column.

use crate::{Error, Result};

/// The ids a file-major key's suffix carries, in the order it stored them,
/// with the end snapshot a history key ends in.
pub(super) fn ids(suffix: &[u8]) -> Result<(u64, u64, u64, Option<u64>)> {
    let ids: Vec<u64> = suffix
        .chunks_exact(size_of::<u64>())
        .map(|chunk| {
            let mut bytes = [0_u8; size_of::<u64>()];
            bytes.copy_from_slice(chunk);
            u64::from_be_bytes(bytes)
        })
        .collect();
    match ids.as_slice() {
        [table_id, data_file_id, column_id] => Ok((*table_id, *data_file_id, *column_id, None)),
        [table_id, data_file_id, column_id, end_snapshot] => {
            Ok((*table_id, *data_file_id, *column_id, Some(*end_snapshot)))
        }
        _ => Err(Error::Corruption(
            "file column statistics key of unexpected width".into(),
        )),
    }
}
