//! Row fixtures shared by the staged transaction tests.

use super::{Cell, RowOperation, TableKind};

pub(super) fn insert_row(table: TableKind, cells: Vec<Cell>) -> RowOperation {
    RowOperation::Insert { table, cells }
}

pub(super) fn schema_row(id: u64, name: &str, begin: u64) -> Vec<Cell> {
    vec![
        Cell::U64(id),
        Cell::Str(format!("uuid-{id}")),
        Cell::U64(begin),
        Cell::Null,
        Cell::Str(name.to_string()),
        Cell::Str(format!("{name}/")),
        Cell::Bool(true),
    ]
}

pub(super) fn table_row(
    id: u64,
    schema_id: u64,
    name: &str,
    begin: u64,
    end: Option<u64>,
) -> Vec<Cell> {
    vec![
        Cell::U64(id),
        Cell::Str(format!("uuid-t{id}")),
        Cell::U64(begin),
        end.map_or(Cell::Null, Cell::U64),
        Cell::U64(schema_id),
        Cell::Str(name.to_string()),
        Cell::Str(format!("{name}/")),
        Cell::Bool(true),
    ]
}

pub(super) fn file_column_stats_row(
    data_file_id: u64,
    table_id: u64,
    column_id: u64,
    min_value: &str,
    max_value: &str,
) -> Vec<Cell> {
    vec![
        Cell::U64(data_file_id),
        Cell::U64(table_id),
        Cell::U64(column_id),
        Cell::U64(0),
        Cell::U64(10),
        Cell::U64(0),
        Cell::Str(min_value.to_string()),
        Cell::Str(max_value.to_string()),
        Cell::Bool(false),
        Cell::Null,
    ]
}

pub(super) fn data_file_row(data_file_id: u64, table_id: u64, begin: u64) -> Vec<Cell> {
    vec![
        Cell::U64(data_file_id),
        Cell::U64(table_id),
        Cell::U64(begin),
        Cell::Null,                       // end_snapshot
        Cell::Null,                       // file_order
        Cell::Str("data.parquet".into()), // path
        Cell::Bool(true),                 // path_is_relative
        Cell::Str("parquet".into()),      // file_format
        Cell::U64(10),                    // record_count
        Cell::U64(1024),                  // file_size_bytes
        Cell::U64(64),                    // footer_size
        Cell::U64(0),                     // row_id_start
        Cell::Null,                       // partition_id
        Cell::Null,                       // encryption_key
        Cell::Null,                       // mapping_id
        Cell::Null,                       // partial_max
    ]
}

pub(super) fn delete_file_row(
    delete_file_id: u64,
    table_id: u64,
    data_file_id: u64,
    begin: u64,
) -> Vec<Cell> {
    vec![
        Cell::U64(delete_file_id),
        Cell::U64(table_id),
        Cell::U64(begin),
        Cell::Null, // end_snapshot
        Cell::U64(data_file_id),
        Cell::Str("deletes.parquet".into()), // path
        Cell::Bool(true),                    // path_is_relative
        Cell::Str("parquet".into()),         // format
        Cell::U64(1),                        // delete_count
        Cell::U64(128),                      // file_size_bytes
        Cell::U64(32),                       // footer_size
        Cell::Null,                          // encryption_key
        Cell::Null,                          // partial_max
    ]
}

pub(super) fn table_column_stats_row(table_id: u64, column_id: u64, min_value: &str) -> Vec<Cell> {
    vec![
        Cell::U64(table_id),
        Cell::U64(column_id),
        Cell::Bool(false),
        Cell::Bool(false),
        Cell::Str(min_value.to_string()),
        Cell::Str(min_value.to_string()),
        Cell::Null,
        Cell::Null,
        Cell::Null,
    ]
}
