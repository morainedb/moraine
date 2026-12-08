//! The row vocabulary the ABI's request cells and metadata cursors share:
//! which `ducklake_*` table a row belongs to and the primitive kinds its
//! cells carry.

/// Which `ducklake_*` table a request cell or metadata cursor row belongs
/// to. `Snapshot`, `SnapshotChanges`, and `SchemaVersions` all fold into
/// one moraine `snapshot` record; every other kind maps to one `EntityKey`
/// variant or one of the three unversioned statistics kinds.
// The discriminants are the ABI's `table_kind` wire values: declaration
// order is load-bearing, pinned by `ALL` and its order test. Insert new
// kinds at the end only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum TableKind {
    /// `ducklake_snapshot`.
    Snapshot,
    /// `ducklake_snapshot_changes`.
    SnapshotChanges,
    /// `ducklake_schema`.
    Schema,
    /// `ducklake_table`.
    Table,
    /// `ducklake_view`.
    View,
    /// `ducklake_column`.
    Column,
    /// `ducklake_data_file`.
    DataFile,
    /// `ducklake_delete_file`.
    DeleteFile,
    /// `ducklake_table_stats`.
    TableStats,
    /// `ducklake_table_column_stats`.
    TableColumnStats,
    /// `ducklake_file_column_stats`.
    FileColumnStats,
    /// `ducklake_schema_versions`: one `(begin_snapshot, schema_version,
    /// table_id)` row per created-or-schema-altered table per commit. The
    /// first two must equal the batch's `ducklake_snapshot` values; each
    /// row lands as a `schema_version` record of its own.
    SchemaVersions,
    /// `ducklake_partition_info`.
    PartitionInfo,
    /// `ducklake_partition_column` — folded into its spec's record.
    PartitionColumn,
    /// `ducklake_file_partition_value` — folded into its file's record.
    FilePartitionValue,
    /// `ducklake_sort_info`.
    SortInfo,
    /// `ducklake_sort_expression` — folded into its spec's record.
    SortExpression,
    /// `ducklake_tag` — an entry in its object's container record.
    Tag,
    /// `ducklake_column_tag` — an entry embedded in its column's record.
    ColumnTag,
    /// `ducklake_files_scheduled_for_deletion` — the physical-deletion
    /// schedule, keyed by the scheduled file's id.
    FilesScheduledForDeletion,
    /// `ducklake_macro`.
    Macro,
    /// `ducklake_macro_impl` — folded into its macro's record.
    MacroImpl,
    /// `ducklake_macro_parameters` — folded into its macro's record.
    MacroParameters,
    /// `ducklake_column_mapping`.
    ColumnMapping,
    /// `ducklake_name_mapping` — folded into its mapping's record.
    NameMapping,
    /// `ducklake_metadata`: catalog options, keyed by `(key, scope,
    /// scope_id)`. Outside the snapshot protocol: rows overwrite the
    /// scope's option record in place, last write wins.
    Metadata,
    /// `ducklake_view_column_tag` — an entry embedded in its view's
    /// record, keyed within it by column name. Catalog version 1.1
    /// adds it, so it is last: a kind's position is its wire
    /// discriminant.
    ViewColumnTag,
    /// `ducklake_file_variant_stats` — entries folded into the
    /// `ducklake_file_column_stats` record of the column they describe.
    FileVariantStats,
}

impl TableKind {
    /// Every kind, in wire-discriminant order (`ALL[i] as i32 == i`).
    pub const ALL: [Self; 28] = [
        Self::Snapshot,
        Self::SnapshotChanges,
        Self::Schema,
        Self::Table,
        Self::View,
        Self::Column,
        Self::DataFile,
        Self::DeleteFile,
        Self::TableStats,
        Self::TableColumnStats,
        Self::FileColumnStats,
        Self::SchemaVersions,
        Self::PartitionInfo,
        Self::PartitionColumn,
        Self::FilePartitionValue,
        Self::SortInfo,
        Self::SortExpression,
        Self::Tag,
        Self::ColumnTag,
        Self::FilesScheduledForDeletion,
        Self::Macro,
        Self::MacroImpl,
        Self::MacroParameters,
        Self::ColumnMapping,
        Self::NameMapping,
        Self::Metadata,
        Self::ViewColumnTag,
        Self::FileVariantStats,
    ];
}

impl TryFrom<i32> for TableKind {
    type Error = i32;

    /// Decodes a wire discriminant; the unrecognized value comes back as
    /// the error.
    fn try_from(value: i32) -> std::result::Result<Self, i32> {
        usize::try_from(value)
            .ok()
            .and_then(|index| Self::ALL.get(index).copied())
            .ok_or(value)
    }
}

/// One column value in a request cell, typed to the small set of primitive
/// kinds every `ducklake_*` column uses.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    /// SQL `NULL`.
    Null,
    /// An unsigned integer column (every id, counter, and count).
    U64(u64),
    /// A signed integer column (currently only `snapshot_time`, a
    /// `TIMESTAMPTZ` carried as microseconds since the epoch).
    I64(i64),
    /// A boolean column.
    Bool(bool),
    /// A text column (also used for `UUID`, carried as its text form).
    Str(String),
}

#[cfg(test)]
mod tests {
    use super::TableKind;

    /// `ALL` is the wire-decode table: each kind's discriminant is its
    /// index, and out-of-range values are refused. The exhaustive match
    /// makes adding a variant a compile error here until `ALL` (and the
    /// ABI doc) cover it.
    #[test]
    fn table_kind_wire_order_is_pinned() {
        for (index, kind) in TableKind::ALL.iter().enumerate() {
            assert_eq!(*kind as usize, index, "{kind:?}");
            assert_eq!(TableKind::try_from(*kind as i32), Ok(*kind));
        }
        assert_eq!(TableKind::try_from(28), Err(28));
        assert_eq!(TableKind::try_from(-1), Err(-1));

        for kind in TableKind::ALL {
            match kind {
                TableKind::Snapshot
                | TableKind::SnapshotChanges
                | TableKind::Schema
                | TableKind::Table
                | TableKind::View
                | TableKind::Column
                | TableKind::DataFile
                | TableKind::DeleteFile
                | TableKind::TableStats
                | TableKind::TableColumnStats
                | TableKind::FileColumnStats
                | TableKind::SchemaVersions
                | TableKind::PartitionInfo
                | TableKind::PartitionColumn
                | TableKind::FilePartitionValue
                | TableKind::FileVariantStats
                | TableKind::SortInfo
                | TableKind::SortExpression
                | TableKind::Tag
                | TableKind::ColumnTag
                | TableKind::FilesScheduledForDeletion
                | TableKind::Macro
                | TableKind::MacroImpl
                | TableKind::MacroParameters
                | TableKind::ColumnMapping
                | TableKind::NameMapping
                | TableKind::Metadata
                | TableKind::ViewColumnTag => {}
            }
        }
    }
}
