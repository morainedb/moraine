//! File bound entry prefixes and the suffixes an exclusion scan bounds
//! against.

use super::{CanonicalKey, FileBoundKey, Key, TAG_PREFIX_LEN, UnkeyedSide, prefix_of};

/// Which bound of a column an entry carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileBoundKind {
    /// Entries ordered by the file's lowest value.
    Low,
    /// Entries ordered by the file's highest value.
    High,
}

impl FileBoundKind {
    /// The entry one file's `bound` of this kind takes.
    pub(crate) fn key(
        self,
        table_id: u64,
        column_id: u64,
        bound: CanonicalKey,
        data_file_id: u64,
    ) -> Key {
        let key = match self {
            Self::Low => FileBoundKey::Low {
                table_id,
                column_id,
                bound,
                data_file_id,
            },
            Self::High => FileBoundKey::High {
                table_id,
                column_id,
                bound,
                data_file_id,
            },
        };
        Key::FileBound(key)
    }
}

/// The entry one file takes where its `side` has no keyable bound.
pub(crate) fn file_bound_unkeyed_key(
    side: UnkeyedSide,
    table_id: u64,
    column_id: u64,
    data_file_id: u64,
) -> Key {
    Key::FileBound(FileBoundKey::Unkeyed {
        table_id,
        column_id,
        side,
        data_file_id,
    })
}

/// Byte prefix of every unkeyed entry of one side for one column: the whole
/// range a selecting scan reads beside the one its predicate names.
pub(crate) fn file_bound_unkeyed_prefix(
    side: UnkeyedSide,
    table_id: u64,
    column_id: u64,
) -> Vec<u8> {
    let key = file_bound_unkeyed_key(side, table_id, column_id, 0);
    let len = key.encode().len() - size_of::<u64>();
    prefix_of(&key, len)
}

/// Discriminant bytes preceding an entry's components: the subspace byte
/// and the [`FileBoundKey`] kind byte.
const KIND_PREFIX_LEN: usize = TAG_PREFIX_LEN + 1;

/// Byte prefix of every entry of one kind for one column.
pub(crate) fn file_bound_column_prefix(
    kind: FileBoundKind,
    table_id: u64,
    column_id: u64,
) -> Vec<u8> {
    prefix_of(
        &kind.key(table_id, column_id, CanonicalKey::empty(), 0),
        KIND_PREFIX_LEN + 2 * size_of::<u64>(),
    )
}

/// The framed bound as it follows [`file_bound_column_prefix`], without the
/// file id: the suffix a scan bounds against to start or stop at `bound`.
/// Every entry carrying `bound` extends it, so an exclusive upper bound
/// here excludes all of them and an incremented copy starts past them.
pub(crate) fn file_bound_suffix(
    kind: FileBoundKind,
    table_id: u64,
    column_id: u64,
    bound: &CanonicalKey,
) -> Vec<u8> {
    let prefix_len = file_bound_column_prefix(kind, table_id, column_id).len();
    let mut bytes = kind.key(table_id, column_id, bound.clone(), 0).encode();
    bytes.truncate(bytes.len() - size_of::<u64>());
    bytes.split_off(prefix_len)
}

/// The data file an entry key names: its trailing big-endian id, or `None`
/// for a key too short to be one.
pub(crate) fn file_bound_file_id(key: &[u8]) -> Option<u64> {
    let tail = key.get(key.len().checked_sub(size_of::<u64>())?..)?;
    Some(u64::from_be_bytes(tail.try_into().ok()?))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::store::index_encoding::{IndexKeyValue, IntWidth, encode_key};

    fn canon(value: i64) -> CanonicalKey {
        encode_key(&[IndexKeyValue::Int {
            value: i128::from(value),
            width: IntWidth::I64,
        }])
        .unwrap()
    }

    proptest! {
        #[test]
        fn entries_roundtrip_and_isolate_a_column(
            table in any::<u64>(),
            column in any::<u64>(),
            file in any::<u64>(),
            bound in any::<i64>(),
        ) {
            for kind in [FileBoundKind::Low, FileBoundKind::High] {
                let bound = canon(bound);
                let key = match kind {
                    FileBoundKind::Low => FileBoundKey::Low {
                        table_id: table,
                        column_id: column,
                        bound: bound.clone(),
                        data_file_id: file,
                    },
                    FileBoundKind::High => FileBoundKey::High {
                        table_id: table,
                        column_id: column,
                        bound: bound.clone(),
                        data_file_id: file,
                    },
                };
                let bytes = Key::FileBound(key.clone()).encode();
                prop_assert_eq!(Key::decode(&bytes).unwrap(), Key::FileBound(key));

                let prefix = file_bound_column_prefix(kind, table, column);
                prop_assert!(bytes.starts_with(&prefix));
                prop_assert!(!bytes.starts_with(&file_bound_column_prefix(
                    kind,
                    table,
                    column.wrapping_add(1)
                )));
                prop_assert!(!bytes.starts_with(&file_bound_column_prefix(
                    kind,
                    table.wrapping_add(1),
                    column
                )));

                let suffix = file_bound_suffix(kind, table, column, &bound);
                prop_assert!(bytes[prefix.len()..].starts_with(&suffix));
                prop_assert_eq!(&bytes[prefix.len() + suffix.len()..], &file.to_be_bytes());
                prop_assert_eq!(file_bound_file_id(&bytes), Some(file));
            }
        }

        #[test]
        fn unkeyed_entries_roundtrip_and_isolate_a_column_and_side(
            table in any::<u64>(),
            column in any::<u64>(),
            file in any::<u64>(),
        ) {
            for side in [UnkeyedSide::Low, UnkeyedSide::High] {
                let key = file_bound_unkeyed_key(side, table, column, file);
                let bytes = key.encode();
                prop_assert_eq!(Key::decode(&bytes).unwrap(), key);

                let prefix = file_bound_unkeyed_prefix(side, table, column);
                prop_assert!(bytes.starts_with(&prefix));
                prop_assert_eq!(&bytes[prefix.len()..], &file.to_be_bytes());
                prop_assert_eq!(file_bound_file_id(&bytes), Some(file));

                let other = match side {
                    UnkeyedSide::Low => UnkeyedSide::High,
                    UnkeyedSide::High => UnkeyedSide::Low,
                };
                prop_assert!(!bytes.starts_with(&file_bound_unkeyed_prefix(other, table, column)));
                prop_assert!(!bytes.starts_with(&file_bound_unkeyed_prefix(
                    side,
                    table,
                    column.wrapping_add(1)
                )));

                // An unkeyed entry shares no prefix with an ordered one, so
                // neither range reads the other's keys.
                for kind in [FileBoundKind::Low, FileBoundKind::High] {
                    prop_assert!(!bytes.starts_with(&file_bound_column_prefix(kind, table, column)));
                }
            }
        }

        #[test]
        fn entries_of_one_column_sort_by_their_bound(
            left in any::<i64>(),
            right in any::<i64>(),
            left_file in any::<u64>(),
            right_file in any::<u64>(),
        ) {
            prop_assume!(left < right);
            let low = Key::FileBound(FileBoundKey::Low {
                table_id: 1,
                column_id: 2,
                bound: canon(left),
                data_file_id: left_file,
            })
            .encode();
            let high = Key::FileBound(FileBoundKey::Low {
                table_id: 1,
                column_id: 2,
                bound: canon(right),
                data_file_id: right_file,
            })
            .encode();
            prop_assert!(low < high);
        }
    }

    #[test]
    fn a_kind_separates_the_two_bounds_of_one_column() {
        let low = file_bound_column_prefix(FileBoundKind::Low, 1, 2);
        let high = file_bound_column_prefix(FileBoundKind::High, 1, 2);
        assert_ne!(low, high);
        assert_eq!(low[0], high[0], "both kinds share the subspace byte");
        assert_eq!(low[0], 0x0d);
    }
}
