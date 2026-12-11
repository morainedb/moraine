//! Canonical encoding of the column bounds DuckLake records as text.
//!
//! One bound encodes to the order-preserving bytes a file bound entry keys
//! on, or to nothing at all. Nothing means the entry is not written and the
//! file is never excluded on that column, so every uncertain case — an
//! unsupported type, a string outside the type's canonical shape, a bound
//! that may be truncated — resolves to `None`.

use crate::{
    catalog::index_policy::ducklake_base_type,
    store::{
        index_encoding::{CanonicalKey, IndexKeyValue, IntWidth, encode_ordered_values},
        proto::FileColumnStatsValue,
    },
};

/// Which bound of a column a value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BoundSide {
    /// The lowest value.
    Low,
    /// The highest value.
    High,
}

/// What one side of one file's bounds keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BoundKey {
    /// The canonical bytes an ordered entry keys on.
    Ordered(CanonicalKey),
    /// The type has an encoding but this bound has none, so the file keys
    /// the unkeyed entry and every scan of the column reads it.
    Unkeyed,
    /// The type has no encoding, so the column keys nothing at all and no
    /// scan prunes on it.
    NoEncoding,
}

impl BoundKey {
    /// The ordered key, where this bound has one. A bound that keys the
    /// unkeyed entry or nothing at all has none, which leaves a probe's
    /// side unbounded and only widens the scan.
    pub(crate) fn ordered(self) -> Option<CanonicalKey> {
        match self {
            Self::Ordered(key) => Some(key),
            Self::Unkeyed | Self::NoEncoding => None,
        }
    }
}

/// Whether a column of `column_type` keys bound entries at all. A column
/// that keys any file keys every one of them, so a scan may read the files
/// its predicate admits rather than those it rules out.
pub(crate) fn column_keys_bounds(column_type: &str) -> bool {
    encoding_of(&ducklake_base_type(column_type)).is_some()
}

/// What `side` of a statistics row keys: a column holding NaN has no bound
/// an order can place, and on a floating column an unrecorded flag is one
/// that may hold it.
pub(crate) fn stats_bound(
    stats: &FileColumnStatsValue,
    column_type: &str,
    side: BoundSide,
) -> BoundKey {
    if !column_keys_bounds(column_type) {
        return BoundKey::NoEncoding;
    }
    let holds_no_nan = stats.contains_nan == Some(false);
    if stats.contains_nan == Some(true) || (!holds_no_nan && is_floating(column_type)) {
        return BoundKey::Unkeyed;
    }
    let bound = match side {
        BoundSide::Low => stats.min_value.as_deref(),
        BoundSide::High => stats.max_value.as_deref(),
    };
    let is_exact = match side {
        BoundSide::Low => stats.min_is_exact,
        BoundSide::High => stats.max_is_exact,
    };
    match bound {
        Some(bound) => encode_bound(column_type, side, bound, is_exact),
        None => BoundKey::Unkeyed,
    }
}

/// The canonical bytes for `bound` on a column of `column_type`. `is_exact`
/// is DuckLake's exactness flag for this side, absent on rows written before
/// it existed; it is consulted only for the types DuckLake may truncate.
pub(crate) fn encode_bound(
    column_type: &str,
    side: BoundSide,
    bound: &str,
    is_exact: Option<bool>,
) -> BoundKey {
    let base = ducklake_base_type(column_type);
    let Some(encoding) = encoding_of(&base) else {
        return BoundKey::NoEncoding;
    };
    match encode_with(encoding, side, bound.trim(), is_exact) {
        Some(key) => BoundKey::Ordered(key),
        None => BoundKey::Unkeyed,
    }
}

/// The encoding a DuckLake base type's bounds take, or `None` for a type
/// whose values no canonical key orders.
fn encoding_of(base: &str) -> Option<Encoding> {
    let encoding = match base {
        "TINYINT" | "INT8" => Encoding::Signed(IntWidth::I8),
        "SMALLINT" | "INT16" => Encoding::Signed(IntWidth::I16),
        "INTEGER" | "INT32" => Encoding::Signed(IntWidth::I32),
        "BIGINT" | "INT64" => Encoding::Signed(IntWidth::I64),
        "HUGEINT" | "INT128" => Encoding::Signed(IntWidth::I128),
        "UTINYINT" | "UINT8" => Encoding::Unsigned(IntWidth::I8),
        "USMALLINT" | "UINT16" => Encoding::Unsigned(IntWidth::I16),
        "UINTEGER" | "UINT32" => Encoding::Unsigned(IntWidth::I32),
        "UBIGINT" | "UINT64" => Encoding::Unsigned(IntWidth::I64),
        "UHUGEINT" | "UINT128" => Encoding::Unsigned(IntWidth::I128),
        "FLOAT" | "FLOAT32" | "REAL" => Encoding::Float32,
        "DOUBLE" | "FLOAT64" => Encoding::Float64,
        "BOOLEAN" => Encoding::Boolean,
        "VARCHAR" | "TEXT" | "JSON" => Encoding::Text,
        "DATE" => Encoding::Temporal(Shape::Date),
        "TIMESTAMP" | "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_US" | "TIMESTAMP_NS" => {
            Encoding::Temporal(Shape::Timestamp)
        }
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => Encoding::Temporal(Shape::TimestampUtc),
        _ => return None,
    };
    Some(encoding)
}

/// How one column type's bound text becomes an ordered key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Signed(IntWidth),
    Unsigned(IntWidth),
    Float32,
    Float64,
    Boolean,
    Text,
    Temporal(Shape),
}

/// The ordered key `text` takes under `encoding`, or `None` where this
/// bound has none though the type does.
fn encode_with(
    encoding: Encoding,
    side: BoundSide,
    text: &str,
    is_exact: Option<bool>,
) -> Option<CanonicalKey> {
    let value = match encoding {
        Encoding::Signed(width) => signed(text, width)?,
        Encoding::Unsigned(width) => unsigned(text, width)?,
        Encoding::Float32 => IndexKeyValue::F32(finite(text.parse::<f32>().ok()?)?),
        Encoding::Float64 => IndexKeyValue::F64(finite(text.parse::<f64>().ok()?)?),
        Encoding::Boolean => IndexKeyValue::Bool(boolean(text)?),
        // A string is its own canonical form, and the one kind of bound
        // DuckLake truncates: a truncated value is a prefix, at or below
        // what it stands for, so it holds as a lowest value and not as a
        // highest one.
        Encoding::Text => {
            if side == BoundSide::High && is_exact != Some(true) {
                return None;
            }
            IndexKeyValue::Str(text.to_owned())
        }
        // A temporal bound is exact, and orders as text while it keeps the
        // zero-padded shape DuckDB writes. Anything else is refused rather
        // than compared in an order that is not the type's.
        Encoding::Temporal(shape) => {
            IndexKeyValue::Str(canonical_temporal(text, shape)?.to_owned())
        }
    };

    encode_ordered_values(&[Some(value)], &[], &[]).ok()
}

/// A value out of the width's range is refused by the encoding itself.
fn signed(text: &str, width: IntWidth) -> Option<IndexKeyValue> {
    Some(IndexKeyValue::Int {
        value: text.parse::<i128>().ok()?,
        width,
    })
}

fn unsigned(text: &str, width: IntWidth) -> Option<IndexKeyValue> {
    Some(IndexKeyValue::UInt {
        value: text.parse::<u128>().ok()?,
        width,
    })
}

/// A non-finite bound has no place in an order the encoding promises, and a
/// column holding one is better left unpruned.
fn finite<T: Into<f64> + Copy>(value: T) -> Option<T> {
    value.into().is_finite().then_some(value)
}

/// Whether the type orders NaN above every value it can hold, so a bound
/// stands for the column only once NaN is ruled out.
fn is_floating(column_type: &str) -> bool {
    matches!(
        ducklake_base_type(column_type).as_str(),
        "FLOAT" | "FLOAT32" | "REAL" | "DOUBLE" | "FLOAT64"
    )
}

fn boolean(text: &str) -> Option<bool> {
    match text.to_ascii_lowercase().as_str() {
        "true" | "t" | "1" => Some(true),
        "false" | "f" | "0" => Some(false),
        _ => None,
    }
}

/// The text shapes whose lexical order is their value order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// `YYYY-MM-DD`.
    Date,
    /// `YYYY-MM-DD HH:MM:SS` with optional fractional digits.
    Timestamp,
    /// [`Shape::Timestamp`] followed by a `+00` offset.
    TimestampUtc,
}

/// `text` when it holds the zero-padded shape DuckDB writes, where one
/// column's bounds sort lexically in chronological order. A four-digit
/// year, fixed-width fields, and a UTC offset where the type carries one
/// are all required: a wider year, an unpadded field, or a non-UTC offset
/// each break that order.
fn canonical_temporal(text: &str, shape: Shape) -> Option<&str> {
    let rest = digits(text, 4)?;
    let rest = literal(rest, "-")?;
    let rest = digits(rest, 2)?;
    let rest = literal(rest, "-")?;
    let rest = digits(rest, 2)?;
    if shape == Shape::Date {
        return rest.is_empty().then_some(text);
    }

    let rest = literal(rest, " ")?;
    let rest = digits(rest, 2)?;
    let rest = literal(rest, ":")?;
    let rest = digits(rest, 2)?;
    let rest = literal(rest, ":")?;
    let rest = digits(rest, 2)?;
    let rest = match rest.strip_prefix('.') {
        // Fractional digits compare left-aligned, so a shorter fraction
        // sorts below a longer one with the same leading digits, which is
        // the order the values have.
        Some(fraction) => digits(fraction, fraction.len().min(9))?,
        None => rest,
    };
    if shape == Shape::TimestampUtc {
        return literal(rest, "+00")?.is_empty().then_some(text);
    }
    rest.is_empty().then_some(text)
}

/// `text` past `count` leading ASCII digits, or `None` with fewer.
fn digits(text: &str, count: usize) -> Option<&str> {
    let taken = text.get(..count)?;
    taken
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| &text[count..])
}

/// `text` past `prefix`.
fn literal<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    text.strip_prefix(prefix)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// The bytes DuckLake's text for `value` on a column of `column_type`
    /// keys on, as a lowest bound.
    fn low(column_type: &str, value: &str) -> Option<CanonicalKey> {
        encode_bound(column_type, BoundSide::Low, value, Some(true)).ordered()
    }

    /// The ordered bytes a statistics row keys on, where it keys any.
    fn ordered(
        stats: &FileColumnStatsValue,
        column_type: &str,
        side: BoundSide,
    ) -> Option<CanonicalKey> {
        stats_bound(stats, column_type, side).ordered()
    }

    fn stats(min: &str, max: &str) -> FileColumnStatsValue {
        FileColumnStatsValue {
            min_value: Some(min.to_owned()),
            max_value: Some(max.to_owned()),
            min_is_exact: Some(true),
            max_is_exact: Some(true),
            ..FileColumnStatsValue::default()
        }
    }

    #[test]
    fn a_row_keys_both_of_its_bounds_but_none_where_a_nan_sits() {
        let row = stats("1", "9");
        assert_eq!(
            ordered(&row, "INTEGER", BoundSide::Low),
            low("INTEGER", "1")
        );
        assert_eq!(
            ordered(&row, "INTEGER", BoundSide::High),
            low("INTEGER", "9")
        );

        let nan = FileColumnStatsValue {
            contains_nan: Some(true),
            ..stats("1.0", "9.0")
        };
        assert_eq!(
            stats_bound(&nan, "DOUBLE", BoundSide::Low),
            BoundKey::Unkeyed
        );
        assert_eq!(
            stats_bound(&nan, "DOUBLE", BoundSide::High),
            BoundKey::Unkeyed
        );

        let absent = FileColumnStatsValue::default();
        assert_eq!(
            stats_bound(&absent, "INTEGER", BoundSide::Low),
            BoundKey::Unkeyed
        );
    }

    /// NaN orders above every float, so a file is keyed on its bounds only
    /// where the statistics say it holds none. An unrecorded flag is not a
    /// denial, and a non-floating column has no NaN to rule out.
    #[test]
    fn a_floating_bound_is_keyed_only_where_nan_is_ruled_out() {
        let unknown = stats("1.0", "9.0");
        assert_eq!(
            stats_bound(&unknown, "DOUBLE", BoundSide::Low),
            BoundKey::Unkeyed
        );
        assert_eq!(
            stats_bound(&unknown, "FLOAT", BoundSide::High),
            BoundKey::Unkeyed
        );
        assert!(ordered(&stats("1", "9"), "INTEGER", BoundSide::Low).is_some());

        let ruled_out = FileColumnStatsValue {
            contains_nan: Some(false),
            ..stats("1.0", "9.0")
        };
        assert_eq!(
            ordered(&ruled_out, "DOUBLE", BoundSide::Low),
            low("DOUBLE", "1.0")
        );
    }

    #[test]
    fn a_signed_bound_orders_across_zero() {
        assert!(low("INTEGER", "-1") < low("INTEGER", "0"));
        assert!(low("INTEGER", "0") < low("INTEGER", "1"));
        assert!(low("BIGINT", "-9223372036854775808") < low("BIGINT", "9223372036854775807"));
    }

    #[test]
    fn a_bound_outside_the_column_width_is_refused() {
        assert_eq!(low("TINYINT", "128"), None);
        assert_eq!(low("UTINYINT", "-1"), None);
        assert!(low("HUGEINT", "-170141183460469231731687303715884105728").is_some());
    }

    #[test]
    fn a_non_finite_float_bound_is_refused() {
        assert_eq!(low("DOUBLE", "nan"), None);
        assert_eq!(low("DOUBLE", "inf"), None);
        assert_eq!(low("FLOAT", "-inf"), None);
        assert!(low("DOUBLE", "-0.5") < low("DOUBLE", "0.5"));
    }

    #[test]
    fn a_high_text_bound_is_kept_only_where_ducklake_calls_it_exact() {
        assert!(
            encode_bound("VARCHAR", BoundSide::High, "zed", Some(true))
                .ordered()
                .is_some()
        );
        assert_eq!(
            encode_bound("VARCHAR", BoundSide::High, "zed", Some(false)),
            BoundKey::Unkeyed
        );
        assert_eq!(
            encode_bound("VARCHAR", BoundSide::High, "zed", None),
            BoundKey::Unkeyed
        );
        assert!(
            encode_bound("VARCHAR", BoundSide::Low, "zed", None)
                .ordered()
                .is_some()
        );
    }

    #[test]
    fn a_temporal_bound_outside_the_padded_shape_is_refused() {
        assert!(low("DATE", "2026-12-10") < low("DATE", "2026-12-11"));
        assert!(low("TIMESTAMP", "2026-12-10 09:00:00") < low("TIMESTAMP", "2026-12-10 10:00:00"));
        assert!(low("TIMESTAMP", "2026-12-10 09:00:00.5").is_some());
        assert!(low("TIMESTAMPTZ", "2026-12-10 09:00:00+00").is_some());

        assert_eq!(low("DATE", "2026-1-10"), None);
        assert_eq!(low("DATE", "20260-12-10"), None);
        assert_eq!(low("DATE", "2026-12-10 00:00:00"), None);
        assert_eq!(low("TIMESTAMP", "2026-12-10"), None);
        assert_eq!(low("TIMESTAMPTZ", "2026-12-10 09:00:00+01"), None);
        assert_eq!(low("TIMESTAMPTZ", "2026-12-10 09:00:00"), None);
    }

    #[test]
    fn a_type_whose_text_order_is_not_its_value_order_is_refused() {
        assert_eq!(low("DECIMAL(18,4)", "1.5"), None);
        assert_eq!(low("TIME", "09:00:00"), None);
        assert_eq!(low("UUID", "00000000-0000-0000-0000-000000000000"), None);
        assert_eq!(low("BLOB", "abc"), None);
    }

    #[test]
    fn a_boolean_bound_orders_false_below_true() {
        assert!(low("BOOLEAN", "false") < low("BOOLEAN", "true"));
        assert_eq!(low("BOOLEAN", "false"), low("BOOLEAN", "0"));
        assert_eq!(low("BOOLEAN", "maybe"), None);
    }

    /// A DATE's text, zero-padded the way DuckDB writes it, beside the
    /// ordinal its chronological order is.
    fn date_text() -> impl Strategy<Value = (u32, String)> {
        (0_u32..=9999, 1_u32..=12, 1_u32..=28).prop_map(|(year, month, day)| {
            (
                year * 10_000 + month * 100 + day,
                format!("{year:04}-{month:02}-{day:02}"),
            )
        })
    }

    proptest! {
        /// A signed integer bound's bytes order as the integers order.
        #[test]
        fn a_signed_bound_orders_as_its_value(left in any::<i64>(), right in any::<i64>()) {
            let left_key = low("BIGINT", &left.to_string());
            let right_key = low("BIGINT", &right.to_string());
            prop_assert!(left_key.is_some() && right_key.is_some());
            prop_assert_eq!(left_key.cmp(&right_key), left.cmp(&right));
        }

        /// An unsigned integer bound's bytes order as the integers order.
        #[test]
        fn an_unsigned_bound_orders_as_its_value(left in any::<u64>(), right in any::<u64>()) {
            let left_key = low("UBIGINT", &left.to_string());
            let right_key = low("UBIGINT", &right.to_string());
            prop_assert_eq!(left_key.cmp(&right_key), left.cmp(&right));
        }

        /// A finite float bound's bytes order as the floats order, written
        /// the way DuckDB writes a statistic.
        #[test]
        fn a_float_bound_orders_as_its_value(
            left in any::<f64>().prop_filter("finite", |value| value.is_finite()),
            right in any::<f64>().prop_filter("finite", |value| value.is_finite()),
        ) {
            let left_key = low("DOUBLE", &format!("{left:?}"));
            let right_key = low("DOUBLE", &format!("{right:?}"));
            prop_assert!(left_key.is_some() && right_key.is_some());
            prop_assert_eq!(
                left_key.cmp(&right_key),
                left.partial_cmp(&right).expect("both finite"),
            );
        }

        /// A text bound's bytes order as the strings order, which is the
        /// order DuckLake compares them in.
        #[test]
        fn a_text_bound_orders_as_its_value(left in ".{0,16}", right in ".{0,16}") {
            let left_key = low("VARCHAR", &left);
            let right_key = low("VARCHAR", &right);
            prop_assert_eq!(left_key.cmp(&right_key), left.trim().cmp(right.trim()));
        }

        /// A date bound's bytes order chronologically.
        #[test]
        fn a_date_bound_orders_as_its_value(
            (left, left_text) in date_text(),
            (right, right_text) in date_text(),
        ) {
            let left_key = low("DATE", &left_text);
            let right_key = low("DATE", &right_text);
            prop_assert!(left_key.is_some() && right_key.is_some());
            prop_assert_eq!(left_key.cmp(&right_key), left.cmp(&right));
        }
    }
}
