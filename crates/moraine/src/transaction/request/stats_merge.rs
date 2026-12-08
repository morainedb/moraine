//! Widening a request's column statistics over a premise's: the merge a
//! replay performs when a concurrent commit moved the row it computed
//! against.

/// Which end of a column's range a bound is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bound {
    Lower,
    Upper,
}

/// Widens one bound over another by the column's type. `None` — unknown —
/// when either side is unknown, when a value does not parse as its type,
/// or when the type has no order this can read.
pub(crate) fn merge_bound(
    column_type: &str,
    premise: Option<&str>,
    member: Option<&str>,
    bound: Bound,
) -> Option<String> {
    let (premise, member) = (premise?, member?);
    let ordering = compare(column_type, premise, member)?;
    let keep_premise = match bound {
        Bound::Lower => ordering.is_le(),
        Bound::Upper => ordering.is_ge(),
    };
    Some(if keep_premise { premise } else { member }.to_owned())
}

/// Orders two values of `column_type` as DuckLake writes them.
fn compare(column_type: &str, left: &str, right: &str) -> Option<std::cmp::Ordering> {
    let normalized = column_type
        .split('(')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_uppercase();
    match normalized.as_str() {
        "TINYINT" | "SMALLINT" | "INTEGER" | "INT" | "BIGINT" | "HUGEINT" | "UTINYINT"
        | "USMALLINT" | "UINTEGER" | "UBIGINT" | "UHUGEINT" => Some(
            left.trim()
                .parse::<i128>()
                .ok()?
                .cmp(&right.trim().parse::<i128>().ok()?),
        ),
        "FLOAT" | "REAL" | "DOUBLE" => left
            .trim()
            .parse::<f64>()
            .ok()?
            .partial_cmp(&right.trim().parse::<f64>().ok()?),
        "DECIMAL" | "NUMERIC" => compare_decimal(left.trim(), right.trim()),
        "VARCHAR"
        | "TEXT"
        | "STRING"
        | "CHAR"
        | "BOOLEAN"
        | "BOOL"
        | "DATE"
        | "TIME"
        | "TIMETZ"
        | "TIMESTAMP"
        | "TIMESTAMPTZ"
        | "TIMESTAMP_S"
        | "TIMESTAMP_MS"
        | "TIMESTAMP_NS"
        | "TIMESTAMP WITH TIME ZONE"
        | "TIME WITH TIME ZONE"
        | "UUID" => Some(left.cmp(right)),
        _ => None,
    }
}

/// Orders two decimal literals without going through a float: sign, then
/// integer digits by length and value, then fraction digits padded out.
fn compare_decimal(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    use std::cmp::Ordering;

    fn parts(text: &str) -> Option<(bool, String, String)> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if integer.is_empty() && fraction.is_empty() {
            return None;
        }
        if !integer.bytes().all(|b| b.is_ascii_digit())
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let integer = integer.trim_start_matches('0');
        let fraction = fraction.trim_end_matches('0');
        let zero = integer.is_empty() && fraction.is_empty();
        Some((negative && !zero, integer.to_owned(), fraction.to_owned()))
    }

    let (left_negative, left_integer, left_fraction) = parts(left)?;
    let (right_negative, right_integer, right_fraction) = parts(right)?;
    let magnitude = left_integer
        .len()
        .cmp(&right_integer.len())
        .then_with(|| left_integer.cmp(&right_integer))
        .then_with(|| {
            let width = left_fraction.len().max(right_fraction.len());
            format!("{left_fraction:0<width$}").cmp(&format!("{right_fraction:0<width$}"))
        });
    Some(match (left_negative, right_negative) {
        (false, false) => magnitude,
        (true, true) => magnitude.reverse(),
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
    })
}

/// A presence flag over two sides: known true if either is, known false
/// only if both are, else unknown.
pub(crate) fn merge_flag(premise: Option<bool>, member: Option<bool>) -> Option<bool> {
    match (premise, member) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

/// Exactness survives a merge only when both sides had it.
pub(crate) fn merge_exact(premise: Option<bool>, member: Option<bool>) -> Option<bool> {
    match (premise, member) {
        (Some(left), Some(right)) => Some(left && right),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_merge_by_the_columns_type_not_its_text() {
        assert_eq!(
            merge_bound("BIGINT", Some("9"), Some("10"), Bound::Lower).as_deref(),
            Some("9")
        );
        assert_eq!(
            merge_bound("BIGINT", Some("9"), Some("10"), Bound::Upper).as_deref(),
            Some("10")
        );
        assert_eq!(
            merge_bound("VARCHAR", Some("9"), Some("10"), Bound::Lower).as_deref(),
            Some("10")
        );
        assert_eq!(
            merge_bound("DOUBLE", Some("-1.5"), Some("2"), Bound::Lower).as_deref(),
            Some("-1.5")
        );
        assert_eq!(
            merge_bound("DATE", Some("2024-01-02"), Some("2023-12-31"), Bound::Upper).as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(
            merge_bound("BOOLEAN", Some("true"), Some("false"), Bound::Lower).as_deref(),
            Some("false")
        );
    }

    #[test]
    fn an_unknown_bound_on_either_side_leaves_the_merge_unknown() {
        assert_eq!(merge_bound("BIGINT", None, Some("1"), Bound::Lower), None);
        assert_eq!(merge_bound("BIGINT", Some("1"), None, Bound::Upper), None);
        assert_eq!(
            merge_bound("BLOB", Some("a"), Some("b"), Bound::Lower),
            None,
            "unorderable"
        );
        assert_eq!(
            merge_bound("BIGINT", Some("x"), Some("1"), Bound::Lower),
            None,
            "unparseable"
        );
    }
}
