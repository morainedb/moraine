//! DuckLake column-type policy for indexes: base-type extraction and the
//! indexability check.

use crate::error::{Error, Result};

/// The base name of a DuckLake column type — `DECIMAL` from `DECIMAL(18,3)` —
/// uppercased.
#[must_use]
pub(crate) fn ducklake_base_type(column_type: &str) -> String {
    column_type
        .split('(')
        .next()
        .unwrap_or(column_type)
        .trim()
        .to_ascii_uppercase()
}

/// The DuckLake column types an index key encodes, by base name. Entry
/// derivation from Arrow and lookup coercion cover exactly these, so a type
/// absent here has no key to write or probe for.
pub(crate) const INDEXABLE_TYPES: &[&str] = &[
    "TINYINT",
    "INT8",
    "SMALLINT",
    "INT16",
    "INTEGER",
    "INT32",
    "BIGINT",
    "INT64",
    "UTINYINT",
    "UINT8",
    "USMALLINT",
    "UINT16",
    "UINTEGER",
    "UINT32",
    "UBIGINT",
    "UINT64",
    "FLOAT",
    "FLOAT32",
    "REAL",
    "DOUBLE",
    "FLOAT64",
    "BOOLEAN",
    "VARCHAR",
    "TEXT",
    "JSON",
    "BLOB",
    "UUID",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP_S",
    "TIMESTAMP_MS",
    "TIMESTAMP_US",
    "TIMESTAMP_NS",
    "TIMESTAMPTZ",
    "TIMESTAMP WITH TIME ZONE",
];

/// Refuses a column equality indexes cannot cover faithfully: anything
/// outside [`INDEXABLE_TYPES`]. A 128-bit integer and a `VARIANT` are refused
/// with the reason specific to each.
pub(crate) fn ensure_indexable(column_name: &str, column_type: &str) -> Result<()> {
    let base = ducklake_base_type(column_type);
    if matches!(base.as_str(), "HUGEINT" | "UHUGEINT" | "INT128" | "UINT128") {
        return Err(Error::Constraint(format!(
            "column {column_name} is {column_type}; a 128-bit integer is not indexable because \
             DuckDB stores it as a lossy double in Parquet"
        )));
    }
    if base == "VARIANT" {
        return Err(Error::Constraint(format!(
            "column {column_name} is {column_type}; a variant holds no single scalar value an \
             index key can encode"
        )));
    }

    if !INDEXABLE_TYPES.contains(&base.as_str()) {
        return Err(Error::Constraint(format!(
            "column {column_name} is {column_type}; an index key has no canonical encoding for \
             that type"
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_type_strips_parameters_and_uppercases() {
        assert_eq!(ducklake_base_type("DECIMAL(18,3)"), "DECIMAL");
        assert_eq!(ducklake_base_type("bigint"), "BIGINT");
        assert_eq!(ducklake_base_type("  varchar "), "VARCHAR");
    }

    #[test]
    fn unencodable_key_types_are_refused() {
        for ty in ["HUGEINT", "UHUGEINT", "INT128", "UINT128"] {
            assert!(matches!(
                ensure_indexable("c", ty),
                Err(Error::Constraint(_))
            ));
        }
        assert!(matches!(
            ensure_indexable("v", "VARIANT"),
            Err(Error::Constraint(_))
        ));
        for ty in ["BIGINT", "VARCHAR", "UUID", "TIMESTAMP_MS"] {
            assert!(ensure_indexable("c", ty).is_ok(), "{ty}");
        }
    }

    #[test]
    fn a_type_the_key_encoding_omits_is_refused() {
        for ty in [
            "DECIMAL(18,3)",
            "TIME",
            "TIME_NS",
            "TIMETZ",
            "TIME WITH TIME ZONE",
            "INTERVAL",
            "GEOMETRY",
        ] {
            assert!(
                matches!(ensure_indexable("c", ty), Err(Error::Constraint(_))),
                "{ty}"
            );
        }
    }

    #[test]
    fn every_encodable_type_is_indexable() {
        for ty in INDEXABLE_TYPES {
            assert!(ensure_indexable("c", ty).is_ok(), "{ty}");
        }
    }
}
