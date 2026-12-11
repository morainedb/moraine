//! Index selection for conjunctive SQL predicates.

use std::ops::Bound;

use super::{ReadOnlyCatalog, index_lookup::encode_range_bounds, index_probe::Probe};
use crate::store::index_encoding::encode_ordered_values;

/// Maximum candidates worth collecting during query planning.
const MAX_PREDICATE_ROWS: usize = 4096;
use crate::{CatalogSnapshot, ColumnId, IndexInfo, IndexKeyValue, IndexState, Result, TableId};

/// A supported predicate on one stored column.
#[derive(Clone, Debug)]
pub struct IndexPredicate {
    /// Stable catalog column identifier.
    pub column: ColumnId,
    /// The comparison applied to that column.
    pub comparison: IndexComparison,
}

/// Comparisons an index can use to narrow a scan.
#[derive(Clone, Debug)]
pub enum IndexComparison {
    /// Equality to any listed value. NULL keys have already been removed.
    Any(Vec<IndexKeyValue>),
    /// SQL `IS NULL`.
    IsNull,
    /// A lower bound, inclusive when the boolean is true.
    Lower(IndexKeyValue, bool),
    /// An upper bound, inclusive when the boolean is true.
    Upper(IndexKeyValue, bool),
    /// Equality to a value every live row holds, derived from column
    /// statistics rather than asked by the statement. Extends a key like
    /// [`Self::Any`] but is never residual: an index that does not consume
    /// it still answers exactly.
    Implied(IndexKeyValue),
}

impl IndexComparison {
    fn is_implied(&self) -> bool {
        matches!(self, Self::Implied(_))
    }
}

/// Candidate rows returned by an automatically selected index.
pub struct IndexPredicateRows {
    /// Stable row identifiers; the caller retains residual predicates.
    pub rows: Vec<u64>,
    /// Every supplied predicate was answered exactly.
    pub exact: bool,
}

struct Plan {
    index: IndexInfo,
    prefixes: Vec<Vec<Option<IndexKeyValue>>>,
    /// Index columns the plan narrows by.
    used: usize,
    /// Predicates the statement asked that the plan consumed.
    asked: usize,
    lower: Option<(IndexKeyValue, bool)>,
    upper: Option<(IndexKeyValue, bool)>,
}

fn plan(index: IndexInfo, predicates: &[IndexPredicate]) -> Option<Plan> {
    let mut result = Plan {
        index,
        prefixes: vec![Vec::new()],
        used: 0,
        asked: 0,
        lower: None,
        upper: None,
    };
    for column in &result.index.columns {
        let comparisons: Vec<_> = predicates
            .iter()
            .filter(|p| p.column == *column)
            .map(|p| &p.comparison)
            .collect();
        // An asked equality wins over an implied one, which only fills in.
        let asked_values = comparisons.iter().find_map(|comparison| match comparison {
            IndexComparison::Any(values) => {
                Some(values.iter().cloned().map(Some).collect::<Vec<_>>())
            }
            IndexComparison::IsNull => Some(vec![None]),
            _ => None,
        });
        let values = asked_values.clone().or_else(|| {
            comparisons.iter().find_map(|comparison| match comparison {
                IndexComparison::Implied(value) => Some(vec![Some(value.clone())]),
                _ => None,
            })
        });
        if let Some(values) = values {
            // Bound expansion of independent IN lists across composite columns.
            if result.prefixes.len().saturating_mul(values.len()) > 4096 {
                break;
            }
            result.prefixes = result
                .prefixes
                .into_iter()
                .flat_map(|prefix| {
                    values.iter().map(move |value| {
                        let mut key = prefix.clone();
                        key.push(value.clone());
                        key
                    })
                })
                .collect();
            result.used += 1;
            result.asked += usize::from(asked_values.is_some());
            continue;
        }
        // A NULL prefix can still prune, but cannot serve an ordered range.
        if result
            .prefixes
            .iter()
            .any(|prefix| prefix.iter().any(Option::is_none))
        {
            break;
        }
        for comparison in comparisons {
            match comparison {
                IndexComparison::Lower(value, inclusive) if result.lower.is_none() => {
                    result.lower = Some((value.clone(), *inclusive));
                    result.used += 1;
                    result.asked += 1;
                }
                IndexComparison::Upper(value, inclusive) if result.upper.is_none() => {
                    result.upper = Some((value.clone(), *inclusive));
                    result.used += 1;
                    result.asked += 1;
                }
                _ => {}
            }
        }
        break;
    }
    // Unique indexes store NULL-bearing keys separately. An incomplete
    // non-null prefix cannot omit that region when trailing columns are free.
    let range_columns = usize::from(result.lower.is_some() || result.upper.is_some());
    if result.index.unique
        && result.prefixes.iter().any(|prefix| {
            prefix.iter().all(Option::is_some)
                && prefix.len() + range_columns < result.index.columns.len()
        })
    {
        return None;
    }
    (result.asked > 0).then_some(result)
}

fn range_bound(
    prefix: &[IndexKeyValue],
    edge: Option<&(IndexKeyValue, bool)>,
) -> Bound<Vec<IndexKeyValue>> {
    match edge {
        Some((value, inclusive)) => {
            let mut values = prefix.to_vec();
            values.push(value.clone());
            if *inclusive {
                Bound::Included(values)
            } else {
                Bound::Excluded(values)
            }
        }
        None if prefix.is_empty() => Bound::Unbounded,
        None => Bound::Included(prefix.to_vec()),
    }
}

impl ReadOnlyCatalog {
    /// Selects a ready index for a conjunction, returning candidates or `None`.
    /// Retain the original predicates unless `exact` is true.
    /// Call on a pinned read scope with that scope's snapshot. Probes that
    /// exceed 4,096 entries decline before row location.
    ///
    ///
    /// ```no_run
    /// # async fn example(catalog: &moraine::Catalog, table: moraine::TableId,
    /// # column: moraine::ColumnId) -> moraine::Result<()> {
    /// let scope = catalog.index_read_scope().await?;
    /// {
    ///     let snapshot = scope.reads().read_scope().await?;
    ///     let predicate = moraine::IndexPredicate {
    ///         column,
    ///         comparison: moraine::IndexComparison::IsNull,
    ///     };
    ///     let candidates = scope
    ///         .reads()
    ///         .index_predicate_rows(&snapshot, table, &[predicate])
    ///         .await?;
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    /// Returns lookup errors when a selected index cannot be read.
    #[doc(hidden)]
    pub async fn index_predicate_rows_projected(
        &self,
        snapshot: &CatalogSnapshot,
        table: TableId,
        predicates: &[IndexPredicate],
    ) -> Result<Option<IndexPredicateRows>> {
        let Some(plan) = snapshot
            .indexes_of(table)
            .into_iter()
            .filter(|index| index.state == IndexState::Ready && index.derived_only)
            .filter_map(|index| plan(index, predicates))
            .max_by_key(|plan| plan.used)
        else {
            return Ok(None);
        };
        let full_keys = plan.lower.is_none()
            && plan.upper.is_none()
            && plan.prefixes.iter().all(|prefix| {
                prefix.len() == plan.index.columns.len() && prefix.iter().all(Option::is_some)
            });
        let asked = predicates
            .iter()
            .filter(|predicate| !predicate.comparison.is_implied())
            .count();
        let exact = full_keys && plan.asked == asked;
        let probes = if full_keys {
            vec![Probe::Many(
                plan.prefixes
                    .iter()
                    .map(|prefix| {
                        encode_ordered_values(prefix, &plan.index.directions, &plan.index.nulls)
                    })
                    .collect::<Result<Vec<_>>>()?,
            )]
        } else {
            plan.prefixes
                .into_iter()
                .map(|prefix| {
                    if prefix.iter().any(Option::is_none) {
                        Ok(Probe::Nulls(
                            encode_ordered_values(
                                &prefix,
                                &plan.index.directions,
                                &plan.index.nulls,
                            )?,
                            false,
                        ))
                    } else {
                        let prefix = prefix.into_iter().flatten().collect::<Vec<_>>();
                        let (lower, upper) = encode_range_bounds(
                            &plan.index,
                            plan.index.id,
                            range_bound(&prefix, plan.lower.as_ref()),
                            range_bound(&prefix, plan.upper.as_ref()),
                        )?;
                        Ok(Probe::Range(lower, upper, false))
                    }
                })
                .collect::<Result<Vec<_>>>()?
        };
        let mut rows = Vec::new();
        for probe in probes {
            rows.extend(
                self.probe_limited(
                    table,
                    plan.index.id,
                    probe,
                    MAX_PREDICATE_ROWS + 1 - rows.len(),
                )
                .await?
                .iter()
                .copied(),
            );
            if rows.len() > MAX_PREDICATE_ROWS {
                return Ok(None);
            }
        }
        rows.sort_unstable();
        rows.dedup();
        Ok(Some(IndexPredicateRows { rows, exact }))
    }
}

impl ReadOnlyCatalog {
    /// Resolves a set of complete equality keys over `columns`, named in any
    /// order, through a ready index over those columns, filling any further
    /// index column from `implied`, the constants every live row holds.
    /// Every key is answered in full. Returns `None` when no such index exists
    /// or the set exceeds 4,096 keys or rows.
    ///
    /// # Errors
    /// Returns [`Error::Constraint`](crate::Error::Constraint) for a key that
    /// does not name every column, or a lookup error when the index cannot be
    /// read.
    #[doc(hidden)]
    pub async fn index_key_rows_projected(
        &self,
        snapshot: &CatalogSnapshot,
        table: TableId,
        columns: &[ColumnId],
        keys: &[Vec<IndexKeyValue>],
        implied: &[(ColumnId, IndexKeyValue)],
    ) -> Result<Option<Vec<u64>>> {
        if keys.len() > MAX_PREDICATE_ROWS || columns.is_empty() {
            return Ok(None);
        }
        let Some(index) = snapshot
            .indexes_of(table)
            .into_iter()
            .filter(|index| index.state == IndexState::Ready && index.derived_only)
            .find(|index| {
                columns.iter().all(|column| index.columns.contains(column))
                    && index.columns.iter().all(|column| {
                        columns.contains(column)
                            || implied.iter().any(|(implied, _)| implied == column)
                    })
            })
        else {
            return Ok(None);
        };
        let mut ordered = Vec::with_capacity(keys.len());
        for key in keys {
            if key.len() != columns.len() {
                return Err(crate::Error::Constraint(format!(
                    "index key set: a key of {} values does not name the {} columns",
                    key.len(),
                    columns.len()
                )));
            }
            let values = index
                .columns
                .iter()
                .map(
                    |column| match columns.iter().position(|named| named == column) {
                        Some(position) => key.get(position).cloned(),
                        None => implied
                            .iter()
                            .find(|(implied, _)| implied == column)
                            .map(|(_, value)| value.clone()),
                    },
                )
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    crate::Error::Constraint("index key set: columns repeat".to_owned())
                })?;
            ordered.push(encode_ordered_values(
                &values.into_iter().map(Some).collect::<Vec<_>>(),
                &index.directions,
                &index.nulls,
            )?);
        }
        let mut rows = self
            .probe_limited(
                table,
                index.id,
                Probe::Many(ordered),
                MAX_PREDICATE_ROWS + 1,
            )
            .await?
            .to_vec();
        if rows.len() > MAX_PREDICATE_ROWS {
            return Ok(None);
        }
        rows.sort_unstable();
        rows.dedup();
        Ok(Some(rows))
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc};

    use IndexComparison::{Any, Implied, IsNull, Lower, Upper};
    use object_store::memory::InMemory;

    use super::*;
    use crate::{
        Catalog, CatalogOptions, ColumnDef, FileIndexEntry, IndexDef, IndexId, IndexMaintenance,
        InlineChunk, IntWidth,
    };

    fn number(value: i128) -> IndexKeyValue {
        IndexKeyValue::Int {
            value,
            width: IntWidth::I64,
        }
    }

    #[tokio::test]
    async fn composite_predicates_resolve_against_a_real_pinned_store() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        for (comparisons, expected) in [
            (
                vec![(b, Any(vec![number(2)])), (a, Any(vec![number(0)]))],
                vec![1],
            ),
            (
                vec![
                    (a, Any(vec![number(0), number(1)])),
                    (b, Any(vec![number(1), number(3)])),
                ],
                vec![0, 2],
            ),
            (vec![(a, Any(vec![number(1)])), (b, IsNull)], vec![3]),
            (
                vec![
                    (a, Any(vec![number(0)])),
                    (b, Lower(number(1), false)),
                    (b, Upper(number(2), true)),
                ],
                vec![1],
            ),
            (vec![(a, Any(vec![number(0)]))], vec![0, 1]),
            (vec![(a, Any(vec![]))], vec![]),
        ] {
            let predicates = comparisons
                .into_iter()
                .map(|(column, comparison)| IndexPredicate { column, comparison })
                .collect::<Vec<_>>();
            let result = reads
                .index_predicate_rows_projected(&snapshot, table, &predicates)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.rows, expected);
        }
        assert!(
            reads
                .index_predicate_rows_projected(
                    &snapshot,
                    table,
                    &[IndexPredicate {
                        column: b,
                        comparison: Any(vec![number(2)])
                    }]
                )
                .await
                .unwrap()
                .is_none()
        );
        drop(scope);
        catalog.close().await.unwrap();
    }

    async fn seed(catalog: &Catalog, unique: bool) -> (TableId, ColumnId, ColumnId) {
        let ids = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let table = tx.create_table(
                    schema,
                    "t",
                    &["a", "b"].map(|name| ColumnDef {
                        name: name.into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }),
                )?;
                let columns = tx.columns_of(table);
                let index = tx.create_index(
                    table,
                    &IndexDef {
                        name: "by_ab".into(),
                        columns: columns.iter().map(|column| column.id).collect(),
                        unique,
                    },
                    &[],
                )?;
                let entries = [(0, Some(1)), (0, Some(2)), (1, Some(3)), (1, None)]
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, (a, b))| FileIndexEntry {
                        index,
                        ordinal: ordinal as u64,
                        values: vec![Some(number(a)), b.map(number)],
                    })
                    .collect::<Vec<_>>();
                tx.inline_insert_fixture(
                    table,
                    &InlineChunk {
                        schema_version: 0,
                        row_count: 4,
                        arrow_schema: b"schema".to_vec(),
                        arrow_body: b"rows".to_vec(),
                    },
                    &entries,
                )?;
                ids.set(Some((table, columns[0].id, columns[1].id)));
                Ok(())
            })
            .await
            .unwrap();
        ids.get().unwrap()
    }

    #[tokio::test]
    async fn a_unique_prefix_does_not_omit_null_bearing_trailing_keys() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, true).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let snapshot = scope.reads().materialized().await.unwrap();
        let predicate = IndexPredicate {
            column: a,
            comparison: Any(vec![number(1)]),
        };
        assert!(
            scope
                .reads()
                .index_predicate_rows_projected(&snapshot, table, std::slice::from_ref(&predicate))
                .await
                .unwrap()
                .is_none()
        );
        let result = scope
            .reads()
            .index_predicate_rows_projected(
                &snapshot,
                table,
                &[
                    predicate,
                    IndexPredicate {
                        column: b,
                        comparison: IsNull,
                    },
                ],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.rows, vec![3]);
        drop(scope);
        catalog.close().await.unwrap();
    }

    #[tokio::test]
    async fn broad_predicates_decline_instead_of_collecting_all_matches() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let info = catalog
            .materialized()
            .await
            .unwrap()
            .indexes_of(table)
            .remove(0);
        let transaction = catalog.begin_write_tx().unwrap();
        for value in [Some(number(1)), None] {
            for row_id in 100..5100 {
                let (key, _) = crate::store::index_encoding::encode_ordered_index_entry(
                    &[Some(number(0)), value.clone()],
                    &info.directions,
                    &info.nulls,
                    info.id.get(),
                    false,
                    row_id,
                )
                .unwrap();
                transaction.put(key, []).unwrap();
            }
        }
        transaction.commit().await.unwrap();
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        for comparisons in [
            vec![(a, Any(vec![number(0)])), (b, Any(vec![number(1)]))],
            vec![(a, Lower(number(0), true))],
            vec![(a, Any(vec![number(0)])), (b, IsNull)],
        ] {
            let predicates = comparisons
                .into_iter()
                .map(|(column, comparison)| IndexPredicate { column, comparison })
                .collect::<Vec<_>>();
            assert!(
                reads
                    .index_predicate_rows_projected(&snapshot, table, &predicates)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            reads
                .index_lookup(table, info.id, &[number(0), number(1)])
                .await
                .unwrap()
                .len()
                > 4096
        );
        drop(scope);
        catalog.close().await.unwrap();
    }

    /// A single-column table with a unique index the catalog built from its own
    /// reads, and the index's id.
    async fn catalog_built_index(catalog: &Catalog) -> (TableId, ColumnId, IndexId) {
        let ids = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let table = tx.create_table(
                    schema,
                    "t",
                    &[ColumnDef {
                        name: "a".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                ids.set(Some((table, tx.columns_of(table)[0].id)));
                Ok(())
            })
            .await
            .unwrap();
        let (table, a) = ids.get().unwrap();
        let index = catalog
            .create_index(
                table,
                &IndexDef {
                    name: "by_a".into(),
                    columns: vec![a],
                    unique: true,
                },
                &[],
                IndexMaintenance::Synchronous,
                None,
                "",
            )
            .await
            .unwrap();
        (table, a, index)
    }

    /// The index's record and whether a full-key probe on `a = 7` is exact.
    async fn derived_and_exact(
        catalog: &Catalog,
        table: TableId,
        a: ColumnId,
        index: IndexId,
    ) -> (bool, bool, usize) {
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let info = snapshot
            .indexes_of(table)
            .into_iter()
            .find(|info| info.id == index)
            .unwrap();
        let predicates = [IndexPredicate {
            column: a,
            comparison: Any(vec![number(7)]),
        }];
        let result = reads
            .index_predicate_rows_projected(&snapshot, table, &predicates)
            .await
            .unwrap()
            .unwrap();
        (info.derived_only, result.exact, result.rows.len())
    }

    /// An index the catalog built from its own reads answers a full-key probe
    /// exactly from catalog-owned entries.
    #[tokio::test]
    async fn a_catalog_built_index_is_exact() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, index) = catalog_built_index(&catalog).await;
        assert_eq!(
            derived_and_exact(&catalog, table, a, index).await,
            (true, true, 0)
        );
        catalog.close().await.unwrap();
    }

    /// A key set names its columns in any order and resolves exactly the rows
    /// holding one of its keys, never a row the keys' cross product would add.
    #[tokio::test]
    async fn key_sets_resolve_their_keys_and_nothing_the_cross_product_adds() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();

        let result = reads
            .index_key_rows_projected(
                &snapshot,
                table,
                &[b, a],
                &[vec![number(2), number(0)], vec![number(3), number(1)]],
                &[],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, vec![1, 2]);

        // (0,1) and (1,2): the cross product holds (0,2), which row 1 carries.
        let result = reads
            .index_key_rows_projected(
                &snapshot,
                table,
                &[a, b],
                &[vec![number(0), number(1)], vec![number(1), number(2)]],
                &[],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, vec![0]);

        assert!(
            reads
                .index_key_rows_projected(&snapshot, table, &[a], &[vec![number(0)]], &[])
                .await
                .unwrap()
                .is_none(),
            "a key set needs an index over exactly its columns"
        );
        assert!(matches!(
            reads
                .index_key_rows_projected(&snapshot, table, &[a, b], &[vec![number(0)]], &[])
                .await,
            Err(crate::Error::Constraint(_))
        ));
        catalog.close().await.unwrap();
    }

    /// A key set wider than the planner collects declines like a broad
    /// predicate.
    #[tokio::test]
    async fn broad_key_sets_decline() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let keys = (0..4097i128)
            .map(|key| vec![number(key), number(key)])
            .collect::<Vec<_>>();
        assert!(
            reads
                .index_key_rows_projected(&snapshot, table, &[a, b], &keys, &[])
                .await
                .unwrap()
                .is_none()
        );
        catalog.close().await.unwrap();
    }

    /// A catalog-built index answers a key set exactly from catalog-owned
    /// entries.
    #[tokio::test]
    async fn a_catalog_built_index_answers_key_sets_exactly() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, _) = catalog_built_index(&catalog).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let result = reads
            .index_key_rows_projected(&snapshot, table, &[a], &[vec![number(7)]], &[])
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_empty());
        catalog.close().await.unwrap();
    }

    /// A three-column table with a catalog-built unique index over `(a, b)` and
    /// no rows.
    async fn catalog_built_composite(catalog: &Catalog) -> (TableId, ColumnId, ColumnId, ColumnId) {
        let ids = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let table = tx.create_table(
                    schema,
                    "t",
                    &["a", "b", "c"].map(|name| ColumnDef {
                        name: name.into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }),
                )?;
                let columns = tx.columns_of(table);
                ids.set(Some((table, columns[0].id, columns[1].id, columns[2].id)));
                Ok(())
            })
            .await
            .unwrap();
        let (table, a, b, c) = ids.get().unwrap();
        catalog
            .create_index(
                table,
                &IndexDef {
                    name: "by_ab".into(),
                    columns: vec![a, b],
                    unique: true,
                },
                &[],
                IndexMaintenance::Synchronous,
                None,
                "",
            )
            .await
            .unwrap();
        (table, a, b, c)
    }

    /// An implied equality extends the key prefix like any equality, but is
    /// never residual: one the index does not consume costs no exactness, and
    /// one alone, with nothing the statement asked, plans nothing.
    #[tokio::test]
    async fn an_implied_constant_extends_the_key_but_is_never_residual() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let probe = |predicates: Vec<(ColumnId, IndexComparison)>| {
            let predicates = predicates
                .into_iter()
                .map(|(column, comparison)| IndexPredicate { column, comparison })
                .collect::<Vec<_>>();
            let reads = &reads;
            let snapshot = &snapshot;
            async move {
                reads
                    .index_predicate_rows_projected(snapshot, table, &predicates)
                    .await
            }
        };
        assert!(
            probe(vec![(b, Any(vec![number(2)]))])
                .await
                .unwrap()
                .is_none(),
            "no leading predicate"
        );
        let result = probe(vec![(b, Any(vec![number(2)])), (a, Implied(number(0)))])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.rows, vec![1]);
        assert!(
            probe(vec![(a, Implied(number(0)))])
                .await
                .unwrap()
                .is_none(),
            "an implied constant alone asks nothing"
        );
        catalog.close().await.unwrap();

        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b, c) = catalog_built_composite(&catalog).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let predicates = [
            IndexPredicate {
                column: c,
                comparison: Implied(number(5)),
            },
            IndexPredicate {
                column: a,
                comparison: Implied(number(0)),
            },
            IndexPredicate {
                column: b,
                comparison: Any(vec![number(2)]),
            },
        ];
        let result = reads
            .index_predicate_rows_projected(&snapshot, table, &predicates)
            .await
            .unwrap()
            .unwrap();
        assert!(
            result.exact,
            "an unconsumed implied constant is not residual"
        );
        assert!(result.rows.is_empty());
        catalog.close().await.unwrap();
    }

    /// A key set may lean on implied constants for the index columns it does
    /// not name, and an implied constant on a column outside the index is
    /// ignored.
    #[tokio::test]
    async fn key_sets_complete_their_columns_from_implied_constants() {
        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b) = seed(&catalog, false).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        assert!(
            reads
                .index_key_rows_projected(&snapshot, table, &[b], &[vec![number(2)]], &[])
                .await
                .unwrap()
                .is_none()
        );
        let result = reads
            .index_key_rows_projected(
                &snapshot,
                table,
                &[b],
                &[vec![number(2)], vec![number(3)]],
                &[(a, number(0))],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, vec![1]);
        catalog.close().await.unwrap();

        let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
            .await
            .unwrap();
        let (table, a, b, c) = catalog_built_composite(&catalog).await;
        let scope = catalog.index_read_scope().await.unwrap();
        let reads = scope.reads();
        let snapshot = reads.materialized().await.unwrap();
        let result = reads
            .index_key_rows_projected(
                &snapshot,
                table,
                &[b],
                &[vec![number(2)]],
                &[(c, number(5)), (a, number(0))],
            )
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_empty());
        catalog.close().await.unwrap();
    }
}
