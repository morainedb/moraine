//! Equality, range, and NULL index lookups.

use std::{
    ops::Bound,
    time::{Duration, Instant},
};

use futures::{StreamExt, stream::FuturesUnordered};
use tracing::info;

use super::{ReadOnlyCatalog, index_probe::Probe};
use crate::{
    catalog::{IndexId, IndexInfo, IndexState, TableId},
    error::{Error, Result},
    store::{
        handle::{ReadHandle, ReadSession, ScanOrder},
        index_encoding::{
            CanonicalKey, Direction, IndexKeyValue, NullOrder, encode_ordered_values,
        },
        read,
    },
    telemetry::milliseconds,
    transaction::index_maintenance,
};

/// Exact probes kept in flight by one batched index lookup.
const INDEX_LOOKUP_CONCURRENCY: usize = 512;

#[derive(Default)]
struct LookupMetrics {
    /// Time until a ready definition was in hand.
    head: Duration,
    probe_window: Duration,
    probe_service: Duration,
    hits: u64,
    misses: u64,
    peak_in_flight: u64,
}

struct LookupResolution {
    row_ids: Vec<u64>,
    metrics: LookupMetrics,
}

/// Probe tasks one batched lookup may run at once. A probe is synchronous
/// between its await points, so putting every probe of a batch in flight on
/// one task costs what a loop costs; tasks are what put more than one core
/// on the batch.
fn probe_tasks() -> usize {
    std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .saturating_mul(2)
        .clamp(2, 32)
}

/// Keys below which a batch resolves on the caller's task. Spawning costs
/// more than it saves once a batch is small enough that one core finishes
/// it while the tasks are still being set up.
const CHUNKED_PROBE_KEYS: usize = 16;

/// Resolves the batch as one adjacent run per task. The keys arrive sorted,
/// so a chunk walks neighbouring entries and the tasks divide the batch
/// rather than interleaving on it.
async fn resolve_chunked(
    owned: &crate::store::handle::OwnedReadHandle,
    index_id: u64,
    unique: bool,
    encoded: Vec<CanonicalKey>,
) -> Result<LookupResolution> {
    let started = Instant::now();
    let tasks = encoded.len().min(probe_tasks()).max(1);
    let size = encoded.len().div_ceil(tasks);

    let mut joined = Vec::with_capacity(tasks);
    for chunk in encoded.chunks(size) {
        let owned = owned.clone();
        let keys = chunk.to_vec();
        joined.push(tokio::spawn(async move {
            // The chunk's own probes stay in flight against each other. A
            // task is what puts a core on the batch; keeping the probes
            // concurrent inside it is what keeps an index whose probes park
            // on a read as overlapped as it was before the batch divided.
            let held = &owned;
            let mut probes: FuturesUnordered<_> = keys
                .iter()
                .map(|key| async move {
                    let started = Instant::now();
                    let found =
                        index_maintenance::lookup_row_ids(held.borrow(), index_id, unique, key)
                            .await;
                    (found, started.elapsed())
                })
                .collect();

            let mut rows = Vec::new();
            let (mut hits, mut misses) = (0u64, 0u64);
            let mut service = Duration::ZERO;
            while let Some((found, elapsed)) = probes.next().await {
                let found = found?;
                service = service.saturating_add(elapsed);
                if found.is_empty() {
                    misses = misses.saturating_add(1);
                } else {
                    hits = hits.saturating_add(1);
                    rows.extend(found);
                }
            }
            Ok::<_, Error>((rows, hits, misses, service))
        }));
    }

    let mut metrics = LookupMetrics {
        peak_in_flight: u64::try_from(tasks).unwrap_or(u64::MAX),
        ..LookupMetrics::default()
    };
    let mut row_ids = Vec::new();
    for task in joined {
        let (rows, hits, misses, service) = task
            .await
            .map_err(|error| Error::Interrupted(error.to_string()))??;
        row_ids.extend(rows);
        metrics.hits = metrics.hits.saturating_add(hits);
        metrics.misses = metrics.misses.saturating_add(misses);
        metrics.probe_service = metrics.probe_service.saturating_add(service);
    }
    metrics.probe_window = started.elapsed();

    row_ids.sort_unstable();
    row_ids.dedup();
    Ok(LookupResolution { row_ids, metrics })
}

async fn resolve_encoded(
    handle: ReadHandle<'_>,
    index_id: u64,
    unique: bool,
    encoded: Vec<CanonicalKey>,
) -> Result<LookupResolution> {
    let mut metrics = LookupMetrics {
        ..LookupMetrics::default()
    };
    let mut pending = encoded.into_iter();
    let mut probes = FuturesUnordered::new();
    let mut row_ids = Vec::new();
    let mut first_probe = None;
    let mut last_completion = None;
    let mut exhausted = false;

    loop {
        while !exhausted && probes.len() < INDEX_LOOKUP_CONCURRENCY {
            let Some(key) = pending.next() else {
                exhausted = true;
                break;
            };
            first_probe.get_or_insert_with(Instant::now);
            probes.push(async move {
                let started = Instant::now();
                let found = index_maintenance::lookup_row_ids(handle, index_id, unique, &key).await;
                (found, started.elapsed(), Instant::now())
            });
        }
        metrics.peak_in_flight = metrics
            .peak_in_flight
            .max(u64::try_from(probes.len()).unwrap_or(u64::MAX));

        let Some((found, service, completed)) = probes.next().await else {
            break;
        };
        let found = found?;
        metrics.probe_service = metrics.probe_service.saturating_add(service);
        last_completion = Some(completed);
        if found.is_empty() {
            metrics.misses = metrics.misses.saturating_add(1);
        } else {
            metrics.hits = metrics.hits.saturating_add(1);
            row_ids.extend(found);
        }
    }

    if let (Some(first), Some(last)) = (first_probe, last_completion) {
        metrics.probe_window = last.saturating_duration_since(first);
    }
    row_ids.sort_unstable();
    row_ids.dedup();
    Ok(LookupResolution { row_ids, metrics })
}

impl ReadOnlyCatalog {
    /// Resolves an equality lookup to the rows currently holding `values`.
    ///
    /// Head-only: the lookup resolves the current head and probes the
    /// `index` subspace against it, so the entries and the catalog they
    /// resolve against are one consistent cut. Entries are live-only, so
    /// there is no time-travel variant. Returns stable row ids; the caller
    /// applies delete files as any DuckLake scan does.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the index does not exist,
    /// [`Error::IndexBuilding`] if its staged backfill has not completed,
    /// [`Error::Constraint`] if a value exceeds the size cap, or a store
    /// error if the scan fails.
    pub async fn index_lookup(
        &self,
        table: TableId,
        index: IndexId,
        values: &[IndexKeyValue],
    ) -> Result<Vec<u64>> {
        self.index_lookup_many(table, index, &[values.to_vec()])
            .await
    }

    /// Resolves an `IN` lookup to the union of rows currently holding any
    /// complete equality key in `keys`.
    ///
    /// Duplicate keys are probed once and duplicate row ids are returned
    /// once. An empty key set returns no rows after validating that the index
    /// exists and is ready. The whole batch resolves against one head view,
    /// so every result belongs to the same consistent cut.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the index does not exist,
    /// [`Error::IndexBuilding`] if its staged backfill has not completed,
    /// [`Error::Constraint`] if a key is partial or exceeds the size cap, or
    /// a store error if a probe fails.
    pub async fn index_lookup_many(
        &self,
        table: TableId,
        index: IndexId,
        keys: &[Vec<IndexKeyValue>],
    ) -> Result<Vec<u64>> {
        let started = Instant::now();
        let mut session = None;
        let index_row_ids = self
            .lookup_at_head(&mut session, table, index, async |handle, info| {
                let head = started.elapsed();
                let encoded = encode_lookup_keys(keys, &info, index)?;
                // A non-unique probe is a prefix scan, whose cost is building
                // the iterator rather than reading what it returns, so a
                // batch of them divides across tasks. A unique probe is a
                // point read and stays on the caller's task.
                let chunked = (!info.unique && encoded.len() >= CHUNKED_PROBE_KEYS)
                    .then(|| self.owned_read_handle());
                self.scoped_probe(table, index, Probe::Many(encoded.clone()), async || {
                    let mut resolution = match &chunked {
                        Some(owned) => {
                            resolve_chunked(owned, index.get(), info.unique, encoded).await?
                        }
                        None => resolve_encoded(handle, index.get(), info.unique, encoded).await?,
                    };
                    resolution.metrics.head = head;
                    // One line per resolved lookup, and only what naming it
                    // costs nothing to carry: a probe reused inside a
                    // transaction resolves once, and this is what says so.
                    // At `info`: one record per resolved probe, and an
                    // index read resolves at bind, so this is where a slow
                    // statement's cost first becomes visible.
                    //
                    // The split is what makes a slow one actionable.
                    // `head_ms` is everything before the first probe --
                    // resolving the view and a ready definition -- and
                    // `probe_window_ms` is first probe to last completion,
                    // so a lookup slow in one is not slow in the other.
                    // `probe_service_ms` sums the probes themselves, and
                    // against the window it says whether they overlapped:
                    // service near the window means they ran one at a time
                    // however many were allowed in flight.
                    info!(
                        table_id = table.get(),
                        index_id = index.get(),
                        lookup_keys = keys.len(),
                        head_ms = milliseconds(resolution.metrics.head),
                        probe_window_ms = milliseconds(resolution.metrics.probe_window),
                        probe_service_ms = milliseconds(resolution.metrics.probe_service),
                        peak_in_flight = resolution.metrics.peak_in_flight,
                        hits = resolution.metrics.hits,
                        misses = resolution.metrics.misses,
                        row_ids = resolution.row_ids.len(),
                        lookup_ms = milliseconds(started.elapsed()),
                        "index lookup resolved"
                    );
                    Ok(resolution.row_ids)
                })
                .await
            })
            .await;
        finish_session(session);

        index_row_ids.map(crate::cache::shared::Shared::into_owned)
    }

    /// Resolves a comparison query to the rows whose indexed value falls
    /// between `lower` and `upper` (`<`, `<=`, `>`, `>=`, `BETWEEN`, and their
    /// half-open forms via [`Bound::Unbounded`]). Each bound names the leading
    /// columns' values; equality is the degenerate closed `[v, v]` range.
    ///
    /// Head-only and candidate-returning, exactly like
    /// [`index_lookup`](Self::index_lookup). Results are in the index's
    /// stored order, or its exact opposite when `reverse` is set.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] if the index does not exist,
    /// [`Error::IndexBuilding`] if its staged backfill has not completed,
    /// [`Error::Constraint`] if a bound value exceeds the size cap, or a
    /// store error if the scan fails.
    pub async fn index_range(
        &self,
        table: TableId,
        index: IndexId,
        lower: Bound<Vec<IndexKeyValue>>,
        upper: Bound<Vec<IndexKeyValue>>,
        reverse: bool,
    ) -> Result<Vec<u64>> {
        let mut session = None;
        let range_row_ids = self
            .lookup_at_head(&mut session, table, index, async |handle, info| {
                let (byte_lower, byte_upper) =
                    encode_range_bounds(&info, index, lower.clone(), upper.clone())?;
                let leading_nulls = info.nulls.first().copied().unwrap_or(NullOrder::Last);

                self.scoped_probe(
                    table,
                    index,
                    Probe::Range(byte_lower.clone(), byte_upper.clone(), reverse),
                    async || {
                        index_maintenance::range_row_ids(
                            handle,
                            index.get(),
                            info.unique,
                            leading_nulls,
                            byte_lower,
                            byte_upper,
                            ScanOrder::from_reverse(reverse),
                        )
                        .await
                    },
                )
                .await
            })
            .await;
        finish_session(session);

        range_row_ids.map(crate::cache::shared::Shared::into_owned)
    }

    /// Resolves an `IS NULL` query to the rows whose leading indexed columns
    /// match `prefix` — a leading run of `Some(value)` (equality) and `None`
    /// (`IS NULL`) predicates. The prefix must cover leading columns
    /// contiguously and name at least one `IS NULL`.
    ///
    /// Head-only and candidate-returning like
    /// [`index_lookup`](Self::index_lookup).
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] if the index does not exist,
    /// [`Error::IndexBuilding`] while its staged backfill runs, or
    /// [`Error::Constraint`] if the prefix is empty, longer than the index,
    /// or names no `IS NULL`.
    pub async fn index_nulls(
        &self,
        table: TableId,
        index: IndexId,
        prefix: Vec<Option<IndexKeyValue>>,
        reverse: bool,
    ) -> Result<Vec<u64>> {
        let mut session = None;
        let null_prefix_row_ids = self
            .lookup_at_head(&mut session, table, index, async |handle, info| {
                if prefix.is_empty() || prefix.len() > info.columns.len() {
                    return Err(Error::Constraint(format!(
                        "index_nulls: a prefix of {} predicates does not fit the {}-column index \
                         {index}",
                        prefix.len(),
                        info.columns.len()
                    )));
                }
                if prefix.iter().all(Option::is_some) {
                    return Err(Error::Constraint(
                        "index_nulls: the prefix names no IS NULL; use index_lookup for pure \
                         equality"
                            .to_owned(),
                    ));
                }

                let key = encode_ordered_values(&prefix, &info.directions, &info.nulls)?;

                self.scoped_probe(
                    table,
                    index,
                    Probe::Nulls(key.clone(), reverse),
                    async || {
                        index_maintenance::null_prefix_row_ids(
                            handle,
                            index.get(),
                            &key,
                            ScanOrder::from_reverse(reverse),
                        )
                        .await
                    },
                )
                .await
            })
            .await;
        finish_session(session);

        null_prefix_row_ids.map(crate::cache::shared::Shared::into_owned)
    }

    /// A bounded optimizer probe; a full buffer signals possible overflow.
    pub(super) async fn probe_limited(
        &self,
        table: TableId,
        index: IndexId,
        probe: Probe,
        limit: usize,
    ) -> Result<crate::cache::shared::Shared<Vec<u64>>> {
        let mut session = None;
        let rows = self
            .lookup_at_head(&mut session, table, index, async |handle, info| {
                self.scoped_probe(
                    table,
                    index,
                    Probe::Limited(Box::new(probe.clone()), limit),
                    async || match &probe {
                        Probe::Many(keys) => {
                            let mut probes = futures::stream::iter(keys)
                                .map(|key| {
                                    index_maintenance::lookup_row_ids_limited(
                                        handle,
                                        index.get(),
                                        info.unique,
                                        key,
                                        limit,
                                    )
                                })
                                .buffer_unordered(probe_tasks());
                            let mut rows = Vec::new();
                            while let Some(found) = probes.next().await {
                                let found = found?;
                                rows.extend(found.into_iter().take(limit - rows.len()));
                                if rows.len() == limit {
                                    break;
                                }
                            }
                            Ok(rows)
                        }
                        Probe::Range(lower, upper, reverse) => {
                            index_maintenance::range_row_ids_limited(
                                handle,
                                index.get(),
                                info.unique,
                                info.nulls.first().copied().unwrap_or(NullOrder::Last),
                                (lower.clone(), upper.clone()),
                                ScanOrder::from_reverse(*reverse),
                                limit,
                            )
                            .await
                        }
                        Probe::Nulls(prefix, reverse) => {
                            index_maintenance::null_prefix_row_ids_limited(
                                handle,
                                index.get(),
                                prefix,
                                ScanOrder::from_reverse(*reverse),
                                limit,
                            )
                            .await
                        }
                        Probe::Limited(..) => {
                            Err(Error::Constraint("nested limited index probe".into()))
                        }
                    },
                )
                .await
            })
            .await;
        finish_session(session);
        rows
    }

    /// Resolves `index` at the head and runs `lookup` over its entries. A
    /// warm read-write handle serves the definition from its held view and
    /// probes without a transaction; a pass the view moved under, and every
    /// other handle, runs under a read session opened into `session`, which
    /// the caller finishes.
    async fn lookup_at_head<'s, T>(
        &'s self,
        session: &'s mut Option<ReadSession>,
        table: TableId,
        index: IndexId,
        lookup: impl AsyncFn(ReadHandle<'s>, IndexInfo) -> Result<T>,
    ) -> Result<T> {
        let handle = Option::insert(session, self.begin_read().await?).handle();
        read::consistent(handle, || async {
            let value: crate::store::proto::IndexValue = read::read_singleton(
                handle,
                crate::store::key::Key::current(crate::store::key::EntityKey::Index {
                    table_id: table.get(),
                    index_id: index.get(),
                }),
            )
            .await?
            .ok_or_else(|| Error::NotFound(format!("index {index} on table {table}")))?;
            lookup(
                handle,
                ready_index(crate::catalog::snapshot::index_info(&value), index)?,
            )
            .await
        })
        .await
    }
}

/// Releases the session a lookup opened, if it opened one.
fn finish_session(session: Option<ReadSession>) {
    if let Some(session) = session {
        session.finish();
    }
}

/// The distinct canonical keys `keys` name; each must name every column.
fn encode_lookup_keys(
    keys: &[Vec<IndexKeyValue>],
    info: &IndexInfo,
    index: IndexId,
) -> Result<Vec<CanonicalKey>> {
    let mut encoded = keys
        .iter()
        .map(|key| {
            if key.len() != info.columns.len() {
                return Err(Error::Constraint(format!(
                    "index lookup: {} values do not address the {}-column index {index}; an \
                     equality lookup names every column",
                    key.len(),
                    info.columns.len()
                )));
            }
            encode_ordered_values(
                &key.iter().cloned().map(Some).collect::<Vec<_>>(),
                &info.directions,
                &info.nulls,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    encoded.sort_unstable();
    encoded.dedup();

    Ok(encoded)
}

/// Checks that the point-read definition is ready to serve.
fn ready_index(info: IndexInfo, index: IndexId) -> Result<IndexInfo> {
    match info.state {
        IndexState::Ready => Ok(info),
        IndexState::Building | IndexState::Maintaining => Err(Error::IndexBuilding(format!(
            "index {index} is still building"
        ))),
        IndexState::Poisoned => Err(Error::NotFound(format!("index {index} was poisoned"))),
    }
}

/// Maps a value window onto the byte bounds one index scan answers.
pub(super) fn encode_range_bounds(
    info: &IndexInfo,
    index: IndexId,
    lower: Bound<Vec<IndexKeyValue>>,
    upper: Bound<Vec<IndexKeyValue>>,
) -> Result<(Bound<CanonicalKey>, Bound<CanonicalKey>)> {
    let named_len = |bound: &Bound<Vec<IndexKeyValue>>| match bound {
        Bound::Included(values) | Bound::Excluded(values) => Some(values.len()),
        Bound::Unbounded => None,
    };
    let (lower_len, upper_len) = (named_len(&lower), named_len(&upper));

    if lower_len == Some(0) || upper_len == Some(0) {
        return Err(Error::Constraint(format!(
            "index_range: a bound of index {index} must name at least one column"
        )));
    }

    let widest = lower_len.unwrap_or(0).max(upper_len.unwrap_or(0));
    if widest > info.columns.len() {
        return Err(Error::Constraint(format!(
            "index_range: a bound of {widest} values does not fit the {}-column index {index}",
            info.columns.len()
        )));
    }

    let range_column = widest.saturating_sub(1);
    let mixed_directions = info
        .directions
        .iter()
        .take(widest)
        .any(|direction| Some(direction) != info.directions.first());
    let pinned_prefix = match (&lower, &upper) {
        (
            Bound::Included(low) | Bound::Excluded(low),
            Bound::Included(high) | Bound::Excluded(high),
        ) => low.len() == high.len() && low[..range_column] == high[..range_column],
        _ => false,
    };
    if mixed_directions && !pinned_prefix {
        return Err(Error::Constraint(format!(
            "index_range: index {index} names columns of differing sort directions, so both \
             bounds must pin the same leading values and compare on the last column"
        )));
    }

    let encode_bound = |bound: Bound<Vec<IndexKeyValue>>| -> Result<Bound<_>> {
        let encode = |values: Vec<IndexKeyValue>| {
            encode_ordered_values(
                &values.into_iter().map(Some).collect::<Vec<_>>(),
                &info.directions,
                &info.nulls,
            )
        };
        Ok(match bound {
            Bound::Included(values) => Bound::Included(encode(values)?),
            Bound::Excluded(values) => Bound::Excluded(encode(values)?),
            Bound::Unbounded => Bound::Unbounded,
        })
    };

    let descending = info.directions.get(range_column).copied() == Some(Direction::Descending);
    let (byte_lower, byte_upper) = if descending {
        (upper, lower)
    } else {
        (lower, upper)
    };
    Ok((encode_bound(byte_lower)?, encode_bound(byte_upper)?))
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc};

    use object_store::memory::InMemory;

    use super::*;
    use crate::{
        Catalog, CatalogOptions, ColumnDef, FileIndexEntry, FileRowCandidate, IndexDef,
        InlineChunk, IntWidth,
    };

    /// One non-unique index over an inlined table: rows 0 and 1 hold 7, row 2
    /// holds NULL.
    async fn indexed_inline_table(catalog: &Catalog) -> (TableId, IndexId) {
        let ids = Cell::new(None);
        catalog
            .commit_materialized(|tx| {
                let schema = tx.schema_by_name("main").unwrap().id;
                let table = tx.create_table(
                    schema,
                    "t",
                    &[ColumnDef {
                        name: "value".into(),
                        column_type: "BIGINT".into(),
                        ..Default::default()
                    }],
                )?;
                let index = tx.create_index(
                    table,
                    &IndexDef {
                        name: "by_value".into(),
                        columns: vec![tx.columns_of(table)[0].id],
                        unique: false,
                    },
                    &[],
                )?;
                let entry = |ordinal, value: Option<i128>| FileIndexEntry {
                    index,
                    ordinal,
                    values: vec![value.map(|value| IndexKeyValue::Int {
                        value,
                        width: IntWidth::I64,
                    })],
                };
                tx.inline_insert_fixture(
                    table,
                    &InlineChunk {
                        schema_version: 0,
                        row_count: 3,
                        arrow_schema: b"schema".to_vec(),
                        arrow_body: b"rows".to_vec(),
                    },
                    &[entry(0, Some(7)), entry(1, Some(7)), entry(2, None)],
                )?;
                ids.set(Some((table, index)));
                Ok(())
            })
            .await
            .unwrap();

        ids.get().unwrap()
    }

    type Probed = (
        Vec<u64>,
        Vec<u64>,
        Vec<u64>,
        Vec<u64>,
        Vec<FileRowCandidate>,
    );

    /// Every head-only accessor, once.
    async fn probe(catalog: &ReadOnlyCatalog, table: TableId, index: IndexId) -> Probed {
        let seven = IndexKeyValue::Int {
            value: 7,
            width: IntWidth::I64,
        };
        (
            catalog
                .index_lookup(table, index, std::slice::from_ref(&seven))
                .await
                .unwrap(),
            catalog
                .index_lookup_many(table, index, &[vec![seven.clone()], vec![seven.clone()]])
                .await
                .unwrap(),
            catalog
                .index_range(table, index, Bound::Unbounded, Bound::Unbounded, false)
                .await
                .unwrap(),
            catalog
                .index_nulls(table, index, vec![None], false)
                .await
                .unwrap(),
            catalog
                .locate_row_ids(None, "", table, vec![0, 2, 9])
                .await
                .unwrap(),
        )
    }

    /// A warm read-write handle resolves lookups and row locations from its
    /// held view and probes without a transaction, answering as a session does.
    #[tokio::test]
    async fn repeated_probes_use_scoped_reads_without_retaining_catalog_views() {
        let store = Arc::new(InMemory::new());
        let options = CatalogOptions {
            reader_poll_interval: Duration::from_millis(10),
            ..Default::default()
        };
        let writer = Catalog::open(store.clone(), options.clone()).await.unwrap();
        let (table, index) = indexed_inline_table(&writer).await;

        let reader = Catalog::open_read_only(store, options).await.unwrap();
        let expected = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if reader.index_lookup_many(table, index, &[]).await.is_ok() {
                    break probe(&reader, table, index).await;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(expected.0, [0, 1]);
        assert_eq!(expected.3, [2]);
        assert_eq!(expected.4.len(), 3);

        // The first pass verifies the inline directory; from there it is warm.
        assert_eq!(probe(&writer, table, index).await, expected);
        let read_transactions = writer.read_transactions();
        let retained = writer.memory_tally().projection_bytes;
        for _ in 0..4 {
            assert_eq!(probe(&writer, table, index).await, expected);
            assert_eq!(writer.memory_tally().projection_bytes, retained);
        }
        assert!(writer.read_transactions() > read_transactions);

        reader.close().await.unwrap();
        writer.close().await.unwrap();
    }

    /// An index whose provenance marker is absent is served, planned, and
    /// maintained like one the catalog derived.
    #[tokio::test]
    async fn legacy_indexes_are_served_planned_and_written() {
        for derived_only in [None, Some(false)] {
            let catalog = Catalog::open(Arc::new(InMemory::new()), CatalogOptions::default())
                .await
                .unwrap();
            let (table, index) = indexed_inline_table(&catalog).await;
            catalog
                .commit_materialized(|tx| {
                    let mut value = (*tx.state.indexes[&table.get()][&index.get()]).clone();
                    value.derived_only = derived_only;
                    tx.state.put_index(value);
                    tx.create_schema("legacy")?;
                    Ok(())
                })
                .await
                .unwrap();

            let rows = catalog
                .index_lookup(
                    table,
                    index,
                    &[IndexKeyValue::Int {
                        value: 7,
                        width: IntWidth::I64,
                    }],
                )
                .await
                .unwrap();
            assert_eq!(rows.len(), 2, "both rows holding 7 are served");

            // A write to the indexed table stages maintenance against the
            // legacy definition instead of being refused.
            catalog
                .commit_materialized(|tx| {
                    tx.inline_insert_fixture(
                        table,
                        &InlineChunk {
                            schema_version: 0,
                            row_count: 1,
                            arrow_schema: b"schema".to_vec(),
                            arrow_body: b"rows".to_vec(),
                        },
                        &[FileIndexEntry {
                            index,
                            ordinal: 0,
                            values: vec![Some(IndexKeyValue::Int {
                                value: 7,
                                width: IntWidth::I64,
                            })],
                        }],
                    )?;
                    Ok(())
                })
                .await
                .unwrap();

            assert_eq!(
                catalog
                    .index_lookup(
                        table,
                        index,
                        &[IndexKeyValue::Int {
                            value: 7,
                            width: IntWidth::I64,
                        }],
                    )
                    .await
                    .unwrap()
                    .len(),
                3,
                "the row the maintained write added is served too"
            );

            let scope = catalog.index_read_scope().await.unwrap();
            let reads = scope.reads();
            let snapshot = reads.materialized().await.unwrap();
            let column = snapshot.columns_of(table)[0].id;
            assert!(
                reads
                    .index_predicate_rows_projected(
                        &snapshot,
                        table,
                        &[crate::IndexPredicate {
                            column,
                            comparison: crate::IndexComparison::Any(vec![IndexKeyValue::Int {
                                value: 7,
                                width: IntWidth::I64
                            }])
                        }]
                    )
                    .await
                    .unwrap()
                    .is_some(),
                "the planner offers a legacy index"
            );
            drop(scope);
            catalog.close().await.unwrap();
        }
    }
}
