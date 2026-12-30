# RFC 0007: Read path, caching, and memory

## Summary

Every read runs at one fixed store revision and decodes only the records it asks
for. Writers read through a SlateDB snapshot; independent readers open their own
`DbReader`, replay the write-ahead log to resolve every acknowledged commit, and
keep a checkpoint of their own so collection cannot remove what they read. Each
store has a foyer block cache under a shared process budget, where SST metadata
outranks data blocks. Row summaries are published as immutable sidecars beside
embedded-row-id data files. Live allocations are admitted against a separate
working-memory allowance, and an operation that exceeds it fails. Each storage
failure has one retrying owner: opens fail on a credential refusal, an opened
store retries without bound, and the extension's wall-clock storage timeout
bounds every foreground wait.

## Read revisions

A transaction reads one consistent store revision across every call it makes.
The revision is fixed when the read scope opens and never changes while the
scope lives. One decoded set is retained between operations, a table's file
list, described under the catalog cache below; every other lookup reads its
requested records, decodes them, and releases them with its result. Reuse of
fetched bytes is otherwise the block cache's job.

**Writer scopes.** A read-write handle reads through a SlateDB `DbSnapshot`
taken at scope open, which pins the writer's view without loading any catalog
entity. Coalesced commits fold earlier members' pending writes into each
member's premises. Nothing a committer reads is cached past its operation.

**Reader scopes.** An independent reader cannot take a `DbSnapshot`, so it
reads through a `DbReader` of its own. `crates/moraine/src/store/checkpoint.rs`
holds one open, and
`crates/moraine/src/catalog/handle/reader_scopes.rs` shares those readers
across transactions. The reader a read-only handle opens as it attaches is the
first one its scopes share, so attaching and the first transaction open one
reader rather than two; it stays open for the handle's life for status and
shutdown, and rotation never retires it. A handle over a commit log keeps a
base reader apart from its per-transaction views.

Acquisition works as follows.

1. A commit is acknowledged once its writes are WAL-durable, and the writer
   does nothing further: it announces no checkpoint and writes no manifest, so
   a commit costs one object-store request. A writer always reads its own
   writes, through a snapshot of its `Db`.
2. A new transaction shares the handle's latest reader, with no store request,
   while that reader was opened less than `reader_poll_interval` ago. The
   interval is therefore how stale a reader may be, and zero opens one per
   transaction. A committer opens one per transaction whatever the interval,
   since it has no `Db` of its own.
3. Otherwise it opens a `DbReader` in SlateDB's managed-checkpoint mode, which
   replays the write-ahead log past the manifest it opened on. It therefore
   resolves every commit acknowledged before it opened, with no announcement
   from the writer and no agreement about naming between them: visibility
   follows from the log being the commit.
4. That reader keeps a checkpoint of its own, two manifest writes, and
   refreshes it while it lives. This is the only thing stopping the collector
   removing the SSTs and log slots it reads, since no writer publishes on a
   reader's behalf. `READ_WINDOW`, fifteen minutes, is the collector's minimum
   age for log and compacted objects, the margin covering a reader between
   refreshes.
5. A store that refuses that write — read-only credentials — refuses the open
   on its first answer, naming the two ways in: a grant to write under the
   catalog's `manifest/` prefix, the only objects a reader ever writes, or a
   pinned open against a checkpoint the writer minted, which writes nothing.
   There is no reader without a checkpoint.
6. The reader an operation holds never changes under it. A scope's reader
   polls on `READ_WINDOW` and replays only to the log boundary it opened on,
   so no poll re-points it while a transaction holds it; a newer reader is a
   new reader, and the old one lives until its last reference drops. Freshness
   therefore comes from opening a reader rather than from waiting on one.
7. A writer that closes or crashes leaves nothing to refresh and nothing to
   expire. Readers go on opening their own readers over whatever the log and
   manifest say, which is the last acknowledged commit either way.

For native readers, at most `MAX_READER_GENERATIONS` generations, eight, may be
live in one handle; acquiring another is refused with `Constraint` until an
older transaction or cursor finishes. An unshared older generation is retired
before its replacement reserves replay memory, and a new generation never
changes what an existing transaction sees. An explicit checkpoint attach, named
through the `checkpoint` attach option, uses an external reader whose
checkpoint someone else owns and that writes nothing.

A checkpoint detached from the latest manifest does not advance that manifest's
WAL boundary, so a reader replaying the log can already see durable commits
such a checkpoint omits.

<!-- site:omit -->
Under the [commit-log seam](0011-commit-log-seam.md) the interval-based sharing
above applies to single-writer catalogs only. Each read scope and commit
preparation acquires a fixed protected reader from its provider, which captures
the durable WAL boundary without taking a writer and renews its checkpoint
without advancing the view; a commit is acknowledged at its slot. An attach
caches its latest fixed reader and serializes acquisition. A provider may opt
into reuse by confirming that the protected view includes every durable commit
without advancing it: a false result opens a new reader, an error fails
acquisition, and a provider that does not opt in keeps opening one per scope.
Old scopes retain their reader. A successor opened through
`open_incremental_reader` shares admitted replay buffers while retaining
protection independently, so only the delta needs new admission; if the
provider declines, an unused cached reader closes before fresh replay reserves
memory. Logged fixed scopes have no generation cap: each acquisition opens
independently, replay bytes share the working-memory budget through
`AdmittedReader`, and exhaustion refuses acquisition.
<!-- /site:omit -->

| Owner | Holds |
|---|---|
| The block cache | SST metadata and blocks, shared across handles and reader generations |
| A read scope | its `DbSnapshot` or its own checkpoint reader |
| One operation | its decoded records and output page |
| DuckDB | native catalog entries and query execution state |
| The catalog cache | decoded directories, probes, and located rows under the lookup allowance |

SlateDB checkpoints protect store files only. DuckLake's external Parquet
files are retained under [maintenance](0010-maintenance.md), a separate
contract.

**Scopes and cursors.** `ReadOnlyCatalog::read_scope()` opens a `ReadScope` at
the latest committed snapshot, and `read_scope_at(snapshot)` one at a retained
historical snapshot. Both return fixed, demand-loaded views: unversioned
options and statistics are fixed by the same scope, including during time
travel. There is no eager whole-catalog entry point on the read path; a
`CatalogSnapshot` is an explicit materialization a caller asks for and pays for
under working memory.

A `CatalogCursor` streams records of one entity kind in encoded-key order,
current records followed by ended ones, applying begin and end visibility at
the selected snapshot. Across the C ABI a metadata cursor holds one page of at
most `PAGE_RECORDS` records, sixty-four, or `PAGE_BYTES`, one mebibyte,
whichever fills first. Freeing the page releases its rows and their
working-memory reservation; cancellation or a failed read invalidates the
cursor. Every DuckDB metadata table streams through this cursor, so two scans
of one table inside one transaction agree even when another connection commits
between them.

A file-column-statistics cursor opens with a column scope, the field ids the
shim collects from the scan's pushed-down filters, orderings, and runtime
filters. A record of any other column is dropped before its value crosses the
ABI or becomes a DuckDB value, so a scan of a wide table consumes the
statistics of the columns it filters on rather than of every column. An empty
scope reads every column, and a scan whose records carry no column refuses a
scope. The shim consumes nothing outside that set: it evaluates the filters
and fills DuckLake's runtime bounds from the same columns.

Where the scope drops a record depends on what the scan holds. A scan that is
filling the table's list reads every column and drops the unnamed ones above
the source, so the list it publishes answers a later scan whichever columns
that one names; a scan served from that list replays only the stretches its
columns occupy, which the key order makes contiguous there too. A scan that
holds no list — one bounded by a snapshot, or one whose table outgrew the list
allowance — does not read the unnamed columns at all: statistics are keyed
column-major, so one column of one table is a contiguous range, and the scan
opens a range per column it names rather than the kind's whole range. Either
way its cost is proportional to the columns the query filters on rather than
to the table's width. A scan narrowed to a subset of the table's files fills
the list the same way, dropping those files above the fill as it drops the
unnamed columns, so what it publishes is the table's own list rather than its
own reading of it.

Which of the two a table takes is the allowance, not the table's shape. A
statistics record costs a few hundred bytes resident, so a list outgrows the
allowance at order a hundred thousand records: a wide table reaches that only
with thousands of files, and until then every scan of it replays. The ranged
store read is therefore what a snapshot-bounded scan and a very large table
use, and the sliced replay is what an ordinary repeated query uses.

A cursor over the two snapshot tables opens at a floor, the first snapshot id
it reads, which the shim pushes from a `snapshot_id` comparison against a
constant. DuckLake's commit-time conflict check bounds both of its arms by the
transaction's start snapshot, and the shim answers DuckLake's head lookup from
the stamp the metadata transaction pinned, so neither reads every retained
snapshot.

## Snapshot expiry and consistent operations

**Expiry.** A `ReadScope` at snapshot `S` names object-store files. Once `S`
falls below the retention horizon, maintenance may schedule those files for
deletion, so the view is safe for data access only while `S` is retained.
Snapshot ids are sequential up to the head, so a requested snapshot at or below
the head with no stored record is an expired one: opening a scope there fails
with the typed `SnapshotExpired` error and the caller re-resolves from head. A
reader never dereferences a reclaimed file silently.

DuckLake holds one catalog snapshot per transaction, resolved on first catalog
access and kept for the transaction's life. In autocommit mode that is one
statement; inside `BEGIN ... COMMIT` it is the whole block, which the user
controls. The retention window must therefore exceed the longest open explicit
transaction, since a window based on statement duration alone can expire one.

**Head-stamp guard.** Equality, `IN`, range, and `NULL` index lookups, full
inline scans, and requested inline-row lookups each read many keys and must see
one revision. On a manifest-following handle, `store::read::consistent` records
the full head stamp before the operation and compares it after. An error is
returned only after that comparison, because a missing chunk during a pass the
head moved under is a torn read and not stored corruption. A pass whose head
changed is rerun, up to `STABLE_READ_ATTEMPTS` passes, eight; if every pass
changes, the operation fails with `RetryBudgetExhausted` rather than falling
back to an unguarded scan. On an isolated handle, a `DbSnapshot` or a
checkpoint reader, the operation runs once. The guard covers a single call and
nothing wider.

**Store facts that survive invalidation.** Decoded head state is keyed by the
head stamp and replaced when the stamp moves. Three facts in
`crates/moraine/src/catalog/folded_head.rs` instead describe the store and
persist across invalidation, each resting on a monotonicity the store enforces.

| Fact | Rule |
|---|---|
| Format floor | `sys/format` is forward-only. A version once observed is a permanent lower bound, seeded at open and raised when a landed batch carries a stamp. A commit at or below the floor reads no stamp. |
| Migration-clear head | The exact head stamp at which `sys/migration` was observed absent. Every landed commit restamps it. |
| Inline chunk-directory completeness | Per table, set once the directory has been verified against a full chunk walk. It stays set only under a format that excludes writers predating the directory. |

**Current-only narrowing.** Every DuckLake read of a versioned table carries
`begin_snapshot <= S AND (end_snapshot > S OR end_snapshot IS NULL)`. A record
in `history` always carries an `end_snapshot` at or below the head. A reader
keeping rows only while `S < end_snapshot` matches nothing in `history` once
`S` has reached the head, and a filter of `end_snapshot IS NULL` standing alone
matches nothing in `history` at any head. A scan whose caller has shown one of
those shapes reads `current` alone, `Versions::Live`; any other scan reads both
subspaces, `Versions::LiveAndEnded`. The bound crosses the ABI as a snapshot
id, and the core compares it against the head inside the same consistent read
that serves the scan. The shim recognizes the filter shape and consumes
nothing: DuckLake keeps applying its filter, so an over-generous recognition
costs a wider read and never a wrong row. The narrowing applies only inside a
metadata transaction, whose read point is pinned; a plain reader resolves its
head per scan and does not narrow.

## Block cache

**Instances and budget.** The block cache is one foyer instance per store,
shared by every `Db` and `DbReader` opened on that store in the process.
`moraine_cache_memory`, 640 MiB by default, is one process budget split once at
the first attach: the first store to open settles the budget, the disk
directory, and the shares, and a later attach asking for different values is
sized by what is settled.

| Share | Size | Default at 640 MiB |
|---|---|---|
| The catalog cache | one eighth of the budget | 80 MiB |
| Parquet metadata | one eightieth, or `moraine_cache_parquet_percent` up to 50 | 8 MiB |
| Blocks and SST metadata | the remainder, shared elastically by stores | 552 MiB |

Within the block share an empty attach reserves nothing. Read fills, disk
promotions, and admitted flush or compaction output grow a store's allowance
under pressure: first from unassigned bytes, then by borrowing unused allowance
from other stores, then by reclaiming a fair share from larger borrowers. A
donor keeps twice what it holds, since capacity is split evenly over the shards
and evicted per shard, so less would cut the fuller shards of a small working
set. Transfers happen under one process lock, shrinking donors before growing
the recipient, and the sum of store capacities never exceeds the block share. A
store's final detach releases its memory allowance; its disk device stays open
and keeps its persisted blocks.

**Metadata protection.** SST indexes, filters, and statistics share the cache
with data blocks, inserted with `Hint::Normal` against the blocks'
`Hint::Low`. Foyer's LRU drains the low-priority list first, so metadata is
evicted only when no data block is left to evict. The policy must be LRU,
because the hint is the only thing separating the two kinds and foyer's other
policies ignore it. `METADATA_PRIORITY_POOL_RATIO`, 0.9, is the most of each of
the eight shards metadata may hold under protection: a ceiling on protection
and never a reservation, so a data block is admitted whatever the ratio says
and metadata beyond it competes on recency. SlateDB does not expose an entry's
kind on insert, so the kind is recorded on the typed index, filter, and
statistics fetches, and an untyped insert is treated as a block. Every attach
compares the store's recorded filter, index, and statistics bytes against the
protected capacity and warns when they do not fit.

**Disk tier.** With `moraine_cache_dir` set the cache is foyer's hybrid: the
memory tier spills at block grain to a device at `<dir>/<store>/blocks`, where
`<store>` is `v2-` followed by a hash of the cache identity and the store path.
Entries are written on insertion and recovered on the next open. One device per
store is required: SlateDB scopes cache keys per opened handle from a
process-local counter following attach order, so a shared device could alias one
store's recovered WAL block for another after a restart in a different order. A
store deleted and recreated at the same location restarts its WAL ids, so its
cache directory must be removed with it. The device is cut into at most
`DISK_CACHE_BLOCKS` files, sixty-four, each at least 16 MiB, so a process
attaching many stores does not exhaust its descriptor limit.
`moraine_cache_size` caps the device, defaulting to 16 GiB, and it fills only
with what the store reads. The cache builds its own runtime for foyer's
background tasks, so no attach's runtime is borrowed and later dropped under
them.

**Parquet cache.** The scoped Parquet reader keeps a separate foyer hybrid at
`<dir>/auxiliary-v2`, a directory named for the cache's former name and kept so
an existing disk tier stays readable, holding parsed footers, page indexes, and
row summaries keyed by cache identity, path, and recorded file size; a resident
footer gains its page index in place. Footers and summaries are admitted
whatever the read declares, while projected column ranges are admitted at low
priority, so they leave first. A read declared single-touch, an index build or a
backfill, fetches ranges without admitting them. An object recorded at or below
`WHOLE_OBJECT_READ_BYTES`, one mebibyte, is fetched whole on first touch. Every
data-file read passes through one process-wide admission at the `DataStore`:
eight permits per core, clamped between `WIDEST_PATH_FAN_OUT`, sixty-four, and
256, capped at one eighth of the soft open-file limit and never below eight.
Background reads may hold half of it.

**Cache identity.** `CacheIdentity` names the object namespace a cache entry
belongs to; equal identities assert that equal object paths name the same
immutable contents. `new(namespace)` derives one from a string that must include
the backend, endpoint, bucket or filesystem root, and any wrapper prefix;
`local(store)` names a prefixed local store by its resolved root; `Default`
yields a random identity, which in-memory attachments and opens without one
receive. `unrooted_local()` names the unprefixed `LocalFileSystem::new()` store,
whose absolute paths can reach files outside `DATA_PATH` — use it for that store
on every platform, since Windows has no single filesystem root for
`local(store)` to resolve its marker against, and it preserves the identity
`local(&LocalFileSystem::new())` returns on Unix, so existing persistent caches
keep their namespace. Credentials are excluded so rotation preserves reuse, and
display strings never determine equivalence.

**Admission by read shape.** Every catalog scan selects fetch geometry and then
explicitly chooses `retain()` or `reuse_only()`; `ScanShape` carries the two
independent decisions. Both consult existing cache entries, and only the former
admits missed blocks. Parquet range reads use the same `CacheAdmission` policy,
parsed footers and summaries keep their separate metadata rules, and foyer's
admission picker repeats the rule at the disk device.

| Shape | Read-ahead | Fetches in flight | Admits blocks | Used for |
|---|---|---|---|---|
| `wide().reuse_only()` | 8 MiB | 32 | no | whole-subspace walks, cascades, expiry, backfills |
| `wide().retain()` | 8 MiB | 32 | yes | targeted lookups and range probes |
| `bounded().reuse_only()` | 256 KiB | 2 | no | a sequential consumer deriving as it goes |
| `bounded().retain()` | 256 KiB | 2 | yes | a table's metadata reads |
| `equality().retain()` | 1 MiB | 2 | yes | one equality prefix |
| `seek().retain()` | one block | 1 | yes | one or a few entries from a wide range |

`seek().retain()` exists because SlateDB spawns read-ahead fetches when an
iterator opens and does not cancel them on drop, so a read-ahead shape dropped
after one entry keeps fetching. Admission changes neither visibility nor
completeness.

Entity cursors take an explicit `CacheAdmission` from their caller, applied to
both current and historical segments. Backfill and sequential metadata
enumeration reuse existing blocks without admitting misses; targeted
transaction reads and table warming retain them. The extension's metadata
cursors retain when scoped to a table, since that is a plan reading the records
later plans read again, after a flush or compaction has replaced the SSTs the
attach warmed; unscoped, they walk the catalog whole and reuse only.

**Adaptive split.** A SlateDB iterator is one sequential cursor however far it
prefetches. A scan over a kind whose record count scales with the data
(columns, data files, delete files, file and table column statistics) walks as
one iterator until it has streamed one read-ahead's worth of bytes, then seeks
the kind's highest key, divides the id bytes between the last key seen and that
key evenly, and reads the remainder as `SCAN_SPLIT` concurrent sub-ranges,
eight. Sub-ranges are concatenated in range order, so a split scan yields the
same records in the same order as one iterator, and a catalog that fits one
read-ahead costs one iterator.

**Store settings.** The SST block size is 4 KiB. Every SST carries a bloom
filter (`MIN_FILTER_KEYS` is zero), because a commit's L0 flush is routinely
under SlateDB's default threshold and an absent-key probe is the read filters
exist for. Non-unique equality probes also use the named prefix filter policy
`moraine-index-equality-v1` over the encoded indexed value without the row-id
suffix. A writer polls the manifest every five seconds. These are
implementation constants with no attach option.

**Warming.** Every open validates the store and primes what its first statement
reads in one concurrent batch: the format stamp and migration marker in
`system`, the recorded log store in `current`, the newest snapshot record, and
every other segment the manifest lists, so each written subspace's SST index
and filter are resident before the first statement opens it and, through the
disk tier, for every later process. A segment of a megabyte or less is brought
in whole, one wide retaining request that reads it up to its first entry; a
larger one has the index and filters of each of its SSTs warmed side by side,
and no data block, so an open never waits on a catalog's bulk. Reading such a
segment's first entry instead would read every block of tombstones ahead of it,
which after `expire_snapshots` is the whole snapshot subspace. The batch runs
inside the open, alongside the reads it does anyway, rather than as a warm
racing the first statement, and is not configurable.
`ReadOnlyCatalog::warm_tables` warms the blocks each named table's index and
inline ranges cover, and the index that plans them, in every SST of their
segments, eight ranges at a time process-wide; a range whose entries are all
tombstoned costs the blocks it covers and no more. The extension runs it after
a commit for the tables the commit wrote.

**The catalog cache.** One foyer cache holds every decoded result a statement
looks up again: a table's row and inline directories, index probes, located
rows, positioned files, a table's inlined deletions, a table's file list, and
the files a predicate admits. It takes the lookup allowance as its capacity
and evicts by least recent use across all eight kinds, so an idle kind's bytes
are available to a busy one. Every entry but a directory and a file list is
keyed by the store revision it was read at, so a commit retires it, and every
entry is keyed by the catalog that put it, so two handles on one store never
read each other's results.

**A table's file list.** One entry per table and record kind — data files,
delete files, file column stats — holding every record of that kind the table
had, live and ended, in cursor order. Only a table-scoped scan that reads to
the end at the head fills one; a bounded or time-travelling scan reads the
store. Visibility is applied on replay exactly as it is applied to a store
read, so what a scan yields does not depend on where it read from.

A page hands out each record shared rather than copied, so replaying one costs
no copy and the records crossing the ABI are copied once, at the boundary that
needs them owned. A page still charges working memory for what it hands over,
the entry behind it being free to leave while the page lives.

A list is not keyed by revision, because the commits a long session sees are
mostly other tables' and a list costs orders more to rebuild than a probe
does. It carries the read point it was built at — the head snapshot and the
count of batches that had landed — and a reader at a later point reuses it
only when every snapshot between names other tables alone in a commit that
moved nothing but data. Anything else takes the list: a schema change, a
maintenance rewrite, a description this binary cannot account for, or a batch
count that outran the snapshots it minted, which is maintenance landing
without minting one and possibly taking ended records with it. Past 64
snapshots the walk costs more reads than replaying saves, so the list goes
unread. Replacement is last-writer-wins: two scans rebuilding one table store
equal values, and neither sees a wrong one.

A value heavier than its kind allows is served to its query and not retained:
64 MiB for a directory or a file list, 32 MiB for a deletion ledger, 8 MiB for
a probe, located rows, positioned files, or an admitted file set, and in every
case no more than the whole allowance, which a small budget puts below all
three. A scan filling a
list stops collecting once it passes that bound and reads the store out as it
would have anyway, and what it holds instead is the finding that the table has
more records than fit: a later scan reads the store out without paying to
collect them again, and the finding is retired by the same walk as a list, so
a table that has shrunk is measured afresh. Working memory running short ends
a fill without that finding, since it says nothing about the table.

Weights are estimates covering retained summaries, file metadata, path
strings, keys, and container capacity, and shared allocations are weighed
conservatively. A refused value
displaces whatever its key already held, that being the older read of the
same result.

Occupancy is the cache's own. A reader keeps reading the value it took after
that value's entry has been evicted, but those bytes stop counting the moment
the entry leaves, so the allowance bounds what the cache holds rather than what
the process holds. `moraine_cache_status` reports the capacity and occupancy;
`ReadOnlyCatalog::projection_bytes` reports one catalog's share of it.

A closed catalog's entries are not reusable and are not removed either: no
later lookup names its key, so they age out by recency like any other entry.
A process that opens and closes many catalogs therefore holds some dead
weight until eviction reclaims it.

**Read activity monitoring.** While reads arrive, an info event named `read
cache activity: cumulative process totals` reports at most once every ten
seconds: catalog scans opened by admission, Parquet range bytes submitted or
bypassed, and publication page records, bytes, and reused selections.
Publication progress separately reports the current page's retained decoded
bytes. These are cumulative process-wide activity counts, not cache occupancy or
physical requests, so repeated selections after cancellation count again. Cache
tallies report hits and misses, and `ObjectStoreTally` reports SlateDB
object-store calls, including its retries, and logical data ranges; neither sees
HTTP retries or caching internal to a supplied store. Several block misses can
share one coalesced request, so a block miss must never be described as one S3
GET.

**Configuration.** `moraine_cache_dir`, `moraine_cache_size`,
`moraine_cache_memory`, and `moraine_cache_parquet_percent` are settings, one
per process; `CACHE_PUTS` and `CACHE_COMPACTION_PUTS` are attach options, one
per lake, documented with the [extension
surface](0006-extension-surface.md). `moraine_cache_tally`,
`moraine_cache_status`, `moraine_store_census`, and `moraine_object_store_tally`
report hits and misses per tier, capacity and occupancy, recorded SST metadata
bytes, and object-store requests. The request tally counts head probes and
listings apart from reads that return bytes, since an open is mostly the former,
and covers the write-ahead-log reader moraine builds for a read-only handle,
which SlateDB's own instrumentation does not reach.

**Lake data.** Ordinary lake scans never send data-file bytes through moraine:
data bytes are held in DuckDB's external-file cache under its `memory_limit`.
The scoped Parquet reader exists for equality-index upkeep and located reads,
which bypass DuckDB's reader, and it never retains data pages past the Parquet
allowance. Every registered file read carries DuckLake's recorded file size and
footer size in its `ParquetFile`, so the first request on a large object fetches
the serialized footer in one read; data files then fetch only indexed values and
row ids, and delete files only their position column. The two caches are
separate budgets and may hold overlapping bytes. DuckDB's own cache settings are
global to the process, so the attach sets none of them.

## Published row summaries

A data file's row summary is its exact row-id membership and the position of
each id. For a file whose ids follow from `row_id_start` and its record count,
the summary is derived from catalog metadata with no read. For a file carrying
embedded row ids (flush outputs, update rewrites, compaction outputs that
preserved ids), it is derived by reading the file's row-id column. A published
summary makes that derivation happen once per deployment.

Which kind a file is comes from its catalog record: the writer states
`embedded_row_ids` when it registers the file, since it knows the columns it
wrote. A record without the field, from an older writer, is settled by one
footer read, cached per process. Nothing is published for a dense file, so with
the record stating so a backfill over a dense lake reads no data file.

**Placement.** The sidecar is the data file's path with `.rowsum` appended,
under the same prefix and credentials. It is never named `.parquet`, because
DuckLake's orphan cleanup deletes any `.parquet` object its catalog does not
know.

**Format.** The sidecar is the Parquet cache's disk-tier encoding, so a fetch
fills the disk tier by copying.

| Part | Contents |
|---|---|
| Header, 64 bytes | magic `MORAROWS`, version 1, `table_id`, `data_file_id`, `file_size`, cardinality, set length, order length, path length |
| Path | the data file's path as the reader resolved it |
| Set | a tag byte, then `FileRowSet::Range`, `Roaring`, or `Sorted` |
| Order | nothing for `RowOrder::Ascending`, the rank-to-position permutation for `Permuted`, and the physical row count, offsets, then positions for `Repeated` |

Positions are bit-packed at the width the physical row count needs, so an order
entry is addressable by arithmetic and a caller naming a few positions reads a
few bytes. A lookup fetches the header and set in one ranged read and never
fetches the order. The set must answer rank as well as membership, since rank
indexes the order.

**Identity.** A reader checks the header's `table_id`, `data_file_id`,
`file_size`, and path against the file it is describing. A mismatch, an unknown
version, a short read, or any decode error means absent: the reader falls
through. Data files are immutable, so a sidecar is never invalidated and never
required. `moraine_sidecar_tally` reports `SidecarTally` counts of hits, misses,
refusals, and publications. A header check treats `NotFound` as absent; other
I/O failures propagate for retry without rebuilding the summary, and invalid
headers are reported distinctly and may be rebuilt.

**Producers.** A read never publishes. Two producers run on the extension's
background worker in `crates/moraine-duckdb/src/runtime/background.rs`: a
backfill over the whole catalog queued at attach, costing one 4 KiB header read
per file already published, and a pass over the files a commit registered,
queued from `CommitReport::registered_files` after the commit returns. The
backfill runs only while the catalog has no open transaction — a pass starts
once the catalog has been quiet for a second and pauses at its next step when a
transaction opens, counted from `moraine_snapshot_scoped` to
`moraine_snapshot_free` — so it never shares a statement's window.

The process admits four commit publication passes, four backfills, and four
warming passes in separate pools, so warming cannot delay publication. Each
pending lane holds at most `MAX_PENDING_PASSES`, 128. Pending, unstarted warming
requests combine their table sets, keeping the original reservations and bounded
to 128 requests per pass; requests arriving during an active pass queue a later
one. An attempt has a five-minute deadline, excluding admission wait, and
failures retry with backoff from one second to one minute while attached, with
warnings identifying warming versus publication and the commit cutoff. Detach
cancels and joins all three lanes. Summary construction admits
`PUBLISH_CONCURRENCY` builders process-wide, four, of which at most two are
background builds, and background reads take at most half the data-store
admission. A refused or skipped pass logs a warning and leaves the file
readable.

Publication retains every registered file and reports its discovered,
published, skipped, and failed attempts periodically and at completion, counting
existing summaries and dense files as skipped and logging an oversized build's
allowance separately. `ReadOnlyCatalog` exposes `publish_row_summaries`,
`publish_row_summaries_since`, `publish_all_row_summaries`,
`publish_selected_row_summaries`, and `publish_selected_row_summaries_since` for
explicit publication. An encrypted lake publishes nothing, because moraine
cannot read an encrypted row-id column.

**Reclaim.** `ReadOnlyCatalog::sweep_published_summaries` lists the data path
once and deletes every `.rowsum` whose data file the same listing did not find,
reporting a `SidecarSweep` of considered, reclaimed, and failed objects. It runs
as a maintenance step after DuckLake's cleanup, which is what strands sidecars.

**Read path.** A summary is resolved in strict fallback order.

1. The dense range from catalog metadata, with no read.
2. The cached summary: memory, then the Parquet cache's disk tier.
3. The sidecar: its set, plus only the order entries a caller naming positions
   asks for.
4. The data file's row-id column.

A `FileSummary` holds either membership alone or a `PositionedRowSet` with its
order, and `resolves_positions` says which. A lookup admits a membership-only
summary; a located delete or update needs positions and reads them from the
sidecar's order or the file. A full summary and a membership reader share one
immutable membership allocation. Concurrent publication of one file is safe,
because the contents are a deterministic function of the file, and in-process
publishers of one file are serialized on its key. Publishing neither reads nor
fills the summary caches, so a backfill does not evict the working set of the
process running it.

## Pruning files by recorded bounds

`pruned_files(table_id, columns)` returns the data file ids a scan skips, from
the `file_bound` entries of [the storage format](0001-storage-format.md) and a
set of per-column ranges. The bounds arrive as canonical bytes, so every scan
is a byte comparison against stored bytes and nothing is interpreted at read
time.

It reads the predicate's own range: a prefix of `bound/low` at or below the
upper bound, or a suffix of `bound/high` at or above the lower bound, together
with the whole `bound/unkeyed` range for that side. Either side alone names a
superset of the files that can match, so it reads one and keeps what that side
admits rather than intersecting both — and it reads the cheaper, interleaving
the two scans and stopping when the shorter ends, which bounds the work at
twice the smaller side. Predicates hold together, so a scan skips a file that
any column's range leaves out.

A column added after a file was written has no entry for that file, since
DuckLake wrote it no statistics row to key from. Every row of such a file
reads the column's `initial_default`, so the reader prunes on the column only
where it can rule that value out of the range: an absent or NULL default
matches no comparison and leaves selection sound, a default outside the range
rules those files out with the rest, and a default inside it means they can
match, so the column narrows nothing. A column present when the file was
written always has a statistics row to key from.

Only a column whose type has a canonical encoding carries entries, and it
carries one per side for every live file written under it. A column whose type
has none carries no entry at all, so the reader passes over it: with nothing
recorded there is
no range to read, and treating an empty range as the files that can match
would skip every one of them. That check is the same one that rejects a range
whose type is not the one the catalog records.

There is no second framing to fall back to. The store format a binary accepts
is the one whose entries are total, so the reader has no incomplete index to
allow for; a store that predates the invariant is migrated to it rather than
read around.

Reading the predicate's range rather than its complement is what makes the
cost proportional to the surviving files instead of to the table. The
complement of a selective predicate is nearly every file in the table, so
naming it costs one entry per file however few survive; a clustered point
predicate over 20,000 files reads 8 entries one way and 19,992 the other.

The set holds its file ids under working memory while it is built, and is held
in the catalog cache against the read revision, table, and canonical ranges
that produced it, charged for those ranges as well as the ids it kept: a bound
runs to the canonical key limit, and a predicate names as many columns as the
scan filters on. Reading one table's file list
opens a scan for the records and one for the statistics, and a repeated query
opens the same pair again; all of them share one set, so the entries behind a
range are read once. A commit moves the revision, which retires the set rather
than invalidating it.

A predicate that narrows nothing is held nowhere. Every column it names was
passed over, so it read no entry to narrow from and the next scan reaches the
same finding without one; an entry for it would hold an answer that costs
nothing to reach.

A metadata cursor opened with a set of per-column ranges skips the records of
those files by key, before reserving memory for a value or decoding one. Only
the file-keyed kinds narrow — the data file list and the file statistics — and
a record of any other kind passes
through. A scan served from a held file list applies the same pruning on
replay, so what it yields does not depend on where it read from. A pruned
scan reading the store fills that list in full: the records its ranges drop
are collected before they are dropped, as the unnamed columns are, so the
list answers a later scan however that one's own ranges narrow. Pruning by
key is what the scan filling a list gives up, not the list, and the division
falls where it should: a table whose list fits is read out once and pruned in
memory from then on, while one past the allowance fills nothing and so prunes
by key on every scan it takes.

The extension derives each column's range from the scan's pushed-down
filters, the same information it evaluates against the statistics afterwards.
It reads a filter as the smallest interval holding every value that filter can
match: a comparison against a constant, an `IN` list spanning its constants,
an `AND` intersecting its children and an `OR` holding both of theirs. Every
other filter — a function of the column, an inequality, a null check — bounds
nothing, and a range with neither side is not pushed down at all. The
statistics the surviving files return still decide the result, so the entries
can only make a scan read less. Both scans of a file list take the ranges:
the data file records and the statistics rows the filters name.

A range carries the type the scan read the column as, and prunes nothing
where the catalog records another. The entries are keyed in the recorded
type's order; a scan whose schema has since been retyped would otherwise
compare its bounds in an order the keys are not in. Two types refuse the
derivation outright: a floating column, because NaN orders above every value
and a file that holds one may record bounds that do not show it, and a type
the canonical encoding does not cover.

`moraine_cache_tally` counts the files the ranges excluded, so a query can
observe that the index pruned rather than infer it from a duration. The count
sums over scans, and reading one table's file list opens two of them, so it
measures work avoided rather than files named. A predicate the table's global
statistics already answer never reaches the entries, because DuckLake drops
the scan before asking for a file list.

## Working memory

Cache allowances bound retention. The working budget, default 1 GiB, is a
separate process-wide allowance for live working allocations. Every allowance
in this section is admission accounting of estimated bytes, calibrated to
refuse a little early; none measures allocator overhead or RSS.

An owner reserves before a known allocation and holds the reservation through
use. A refused reservation is an error: refused staging or translation poisons
the transaction so an accepted prefix cannot commit, and results are never
truncated. `MemoryReservation::reserve` and `resize` take and adjust bytes.
`into_bytes` and `into_record_batch` transfer ownership to a `Bytes` value or an
Arrow batch, so clones, slices, nested buffers, and Arrow C exports hold the
allowance until the last owner drops. `working_memory_usage()` returns reserved
bytes and capacity. A caller materializing a `CatalogSnapshot` admits its copies
with `CatalogSnapshot::reserve_copy`, and legacy methods returning plain `Vec`
values leave reservation to the caller.

Three ownership kinds stay distinct and are not collapsed into one wrapper.
`Reserved<T>` carries a uniquely owned record and its working allowance; entity
cursors return `Reserved<EntityRecord>`, and consumers keep that owner while
processing. `WorkingValue<T>` is an immutable shared allocation retaining its
`MemoryReservation` until its last reader drops it, used where consumers of one
operation genuinely share a value: publication pages under their pinned
snapshot, and backfill queues carrying reserved file records through
asynchronous work. Retention-budget `Shared<T>` carries cross-operation lookup
results, alongside revision-aware `RevisionMemo`, including values held after
eviction. Working memory and cache retention are separate allowances, and
sharing a value copies neither its payload nor its reservation. Transfer into
an already-accounted page moves the value and its reservation together.

Each budget is a `MemoryBudgets` field a host sets once per process through
`configure_memory`, which the extension fills from its `moraine_*_memory`
settings before the first attach; a budget left unset is read from the
environment variable named here, then defaults. The first `configure_memory`
wins, and a budget already read keeps the value it was read with.

| Budget | Variable | Default | Scope |
|---|---|---|---|
| `working` | `MORAINE_WORKING_MEMORY_BYTES` | 1 GiB | live allocations, process-wide |
| `staging` | `MORAINE_STAGING_MEMORY_BYTES` | 256 MiB | per maintenance commit: operation vectors, cells, strings, schemas, Arrow bodies |
| `commit` | `MORAINE_COMMIT_MEMORY_BYTES` | 256 MiB | per commit session: translation scratch and the write ledger, admitted before each store write |
| `store` | `MORAINE_STORE_MEMORY_BYTES` | 1 GiB | SlateDB's unflushed-bytes threshold per writer. A write at a full threshold waits for a flush, for up to five minutes |
| `summary` | `MORAINE_SUMMARY_MEMORY_BYTES` | 256 MiB, at least 64 | per summary build, admitting `bytes / 64` physical rows |
| `host` | `MORAINE_HOST_MEMORY_BYTES` | unset | enables the pre-attach host check |
| `host_headroom` | `MORAINE_HOST_HEADROOM_BYTES` | one quarter of the host value | native headroom in that check |

Staging and commit allowances are consumed alongside the shared working
allowance. Reservations follow coalesced members and commit submission through
acceptance, and submission transfers the recorded ledger without cloning it. A
refused write poisons the commit even when the caller ignores the immediate
error.

**Readers and Parquet.** Object-store range requests reserve their requested
bytes before fetching, and the returned bytes keep the reservation. A Parquet
reader reserves four times the largest selected row group's projected
uncompressed size before page decoding; input ranges and output batches are
charged separately, and that estimate can refuse a very large row group even
for a narrow selection. WAL replay for a reader generation admits each batch at
twice its payload plus 320 bytes per row before SlateDB copies it into a
memtable, and native WAL prefetch buffers at most 512 KiB.

**Exports and cursors.** Snapshot exports across the C ABI reserve the selected
descriptors, copied strings, and conversion scratch before allocating and hold
the allowance until the paired free call. Inline cursors admit their
materialized row selection before constructing it. Parquet row batches keep
their reservations through Arrow buffer ownership, including slices held after
the scan ends.

**Summary builds.** A build that exceeds its row allowance leaves the file
unpublished, and foreground reads then resolve positions by streaming row ids.
Blocking builders keep their permits and reservations until their synchronous
call returns, even after the waiter is cancelled.

**Publication progress.** `RowSummaryProgress::new(tables, since)` traverses an
attach or backfill selection with an exclusive snapshot cutoff, and
`RowSummaryProgress::for_files(files)` publishes exact registered file ids with
no traversal. Discovery uses a cache-admitting metadata scan and retains up to
128 decoded file records and an estimated 256 KiB per page, admitting one
oversized record only under the working-memory budget. Each `advance` publishes
at most four files from that page, reusing the decoded file value discovery
read, and keeps its snapshot between steps. Only acknowledged files leave the
page, so cancellation retains unfinished work, though a cancelled step may
repeat its in-flight window. Failed file ids stay resident up to
`RESIDENT_FILES`, 1,024, and spill to an anonymous temporary file beyond that;
retry rounds consume those ids and never rescan successful files. Dropping the
progress value releases its snapshot and spools. Publication retains one
resolved table data prefix under the same read point as its file records, shared
by concurrent files; switching tables replaces it, a retry round clears it
before acquiring a new read point, and the logs count context loads and reuses.

Index probe cache hits return shared row vectors, and cache fills retain the
resolved vector without a second payload allocation; internal predicate probes
iterate that shared vector directly. Public methods returning `Vec` materialize
an owned result at their boundary, moving it when uniquely owned and cloning it
when retained elsewhere. Revision checks and retention charges apply to every
shared result.

**Release hook.** `set_memory_release(hook)` installs what the process does to
return freed pages to the kernel. The core calls it after a cold catalog view, a
durable commit, and a publication window, at most once per `RELEASE_INTERVAL`,
one second, on the thread that finished the phase. The DuckDB extension
installs glibc's `malloc_trim`; a platform with no equivalent leaves the hook
uninstalled, which skips the release.

**Host check.** When the host budget is set,
`validate_host_memory(duckdb_bytes, other_bytes)` runs before the store opens
and refuses the attach if DuckDB's managed limit, the working allowance, the
cache budget, one writer's store allowance, and the headroom together exceed the
host value. The embedder includes other instances and stores in `other_bytes`
and revalidates after raising DuckDB's limit. A process or container ceiling
remains the final boundary.

## Storage retries

Four layers sit between a Moraine operation and the bytes in object storage,
and each failure a store can produce is retried by exactly one of them.
Consistency means explicit ownership, not identical budgets: a running store
retries without bound, an open fails on a refusal, and a background lane's read
fails back to the lane. What bounds a statement's wait on any of them is one
wall-clock storage timeout, owned by the extension and specified last.

### The layers

| Layer | Owns | Budget |
|---|---|---|
| The store's client, built by `s3_builder` in `crates/moraine-duckdb/src/abi/attach.rs` | A request that fails before any body arrives: a 5xx, 429, or 408, a connection or send error, and a timeout or interrupt on a request `object_store` marks idempotent | 10 retries inside `CLIENT_RETRY_WINDOW`, 30 s, backing off 100 ms to 15 s; 30 s per attempt; 5 s to connect. The window is the one default Moraine changes, down from three minutes, so a failure surfaces inside the storage timeout |
| Read retries, `retrying` and `Store` in `crates/moraine/src/store/retry.rs` | A body that dies after its headers arrived or ends short of the served range, on every read it wraps; and the client's surfaced request failure, on a read bounded by its caller alone | `Bound::Attempts`: `MAX_READ_ATTEMPTS`, six, on bodies, backing off 100 ms to 2 s. `Bound::Caller`: every transient failure, same backoff, until the caller stops waiting |
| Opening classification, `Opening` in `crates/moraine/src/store/retry/opening.rs` | Nothing. It marks an authentication or authorization refusal as `NonRetryable` while an open is in progress | None |
| SlateDB's `RetryingObjectStore`, wrapped around the store it is handed | Every object-store call SlateDB makes on an opened store, foreground or background | Unbounded, backing off 100 ms to 1 s with jitter. Moraine never sets `object_store_max_retries` |

The client never sees a body after it returns the headers, and the read layer is
the only one that sees a dying body on an unranged read, which is the manifest
read every commit takes, and on every data-file and sidecar read. SlateDB drains
a ranged body inside its own attempt, so the read layer passes ranged and
metadata-only reads straight through. A request failure the client has given up
on, `retry::Failure::Request`, goes to whoever bounds the read: on the store
SlateDB is handed, `Store` passes it up as it came, with the client's own `after
N retries` text, and SlateDB's wrapper retries it. On a foreground data-file or
sidecar read nothing sits above the read layer but the statement, so `DataStore`
runs it under `Bound::Caller` and takes the request again until the statement
stops waiting; a background lane's read runs under `Bound::Attempts` and fails
back to the lane, which reschedules on its own cadence. Writes have no retry
here: `DataStore::write` is one request, and SlateDB's own writes are its
wrapper's.

Terminal for the read layer and for SlateDB alike are the store's answers about
the object or the operation: `NotFound`, `AlreadyExists`, `Precondition`,
`NotModified`, `NotImplemented`, `NotSupported`, and anything carrying
SlateDB's `NonRetryable` marker. The read layer also treats `PermissionDenied`
and `Unauthenticated` as terminal; SlateDB treats them as transient on an
opened store, which is the point of the next section.

### Opens fail on a refusal; a running store waits

SlateDB retries a 401 or 403 on a running store without bound, and Moraine
keeps that. Upstream's position, in slatedb/slatedb#2320, is that a database
stalled on lost permissions should resume when they return rather than require
a reopen. A finite default would do the opposite of what it looks like:
SlateDB's flusher treats an exhausted retry as fatal, a fatal flush closes the
database, and the catalog has to be reopened.

An open is different: the credentials are being tried for the first time, and a
refusal is an answer. Every open therefore carries its own `Opening` state.
`Catalog::open` and `Catalog::open_read_only` wrap the catalog store and any
separate write-ahead-log store in one; `ReaderScopes::builder` in
`crates/moraine/src/catalog/handle/reader_scopes.rs` wraps the stores of every
reader generation it opens, which is how a transaction's first read after the
reuse window reaches the store. While an open is in progress, a
`PermissionDenied` or `Unauthenticated` from a request, a listing stream, a
response body, or a multipart upload is wrapped in `NonRetryable`, so SlateDB
reports it instead of retrying. The state is marked opened once the open
succeeds and never before, and one open cannot change another's classification.
No synthetic credential probe is made, since a valid restricted policy can
authorize the versioned manifest files while denying the bare manifest key.
`refused_a_write` walks the error chain through the marker, and
`checkpoint_refused` names the two ways in.

### What a caller does once a budget is spent

- **An attach, or a reader generation's open**, fails promptly on a refusal —
  a read-only open refused its checkpoint write with `Error::Configuration`
  naming the ways in — and otherwise waits out SlateDB's unbounded retries
  until the storage timeout or a cancellation. Fix the credentials or the
  endpoint and attach again; there is nothing to reconcile.
- **A catalog read** waits the same way, since SlateDB retries a refusal on an
  opened store like a transient failure, so a reader resumes when permissions
  return. Run the statement again.
- **A foreground data-file or sidecar read** takes the client's window again
  until the storage timeout reports `STORAGE_UNAVAILABLE` with the last
  failure's text. Nothing was written. A background lane's read instead spends
  six attempts on a body, fails a request failure back to the lane, and the
  lane reschedules on its own cadence.
- **A commit's batch write** warns every `STALL_INTERVAL`, 10 s, through
  `reporting_stalls` and reports `Error::CommitOutcomeUnknown` at
  `FLIGHT_WRITE_DEADLINE`, five minutes, at the storage timeout, and on any
  error but a lost race or a fence, since the write may still land. Retain the
  files and reconcile as [the commit
  protocol](0003-commit-protocol.md#retry-and-the-error-contract) specifies.
  A durability wait reports the same, since the flush continues; a store closed
  by a fatal background failure fails the wait and must be reopened.
- **SlateDB's background work** closes the database on a non-retryable failure,
  after which every call returns the closing error: detach and attach again.
  Moraine's own lanes retry from one second to one minute while attached, and
  detach cancels them.

Moraine's own budgets above storage are not transport retries and keep their own
RFCs: a commit's ten attempts on benign races, a read-only pass's eight attempts
to observe one store state (`consistent` in `crates/moraine/src/store/read.rs`),
and an index build's eight derivation attempts. Each ends in
`Error::RetryBudgetExhausted`, which asks the caller to re-drive the work,
usually smaller.

### Cancellation and the statement's storage timeout

Foreground work runs under the extension runtime's cancellable `block_on`,
which races the operation against DuckDB's interrupt as [the extension
surface](0006-extension-surface.md) specifies. Dropping the future drops the
in-flight request and whatever backoff sleep the client, the body layer, or
SlateDB was in; none of them holds a retry open past its caller. An attach and a
reader generation's open are cancellable the same way. The one shielded wait is
a commit's batch write: cancelling it reports `Error::CommitOutcomeUnknown`,
since the write continues on its own task. Detach cancels and joins Moraine's
background lanes; closing the store stops SlateDB's.

An unbounded retry is the right policy for the store and the wrong experience
for a statement: a `SELECT` against a bucket whose endpoint is down should fail
with a reason, not hang until the hour-long statement deadline. The extension
therefore bounds every foreground wait on storage with one wall-clock timeout,
`STORAGE_TIMEOUT_MS` on the attach, two minutes by default; an explicit zero
waits without bound. The timeout is the extension's, not the core's: the core
keeps retrying as the layers above specify, and a pure-Rust host chooses its own
bound. Because the client's retry window is shorter than the timeout, a dead
endpoint produces a reported failure roughly every half minute, so the timeout
names the last one rather than a request still pending.

The attach wraps the catalog store, the log store, and the data store in a
`StorageHealth` observer (`crates/moraine-duckdb/src/storage_health.rs`) beneath
every retrying layer, so each attempt a layer makes is a request the observer
sees. It records the requests in flight, the instant of the last answer, and the
first failure since, with its text. A listing counts each item it waits for as a
request, and its end as an answer. A request dropped unanswered leaves flight
without an answer, so it cannot stall a later statement. The handle's
`StorageWatch` pairs the observer with the timeout, and `block_on_cancellable`
polls it on the interrupt tick: a call is in a stall once storage has answered
nothing since the later of the call's start and the earliest unanswered request
or failure after the last answer. Measured from the call, so a statement that
begins during an outage waits its own timeout; and measured against the last
answer, so a request pending from before storage last answered is slow, not a
stall.

A stall that reaches the timeout ends the call with `STORAGE_UNAVAILABLE`,
raised as `IOException`, naming how long it waited and either the last failure's
text or the requests pending with none answered. A commit past its first poll
reports `COMMIT_OUTCOME_UNKNOWN` instead, exactly as a cancelled one does, since
its write continues on its own task and may still land. An attach that times out
leaves nothing attached and winds its runtime down as a cancelled attach does.
SlateDB's background flush, compaction, and collection stay unbounded: no
acknowledged commit depends on them, since `COMMIT` waits on write-ahead-log
durability itself, and closing the store on an outage would turn a recoverable
stall into a reopen.

### Diagnostics

The read layer warns on every retry with `location`, `attempt`, `delay_ms`, and
the error, and again when a bounded read spends every attempt, with `attempts`
and `elapsed_ms`. The client's surfaced error carries its own accounting
(`after N retries, max_retries: 10, retry_timeout: 30s`), and SlateDB reports
each retry at `info` through the `log` facade as `retrying object store
operation [error=..., duration=...]`; the extension buffers `log`
records beside its own events (`capture_log_records` in
`crates/moraine-duckdb/src/logging.rs`) under `MORAINE_LOG_DEPENDENCIES`,
defaulting to `info`, so an unbounded retry stays visible for as long as it
runs. Object-store GET telemetry counts every attempt, retries included.

The storage timeout is the one user-facing knob. The other budgets are the
defaults of the layers that own them; whether any should be settable is a
question for after this contract has run in production.

## Ownership boundaries

The read scope (`transaction/read_scope.rs`) owns validity: operations borrow
its read handle and checkpoint protection rather than inventing another session
or revision identifier, and a new read point clears context derived under the
previous one. The typed store boundary owns reading mechanics: `store/read.rs`
and its cursors own key construction, scan bounds, framing, protobuf decoding,
and admission of decoded allocations, while transaction read adapters perform
domain projection and Parquet access stays in `data_file`. Fetch geometry and
cache admission remain independent decisions a caller makes at the operation
boundary; selecting a table is not itself a retention policy. The execution
sequence is:

```text
pinned read scope
  -> typed read request and explicit policy
  -> bounded cursor of reserved decoded records
  -> domain consumer
```

There is no general decoded catalog cache. A cross-operation cache must show
that the lookup, decoding, and allocation it avoids exceeds its own lookup,
retention, and memory-pressure cost. One shape has: a table's file list, held
under the catalog cache above.

`telemetry` owns counters and reporting; policy types contain policy only, and
high-cardinality identifiers belong in diagnostic traces rather than metric
labels. Logical lookup and scan counts, cache hits by tier, admission and bypass
activity, decoded records and estimated live bytes, and physical remote requests
are reported separately, with requests instrumented at the remote boundary so
future local caching cannot make local hits look like S3 GETs. Conditional GETs
and `NotModified` responses are reported separately and do not imply timer
polling; multi-range data reads are counted as batch calls, preserving the
supplied store's coalescing. Use endpoint access logs for exact remote request
counts. A timed asynchronous read is wall time, not decode CPU, so separating
decode, allocation, and copying from I/O wait needs sampled profiles and
dedicated harnesses. Measurement commands and results belong in
`docs/benchmarks.md`; the evaluation narrative belongs in the implementing PR.

## Tests

- A reader scope opened after acknowledgement sees the commit, and an open
  scope keeps its revision across later commits and past the interval a reader
  would otherwise re-point on. A shared reader is reused inside
  `reader_poll_interval`; a scope past it opens a newer one, and a committer
  opens one per transaction.
- A checkpoint-pinned attach writes nothing; a reader with none to pin records
  a checkpoint of its own, one whose store refuses that write is refused with
  the alternatives named, and a read-only attach's first scopes share the
  reader the attach opened. A reader generation opened later is refused on the
  store's first answer but outlasts transient write failures.
- A head change under a lookup rerun reaches `RetryBudgetExhausted` after eight
  passes, with no unguarded fallback.
- A corrupt sidecar header, wrong identity, or unknown version falls through to
  the row-id column with the same result.
- A refused staging or commit reservation poisons the transaction and no prefix
  commits.
- Storage retries: a body that dies partway or ends short is taken again; one
  that never settles surfaces its error after six attempts; a failure before the
  body, and a missing object, are reported after one attempt; a ranged read
  passes through. A foreground data-file read outlasts more request failures
  than a body gets attempts, a background one leaves them to its lane, and a
  sidecar write is one request.
- Refusals are terminal only while an open is in progress, from listings,
  writes, bodies, and a separate write-ahead-log store; a transient failure
  during an open is retried, and an open writer recovers when permissions
  return (`crates/moraine/tests/attach_auth.rs`).
- Idle storage and a slow request beside answers are no stall; an unanswered
  request, a hanging listing, and a failure are, measured from the later of the
  caller's start and the first unanswered event; an answer ends an outage, and a
  dropped request leaves nothing in flight. A handle's timeout ends its reads
  with `STORAGE_UNAVAILABLE` and its begun commits with
  `COMMIT_OUTCOME_UNKNOWN`, and an attach against an endpoint that accepts
  connections and never answers fails within it.
- A dependency's `log` record reaches the handle's sink.
- `store::value::tests::measure_decoding_and_shared_reuse` measures synchronous
  thread CPU and allocations for decode, deep clone, and shared ownership,
  excluding I/O.
- A predicate excludes every file whose recorded range misses it and no file
  whose range meets it, over open and closed sides alike, and a pruned cursor
  returns neither an excluded file's record nor its statistics while returning
  every file it may match. A scan replaying a held list excludes the files a
  store read excludes, and a pruned scan over the store leaves no list
  behind, so a later full scan still reads every file.
- A column-scoped statistics cursor yields the columns it names and no other,
  over a store read and a replayed list alike. One holding no list reads a
  range per column it names: a key no decoder accepts, in a column outside the
  scope, is never read, where the scan over the kind's whole range meets it.
- A held list slices into one stretch per column per version range, an empty
  scope and a kind whose records carry no column both replaying the records
  whole.
- A wide table holds its statistics list: width alone does not outgrow the
  allowance, so a scan over one replays rather than reading ranges.
- A column-scoped scan holds a list of every column, so a later scan naming
  others replays it rather than reading the store again.
- A rewritten statistics row retires the bound entry it replaces, so the stale
  range excludes nothing, and a retyped column keeps no entry of the old
  type.
- A floating column keys no bound until its statistics rule NaN out: an
  unrecorded flag is one that may hold it.
- One scan narrows both ways at once, and a range naming a type the catalog
  does not record excludes nothing.
- A pruned scan counts the files it excluded, and a range nothing falls
  outside counts none.
- Through the extension, over a table whose rows are written to files rather
  than inlined: a selective filter excludes the files its bounds rule out and
  the query still reads every matching row; a range nothing falls outside, a
  filter the derivation cannot read, and an `IN` list spanning its constants
  each exclude none; two columns' ranges hold together, the second excluding
  files the first left; a text range prunes on the bounds DuckLake records
  exact; and a scan at an older snapshot prunes only the files that snapshot
  held.

## Alternatives

- **Pinning a scope to a detached checkpoint of the latest manifest.**
  Rejected: such a checkpoint does not advance the manifest's WAL boundary, so a
  reader pinned to it omits commits acknowledged only in the log.
- **A fixed metadata slot.** Rejected: a fixed fifth of the budget was both
  floor and ceiling, so holding a large store's filters meant inflating the
  whole budget. Eviction priority lets idle metadata space go to blocks.
- **Interpret the file statistics at read time.** Compare each file's
  statistics strings against the predicate as the records stream past, with no
  derived keys. It needs no keyspace and no write amplification, but it reads
  and decodes every statistics row to decide, which is the cost the bound
  entries exist to remove, and it puts the type-by-type comparison on the read
  path for every row rather than once per file at commit.
- **Retained decoded catalog maps.** Rejected as a whole-catalog map: memory
  proportional to catalog size, duplicating the block cache's reuse layer.
  Kept for one shape, a table's file list, where the measurement carried the
  bar: a warm pruned point query over a 20,000-file table spent 285 ms of its
  290 ms walking, decoding, and handing over 80,000 records whose bytes the
  block cache was already serving, and replaying them from memory takes the
  query to 55 ms. The entry is one table and kind rather than the catalog, so
  its memory is proportional to what a statement reads rather than to what the
  store holds.
- **Cap SlateDB's retries for every store.** Rejected: a long outage would close
  a running writer and force a reopen, which is the failure upstream designed
  the unbounded default to avoid.
- **Keep the client's three-minute window.** Rejected: nested under a
  two-minute statement timeout it never reports, so the timeout can name only a
  pending request, no retry is logged, and the client's count is dead
  configuration. Removing the client's retries instead was also rejected:
  SlateDB's one-second ceiling is the right cadence for noticing recovery and
  the wrong one for a throttling bucket, which the client's doubling backoff
  respects.
- **Close the store after a long unbroken outage.** Deferred: no acknowledged
  commit depends on the background work that would keep retrying, and a close
  turns a stall an operator can end into a reopen.
- **A storage timeout in the core.** Rejected: the core owns no runtime and no
  notion of a statement; it retries as the store needs, and each host bounds its
  own foreground waits.
- **Keep the one-retry cap on managed-checkpoint readers.** Rejected: it
  surfaced a refusal only after a retry, and it failed a reader on any transient
  failure that outlasted the client's budget.
- **Keep retrying request failures in the body layer.** Rejected: it multiplied
  the client's budget by six and owned nothing the client did not already own.
- **Probe the credentials with a synthetic request at attach.** Rejected: a
  valid restricted policy can deny the probe's key while authorizing the
  catalog's operations.
- **Put a wall-clock deadline on attach.** Rejected: a slow store that is
  recovering would fail instead of succeeding late; cancellation already gives
  the caller the bound.
