# RFC 0001: Storage format

## Summary

Moraine stores DuckLake catalog state in SlateDB. Keys start with a
subspace byte and use `storekey` encoding. Values are protobuf messages
with a five-byte framing header. Each catalog commit is one `WriteBatch`.

`sys/format` records the store format. Each binary supports a range of
formats; older stores require an explicit, resumable migration.

## Subspaces

The first byte of every key names its subspace. Every store is created with a
fixed-length one-byte segment extractor, `TagSegmentExtractor` in
`crates/moraine/src/store/segment.rs`, so each subspace is a SlateDB segment
with its own LSM state. SlateDB persists the extractor identity in the
manifest and refuses an open with a different one. A batch spanning several
subspaces stays atomic. Below the leading byte the layout is moraine
convention and opaque to SlateDB.

| Subspace | Contents | Mutability |
|---|---|---|
| `system` | Format stamp, head pointer, migration marker, maintenance status | Overwritten in place |
| `snapshot` | One record per snapshot | Append-only |
| `current` | Live catalog entities | Insert and delete |
| `history` | Ended entity versions | Append-only |
| `inline` | Inlined row data, see [data inlining](0004-data-inlining.md) | Per that document |
| `index` | Equality-index entries, see [equality indexes](0009-equality-indexes.md) | Live-only, insert and delete |
| `schema_version` | `ducklake_schema_versions` rows | Insert and delete, survives snapshot expiry |
| `changelog` | The `current` keys each recent commit wrote | Sliding window of 64 commits |
| `name` | Exact names of current schemas and tables | Atomic with their entities |
| `delete_target` | Current delete files by target data file | Atomic with their delete records |
| `file_bound` | One data file's lowest and highest value of a column, in canonical order, or that it has neither | Live-only, insert and delete. Every live file of an encodable column carries one key per side |
| `orphan_deletion` | Paths durably reserved for deletion | Permanent publication fence |
| `rekey` | Rows a migration is moving to a new key order | Empty except during one |

The `Key` enum in `crates/moraine/src/store/key.rs` declares the subspaces in
this order, and `SubspaceName` reports them in the census and compaction
APIs.

### Current and history

DuckLake versions catalog rows with `begin_snapshot` and `end_snapshot`.
Moraine splits them physically. A live version lives in `current` under its
entity key. Ending a version deletes the `current` key and puts a `history`
key, which appends `end_snapshot` as the final component, in the same batch.
Loading the live catalog scans `current` alone. Reading the catalog at
snapshot `S` scans both. From `current` it keeps `begin_snapshot <= S`. From
`history` it keeps `begin_snapshot <= S < end_snapshot`. Snapshot expiry in
[maintenance](0010-maintenance.md) removes `history` records.

## Key encoding

A key is a typed tree of nested Rust enums: subspace, kind, components. The
on-disk bytes are the derived order-preserving encoding from the `storekey`
crate: one discriminant byte per enum level, assigned by declaration order,
then the components in field order. Integer components are fixed-width
big-endian `u64`.

- Variant order is permanent. A new variant appends. Golden-vector tests pin
  the encoded bytes of every kind, so a reordered variant, a changed derive,
  or a `storekey` upgrade that alters the encoding fails CI.
- Scan bounds are derived by truncation. The code encodes a sample key of
  the target shape and cuts it after the components the scan fixes. A
  shorter path through the tree is a byte prefix of every key beneath it.
  Table-scoped bounds go through a typed constructor that accepts only kinds
  whose first component is a table id.
- Catalog entities are keyed by DuckLake-allocated ids. Schemas, tables,
  views, macros, and index definitions use the global catalog-id counter.
  Files and column mappings use the file-id counter. Columns use a per-table
  field id. Entity names live in values.
- Two subspaces carry non-integer components. `name` keys hold the entity's
  exact UTF-8 name as a `storekey` string with its terminator. `index` keys
  hold the canonical encoding of the indexed value as a byte string. Every
  other key is discriminants and `u64` components only.
- SlateDB iterates forward only. `sys/head` is an explicit pointer. No read
  finds the head by scanning for the maximum key, and every range read
  ascends. A new kind must keep this.

## Keyspace map

### Kinds within `current`

Temporally versioned kinds mirror into `history` with `end_snapshot`
appended. Unversioned kinds are overwritten in place and never enter
`history`. `EntityKey::is_versioned` encodes the distinction.

| Kind | Key components | DuckLake table | Versioned | Embedded children |
|---|---|---|---|---|
| `Schema` | `schema_id` | `ducklake_schema` | yes | |
| `Table` | `table_id` | `ducklake_table` | yes | |
| `View` | `view_id` | `ducklake_view` | yes | |
| `Macro` | `macro_id` | `ducklake_macro` | yes | `ducklake_macro_impl`, `ducklake_macro_parameters` |
| `Column` | `table_id, column_id` | `ducklake_column`, one record per row including nested fields | yes | `ducklake_column_tag` |
| `Partition` | `table_id, partition_id` | `ducklake_partition_info` | yes | `ducklake_partition_column` |
| `Sort` | `table_id, sort_id` | `ducklake_sort_info` | yes | `ducklake_sort_expression` |
| `File` | `table_id, data_file_id` | `ducklake_data_file` | yes | |
| `DeleteFile` | `table_id, delete_file_id` | `ducklake_delete_file` | yes | |
| `Index` | `table_id, index_id` | none, a moraine index definition | yes | |
| `Mapping` | `table_id, mapping_id` | `ducklake_column_mapping` | no, written once and never overwritten | `ducklake_name_mapping` |
| `FileColumnStats` | `table_id, column_id, data_file_id` | `ducklake_file_column_stats` | no | variant stats |
| `TableStats` | `table_id` | `ducklake_table_stats` | no | absent for a table a release before the typed route created and never wrote; a commit reads the absence as zero |
| `TableColumnStats` | `table_id, column_id` | `ducklake_table_column_stats` | no | |
| `Tag` | `object_id` | `ducklake_tag`, one container per tagged object | no, each entry carries its own begin and end | all of the object's tag rows |
| `Option` | `scope_kind, scope_id` | `ducklake_metadata` and `set_option` scopes | no | the scope's options as a map |

`scope_kind` is 0 for global, 1 for schema, and 2 for table, and the global
scope uses `scope_id` 0. Object ids are unique across entity types, so `Tag`
needs no type discriminator. Time travel serves the current statistics and
filters `Tag` entries by their begin and end. A `FileColumnStats` record
outlives its file's live version and is removed with the file's history.

A 1:1 side table merges into its
parent record. A child table with no independent lifecycle embeds in the
parent's value. A table gets its own kind when its rows have their own
begin and end. Per-table kinds are keyed `table_id` first, so everything
about one table is one contiguous range per subspace. `FileColumnStats` is
column-major: one column's files sit together, so a scan reading the columns
its filters name seeks to each of them rather than passing every row of every
other column, and a list held per column is that column's whole contiguous
range. Nothing reads one file's columns as a range; the readers that want a
file's statistics hold them in a map they fill from a scan of either shape.

`current` also holds `GcFile { data_file_id }`, the
`ducklake_files_scheduled_for_deletion` row keyed by the scheduled file's id.
It has no lifecycle and no `history` mirror.

### Other subspaces

| Key | Components | Contents |
|---|---|---|
| `sys/format` | none | `format_version`, the writer's moraine version<!-- site:omit -->, and the commit-log batch origin when the store is a commit-log catalog<!-- /site:omit --> |
| `sys/head` | none | Latest committed `snapshot_id` and `batch_seq`, the count of batches landed. Every batch rewrites it, so it is the write-write conflict anchor and the stamp a reader validates a cut against |
| `sys/migration` | none | `{from_format, to_format, cursor}`, present only mid-migration |
| `sys/maintenance_status` | none | The last 16 completed maintenance passes |
| `snapshot` | `snapshot_id` | `ducklake_snapshot` and `ducklake_snapshot_changes` merged, plus the conflict facts of [the commit protocol](0003-commit-protocol.md) |
| `changelog` | `snapshot_id` | The encoded `current` keys one commit wrote. Each commit deletes the record 64 snapshots back |
| `schema_version` | `table_id, begin_snapshot` | The catalog schema version that snapshot minted. Outlives the snapshot record and is removed with the table |
| `inline/*` | `table_id, schema_version, ...` | Owned by [data inlining](0004-data-inlining.md) |
| `index` | `Unique { index_id, key }` or `Multi { index_id, key, row_id }` | Equality-index entries. A unique entry's value is the holding row id. A multi entry's value is empty |
| `name` | `kind, parent, name, entity_id` | Empty value. `kind` 0 is a schema with `parent` 0. `kind` 1 is a table with `parent` its schema id |
| `delete_target` | `table_id, data_file_id, delete_file_id` | Empty value. A `(table_id, data_file_id)` prefix lists the current delete files targeting one data file |
| `bound/low`, `bound/high` | `table_id, column_id, canon(bound), data_file_id` | Empty value. One data file's lowest and highest value of one column, in canonical order, for the pruning of [the read path](0007-read-path-and-caching.md) |
| `bound/unkeyed` | `table_id, column_id, side, data_file_id` | Empty value. One data file that has no keyable bound of `side` on one column, so a selecting scan reads it rather than passing over it |
| `orphan_deletion` | `path` | Empty value. Reserves an object identity permanently; the empty path marks that reservations exist |

From format 14, every schema change in a surviving snapshot has a dedicated
`schema_version` key. Schema-version reads use those keys and file-floor rows
without reconstructing changes from snapshots. Older formats also walk
snapshots to supply missing rows. A file floor for a table without any schema
row still uses the latest snapshot's schema version.

The `13 → 14` migration backfills missing keys from each snapshot's
`schema_changed_table_ids`, preserving existing values and keys whose source
snapshot has expired. It processes snapshots in key order, at most 256 per
step, stopping after a snapshot when staged writes reach 1 MiB. Each step
commits its keys and last snapshot key together. The format advances only
after the whole scan finishes, so an interrupted migration resumes safely.
Format 15 adds the `bound/low`, `bound/high` and `bound/unkeyed` subspaces,
and its `14 → 15` migration derives their keys from every standing
`current/file_column_stats` row, at most 256 rows per step and stopping at
1 MiB of staged writes. A store below it writes no bound keys at all, since an
older writer would leave an entry standing for a bound it had replaced. The
migration keys every row of an encodable column, the ones with no ordered
bound included, which is what makes the entries total; the accepted format is
16, so no reader ever sees a partial index and none carries a second way to
read one. It runs below format 16, so it reads each source key's ids in the
file-major order that store holds them in, not the order the current decoder
assumes.

Format 16 moves `file_column_stats` from file-major to column-major. Both
orders are the same three trailing ids, so a key carries no record of which
order wrote it: an old key read as a new one yields a swapped pair rather
than an error, and a rewritten row is indistinguishable from an unrewritten
one. A rewrite in place would therefore re-read its own output — file 1 of
column 7 moves from `(1, 7)` to `(7, 1)`, ahead of the cursor that wrote it —
and swap it back.

The `15 → 16` migration moves the rows through the `rekey` subspace instead,
in three phases: it copies every standing row of the kind, current and ended
alike, to `rekey` under its new key; it deletes the kind's old range once
every row is copied; and it moves the copies into the empty range. Each phase
reads a range nothing it writes falls in, each runs at most 256 rows per step
and stops at 1 MiB of staged writes, and the cursor carries the phase, so an
interrupted migration resumes in the phase it left. The deleting phase keeps
no cursor of its own: each batch starts at the beginning of the range, since
what an earlier batch deleted is gone from it and a current row's key bounds
no ended row's, which carries one id more. The cost is one extra
write per row and, until the second phase, a second copy of the kind. A
reader cannot meet any of it: the marker a migration in flight carries
refuses every read.

New catalogs bootstrap at the newest format. Existing catalogs use
`Catalog::migrate` or `moraine_migrate('<path>')` explicitly; ordinary opens,
including read-only opens, retain the legacy path until then. A binary whose
maximum format predates a migrated catalog refuses it.

The `name` and `delete_target` subspaces are directories over `current`. The
commit that changes a current schema, table, or delete file deletes the old
directory entry and inserts the new one in the same batch. An ended entity
has no entry. A lookup resolves the entry, then point-reads and validates the
current record. An exact-name lookup chooses the greatest matching
`entity_id`.

The `file_bound` subspace is a derived index over `current/file_column_stats`,
written and retired by the commits that write those rows and read only as
bytes. `table_id` and `column_id` lead, so one column's entries are one
contiguous range to seek into and one range to drop when its table or column
goes, and the bound rides as a `CanonicalKey` followed by `data_file_id`, the
`index/multi` shape. Two kinds rather than one ordering, so that either end
of a predicate is one contiguous range to seek rather than a walk of the
column's whole range: the files that can match `column <= upper` are those
whose minimum does not exceed it, a prefix of `bound/low`, and the files that
can match `column >= lower` are those whose maximum reaches it, a suffix of
`bound/high`.

A scan reads the range that answers its predicate, not the range that answers
its complement. Both are available — the files that cannot match `column <=
upper` are the remaining suffix of `bound/low` — but the two differ in size by
the selectivity of the predicate, in opposite directions. A point predicate on
a clustered column names a handful of files and rules out every other, so
reading the complement costs one entry per file in the table while reading the
predicate's own range costs one per surviving file. The better the filter, the
worse the complement, which is the wrong way round.

Reading the predicate's range requires knowing that a file absent from it is
genuinely ruled out rather than merely unrecorded, so a column that keys any
file must key every one of them. `bound/unkeyed` carries the files whose bound
of a side cannot be encoded — an absent or unparseable statistic, a truncated
highest value, a float not ruled free of NaN — and a selecting scan reads that
range in full beside the one its predicate names. A column whose *type* has no
encoding keys nothing at all and is passed over rather than read as a column
no file can match, which would skip every file; it could not prune before
either, so nothing is lost. Totality is therefore a property of the column
type alone, which the reader already checks before trusting an entry's
order.

A file contributes two keys per column of an encodable type, so a file in a
105-column table writes 210 of them beside its 105 statistics rows; the keys
are small and their values empty, so the cost is SST bytes and compaction
rather than commit latency, and it falls on every registration whether or not
a query ever prunes on the column.
Narrowing what is indexed, by table option or by the columns a sort order
names, is the lever if that cost outweighs the pruning.

### Snapshot batch provenance

Snapshots minted by current writers include optional `commit_batch_seq`, the
sequence of the durable batch containing them. Grouped snapshots share one
sequence. The field is additive: old readers ignore it and old snapshots
without it remain readable. Absence disables expiry-plan reuse across that
snapshot; it never implies that no maintenance intervened. No format bump or
backfill is required.

## Value codec

Values are protobuf messages, one message type per kind, compiled at build
time with `protox` and `prost-build`. Each value begins with a five-byte
framing header: the magic `MRNE`, then one encoding-version byte, which this
binary writes as 0.

`unframe` in `crates/moraine/src/store/frame.rs` rejects a truncated header,
a wrong magic, or an encoding version above the one it writes, each as
`Error::Corruption`. A payload that fails protobuf decoding is also
`Error::Corruption`. No partial decode is returned.

Protobuf field evolution is forward and backward compatible: a reader skips
unknown fields and defaults missing ones. Entity values carry
`begin_snapshot`, and `history` values also carry `end_snapshot`, so a value
is self-contained. Timestamps are microseconds since the Unix epoch, UTC.

Statistics are stored verbatim. DuckLake encodes min and max as strings
regardless of column type, and moraine round-trips those strings without
interpretation. Re-serializing through a typed value would corrupt pruning.

## Atomicity

One DuckLake catalog commit is one SlateDB `WriteBatch`: the snapshot record,
the `sys/head` update, every entity insert and end, every directory and
index entry, and the changelog record. No commit spans batches or depends on
a read-modify-write across them. Every mutation a commit needs is a put or a
delete at a statically computable key. [The commit
protocol](0003-commit-protocol.md) builds on this.

## Format versions and migration

### Two kinds of change

A value change adds or deprecates protobuf fields, or raises the framing
encoding byte. Readers absorb it on decode. It needs no migration and does
not touch `sys/format`.

A structural change alters the subspace set or the key structure. It bumps
`sys/format`. Structural changes come in two shapes:

- **Additive.** A new subspace or kind, moving no existing key. A binary that
  knows the tag reads older stores unchanged. A binary that does not refuses
  the newer stamp.
- **Rewriting or backfilling.** Existing keys move, or a directory is built
  over existing records. These run through the migration protocol below. A
  rewrite raises the floor of the formats a binary reads, because the old
  keys are gone. A backfill keeps the floor when a scan fallback remains for
  older formats.

A binary reads a range of formats, `MIN_FORMAT_VERSION..=MAX_FORMAT_VERSION`
in `crates/moraine/src/transaction/commit.rs`. A fresh store is stamped at
`MAX_FORMAT_VERSION`.

### Format versions

| Format | Added |
|---|---|
| 1 | The original layout |
| 2 | The `index` subspace and the `Index` entity kind |
| 3 | Staged index definitions, built before serving |
| 4 | Deferred index additions |
| 5 | `sys/maintenance_status` |
| 6 | The inline chunk row-range directory |
| 7 | Inline schema references between schema versions |
| 8 | Inline chunk identity locators |
| 9 | Inline tombstones keyed per deletion snapshot, a rewrite. The floor |
| <!-- site:omit -->10 | Commit-log catalogs, whose commits are slot objects in a bucket-resident log  <!-- /site:omit -->|
| 11 | The `name` directory |
| 12 | The `delete_target` directory |
| 13 | Durable orphan-deletion reservations |
| 14 | Complete schema-version records, backfilled from snapshots. The newest |

Formats 1 through 8 are below the floor.<!-- site:omit --> Format 10 marks a
commit-log catalog. From 11, a nonempty `commit_log_batch_origin` in
`sys/format` marks one, and migration, adoption, and demotion preserve that
origin. Opening a commit-log store requires the commit-log library linked and
registered, see
[the commit-log seam](0011-commit-log-seam.md).<!-- /site:omit -->

### On-open check

Every open reads `sys/migration` and `sys/format` before anything else.

| Store | Action |
|---|---|
| Marker present | Refuse with `Error::Migration`. The message names `Catalog::migrate` |
| Format above `MAX_FORMAT_VERSION` | Refuse with `Error::Migration`. Nothing is written |
| <!-- site:omit -->Commit-log format without the library | Refuse with `Error::Migration`  <!-- /site:omit -->|
| Format below `MIN_FORMAT_VERSION` | Refuse with `Error::Migration`. The message names `Catalog::migrate` |
| Format in range | Open |
| Absent | Uninitialized. A read-write open bootstraps the store. A read-only open refuses with `Error::Corruption` |

Within the range, a store below 11 or 12 reads names or delete targets by
scanning `current` and writes no directory entries until migrated, because a
partially built directory cannot answer absence.

The DuckDB shim maps the refusal to one naming `moraine_migrate('<path>')`.
The same binary that refuses the open performs the migration.

### Migration marker

`sys/migration` is reserved from format 1. It exists only between a
migration's start and finish batches. Every read session checks it under its
pinned read snapshot and refuses with `Error::Migration` while it is present.
Readers refuse a mid-migration store because the step loop deletes old keys
as it goes, and a reader on the old layout would see a shrinking catalog.

The start batch is the only creator of the marker, and it writes the marker
together with a `sys/head` re-put whose `batch_seq` advances. A handle caches
the marker's absence keyed on the head it observed, so a marker written
without moving the head would be invisible to it.

### Start, step, finish

A migration runs under the single fenced writer. `Catalog::migrate` opens the
writer itself, taking the same epoch as `Catalog::open`, so it fences a running
catalog and is fenced by one.<!-- site:omit --> A commit-log catalog submits
every batch through a commit session to an authoritative log
slot.<!-- /site:omit -->

1. **Start**, one batch. Put `sys/migration` with
   `{from_format, to_format, cursor: empty}` and the advanced `sys/head`. A
   start that loses a conflict against a commit retries under the commit
   protocol's bounded backoff.
2. **Step**, many batches. Each step reads a bounded slice of work in key
   order, writes the new keys, deletes the old keys they supersede, and
   advances the cursor, all in one batch. The cursor never claims more
   progress than is durable. Re-running a step whose new keys exist and old
   keys are gone is a no-op.
3. **Finish**, one batch. Put `sys/format` with `to_format` and delete
   `sys/migration`.

After a crash, reopen reads both records and lands in one of three states:

| Reopen sees | Action |
|---|---|
| No marker, old format | Nothing started. The store is coherently old |
| Marker, old format | Resume from the cursor |
| No marker, new format | Finished. The store is coherently new |

New format with a marker present cannot occur, because the flip and the
clear share a batch. A marker whose `from_format` disagrees with
`sys/format` is refused as `Error::Corruption`. A marker naming a unit this
binary does not ship is refused as `Error::Migration`.

After a native migration completes, the writer flushes and publishes a
checkpoint before closing, so fixed read-only scopes acquire the migrated
version without a writer reopen.

### Units and composition

A migration unit is a named `v_n -> v_{n+1}` rewrite with its own step
function and tests. `MIGRATIONS` in
`crates/moraine/src/transaction/migration.rs` lists them in ascending order:

| Unit | From | To | Work per step |
|---|---|---|---|
| `version-inline-tombstones` | 8 | 9 | 256 tombstones, each re-keyed as `(table_id, row_id, end_snapshot)` with its framed value preserved. Cursor: the last source key |
| `index-current-names` | 9 or 10 | 11 | 256 schema or table records, or about 1 MiB of name keys. Cursor: the last source key |
| `index-delete-file-targets` | 11 | 12 | 256 delete-file records, or about 1 MiB of staged keys. Cursor: the last delete-file key |

A multi-version jump is the chain of units starting at the store's format,
each with its own start, step, and finish. A store at format 1 through 7
without a marker is first stamped to 8, the first unit's source, since no key
moves between those formats. An interrupted unit resumes at its recorded
format and cursor, and the chain continues from its target.
`MigrationReport` records `from_format`, `to_format`, the `units_run`, and
whether the call `resumed`. Against a store at the newest format it reports
the same format twice and no units.

Migrations are irreversible. A step deletes old keys only in the batch that
writes their replacements, so an interrupted migration retains the data needed
to resume. `MigrationRequest { checkpoint: true }` takes a whole-store
checkpoint before the first rewrite and releases it after the last finish batch
is durable. A failed migration keeps the checkpoint.

### Triggering

Nothing migrates on open. The operator runs
`Catalog::migrate(object_store, options, request)`, which takes the object
store because the store it acts on is one an ordinary open refuses. The
DuckDB surface is the unattached table function `moraine_migrate('<path>')`,
which refuses to run inside an explicit transaction.

`Catalog::raise_format` and the attached table function
`moraine_raise_format('<lake>', dry_run := ...)` stamp an attached store up
to its additive ceiling: the newest format reachable without crossing a
unit's source format. Ordinary commits never raise the stamp. With the floor
at 9 and units sourced at 9, 10, and 11, every store that opens is already
at its ceiling, and the call reports without writing.

Structural migration is not online across binary versions. Once the store
flips, an older binary meets a newer `sys/format` and refuses. A rolling
deployment drains readers across the flip or accepts the unavailability.

## Tests

- Every key kind roundtrips through encode and decode, and golden vectors pin
  the bytes per kind.
- Encoded byte order equals component order for arbitrary key pairs.
- Every value message type roundtrips through framing and protobuf.
- A truncated header, wrong magic, newer encoding byte, or garbage payload fails
  as `Error::Corruption`.
- Decoding arbitrary bytes as a key or a value never panics.
- A migration interrupted after start, after any step, and before and after
  finish resumes to a coherent store, and a reader with the marker present gets
  `Error::Migration`.
- A bound's statistics string, written the way DuckLake writes it, encodes to
  bytes that order as its column type orders, per encodable type, and a bound
  that is absent, unparseable at its type, non-finite, or on a floating column
  not ruled free of NaN keys `bound/unkeyed` instead of an ordered entry.
- Every live data file of a column whose type has an encoding carries exactly
  one key per side, ordered or unkeyed, after registration, after a statistics
  rewrite, after snapshot expiry, and after maintenance, for every column the
  file was written under. A column whose type has no encoding carries none.
- A file written before one of its table's columns existed carries no key for
  it, because DuckLake writes it no statistics row to key from. Every row of
  that file reads the column's `initial_default`, so its bounds on that column
  are that value twice, and a reader that cannot rule the default out of its
  range prunes on the column not at all. A column present when the file was
  written always has a statistics row, an all-NULL column included, so this is
  the only gap.
- The `14 → 15` migration keys every standing `file_column_stats` row of a
  store that predates the subspace, and a store at the previous format version
  excludes nothing.
- The `15 → 16` migration moves every standing `file_column_stats` row,
  current and ended, to its column-major key — an ended row whose ids sort
  below every current one included — leaves no row under the old order and
  none in `rekey`, and resumes to the same rows when interrupted.

## Alternatives

- **One subspace with begin and end in values.** Every live read filters the
  full history, and the live load degrades without bound between expiries.
  The `current` and `history` split costs one extra delete and put per ended
  version.
- **Version in the key, `(id, begin_snapshot)`, with no split.** Live reads
  become reverse scans, which SlateDB does not offer, and the live load
  still filters ended versions.
- **One packed bound summary per column, or per chunk of files.** A single
  value holding every file's range reads in one get and prunes in memory, with
  no key per file. Concurrent registrations would contend on it: conflicts are
  detected per key, so two inserts appending to one summary serialize where
  per-file keys do not.
- **One bound ordering instead of two.** Half the keys, but one predicate side
  then walks the column's whole range instead of seeking into it. The walk is
  still key-only and still cheaper than decoding the statistics, so this is the
  fallback if the write amplification proves too high.
- **Counting the keyed files per column instead of keying the unkeyable
  ones.** A count compared against the table's live file count decides
  totality in one read, with no key per hole. It needs the live file count
  maintained too, and leaves correctness resting on two counters agreeing
  across registration, expiry, and maintenance, where a sentinel key rests on
  the write that creates it.
- **A presence tag inside the ordered key instead of its own kind.** One
  reserved leading byte per bound, as `gluesql_core`'s key codec spends on
  `VALUE`/`NONE`, would place an unkeyable bound inside the range a side
  already scans, saving an iterator per side. It cannot be one value: the low
  side needs an absent bound to sort first and the high side needs it to sort
  last, so the same fact is written one way under `bound/low` and the opposite
  under `bound/high`. A write that takes the wrong polarity lands the entry
  outside the range meant to pick it up, which is the silent row loss the
  totality invariant exists to prevent, and the key bytes look valid either
  way. A separate kind has no polarity to get wrong, and the decoder rejects
  an unkeyed key read as an ordered bound where a tag would yield a plausible
  value.
