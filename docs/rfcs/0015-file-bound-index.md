# RFC 0015: File bound index

## Summary

A derived keyspace that lets a scan drop data files by a column's value
range without reading their statistics. Each data file contributes, per
column, up to two keys carrying that column's minimum and maximum in
moraine's canonical order-preserving encoding. A scan with a predicate on
that column scans the keys that fall *outside* the predicate's range and
excludes the files they name. A file with no key for a column is never
excluded, so an absent, unparseable, or unsupported bound costs pruning
rather than correctness.

## Design

### Why exclusion, not selection

The index answers "which files cannot match", not "which files can". Both
framings read the same keys, but only exclusion is safe when the index is
incomplete. A selection scan has to know that every live file carries a
key, or it drops the files it never indexed; keeping that invariant across
registration, expiry, and maintenance is a standing obligation, and
breaking it silently loses rows. An exclusion scan carries no such
invariant: a file the index never recorded is simply never in the excluded
set.

Exclusion also makes one contiguous range answer each predicate side.
Files that cannot match `column <= upper` are exactly those whose minimum
exceeds `upper` — a suffix of the minimum-ordered keys. Files that cannot
match `column >= lower` are those whose maximum falls below `lower` — a
prefix of the maximum-ordered keys. The cost of a scan is proportional to
the files it excludes, bounded by one key per file per filtered column,
and it decodes no values.

### Keys

A new subspace, `FileBound`, holding two kinds:

| Kind | Key components | Value |
|---|---|---|
| `bound/low` | `table_id`, `column_id`, `canon(min)`, `data_file_id` | empty |
| `bound/high` | `table_id`, `column_id`, `canon(max)`, `data_file_id` | empty |

`canon` is the canonical encoding of [equality
indexes](0009-equality-indexes.md): unsigned byte order matches the type's
SQL order. The bound rides as a `CanonicalKey`, so its framing is the one
already pinned by golden vectors, and the trailing `data_file_id` is the
`index/multi` shape — a terminated byte string followed by a fixed-width
component.

`table_id` and `column_id` lead, so one column's keys are one contiguous
range, which is what a scan seeks into and what dropping a table or column
deletes.

Two kinds rather than one ordering: a single ordering answers one
predicate side and leaves the other to walk the column's whole range. A
lower bound on a time-correlated column is the case worth seeking, and an
upper bound is the case worth seeking on the same column read the other
way, so both get a seek.

### What is written, and when

A commit that writes a `FileColumnStats` row stages that row's bound keys on
the same commit session, beside the delete-file target index and under the
same rule: a new or changed row puts its keys and deletes the keys of the row
it replaces, and a retired row deletes its keys. The keys are derived, never
read back to be interpreted as statistics; the statistics row remains the only
record of the bound.

Staging reads the column's type, since that decides how the bound text
encodes. A type written in the same commit wins over the stored record, so a
table created and loaded in one commit keys its bounds; the stored type is what
the keys being replaced were written under. A column no record describes — the
reserved row-id field among them — keys nothing.

A commit that gives a column a new type retires every entry of that column.
The entries hold text written in the old type's order, which the new type does
not read, and the statistics rows they came from are not rewritten, so there is
nothing to re-derive them from. Pruning on that column resumes as its files
turn over.

A store below the format holding the subspace stages no keys at all. An older
binary writing statistics would leave entries standing for bounds it had
replaced, and a stale entry is the one way this index can drop a row.

A key is written only when its bound is present and the column's type has a
canonical encoding for it. `min_value` absent, `max_value` absent, a string
that does not parse at the column's type, `contains_nan` set, a bound DuckLake
marked inexact for a type it compares as text, or a type outside the encodable
set all mean no key for that side. None of those cost correctness; each costs
the pruning that key would have bought.

A file registered without a statistics row for a column has no keys for it,
and so is never excluded on it. No completeness state is kept, and none is
needed.

### Encodable types

Parsing follows DuckLake's own split. A numeric, temporal, or boolean bound is
parsed to a value and encoded, and DuckLake guarantees those bounds exact. A
bound of any other type is text DuckLake compares as text, so its stat string
is already its canonical form — with one hazard: such a bound may be truncated,
which DuckLake records in `min_is_exact` and `max_is_exact`. A truncated
minimum is at or below the true minimum and a truncated maximum at or below the
true maximum, so a truncated minimum stays usable and a truncated maximum must
be dropped.

| Type | Keyed as |
|---|---|
| every signed and unsigned integer width, including `HUGEINT`, `UHUGEINT`, `INT128`, and `UINT128` | the parsed integer at the column's width. A 128-bit integer is keyed here though equality indexes refuse it: the bound comes from DuckLake's own stat string, so there is no lossy Parquet form to disagree with |
| `FLOAT`, `DOUBLE` | the parsed float, which the encoding gives a total order. A non-finite bound keys nothing |
| `BOOLEAN` | the parsed boolean |
| `VARCHAR`, `TEXT`, `JSON` | the text itself, trimmed. A maximum keys nothing unless DuckLake marked it exact |
| `DATE`, the `TIMESTAMP` widths, `TIMESTAMPTZ` | the text itself, and only while it holds the zero-padded shape DuckDB writes (`YYYY-MM-DD`, optional `HH:MM:SS` with fractional digits, a `+00` offset where the type carries one). A wider year, an unpadded field, or a non-UTC offset keys nothing, because its lexical order is then not its chronological one |

Everything else keys nothing: `DECIMAL`, the `TIME` widths, `TIMETZ`,
`INTERVAL`, `BLOB`, `UUID`, `GEOMETRY`, `VARIANT`, and nested types.
`DECIMAL` is the one worth adding, and wants the unscaled-integer encoding
equality indexes also lack. `BLOB` and `UUID` wait on a parse of DuckLake's
text form that is pinned rather than assumed.

### Reading

`exclude_files(table_id, columns)` returns the data file ids the index rules
out for a set of per-column ranges: per column, a scan of `bound/high` below
its lower bound and a scan of `bound/low` above its upper bound, with each side
skipped when that side of the predicate is open. Predicates hold together, so
one column excluding a file is enough, and the union is the answer. The bounds
arrive as canonical bytes, so each scan is a byte comparison against stored
bytes and the core interprets nothing at read time. The excluded set holds its
file ids under working memory.

A metadata cursor opened with a set of per-column ranges computes that set once
and then skips the records of excluded files by key, before reserving memory
for a value or decoding one. Only the file-keyed kinds narrow — the data file
list and the file statistics — and a record of any other kind passes through.

The shim derives each column's range from the scan's pushed-down filters, the
same `FilterPushdownInfo` it evaluates against the statistics afterwards, and
only from a filter it can express as a closed or half-open range on one
column; everything else contributes no bound. The statistics the surviving
files return still decide the result, so the index can only make the scan read
less.

### Format and existing stores

Format version 15 adds the subspace. An older store has no keys in it and
prunes nothing, and a store at 15 refuses a binary that predates it, which is
what keeps an older writer from stranding a stale entry. The format does not
rise on its own: the `index-file-column-bounds` migration derives the keys of
every standing statistics row, a bounded page at a time, and the raise lands
with it.

### Cost

Up to two keys per file per column with an encodable bound: a file in a
105-column table writes 105 statistics rows today and up to 210 bound keys
on top of them. The keys are small and their values empty, so the cost is
SST bytes and compaction rather than commit latency, and it falls on every
registration whether or not a query ever prunes on the column. Narrowing
what is indexed, by table option or by the columns a table's sort order
names, is the lever if that cost outweighs the pruning.

## Tests

- A proptest per encodable type: a value's stat string, written the way
  DuckLake writes it, encodes to bytes that order as the type orders.
- A predicate excludes every file whose recorded range misses it and no file
  whose range meets it, over open and closed sides alike.
- An absent, unparseable, or `contains_nan` bound writes no key, and a type
  outside the set writes none either.
- An inexact maximum writes no `bound/high` key; an inexact minimum writes its
  `bound/low` key.
- A rewritten statistics row retires the entry it replaces, so the stale range
  excludes nothing.
- A retyped column keeps no entry of the old type.
- A pruned metadata cursor returns neither an excluded file's record nor its
  statistics, and returns every file it may match.
- The backfill keys every standing row of a store that predates the subspace,
  and a store at the previous format version excludes nothing.

## Alternatives

**Interpret the statistics at read time.** Compare each file's stat
strings against the predicate as the records stream past, with no derived
keys. It needs no new keyspace and no write amplification, but it reads
and decodes every statistics row to decide, which is the cost this RFC
exists to remove, and it puts the type-by-type comparison on the read path
for every row rather than once per file at commit.

**One packed summary per column, or per chunk of files.** A single value
holding every file's range reads in one get and prunes in memory, with no
key per file. Concurrent registrations would contend on it: moraine
detects conflicts per key, so two inserts appending to one summary
serialize where today they do not. Per-file keys have no such contention.

**One ordering instead of two.** Half the keys, but one predicate side
then walks the column's whole range instead of seeking. The walk is still
key-only and still cheaper than decoding the statistics, so this is the
fallback if the write amplification proves too high.

**Selection instead of exclusion.** Return the files that can match. It
scans the selective range rather than its complement, which is less work
for a selective predicate, but it is only correct while every live file
carries a key — an invariant whose breach drops rows silently.
