# Benchmarks

Moraine replaces DuckLake's metadata catalog with one on object storage:
no database to run, and anything with bucket credentials attaches. These
harnesses measure what that costs — a commit, an attach, and what a
statement spends in the catalog and reading Parquet.

The numbers are from an eight-vCPU cloud VM<!-- site:omit --> (a
`c6i.2xlarge` runner in us-east-1)<!-- /site:omit --> against AWS S3, an
S3 Express directory bucket, RDS Postgres and a Quack server in the same
zone. A commit is durable once its write-ahead-log object lands, so the
round trip to the store under the log is the floor; moraine's log sits on
the Express bucket and everything else on the standard one.

<!-- site:omit -->
The in-memory measurements are from a release build on an 8-vCPU x86-64
Linux VM. The writer paces flushes at `META_FLUSH_INTERVAL_MS` (default
100 ms); a writer with no concurrent commits flushes after a tenth of that,
so a lone commit costs about 11 ms there.

## Running the harnesses

`cargo xtask benchmarks` runs every harness below, one at a time, each to
its own log and report under `target/benchmarks` — the whole set behind a
restamp. It requires `MORAINE_S3_BUCKET`. The primary cross-catalog runs
(`catalogs-windowed`, `catalogs-counted`, `catalogs-warm-attach`, and
`catalogs-cached`) put every backend's Parquet on that bucket. The default
workloads include `data_reads`: a cold scan, a repeat scan, a pruned scan,
and a metadata-only count. Reports record the data location in `data`.

On Linux, `catalogs-memory` repeats `data_reads` with memory probes on every
backend. Six `catalog-memory-*` steps grow a Moraine catalog through 200, 2,000,
and 20,000 files with an 8 MiB cache, each with and without disk caching. These
instrumented steps are separate from the primary latency comparisons.

`catalogs-local-data` repeats the comparison with local Parquet and the same
catalog endpoints to isolate catalog overhead. It is a diagnostic control;
use the S3-data runs for the primary results in each new benchmark cycle.
The primary five-catalog table uses the December 15 S3-data run. Earlier
local-data and throughput measurements retain their own stamps below.

A restamp that moves [the five-catalog tables](#five-catalogs-on-aws) ends
with `cargo xtask headline`, which rewrites the digest `README.md` and the
site's landing page publish from them; neither is edited by hand.
`cargo xtask headline --check` fails a tree whose copies have drifted, and
runs in CI.

| question | command | needs |
|---|---|---|
| commit timing | `cargo xtask commit-bench` | an S3 endpoint in `MORAINE_S3_BUCKET` |
| core against a real endpoint | `cargo xtask s3` | nothing; it starts a pinned RustFS |
| allocations on the commit path | `cargo test -p moraine --lib --release -- --exact --ignored --test-threads=1 --nocapture transaction::commit::tests::allocation::<name>` | nothing |
| moraine against other DuckLake catalogs | `cargo xtask bench --data-on-s3` | Postgres on `PATH` or `MORAINE_BENCH_POSTGRES`, else that backend is skipped; `MORAINE_S3_BUCKET` holds the Parquet and moraine's catalog; `MORAINE_BENCH_QUACK` names a Quack server |
| read path on a published scale | `cargo xtask clickbench run --clickbench <checkout> --machine <type>` | a ClickBench checkout, 40 GB of disk, passwordless `sudo` |
| cold reader timing | `cargo xtask reader-bench` | an S3 endpoint for round-trip counts |
| conflict check against retained snapshots | `cargo test -p moraine-duckdb --test ducklake_load -- --include-ignored --nocapture measure_conflict_check_by_retained_snapshots` | `MORAINE_DUCKDB_EXT` and `MORAINE_DUCKDB_CLI` naming a built extension and CLI |
| located lookups | `cargo xtask locate-bench` | nothing |
| indexed scan strategies | `cargo xtask filter-bench <extension> <results-directory>` | a built extension |
| staged index build peak heap | `cargo test -p moraine --test staged_build_memory --release -- --ignored --nocapture` | nothing |
| core in isolation | `cargo test -p moraine --test it --release -- --ignored --nocapture measure_` | nothing |
| crate-internal access | `cargo test -p moraine --lib --release -- --ignored --nocapture measure_` | `MORAINE_MEMORY_FIXTURE` naming a directory, for the writer-generation one |
| core against AWS S3 | the `Real S3 benchmark` workflow | the AWS stack in [CONTRIBUTING.md](../CONTRIBUTING.md#the-real-s3-benchmark) |

The core harnesses use the in-memory object store, so their durable cost is
flush wait plus compute; a real store adds its PUT round trip.

A run against AWS needs a bucket, a directory bucket, a managed Postgres,
and a Quack server, and a runner in their zone rather than a laptop.
`benchmark/infra` is the OpenTofu for all of it, and leaves the
environment these commands read on that runner; see
[its README](../benchmark/infra/README.md).

<!-- /site:omit -->

## Commits

### Commit timing

One single-row `UPDATE` against S3, split into DuckLake's metadata SQL,
moraine's commit work, the durable wait, and the object-store requests.
Parquet stays local, so every request counted is metadata.

<!-- site:omit -->
```text
MORAINE_S3_BUCKET=... MORAINE_S3_PREFIX=... AWS_REGION=... \
  cargo xtask commit-bench [--files 16,128] [--commits 7] [--flush-ms 25]
```
<!-- /site:omit -->

AWS S3 in the same region<!-- site:omit --> from the benchmark runner,
2026-12-11 at `4852f5e`<!-- /site:omit -->, medians of seven commits:

| files | commit | DuckLake metadata | moraine core | durable wait | requests |
|---:|---:|---:|---:|---:|---|
| 16 | 32.0 ms | 0 | 30.1 ms | 30.0 ms | 1.0 PUT 29.5 ms |
| 128 | 41.0 ms | 0 | 33.7 ms | 32.7 ms | 1.0 PUT 32.6 ms |

- **One request per commit**, and it is the commit: the object write that
  makes it durable. Nothing else is on the path.
- The durable wait is the commit: 30 ms of the 32, and the single PUT
  accounts for all of it. No DuckLake metadata SQL runs on the path any
  more; the commit arrives as one typed request, where an earlier stamp
  counted 10 to 14 ms of statements.
- The durable wait does not grow with the file count, so the cost is per
  commit rather than per file. The two rows differ by the PUT's own
  spread, 30 to 56 ms at 16 files, which is wider than the gap between
  them; neither ordering of the rows means anything.
- The store under the log sets the floor. This table is the standard
  bucket; with the log on Express the same commit is about 10 ms, measured
  against the other catalogs below.

### Small writes

A small insert is a catalog commit and no file: DuckLake inlines rows below
its inlining limit into the catalog, and moraine writes them as one object.
From the five-catalog run below, serial, medians of three:

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| 20 single-row inserts, 2 columns | 675 ms | 221 ms | 245 ms | 253 ms | 540 ms |
| 20 single-row inserts, 32 columns | 695 ms | 231 ms | 361 ms | 298 ms | 784 ms |
| 10 tables created with 1,000 inline rows each | 345 ms | 133 ms | 338 ms | 482 ms | 1.77 s |

- **Row width costs moraine little**: 32 columns against 2 is 231 ms
  against 221, one object either way. The file catalog pays half again as
  much, Quack nearly half, and RDS an eighth more, per-column metadata on
  every commit.
- A thousand inlined rows per table write no Parquet on any catalog; moraine
  with its log on Express lands them in 133 ms against 338 for the local
  file, 482 for RDS and 1.77 s for Quack.

<!-- site:omit -->
### Concurrent writers

`concurrent_connections` spreads single-row inserts over N writers released
together on a barrier, each a thread of one process. A window bounds the
burst: every writer commits into it until it closes, and the catalog is
asked what landed. Moraine only, five-second windows, three repeats,
2026-12-11 at `4852f5e`, over the widths `cargo xtask benchmarks` sweeps:

| writers | 1 | 2 | 4 | 8 | 16 |
|---|---:|---:|---:|---:|---:|
| standard bucket | 32 | 58 | 117 | 217 | 393 |
| log on Express | 92 | 164 | 320 | 552 | 862 |

A commit waits on requests rather than on cores, so the rate climbs with
the width: twelvefold from one writer to sixteen on the standard bucket,
ninefold with the log on Express, neither of them flattening yet. A wider
sweep, 2026-12-03 at `3e4d8fb6`, carried it to sixty-four writers and was
still climbing there, 682 commits a second on the standard bucket and 736
with the log on Express; the Express lead of 2.9× at one writer had
narrowed to 1.1×, both converging on what a shared flush can carry. That
sweep is wider than the catalogued command and has not been repeated.

Across processes, both embedded catalogs are single-writer: moraine fences
the previous writer with a typed error, and the DuckDB file catalog fails
on the file lock. A server catalog takes more processes but starves all
but one, which commits nothing while its competitor commits continuously;
the connection sweep is therefore the one to read for scaling.

### Flush interval

`measure_commit_latency_by_flush_interval`, 60 sequential commits:

| flush interval | median commit |
|---|---|
| 1 ms | 0.2 ms |
| 10 ms | 2.4 ms |
| 100 ms (default) | 11.4 ms |
| 250 ms | 26.5 ms |

A lone writer waits a tenth of the interval plus about 0.5 ms of compute.
Before the pacing floor existed it waited the whole interval (103 ms at
the default on an Apple M2).

### Write round trip

`measure_commit_latency_by_write_rtt` delays every PUT and sweeps that
delay against the flush interval. 30 commits per cell, median:

| PUT round trip | flush 1 ms | flush 25 ms | flush 100 ms |
|---|---|---|---|
| 0 ms | 0.2 ms | 3.4 ms | 11.4 ms |
| 5 ms | 6.5 ms | 6.5 ms | 10.6 ms |
| 25 ms | 26.6 ms | 26.5 ms | 26.5 ms |
| 100 ms | 102 ms | 102 ms | 102 ms |

Once the round trip exceeds the pacing floor, the interval no longer
matters and a commit costs one round trip. In 2026-11 it cost about three
(80 ms at a 25 ms round trip).

### Real endpoints

`measure_commit_latency_against_the_endpoint` (`tests/object_storage.rs`)
runs the same sweep against a real endpoint. `cargo xtask s3` runs it
against a RustFS on the same machine, where a PUT costs about 1 ms. The
`Real S3
benchmark` workflow runs it from an ARM CodeBuild worker against
same-region AWS S3, and `cargo xtask benchmarks` runs it from the
benchmark runner. Twenty commits per interval, the runner, 2026-12-11 at
`4852f5e`:

| flush interval | median | min | max |
|---|---|---|---|
| 1 ms | 30.0 ms | 25.2 ms | 39.9 ms |
| 25 ms | 29.4 ms | 25.6 ms | 31.0 ms |
| 100 ms | 30.2 ms | 21.5 ms | 41.2 ms |

The S3 floor is one round trip, about 30 ms, at every interval. Before the
pacing floor (2026-08) the default interval cost 101.9 ms.
<!-- /site:omit -->

<!-- site:omit -->### Concurrency

`measure_commit_throughput_by_concurrency`: K callers share 128 commits,
each appending to its own table, at the default interval. Batch size is
the WAL objects written.

| concurrency | wall | commits/s | WAL writes | mean batch |
|---|---|---|---|---|
| 1 | 1.42 s | 90 | 128 | 1.0 |
| 4 | 353 ms | 362 | 32 | 4.0 |
| 16 | 88 ms | 1,457 | 8 | 16.0 |
| 64 | 20 ms | 6,417 | 2 | 64.0 |
| 128 | 20 ms | 6,383 | 2 | 64.0 |

Batch size equals concurrency up to the 64-member ceiling, and throughput
scales linearly with K in this run.

### Allocations

The tests in `transaction::commit::tests::allocation` count allocator
calls. Run each alone with `--test-threads=1`; compare scaling, not
milliseconds.

| test | measures |
|---|---|
| `snapshot_refresh` | one-change refresh against full rematerialization, 16 to 1,024 tables |
| `warm_reads` | a retained snapshot read 2,000 times; currently fails |
| `index_lookups` | point hits, misses, and ranges over a reopened unique index |
| `index_maintenance` | appends of 1, 64, and 1,024 entries into indexes of 1,024 to 65,536 |
| `index_maintenance_input_order` | 4,096-entry appends, ascending, descending, scattered |
| `refresh_count_does_not_allocate` | the refresh heuristic's entity count allocates nothing |
| `index_maintenance_profile` | twenty 1,024-entry appends, shaped for Valgrind DHAT |
| `verb_commit_scaling` | statistics updates while unrelated tables grow, alone and in groups of four |
| `row_lookups` | one-hit file, inline, and `recent_row` lookups by source count |

- A statistics update costs 1,764 allocations and 0.55 to 0.72 ms with 0
  or 4,096 unrelated tables. In a group of four: 981 allocations and
  0.25 to 0.31 ms per update.
- A 1,024-entry index append costs 70,146 allocations (67 per entry),
  10.8 MB, and 11.5 ms, the same into an index of 1,024 or 65,536
  entries. Input order makes no difference. A dense append previously
  cost 13 per entry.
- A warm point lookup costs 340 allocations and 47 µs; a miss 277 and
  39 µs; a 32-row range 1,054 and 161 µs. All issue zero GETs at any
  index size.
- A one-change refresh allocates 192 to 198 times at any catalog size
  (18 KB at 16 tables, 43 KB at 1,024). A rematerialization at 1,024
  tables allocates 340,133 times and 38 MB. Refresh time still grows
  with the catalog (51 µs to 5.0 ms) because advancing a shared view
  copies it.

For a heap profile, build the test executable with `--no-run`, run
`index_maintenance_profile` under `valgrind --tool=dhat`, and filter
stacks by `profile_index_append`.
<!-- /site:omit -->

<!-- site:omit -->### Reclaim

`measure_reclaim_by_batch_size`, 50,000 dead index entries:

| batch | commits | median sweep | entries/s |
|---|---|---|---|
| 256 | 196 | 143 ms | 348,735 |
| 4,096 | 13 | 172 ms | 291,209 |
| 65,536 | 1 | 185 ms | 270,437 |

The sweep is compute-bound; batch size does not matter. Before the pacing
floor each batch waited a full flush and the 256 case took 20 s.

<!-- /site:omit -->

## Against other DuckLake catalogs
<!-- site:omit -->
`cargo xtask bench` runs identical workloads against moraine, a DuckDB
file catalog, Postgres, and a DuckDB served over the Quack protocol,
through the same pinned DuckDB CLI. `--data-on-s3` puts every backend's
Parquet on the standard bucket. Without it, Parquet stays local for diagnostic
runs. `cargo xtask benchmarks` supplies the flag for its primary comparisons.

```text
cargo xtask bench [--backends moraine,moraine_express,moraine_wal_express,duckdb,postgres,quack]
                  [--workloads <name>,...] [--scale small|medium|large] [--repeat N]
                  [--concurrency 1,2,4,8] [--commits N | --seconds N]
                  [--indexed] [--shared] [--flush-interval-ms N] [--cache-dir <dir>]
                  [--data-on-s3] [--memory] [--cache-memory-mib N] [--catalog-files N]
```

Defaults: all backends, all workloads, `small`, three repeats. Postgres
is provisioned from binaries on `PATH` or under
`/opt/homebrew/opt/postgresql@*`; `MORAINE_BENCH_POSTGRES` names an
existing server. The Quack server is a CLI the harness starts over a fresh
database file, or `MORAINE_BENCH_QUACK` (`host:port`) with
`MORAINE_BENCH_QUACK_TOKEN`, and `MORAINE_BENCH_QUACK_CA_CERT` for a
server on another machine, whose TLS certificate the client must trust;
each run gets its own metadata schema.
Moraine's catalog is a local directory unless `MORAINE_S3_BUCKET` (with
`MORAINE_S3_PREFIX`, `MORAINE_S3_ENDPOINT`, and AWS credentials) names a
bucket; `--data-on-s3` puts Parquet there too. `MORAINE_S3_EXPRESS_BUCKET` adds
two backends: `moraine_express`, the same catalog on a directory bucket,
and `moraine_wal_express`, the catalog on the standard bucket with only
its write-ahead log on the directory one — the durable step of a commit
on the fast store and everything else on the cheap one. One run measures
all three under the same conditions. Without an
endpoint the secret resolves AWS's credential chain, which
`MORAINE_S3_CREDENTIAL_CHAIN` narrows — `instance` for a machine whose
only credentials are an instance profile, where the default chain stops
at the missing profile file.

`--cache-dir` gives moraine's attaches a cache directory the whole
invocation shares, which speeds up the phases that read. It does not warm
the attach: every run attaches a catalog of its own, stamped with the
process and the clock, so the cache holds nothing for it. A warm attach
is [the cold reader's](#cold-reader) measurement, which re-attaches one
catalog across restarts.

Output is a table of `median (min…max)` per phase with a ratio against
moraine, also written to `target/bench/report.json`. A workload that
counts commits also carries its rate, and is compared by that: under a
window every backend runs for the same time, so its wall clock says
nothing.

The concurrency workloads take either bound. `--commits N` splits a fixed
count over the writers, which every number stamped here so far used, and
needs a count each level divides. `--seconds N` instead opens a window
every writer commits into until it closes, then asks the catalog what
landed; its cells carry commits per second, and any writer count works.
Prefer the window for a scaling curve: with a fixed count, the widest
level gives each writer the fewest commits, so start-up and the first
flush are most of what it measures. Sweep until the rate stops rising —
that ceiling is the finding, and leaving it out overstates the curve.

Every run first measures one TCP connect to each remote endpoint it will
use and prints it above the table, with `connect_seconds` per endpoint in
the report. A catalog comparison is only readable beside the latency of
what served it, so a stamp here carries those round trips.

| workload | measures |
|---|---|
| `bulk_load` | `CREATE TABLE` plus one large `INSERT` |
| `small_commits` | K single-row inserts; the headline latency number |
| `first_inline_write` | T × create a table with 1,000 inline rows; explicitly raises the inline limit |
| `many_tables` | T × `CREATE TABLE` |
| `scan` | full and filtered scans, time travel, snapshot listing |
| `maintenance` | `merge_adjacent_files`, `expire_snapshots`, `cleanup_old_files` |
| `deletes_repeated` | D single-key deletes, one commit each |
| `warm_attach` | attach, detach, attach again: what a second attach costs |
| `deletes_bulk` | the same rows in one statement |
| `deletes_covering` | a partition-aligned delete that drops the file |
| `deletes_partial` | the same, one row short of covering |
| `deletes_indexed_*` | `repeated` and `covering` with an equality index |
| `concurrent_processes` | N writer processes |
| `concurrent_connections` | N connections over one instance |

Each delete workload gets a lake with one table, because delete cost
rises with the table count. Compare `repeated` with `bulk` (what N
commits cost over one) and `covering` with `partial` (what dropping the
file saves); do not compare across pairs. The `indexed` twins add one
`CREATE INDEX`; the other backends have no equality index and skip them.
`ATTACH` is a timed phase.

### Process memory and cache pressure

How much memory does the query process use, and what happens when the
catalog's working set outgrows its cache? On Linux, `--memory` records
process RSS and its lifetime high-water mark before attach, after attach,
and after each query phase. The baseline includes loaded extensions and
credentials. These are client-process measurements; they exclude the
Postgres and Quack servers.

```sh
cargo xtask bench --backends moraine,moraine_wal_express,duckdb,postgres,quack \
  --workloads data_reads --data-on-s3 --memory --repeat 3

cargo xtask bench --backends moraine --workloads catalog_pressure \
  --catalog-files 20000 --cache-memory-mib 8 --data-on-s3 --memory --repeat 3
```

Repeat the second command with `--cache-dir /tmp/moraine-memory-cache` to
measure the disk tier. Seeding uses no disk cache in memory mode. Each
measured repeat gets a fresh cache directory, so its first query starts cold
and later queries can reuse what that process read. This does not measure a
disk cache preserved across process restarts.

`catalog_pressure` writes exactly the requested number of Parquet files, twenty
rows each, with 32 numeric columns plus a partition key. It reads and aggregates
the table's file-column statistics, then repeats twice in the same session. This
forces a read of the catalog's statistics without fetching Parquet, separating
catalog pressure from growth in DuckDB's data cache. It is a catalog enumeration
workload, not an end-to-end query-planning measurement. The separate
`data_reads` comparison executes cold and warm scans. The statistics query is
scoped to the table so its reads retain cache blocks; an unscoped catalog dump
deliberately bypasses admission. The suite uses 200, 2,000, and 20,000 files
against a fixed 8 MiB budget to exercise pressure without requiring a
multi-gigabyte catalog. File count alone does not establish cache pressure:
check the recorded occupancy, evictions, misses, disk hits, and object-store
requests.

The report's `memory` array retains every repeat and phase. It includes
`rss_bytes`, `peak_rss_bytes`, and `catalog_cache_bytes` (retained catalog
index metadata, blocks, and decoded lookups). Raw diagnostics preserve
cache capacities and occupancy by component, scoped-Parquet metadata,
unflushed-write bytes, and DuckDB's configured memory limit. These figures
are not additive with RSS: cache occupancy is part of process memory, and
some logical allocation counters overlap. Peak RSS is cumulative since
process start, not a separate peak for each query.

Probes run with timing disabled between statements. They still allocate
memory and give background work time to run, so use the uninstrumented
steps for headline latency. A store census runs after the final sample to
record catalog size without warming any measured query. The report's
`memory_settings` records the requested cache budget, file count, and disk
directory. A null cache budget means the default (640 MiB).

2026-12-16 at `13c5792e`, v0.11.0 with the memory benchmark harness. A
`c6i.2xlarge` (8 vCPUs, 16 GiB) in `us-east-1c`, RDS Postgres 16 on
`db.t4g.small`, and Quack on `t4g.large`. Moraine's catalog and every backend's
Parquet use standard S3; the Express variant moves only Moraine's log. Medians
of three repeats, each seeded and measured in separate processes.

Client RSS in MiB for the eight-file `data_reads` workload, with Moraine's
default 640 MiB cache budget and no disk cache:

| catalog | before attach | after attach | after cold scan | after warm scan |
|---|---:|---:|---:|---:|
| moraine | 110.5 | 147.4 | 170.9 | 172.7 |
| log on Express | 110.2 | 148.6 | 171.4 | 173.0 |
| duckdb file | 110.0 | 121.2 | 154.7 | 156.0 |
| postgres | 110.1 | 129.5 | 165.3 | 166.5 |
| quack | 110.7 | 127.0 | 147.1 | 148.1 |

The 640 MiB budget is a limit, not a reservation. This small catalog retains
about 0.01 MiB of catalog cache after the warm scan. RSS also includes DuckDB,
loaded extensions, runtime state, data buffers, and allocator overhead; it
does not measure the catalog cache alone. Server memory is excluded.

Catalog-pressure results with an 8 MiB cache budget. RSS and cache occupancy
are sampled after the first repeat of the metadata scan (the warm column):

| files | disk cache | cold scan | warm scan | RSS, MiB | catalog cache, MiB |
|---:|---|---:|---:|---:|---:|
| 200 | off | 20 ms | 20 ms | 137.4 | 0.86 |
| 200 | on | 21 ms | 20 ms | 140.7 | 0.86 |
| 2,000 | off | 329 ms | 179 ms | 141.5 | 4.00 |
| 2,000 | on | 308 ms | 181 ms | 144.3 | 4.00 |
| 20,000 | off | 2,643 ms | 2,756 ms | 158.4 | 6.88 |
| 20,000 | on | 2,672 ms | 1,858 ms | 157.9 | 6.88 |

At 2,000 files the statistics fit: the warm scan adds no store GETs or block
evictions. At 20,000 files the catalog has about 77 MiB of SSTs, and its
statistics exceed the cache budget. The warm scan without disk caching adds
157 store GETs and 9,327 block evictions. With disk caching it records 9,438
disk block hits, zero additional store GETs, and 8,818 block evictions. Cache
occupancy stays at about 6.9 MiB in both cases; the disk tier reduces the cost
of misses. Counter deltas are paired within each repeat before taking the
median and include background activity between probes.

These tests demonstrate cache pressure at a small configured budget. They
do not establish a maximum catalog size, a process-memory ceiling, or the
latency of a production query whose planning reads only selected statistics.

<!-- /site:omit -->

### Five catalogs on AWS

The primary comparison puts Parquet on standard S3 for every catalog.
Moraine keeps its catalog there too; its Express variant moves only the log.
The DuckDB-file catalog remains local, and the server catalogs stay in the
runner's zone.

```sh
cargo xtask bench --backends moraine,moraine_wal_express,duckdb,postgres,quack \
  --workloads data_reads,scan,small_commits,warm_attach --data-on-s3 --repeat 3
```

2026-12-15, v0.11.0 at `e6bf8c56`, with the S3-data benchmark harness.
A `c6i.2xlarge` (8 vCPUs, 16 GiB) in `us-east-1c`, RDS Postgres 16 on
`db.t4g.small`, and Quack on `t4g.large`. TCP connects: 0.69 ms to S3,
0.12 ms to RDS, 0.43 ms to Quack. Medians of three repeats, each seeded
in one process and measured in another, without a shared cache directory.

Serial phases, medians:

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| attach | 597 ms | 677 ms | 15 ms | 188 ms | 178 ms |
| 20 single-row commits | 633 ms | 212 ms | 199 ms | 209 ms | 551 ms |
| full scan | 69 ms | 58 ms | 89 ms | 98 ms | 127 ms |

The attach row is from the single-row commit workload; the full scan reads
one Parquet file. The twenty commits run sequentially on one connection.
Those inserts are inlined, so they do not write Parquet.

The eight-file workload reads disjoint id ranges. Its repeat scan and pruned
scan run after the cold scan in the same session, using DuckDB's file cache.
The count uses catalog metadata. `cache_httpfs` is not enabled.

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| attach, 8-file table | 751 ms | 645 ms | 4 ms | 51 ms | 71 ms |
| cold scan, 8 files | 97 ms | 99 ms | 105 ms | 131 ms | 142 ms |
| warm scan, 8 files | 4 ms | 4 ms | 6 ms | 8 ms | 16 ms |
| pruned scan, 1 of 8 | 4 ms | 4 ms | 9 ms | 13 ms | 25 ms |
| count, same session | 1 ms | 1 ms | 2 ms | 3 ms | 5 ms |

What a second attach costs: the catalog is attached, detached, and
attached again in one process, each attach timed.

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| attach | 636 ms | 584 ms | 4 ms | 52 ms | 71 ms |
| re-attach | 900 ms | 564 ms | 3 ms | 49 ms | 64 ms |
| count after it | 3 ms | 4 ms | 26 ms | 39 ms | 63 ms |

Attach times vary across workloads and repeats. The standard-store re-attach
samples here were 576, 900, and 1,675 ms. Keep attach separate from scan time
when comparing services that remain connected with short-lived processes.

The throughput and local-data diagnostics below retain their December 11
stamp; they were not rerun in this S3-data comparison.

#### Local-Parquet diagnostic, December 11

What does each catalog cost on real endpoints, and what does S3 Express
buy? One run of every backend, so the columns share a machine, a clock
and a network. Moraine appears twice: on the standard bucket, and with
its write-ahead log on an Express directory bucket and everything else on
the standard one.

<!-- site:omit -->
```bash
cargo xtask benchmarks
```
<!-- /site:omit -->

<!-- site:omit -->2026-12-11 at `4852f5e`.<!-- /site:omit -->
An eight-vCPU cloud VM<!-- site:omit --> (a `c6i.2xlarge` runner in
us-east-1 `us-east-1c`)<!-- /site:omit -->,
with the standard bucket, the directory bucket, RDS Postgres
16<!-- site:omit --> (`db.t4g.small`)<!-- /site:omit --> and a Quack
server<!-- site:omit --> on a `t4g.large`<!-- /site:omit --> in that same
zone.
Measured TCP connects: 0.51 ms to S3, 0.18 ms to RDS, 0.20 ms to Quack.
Parquet is local, the DuckDB file catalog is local and is the control.
Three repeats. Each workload seeds in one process and measures in
another (no cache directory).

Local-Parquet serial phases, medians:

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| attach | 562 ms | 227 ms | 18 ms | 194 ms | 175 ms |
| 20 single-row commits | 675 ms | 221 ms | 245 ms | 253 ms | 540 ms |
| full scan | 12 ms | 12 ms | 41 ms | 66 ms | 80 ms |
| 20 repeated deletes | 771 ms | 326 ms | 479 ms | 553 ms | 1.08 s |
| merge adjacent files | 96 ms | 79 ms | 61 ms | 81 ms | 101 ms |

- **Twenty commits take 221 ms with the log on Express**, against 245 ms
  for the local file, 253 ms for RDS Postgres, and 540 ms for Quack: a
  database's commit latency with no database to run. The same twenty take
  675 ms on the standard bucket alone, so the store under the log is the
  difference.
- **A cold scan is 12 ms**, against 41 ms for the file and 66 ms for RDS:
  the open warms every segment of the catalog before it returns, so the
  first statement finds its records resident whichever store holds the
  log.
- **Attach is the cost**: 562 ms on the standard bucket against 18 ms for
  the file and under 200 for the servers, paid once per process. A
  long-lived writer pays it once; a process that attaches per invocation
  pays it every time. The log on Express attaches in 227 ms, inside the
  servers' range.
- Serially the ranking is requests per commit, not the network: the round
  trips above are sub-millisecond. With the log on Express, twenty
  repeated deletes land in 326 ms against 479 for the file and 553 for
  RDS, and a merge in 79 ms against 61 and 81.
- If writers do pile up, throughput rises rather than falls: 92 to 862
  commits a second from one writer to sixteen with the log on Express,
  where every other catalog declines from its first and Quack collapses
  to 2. Concurrent commits share one flush.

<!-- site:omit -->
Commits per second, writers sharing one process:

| writers | moraine | log on Express | duckdb | postgres | quack |
|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 92 | 106 | 88 | 39 |
| 2 | 58 | 164 | 82 | 73 | 25 |
| 4 | 117 | 320 | 84 | 48 | 12 |
| 8 | 217 | 552 | 79 | 29 | 4 |
| 16 | 393 | 862 | 61 | 19 | 2 |

<!-- /site:omit -->

<!-- site:omit -->
`moraine_wal_express` is the catalog on the standard bucket with only its
write-ahead log on the directory bucket. Twenty single-row commits:

| store | 20 commits | 32-column commits | attach |
|---|---:|---:|---:|
| standard | 630 ms | 690 ms | 568 ms |
| log on Express | 221 ms | 260 ms | 607 ms |
| all Express | 203 ms | 242 ms | 220 ms |

The store under the log is worth nearly all of what all of Express buys
on a commit, 221 ms against 203, because a commit is one write and it
goes to the log. Attach does not move with the log's store, which
follows: it reads the catalog, never the log. The catalog on Express
cuts it to 220 ms.
<!-- /site:omit -->

What a second attach costs: the catalog is attached, detached, and
attached again in one process with local Parquet, each attach timed.

| phase | moraine | log on Express | duckdb | postgres | quack |
|---|---:|---:|---:|---:|---:|
| attach | 615 ms | 652 ms | 5 ms | 56 ms | 69 ms |
| re-attach | 557 ms | 561 ms | 3 ms | 51 ms | 63 ms |
| count after it | 4 ms | 4 ms | 29 ms | 51 ms | 62 ms |

An attach gets a little cheaper for having been done before, not much:
moraine's second attach saves 9% on the standard store and 14% with the
log on Express, and Postgres 9%. The cost is what every attach does — open
the store, read the manifest, materialize the first view — rather than
reads a warm cache could serve, so a long-lived process pays it per attach
and not once. What does reduce it is a cache directory carried across
restarts, which the cold reader measures separately.

Reading is the other way around: once attached, both moraine stores
answer a count in 4 ms against 29 ms for the file, 51 ms for Postgres and
62 ms for Quack.

The same workloads with a cache directory every attach shares, moraine's
two stores:

| phase | moraine | +cache | log on Express | +cache |
|---|---:|---:|---:|---:|
| full scan | 11 ms | 12 ms | 12 ms | 11 ms |
| bulk delete | 51 ms | 62 ms | 20 ms | 22 ms |
| merge | 137 ms | 106 ms | 72 ms | 85 ms |
| 20 serial inserts | 722 ms | 671 ms | 207 ms | 217 ms |

The cache directory no longer buys a scan anything: the open warms the
catalog's segments on its own, so a cold scan is 11 or 12 ms with or
without one. Commits do not improve either — 207 ms against 217 with the
log on Express, 722 against 671 on the standard store, both inside the
run-to-run spread — because they pay round trips, which no cache serves.
The fast store under the log earns its keep on commits alone.

## Reads

<!-- site:omit -->
### ClickBench

`benchmark/clickbench` is a [ClickBench](https://benchmark.clickhouse.com)
system entry for a moraine-backed DuckLake.

```sh
git clone https://github.com/ClickHouse/ClickBench.git
cargo xtask clickbench run --clickbench ./ClickBench --machine c6a.4xlarge
cargo xtask clickbench report --clickbench ./ClickBench
```

`run` drives upstream's own `lib/benchmark-common.sh` and writes
`benchmark/clickbench/results/<date>/<machine>.json`. `report` scores it
against the newest published run of every system on the same machine.
A scan touches the catalog once, so ClickBench measures the read path,
not commits. The table is sorted by the ClickHouse entry's primary key,
and every process sets DuckDB's `parquet_metadata_cache` and
`validate_external_file_cache = 'NO_VALIDATION'`, as the configuration
guide recommends for immutable data files. The entry's
[README](../benchmark/clickbench/README.md) has the methodology. No
result is recorded yet.
<!-- /site:omit -->

### Cold reader

What a fresh read-only process pays over thousands of files: attach and
the store open within it, file listing, a pruned query plan, and a warm
repeat. Each repeat is a new process, sharing only a cache directory.

<!-- site:omit -->
```text
MORAINE_S3_BUCKET=... [MORAINE_S3_ENDPOINT=...] \
  cargo xtask reader-bench [--files 2000,20000] [--tables 1] [--deletes 0]
                           [--repeat 5] [--cache-dir <dir>]
```

`--tables` spreads the files over that many tables and queries one.
`--deletes` gives that share of files a delete file.
<!-- /site:omit -->

AWS S3 in the same region<!-- site:omit --> from the benchmark runner,
2026-12-11 at `4852f5e`<!-- /site:omit -->, one table, no delete files,
five cold processes per size sharing a cache directory:

| files | attach | store open | listing | plan | warm repeat | cold requests |
|---:|---:|---:|---:|---:|---:|---|
| 2,000 | 377 ms | 369 ms | 10 ms | 24 ms | 7 ms | 20 / 352 ms |
| 20,000 | 368 ms | 360 ms | 70 ms | 185 ms | 37 ms | 20 / 351 ms |

- Attach does not move with the file count, and nearly all of it is the
  store open. Ten times the files cost nothing more than the spread.
- The plan still grows with the file count, 24 ms to 185 ms, but the warm
  repeat no longer tracks it: 7 ms and 37 ms, against 27 ms and 251 ms
  before a replayed file list and a bound index that reads the files a
  predicate admits. The warm repeat issues no object-store request at
  either size.
- What remains in the warm repeat is the in-memory filter over the
  replayed list, which is proportional to the table rather than to the
  matching files, and DuckLake's own construction and visit callbacks.
- A cold attach issues twenty catalog-store requests at either size,
  listings, head probes, and the log reader's own requests included.

`--commit` keeps the reader attached while a second process commits a
thousand more files, then times the next two plans: the first over the
SSTs that commit added, and the one after it.
<!-- site:omit -->2026-11-19 at `53376c7`.<!-- /site:omit -->
The same runner, three repeats, against the same build with
table-scoped cursors reading reuse-only:

| files | plan after the commit | requests | plan after that | requests |
|---:|---:|---:|---:|---:|
| 2,000, retaining | 671 ms | 33 | 122 ms | 0 |
| 2,000, reuse-only | 802 ms | 37 | 298 ms | 7 |
| 20,000, retaining | 1,216 ms | 33 | 605 ms | 0 |
| 20,000, reuse-only | 1,343 ms | 38 | 792 ms | 7 |

- The plan after the commit pays the same either way: a new reader over
  the new manifest and the commit's SST.
- The plan after that is warm again with retaining cursors, and pays the
  new file records' blocks on every plan without them.
<!-- site:omit -->
Findings, 2026-08, before the demand-loaded catalog:

- With 20,000 files behind a 20 ms endpoint, a restarted reader opens in
  451 ms with a populated cache directory, 1,378 ms without.
- 20,000 delete files move a first materialization from 284 ms to
  363 ms. Routine maintenance does not retire them; `CALL
  ducklake_rewrite_data_files('lake', delete_threshold => 0.01)` does.

### Cold attach on AWS S3

`measure_attach_latency_against_the_endpoint`: 40 tables × 8 columns,
160 statistics rewrites, then seven fresh read-only handles before and
after `compact_store`. The benchmark runner, same-region S3, 2026-12-11
at `4852f5e`, a fixed reader:

| state | subspace bytes / SSTs | open | first view | total |
|---|---:|---:|---:|---:|
| churned | 94,890 / 29 | 287 ms | 0.1 ms | 287 ms |
| merged | 100,119 / 28 | 331 ms | 0.1 ms | 331 ms |

This catalog attached in 0.3 s, and the first view costs nothing: the open
warms what it reads. Compaction here merged four subspaces, 29 SSTs down
to 28, and the open over them took 0.33 s; a live reader, which also
writes a manifest checkpoint, attached in 434 and 521 ms.
<!-- /site:omit -->

<!-- site:omit -->### What an attach reads

Three in-memory sweeps, median read-only attaches.

`measure_attach_cost_by_dead_fraction` keeps the live catalog fixed and
rewrites statistics so only dead versions grow:

| churn rounds | `current` bytes | L0 SSTs | `snapshot` bytes | attach |
|---|---|---|---|---|
| 0 | 21,657 | 1 | 3,139 | 0.04 ms |
| 40 | 32,868 | 5 | 5,801 | 0.06 ms |
| 160 | 32,868 | 5 | 11,479 | 0.07 ms |

Attach cost nearly doubles while live entities stay constant. The last two rows
differ only in `snapshot`, one record per commit. `compact_store` removes
the dead versions.

`measure_attach_cost_under_get_latency` adds latency to every GET, so
the GET count is the slope:

| per-GET latency | churned (38 SSTs) | merged (14 SSTs) |
|---|---|---|
| 0 ms | 0.08 ms | 0.07 ms |
| 10 ms | 0.11 ms | 0.10 ms |
| slope (GETs) | 0.0 | 0.0 |

After the first open in a process, an attach issues no GET: the open's
warm admitted what the next one reads, so the per-GET latency never
reaches it. The S3 run above, one fresh process per attach, pays them.
In-memory on the benchmark runner, 2026-12-11 at `4852f5e`.

`measure_attach_cost_by_index_size` grows only the `index` subspace:

| entries | `index` bytes | all SSTs | manifest | open | first view |
|---|---|---|---|---|---|
| 0 | 0 | 6 | 6 KB | 1.28 ms | 0.05 ms |
| 262,144 | 9.5 MB | 57 | 1.6 MB | 2.65 ms | 0.06 ms |
| 1,048,576 | 37.8 MB | 76 | 10.8 MB | 3.80 ms | 0.06 ms |

The manifest lists every SST and is read whole, so attach grows with SST
count (about 35 µs each), never with bytes; the open's warm moved what
the first view read into the open. A production attach took 833 s
to read 12.8 MB because SlateDB's default scan fetched one 4 KB block per
round trip. Reading 4 MiB ahead with eight fetches in
flight fixed it.

<!-- /site:omit -->

<!-- site:omit -->
### Materialization and refresh

`measure_materialization_by_catalog_size` opens a read scope at 250 to 20,000
entities: 0.05 to 0.06 ms at every size. Since the demand-loaded catalog
(2026-11) a scope decodes nothing until a lookup, so scope creation no longer
measures the cost of reading those entities. In 2026-08 it measured 5 to 7 µs
per entity.

`measure_refresh_versus_rematerialization` (library tests): a cache
behind head replays the changelog or rescans. Median of 9, 2026-12-11 at
`4852f5e`:

| entities | gap commits | churn / entities | rescan | replay |
|---|---|---|---|---|
| 503 | 1 | 0.01 | 1.03 ms | 0.07 ms |
| 503 | 32 | 0.32 | 1.31 ms | 0.91 ms |
| 503 | 64 | 0.61 | 1.65 ms | 1.79 ms |
| 8,003 | 1 | 0.001 | 20.0 ms | 1.36 ms |
| 8,003 | 64 | 0.04 | 22.5 ms | 4.30 ms |

Replaying changes becomes slower than rescanning when about 60% of the catalog
has changed; Moraine switches to a rescan at 50%. The changelog cap is 4,096
keys so ordinary bulk flushes stay replayable.

`measure_changelog_read_cost`: in its own subspace the changelog holds a
flat 17,344 bytes at any commit count, and snapshot records are back to
3,115 bytes at 64 commits. Inside the snapshot record it had grown them
6.8×.
<!-- /site:omit -->

<!-- site:omit -->
### Warm reads

`measure_warm_read_attribution`, 2,000 reads per thread over 50
tables, 2026-12-11 at `4852f5e`; since `c224745` a
read-only transaction pins the writer's publication instead of listing the
manifest:

| threads | read-write | read-only | held view, no check |
|---|---|---|---|
| 1 | 8.4 µs | 11 µs | 0.21 µs |
| 8 | 20.0 µs | 100 µs | 3.3 µs |
| 24 | 64.9 µs | 343 µs | 8.8 µs |

Reads through the writer plateau near 370,000 reads a second. Reads through a
read-only handle plateau near 80,000 a second from four threads up. Before
that (at `8146cbf`), when every read-only
transaction listed the manifest under one lock, it serialized near 8,000 a
second at any thread count: 90 µs, 1,056 µs, and 2,926 µs down the same
column. Before the demand-loaded catalog the figures were 0.12 µs and 6.4 µs.

`measure_reader_round_trips_under_get_latency`, 20 tables,
2026-11-10 at `c224745`:

| GET latency | warm read-only read | round trips | cold handle | round trips |
|---|---|---|---|---|
| 2 ms | 0.04 ms | 0.0 | 47.0 ms | 23.5 |
| 20 ms | 0.05 ms | 0.0 | 300.4 ms | 15.0 |

A warm read through a read-only handle issues no GET: a transaction reuses its
handle's pinned publication for `READER_POLL_INTERVAL_MS` before listing for a
newer one. Before that (at `8146cbf`) it
issued about two, the manifest listing every
transaction paid, and a cold handle 28.3 and 18.3. Metadata reads within the
interval require no endpoint round trip; checking for a new publication requires
a manifest read.
<!-- /site:omit -->

<!-- site:omit -->### Decoded value ownership

Question: how much synchronous CPU and allocation does decoding one file
record cost compared with deep cloning or sharing an existing value?

```text
cargo test -p moraine --lib --release --locked measure_decoding_and_shared_reuse -- --ignored --nocapture --test-threads=1
```

2026-12-11 at `4852f5e`, the `c6i.2xlarge` benchmark runner, release
build with the test allocation counter. Each
mode runs 100,000 iterations over a 69-byte framed `DataFileValue` containing
one path string. CPU is measured on the calling thread; no store or I/O is
involved.

| operation | CPU per record | allocations per record | allocated bytes per record |
|---|---:|---:|---:|
| protobuf decode | 95 ns | 1 | 50 |
| deep clone | 49 ns | 1 | 50 |
| shared ownership clone | 14 ns | 0 | 0 |

This small-record fixture isolates ownership costs. It does not measure a
catalog lookup, larger nested records, or the benefit of a decoded-value cache.

<!-- /site:omit -->

<!-- site:omit -->
### Conflict check

`measure_conflict_check_by_retained_snapshots` seeds 128, 512, and 2,048
DuckLake commits carrying 4 KiB of commit info each and runs the changes arm
of DuckLake's commit-time conflict check twenty times. GETs are what the
twenty runs issued; the per-check time is amortized against a session that
runs none, through the DuckDB CLI over a local store:

The floor columns are the current code on the benchmark
runner, 2026-12-11 at `4852f5e`; the
paged-scan columns are the code it replaced and cannot be re-measured:

| retained | GETs, paged scan | GETs, from the floor | ms per check, paged | floor |
|---:|---:|---:|---:|---:|
| 128 | 302 | 0 | 12.8 | 1.43 |
| 512 | 607 | 12 | 7.5 | 1.49 |
| 2,048 | 1,553 | 16 | noise | 1.46 |

The paged scan read and decoded every retained snapshot and DuckDB filtered
afterwards, so both its reads and its time grew with the retained count. A
cursor that opens at the pushed `snapshot_id` floor reads only the snapshots
since the transaction began, so its cost is **flat in the retained count**
instead: no reads at all over twenty checks at 128 snapshots retained,
twelve at 512 and sixteen at 2,048, against 302, 607 and 1,553 for the
paged scan. The check stays near a millisecond whatever is retained.
<!-- /site:omit -->

<!-- site:omit -->
### Worker pool

`measure_read_concurrency_under_io_latency` and
`measure_cpu_bound_decode_under_worker_pressure` showed in 2026-08 that
materialization neither starves the worker pool on IO nor monopolizes a worker
on decode. Both now call the lazy `read_scope` constructor without reading
records. They need to run lookups to measure I/O and decoding again.
<!-- /site:omit -->

## Index lookups

<!-- site:omit -->### Probe fetch

`measure_probe_cost_by_index_size`, 32 probes across the whole `index`
run:

| entries | index bytes | cold GETs | cold bytes / probe | warm GETs | warm ms / probe |
|---|---|---|---|---|---|
| 8,192 | 297 KB | 0 | 0 | 0 | 0.033 |
| 1,048,576 | 37.8 MB | 30 | 3,826 | 0 | 0.036 |

A cold probe into 37.8 MB fetches 3.8 KB (a part-grained cache would fetch
4 MiB); a 297 KB index is resident from the open and a cold probe fetches
nothing. A warm probe fetches nothing at either size.

`measure_index_maintenance_by_store_size`: 32 commits of 8,192 rows into
one unique index. Clustered commits cost 46 to 48 ms throughout;
scattered ones 1.0 to 1.3× that.

### Lookup latency on AWS S3

`measure_index_lookup_latency_against_the_endpoint`: unique and
non-unique indexes over 64 files × 2,000 rows, fresh read-only attaches,
five repetitions, the benchmark runner, 2026-12-11 at `4852f5e`:

| phase | median | GETs |
|---|---:|---:|
| `attach_read_only` | 375 ms | 112 |
| `cold_first_lookup` | 19 ms | 1 |
| `warm_second_lookup` | 0.09 ms | 0 |
| `in_list_lookup_many` (50 keys) | 53 ms | 40 |

The attach opens the index's SSTs in its warm, 112 requests in parallel
rounds, so the first lookup is one round trip where it was a chain of six;
a fifty-key list on a fresh attach still fans out to forty.
<!-- /site:omit -->

### Located lookups

Row summaries (a range, Roaring bitmap, or sorted vector per data file)
map a row id to the files that hold it, so a lookup opens the files that
hold the row rather than every file of the table.

<!-- site:omit -->2026-12-11 at `4852f5e`.<!-- /site:omit -->
16 files × 2,000 rows over AWS S3: 166,520
summary bytes, a cold lookup of 88 ms and a warm one of 1.9 ms. After
six update batches, each of which wrote a file whose row-id range spans the
table, the located join still reads 1 file.

<!-- site:omit -->
`cargo xtask locate-bench [--files N] [--rows-per-file N] [--update-batches N]`
reports summary bytes, cold and warm lookup time, and the files the located
join reads before and after each update batch.

Apple M2, 64 files × 8,000 rows: 121,664 summary bytes (a quarter byte per
row), 0.2 ms warm lookup, and the same 1 file after six batches.

`measure_located_lookup_latency_against_the_endpoint` builds summaries
from 64 real Parquet objects on AWS S3 (2026-12-11 at `4852f5e`): 223 ms
cold with 64 data-store GETs, one per file in a single wave, and none to
the catalog; 1.1 ms warm with none.

`row_lookups` (allocation tests), warm, one hit:

| lookup | 16 sources | 128 | 1,024 |
|---|---|---|---|
| file-located | 442 µs | 2.45 ms | 20.2 ms |
| inline membership | 188 µs | 194 µs | 288 µs |
| `recent_row` | 91 µs | 84 µs | 83 µs |

At 1,024 sources those are 118,871, 1,113, and 512 allocations.

Inline and recent lookups are flat. A file-located lookup costs about 20
µs and 116 allocations per registered file, because the demand-loaded
catalog streams the file inventory a page at a time. Cold, it also reads
one footer per dense file.
<!-- /site:omit -->

<!-- site:omit -->
### Scan strategies

`cargo xtask filter-bench <extension> <results-directory>` times wide
located filters against clustered, scattered, and broad matches.
`--baseline <extension>` compares a second build; `--fixture <directory>`
reuses an earlier run's data. Output is CSV.
<!-- /site:omit -->

## Memory

### Staged index build

`measure_staged_build_peak_heap` profiles one `create_index_staged` call
with dhat's allocator, 1,024-byte string values, 8 MiB cache. A local
filesystem store<!-- site:omit --> on the `c6i.2xlarge` benchmark runner,
2026-12-11 at `4852f5e`<!-- /site:omit -->:

| chunks × rows | step entries | peak heap | retained at return | time |
|---|---:|---:|---:|---:|
| 16 × 128 | 128 | 3.15 MB | 2.64 MB | 0.14 s |
| 128 × 128 | 128 | 22.52 MB | 21.06 MB | 1.2 s |
| 128 × 128 | 16 | 24.25 MB | 22.63 MB | 13 s |
| 16 × 1,024 | 128 | 23.30 MB | 21.04 MB | 1.1 s |

`BuildStep.entries` bounds the commit buffer, not the heap; most of the
peak is the resulting index and store buffers. A smaller step costs 13×
the time for no memory gain.
