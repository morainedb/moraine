---
title: "Moraine 0.11: competitive read and write speeds"
date: 2026-12-15
authors: alex
excerpt:
  Moraine 0.11 makes catalog reads and writes faster, reduces scan-planning
  work, and improves reliability.
draft: false
---

Moraine stores a DuckLake catalog in object storage next to the data, using
[SlateDB](https://slatedb.io), so there's no catalog server to run. In 0.11,
we've made both reads and writes faster by removing unnecessary work from the
catalog. DuckLake no longer generates SQL to access Moraine's metadata, and
planning a scan reads only the column statistics its filters need.

With Parquet on S3, a cold scan of eight files takes 97 ms in our benchmark, and
twenty serial single-row commits take 212 ms with the log on S3 Express. That
makes Moraine competitive with other DuckLake catalogs, and often faster in
these benchmarks. This release also improves maintenance, indexes, and error
handling.

## No SQL on the metadata path

Before DuckLake reads a Parquet file, it needs the table's files at that
snapshot, their deletes, the column statistics that let it skip files, and the
schema. Before it commits, it registers the files it wrote, creates a snapshot,
records statistics, and inserts any inlined rows. Prior to this release, those
steps came from generated SQL, which DuckDB parsed, bound, optimized, and ran
against metadata tables served by Moraine. Moraine translated those table
reads and writes into operations on SlateDB. In our benchmark, the metadata
SQL took 10 ms of a 42 ms commit.

DuckLake's new [REST API](https://github.com/duckdb/ducklake/pull/1930) gave us
a way to remove that work. DuckLake's maintainers added a typed interface for
catalog operations to limit accidental metadata corruption and let catalog
services choose their storage backend. Moraine now implements that interface
inside the extension.

The REST API groups related metadata into a few operations and submits a whole
transaction in one commit request. We use the interface underneath it, calling
our Rust core through the extension's C ABI without HTTP. DuckDB still plans
your SQL and reads and writes Parquet. The
[extension surface RFC](/rfcs/0006-extension-surface/) describes the interface.

The new interface preserves the same transaction guarantees. Each transaction
reads a consistent view of the catalog, time travel included.
A commit submits the transaction's changes in one request along with the
snapshot it read. If another transaction commits first, the extension checks for
conflicts against that original snapshot and retries if the changes are
compatible.

## The rest of 0.11

**Scan planning.** Planning a scan used to fetch a table's whole statistics
set. On a 105-column table, a filter on one column fetched statistics for all
105. We now store statistics by column and read only those the filters need.
An index of each file's minimum and maximum values helps rule out files early,
so the catalog can fetch records for the files that might match. This reduces
planning work on wide tables and queries that select a small part of a table.

**Attach.** Opening a catalog now warms its cache before returning. Small
segments are loaded whole; for large ones, we load the indexes and filters that
help locate data. This avoids searching for the first live entry, which became
expensive after snapshot expiry left long stretches of deleted entries.

**Indexes.** A delete that supplies the full index key can skip the scan.
`UPDATE` and `DELETE` also find rows the transaction has inlined but not yet
flushed, so indexed lookups work for an insert followed by an update in the
same transaction.

**Windows.** The extension now builds with MSVC and supports a local
`DATA_PATH`. We test the build in CI. Official binaries will come in a future
release.

**Reliability.** Storage failures are retried in one place, replacing four
layers of retries. If an endpoint stops responding, the statement times out
after two minutes. If the store refuses to open, we return that error
immediately.

## Performance

Our [published benchmarks](/benchmarks/) run from an 8-vCPU machine with S3 in
the same region and catalog servers in the same zone. Each workload is seeded
in one process and measured in a fresh one. The table shows medians of three
runs on v0.11.0, with Parquet on S3 for every catalog.

Both Moraine configurations keep the catalog on standard S3; the Express
configuration moves only the log to S3 Express One Zone.

| phase | moraine | moraine, log on Express | duckdb file (local) | postgres (RDS) | quack |
|---|---:|---:|---:|---:|---:|
| attach | 597 ms | 677 ms | 15 ms | 188 ms | 178 ms |
| 20 serial single-row commits | 633 ms | 212 ms | 199 ms | 209 ms | 551 ms |
| cold scan, 8 files | 97 ms | 99 ms | 105 ms | 131 ms | 142 ms |
| cached scan, 8 files | 4 ms | 4 ms | 6 ms | 8 ms | 16 ms |
| pruned scan, 1 of 8 | 4 ms | 4 ms | 9 ms | 13 ms | 25 ms |
| `count(*)` after re-attach | 3 ms | 4 ms | 26 ms | 39 ms | 63 ms |

The cold scan includes fetching Parquet from S3. The cached and pruned scans
follow it in the same session, using DuckDB's file cache with the same settings
for every backend. The twenty commits run one after another on one connection;
their rows are inlined in the catalog.

Moraine's competitiveness comes in part from keeping the catalog cache in the
query process. Postgres and Quack require a network request even when their
server-side caches are warm. Moraine warms a local catalog cache during attach
and answers cached requests within that process. That approach trades longer
attach times and more memory used by the query process for the strong read
performance you see in the benchmarks.

In the commit workload above, Moraine takes about 600 to 700 ms to attach.
Keep the process attached across queries to get the most out of Moraine:
the catalog stays warm, and subsequent queries avoid that startup cost.

## Compatibility

The internal metadata catalog, `__ducklake_metadata_<lake>`, is now read-only.
You can still query its tables, but writes must go through DuckLake.

Moraine is still alpha software. Give it a shot and let us know how it goes. If
you hit problems, open an [issue](https://github.com/morainedb/moraine/issues)
or start a thread in
[Discussions](https://github.com/morainedb/moraine/discussions).
