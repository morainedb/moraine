---
title: Getting started
description: Install the extension and attach a lake.
sidebar:
  order: 2
---

## Install the extension

Moraine publishes signed builds in its own DuckDB extension repository.
Register it once, then install and load:

```sql
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY moraine WITH PREFIX 'https://morainedb.com/ext';
INSTALL AND LOAD moraine FROM moraine;
```

The repository definition and the installed build persist, so later
sessions need only `LOAD moraine FROM moraine`; the `SET` is required
again only to install or upgrade. The repository serves the newest release
for every DuckDB version it was built for, and DuckDB picks the build
matching its own version.

To load a build by hand instead, take the matching
`moraine.<duckdb-version>.<platform>.duckdb_extension` from the
[compatibility table](/releases/#compatibility) on the Releases page. It is
unsigned, so DuckDB must start with unsigned extensions allowed:

```sh
duckdb -unsigned
```

```sql
LOAD 'path/to/moraine.v2.0.0.osx_arm64.duckdb_extension';
```

A listing in DuckDB's community repository, which needs neither step, is on
the [roadmap](/roadmap/).

The extension includes DuckLake. You can try it with a local directory
before configuring object storage.

## Attach a local lake

```sql
ATTACH 'ducklake:moraine:/tmp/demo-lake' AS lake (DATA_PATH '/tmp/demo-lake-data/');

CREATE TABLE lake.events (id BIGINT, payload VARCHAR);
INSERT INTO lake.events VALUES (1, 'hello, lake');
SELECT * FROM lake.events;
```

`DATA_PATH` is where DuckLake writes Parquet. The first attach records it in
the catalog, so later attaches can omit it, and Moraine reads the same root
for [indexes](#index-a-column) and row summaries.

## Create a bucket on AWS

A lake's only permanent resource is a bucket. This stack creates one,
encrypted and closed to public access, and nothing else:

[![Launch Stack][launch-button]][launch-stack]

There is nothing to fill in, and no IAM user or role is created, so the
console asks for no capability acknowledgement. The stack's Outputs tab
carries the bucket's name and the attach that creates the lake in it.
Deleting the stack leaves the bucket and its objects untouched.

The button creates the bucket in `us-west-2`, the region the secrets
below name; for another region, change `region` in the link. The template
is [`deploy/aws/catalog-bucket.yml`][template]. It grants no credentials
of its own, so the secret in the next section is still yours to create.

[launch-button]: https://s3.amazonaws.com/cloudformation-examples/cloudformation-launch-stack.png
[launch-stack]: https://console.aws.amazon.com/cloudformation/home?region=us-west-2#/stacks/create/review?templateURL=https%3A%2F%2Fs3.us-east-1.amazonaws.com%2Fmoraine-quickstart%2Flatest%2Fcatalog-bucket.yml&stackName=moraine-lake
[template]: https://github.com/morainedb/moraine/blob/main/deploy/aws/catalog-bucket.yml

### With the write-ahead log on S3 Express

A commit is durable once one write-ahead-log PUT lands, so moving that one
write to an S3 Express One Zone directory bucket is what cuts commit
latency. This stack creates the same catalog bucket with such a bucket
beside it:

[![Launch Stack][launch-express]][launch-express-stack]

It takes one parameter, the zone ID, because a template cannot derive one
and the compute that commits belongs in the same zone. The log store
resolves its own secret, so this attach needs a second `CREATE SECRET`
scoped to the directory bucket; see [the write-ahead log on a faster and
cheaper bucket][wal-express].

A directory bucket lives in one zone, and losing the log loses every
commit since the last flush, so this is for lakes where that is
acceptable.

[wal-express]: ../configuration/#the-write-ahead-log-on-a-faster-and-cheaper-bucket
[launch-express]: https://s3.amazonaws.com/cloudformation-examples/cloudformation-launch-stack.png
[launch-express-stack]: https://console.aws.amazon.com/cloudformation/home?region=us-west-2#/stacks/create/review?templateURL=https%3A%2F%2Fs3.us-east-1.amazonaws.com%2Fmoraine-quickstart%2Flatest%2Fcatalog-bucket-express.yml&stackName=moraine-lake-express&param_AvailabilityZoneId=usw2-az1

## Attach a lake on S3

DuckDB opens remote paths read-only by default, and a read-only attach
cannot create a catalog. Add `READ_WRITE` to create or write a lake on S3:

```sql
CREATE SECRET s (TYPE s3, KEY_ID '…', SECRET '…', REGION 'us-west-2');
ATTACH 'ducklake:moraine:s3://bucket/prefix' AS lake
  (DATA_PATH 's3://bucket/prefix-data/', READ_WRITE);
```

Credentials come from DuckDB secrets, never from attach options. Once the
lake exists, a writer attach needs only the flag:

```sql
ATTACH 'ducklake:moraine:s3://bucket/prefix' AS lake (READ_WRITE);
```

Any S3-compatible store works the same way; point the secret's `ENDPOINT`
at MinIO or RustFS for a lake that never leaves your machine.

## One writer, many readers

One process attaches read-write. Every other process attaches
`READ_ONLY`:

```sql
ATTACH 'ducklake:moraine:s3://bucket/prefix' AS lake (READ_ONLY);
```

A second read-write attach does not fail. SlateDB gives the writer role to
the newest writer, and the previous writer's next commit fails with a
fencing error. Stop the second writer before re-attaching the first.
A deployment that needs concurrent commits funnels them through one
writer process, where they share a flush.

A read-only attach follows the writer under a checkpoint of its own, the one
thing it writes to the bucket, so its credentials must allow writes under the
catalog's `manifest/` prefix. It looks for new commits at most every
`META_READER_POLL_INTERVAL_MS`, ten seconds by default, which is a billed
request each time. To keep reading the same snapshot, or to read with
credentials that cannot write, attach to a checkpoint created ahead of time;
see `META_CHECKPOINT` in [Configuration](../configuration/#read-only-attaches).

## Index a column

A DuckLake table is a set of Parquet files, so a lookup by key reads every
file that statistics cannot rule out. Moraine adds ordered indexes over
table columns, created with DuckDB's own DDL and maintained in the same
commit as the rows they cover:

```sql
CREATE UNIQUE INDEX events_by_id ON lake.events (id);

SELECT * FROM lake.events WHERE id = 1;
SELECT * FROM lake.events WHERE id BETWEEN 100 AND 200;
SELECT index_name, is_unique, state
FROM moraine_indexes('lake', 'main', 'events');
```

Equality, `IN`, range, and `IS NULL` predicates probe the index instead of
scanning, using the same SQL. A unique index rejects a duplicate
even from concurrent transactions, and an index checked with
`moraine_index_verify` lets `DELETE … WHERE id = 1` skip the scan. Run
index DDL on the writer, outside an explicit transaction.

Options go in a `WITH` clause:

| Option | Meaning |
|---|---|
| `staged = true` | Build in bounded steps that resume if interrupted. Use for a table that already holds many files. |
| `step_entries`, `step_bytes` | Size of one staged step; both must be positive. |
| `maintenance = 'deferred'` | Add entries for new rows in a later repair pass instead of the data commit. Non-unique indexes only. |
| `directions = ['desc', 'asc']`, `nulls = ['first', 'last']` | Per-column order; DuckDB discards the standard `ASC`/`DESC` clauses. |

`moraine_index_verify('lake', 'main', 'events', 'events_by_id')` checks the
index against its table; a clean check lets a `DELETE` by key skip the scan.
Rebuilding is `DROP INDEX` then `CREATE INDEX`; in between, the index
neither accelerates queries nor enforces uniqueness. The
[design document](/rfcs/0009-equality-indexes/) has the lookup functions
and limits.

## Next

- [Configuration](../configuration/) covers process settings, attach options,
  commit latency, and caching.
- [Operating manual](../operating/) covers retention, maintenance,
  encryption, backups, and upgrades.
- [Comparison](../comparison/) sets Moraine beside the DuckDB file, SQLite,
  Postgres, and Quack catalogs, and beside Iceberg and Delta Lake.
- [Architecture](../architecture/) explains how the catalog is laid out
  and how commits and reads work.
