# duckdb-hudi

Read and write [Apache Hudi](https://hudi.apache.org/) tables in DuckDB through the
[hudi-rs](https://github.com/apache/hudi-rs) kernel.

The extension is a C++ DuckDB extension (`src/`) over a Rust static library
(`rust/`). The Rust side drives hudi-rs: it parses the timeline, plans the file
slices of a read after partition and file pruning, merges copy-on-write and
merge-on-read slices, and hands each slice's rows over the Arrow C Data
Interface. The C++ side registers the functions, translates the filters DuckDB
pushes into a scan into hudi-rs predicates, and converts Arrow batches with
DuckDB's own Arrow reader. Neither side carries timeline, Parquet or merge
logic of its own; the kernel is the source of truth.

## Query surface

```sql
-- Latest snapshot (default).
SELECT * FROM hudi_scan('/path/to/hudi_table');

-- Time-travel to the latest commit <= `as_of` (an instant like 20250117083125837).
SELECT * FROM hudi_scan('/path/to/table', as_of => '20250117083125837');

-- Incremental: rows changed in (start, end]. `end` is a reserved word in DuckDB,
-- so quote it as a named parameter. The bounds' meaning depends on the
-- table's timeline layout: on table version 8+ (layout v2) they are commit
-- *completion* times, on older tables (v6/v7, layout v1) they are *requested*
-- times. `hudi_commits` carries both, so an incremental job stores its
-- watermark from the column matching its table's version:
SELECT * FROM hudi_scan('/path/to/table',
    start => '20250117083125837',
    "end" => '20250117083136333');
-- v8+/v9 table (timeline layout v2): bounds are completion times
SELECT * FROM hudi_scan('/path/to/v9table',
    start => '20260307162438653',
    "end" => '20260307162441724');   -- (completion of commit 1, completion of commit 2]

-- A lone `start` reads the changes from `start` up to the latest commit.
SELECT * FROM hudi_scan('/path/to/table', start => '20250117083125837');

-- Cloud / storage credentials and reader tuning, passed through to the kernel.
-- No hudi_option: the kernel's standard credential chain (env, instance
-- metadata) signs the read, so a first cloud read needs no keys at all. An AWS
-- profile or `aws sso login` reaches the table through a DuckDB secret instead
-- (see "Remote reads through DuckDB's file system"):
SELECT * FROM hudi_scan('s3://bucket/table');
-- Explicit keys use the kernel's object-store names (aws_region,
-- aws_access_key_id, aws_secret_access_key, ...), not Hudi's hoodie.* config keys,
-- which the kernel treats as reader tuning and never passes to the store:
SELECT * FROM hudi_scan('s3://bucket/table',
    hudi_option => 'aws_region=us-west-2; aws_access_key_id=AKIA…; aws_secret_access_key=***');
```

`read_hudi` is an alias of `hudi_scan`, with the same parameters.

`as_of` (time-travel snapshot) and `start`/`end` (incremental) are mutually
exclusive — the kernel treats them as different query types, and `hudi_scan`
rejects combining them.

| Named param   | Type      | Meaning                                                            |
|---------------|-----------|--------------------------------------------------------------------|
| `as_of`       | VARCHAR   | Time-travel to the latest commit `<=` this instant.                |
| `start`       | VARCHAR   | Incremental lower bound (exclusive); a completion time on v8+ tables, a requested time before. Pair with `end` for a window. |
| `end`         | VARCHAR   | Incremental upper bound (inclusive, same version-dependent meaning); reserved word — quote it.     |
| `hudi_option` | VARCHAR   | `k=v; k2=v2` passthrough of Hudi reader config (creds, tuning).    |

**Read-optimized queries.** On Merge-on-Read tables, pass
`hudi_option => 'hoodie.read.use.read_optimized.mode=true'` to skip log-file
merging and read only the base Parquet files: faster, but the result reflects
the latest compaction rather than the latest commit. The default is a merged
snapshot (base + logs).

The result schema is the kernel's Arrow schema mapped by DuckDB's Arrow reader,
so every Arrow type the kernel can emit (decimal, timestamp-with-tz,
list/map/struct, interval, binary, …) flows through unchanged. A local path may
be relative to the working directory.

## Scan budgets

`hudi_scan` and `read_hudi` accept three optional limits. Supply non-negative
integers up to the signed BIGINT maximum. Zero is a real limit. Each scan
checks its own selected slices, including on plan cache hits.

```sql
SELECT * FROM hudi_scan('/path/to/table', max_files => 32,
                        max_records => 1000000, max_bytes => 536870912);
ATTACH '/path/to/table' AS bounded (TYPE hudi, MAX_FILES 32, MAX_BYTES 536870912);
```

| Option | What counts after timeline resolution and metadata pruning |
| --- | --- |
| `max_files` | All base and log files in the selected slices |
| `max_bytes` | Their combined on-disk sizes as recorded in Hudi metadata |
| `max_records` | Sum of `numWrites` for the selected base files in their producing commits. Excludes log records and can differ from the merged result count. |

A scan over budget fails before opening data files, even with `LIMIT 1`.
For example, `max_files exceeded: planned 4, limit 3`. Metadata access,
including the Hudi metadata table, still occurs. Missing sizes or unavailable
write statistics (including archived commits) fail the corresponding check.
These limits depend on accurate table metadata. They do not cap actual I/O,
memory, or the total cost of multiple scans in a statement.

Budgeted scans use a separate cache entry and skip footer sampling and
footer-based pruning. This can retain more files. A fresh reader checks the
completed timeline again before reading the admitted slices. Tables that
need data file access to resolve the schema may fail during binding.
Omit all three options to keep the usual planning behavior.

## Appending to an existing table

```sql
COPY (SELECT id, name FROM new_rows)
TO '/absolute/path/to/hudi_table' (FORMAT HUDI);
```

The query must supply the target table's data columns, including its record
key and any partition and ordering fields. Omit the `_hoodie_*` metadata
columns. A nonempty statement returns the number of input rows and commits
the append once through hudi-rs. An empty query makes no commit.

The target can also be an existing S3 table. For a path-style S3-compatible
endpoint such as Silo, use a DuckDB S3 secret scoped to the table prefix.

```sql
LOAD httpfs;
CREATE TEMPORARY SECRET hudi_writer (
    TYPE s3, PROVIDER config, KEY_ID '<writer-key>', SECRET '<writer-secret>',
    REGION 'us-east-1', ENDPOINT 'silo.example.net:9000', URL_STYLE 'path',
    USE_SSL true, SCOPE 's3://warehouse/events/'
);
COPY (SELECT id, name FROM new_rows)
TO 's3://warehouse/events' (FORMAT HUDI);
```

The kernel writes the data and timeline objects directly using the matching
secret. COPY requires explicit signing credentials in that secret and
honors DuckDB's external-access and filesystem settings. The writer needs
object read, list, put and delete permissions for the table.

Use autocommit and one writer per table across clients. Concurrent COPYs of
the same target in one DuckDB process are rejected. Each statement accepts
up to 100,000 rows and 64 MiB of Arrow data. COPY always appends.

## SQL mutations and maintenance

Attach an existing Hudi v8/v9 table with a single record key
and populated metadata fields. The attachment exposes one table,
`main.records`. The same local or S3 path can still be read with
`hudi_scan`, including time travel.

```sql
ATTACH 's3://warehouse/events' AS events (TYPE hudi);
INSERT INTO events.main.records VALUES (101, 'new');
UPDATE events.main.records SET label = 'processed' WHERE id = 101;
DELETE FROM events.main.records WHERE id = 101;
```

These statements use autocommit and the same single-writer rule and input
limits as COPY. INSERT appends, and UPDATE and DELETE check the scan's
snapshot before committing. UPDATE accepts SQL expressions but leaves
record keys and ordering fields fixed. RETURNING and ON CONFLICT are
unsupported. TRUNCATE deletes all current rows within the write limit and
preserves earlier snapshots.

`MERGE INTO` evaluates each match category in SQL order. The first true
condition wins, including `DO NOTHING`. A false or NULL condition falls
through to the next clause. `WHEN NOT MATCHED BY SOURCE` applies to target
rows missing from the source. Only use it with a source that covers the
intended target range.

```sql
MERGE INTO events.main.records AS t
USING incoming AS s ON t.id = s.id
WHEN MATCHED AND s.removed THEN DELETE
WHEN MATCHED AND t.label IS DISTINCT FROM s.label THEN UPDATE SET label = s.label
WHEN NOT MATCHED AND NOT s.removed THEN INSERT (id, label) VALUES (s.id, s.label);
```

An empty target can accept its first MERGE. A statement selecting no actions
publishes nothing. Selected keys must be distinct. DELETE uses the stored
key. Inserts and updates must agree with the record-key index. `RETURNING`
emits the inserted or updated row, or the old row for a delete, after the
Hudi write succeeds. The `merge_action` column identifies the action.
The result is buffered in memory, with usage proportional to the returned rows.
`THEN ERROR` remains unsupported.

If the selected rows include both deletes and upserts, hudi-rs 0.7 writes
one `replacecommit` on CoW or MoR. This reads the full current snapshot and
rewrites every surviving row, including rows outside the SQL predicate, so
the amount of data written can be proportional to the table size.
Their Hudi commit metadata changes, so incremental consumers can see those
rows again. Keep a single writer. The replacement requires unique stored
keys, unchanged column types and the simple key and partition formats below.
It is limited to 100,000 output rows and 64 MiB of accumulated Arrow arrays
in addition to the input limits. These limits do not cap total process memory.
A failed publication can leave pending files or metadata on storage. Inspect
the timeline before retrying an ambiguous S3 write. Statements selecting only
deletes or only upserts use the original key-based paths.

**Partitioned attachments.** UPDATE, DELETE, MERGE and TRUNCATE support
one stored partition column with an explicit `SIMPLE` key generator, or
one or more stored partition columns with an explicit `COMPLEX` key generator
on v9. Both require a single record-key field and no custom generator class.
Hive-style and non-Hive-style paths work. Keep
record keys unique across partitions. INSERT and COPY still append and do
not enforce uniqueness. Mutating an ambiguous key fails even when the SQL
predicate selects a single partition. TRUNCATE also rejects duplicate keys.

```sql
ATTACH '/warehouse/sales' AS sales (TYPE hudi);
UPDATE sales.main.records SET label = 'done' WHERE region = 'east';
DELETE FROM sales.main.records WHERE region = 'west' AND id = 12;
```

UPDATE and matched MERGE cannot assign partition columns. Upserts require
VARCHAR, INTEGER or BIGINT keys and simple nonempty partition values
(letters, digits, underscores, spaces, hyphens and dots, with no leading dot).
The writer streams the current snapshot's key and partition metadata columns
and checks affected keys against the Hudi index before committing. This adds
a full projected scan even for a single-row change. Scan budgets govern the
SQL scan only and do not bound this internal write validation.

For a merge-on-read table, use `CALL hudi_compact('/path/to/table')` or pass
the S3 table URI. The function returns the number of compacted file groups.
When there are no log files to compact, it returns zero without a new commit.

### Creating and dropping tables

Attach an unused local path or S3 prefix with `RECORD_KEY` and create
`main.records`. The default layout is copy-on-write. Set `MERGE_ON_READ true`
on ATTACH to create a merge-on-read table. An S3 target requires the same
scoped DuckDB S3 secret as COPY and a nonempty table prefix below the bucket.

```sql
ATTACH '/absolute/path/to/new_table' AS new_table (TYPE hudi, RECORD_KEY 'id');
CREATE TABLE new_table.main.records (id BIGINT, label VARCHAR);
```

CREATE TABLE AS SELECT is also supported. Local creation publishes the
table with a directory rename. S3 creation writes Hudi data and timeline
objects directly to the bucket and publishes the root `hoodie.properties`
with a conditional PUT after initialization and any initial data commit
succeed. The kernel builds an empty metadata template in a private temporary
directory. CTAS rows are never staged on disk. The initial schema supports BOOLEAN,
INTEGER, BIGINT, FLOAT, DOUBLE, VARCHAR and BLOB. The record key must be
INTEGER, BIGINT or VARCHAR. Constraints, generated columns and OR REPLACE
are unsupported.

DROP TABLE removes a table created by DuckDB. For S3, it removes the table
properties before deleting the remaining objects under the table prefix.
Use DETACH to remove a binding while retaining its data. Keep one writer
per table and stop readers before dropping it.

S3 lifecycle operations reserve the prefix with `.hoodie/.duckdb-ddl`.
A failed CTAS cleans up its unpublished objects when S3 is reachable. If
DROP reports that cleanup can be retried, retry from the same attachment.
After an interrupted operation or an ambiguous publication error, verify the
prefix and resolve the reservation before writing to it again. The table
path cannot be reused while the reservation exists.

### Add a nullable column

```sql
ATTACH '/warehouse/events' AS events (TYPE hudi);
ALTER TABLE events.main.records ADD COLUMN source VARCHAR;
ALTER TABLE events.main.records ADD COLUMN IF NOT EXISTS retries INTEGER;
```

On writable v8/v9 CoW and MoR attachments with the standard layout 2
`.hoodie/timeline` directory, ADD COLUMN publishes one completed `ALTER_SCHEMA`
instant without rewriting data files. Existing rows read as NULL. The current
attachment sees the new column immediately. Detach and reattach other bindings
that still hold the old schema. For additive changes, `as_of` at an earlier
active commit exposes the columns present then. This requires reading historical
schema metadata. Type changes still use hudi-rs reader types.

Use a plain BOOLEAN, INTEGER, BIGINT, FLOAT, DOUBLE, VARCHAR or BLOB column
with an ASCII Avro field name outside the reserved `_hoodie_` prefix. Defaults,
constraints, generated columns, renames, drops and type changes are unsupported.
Use autocommit and a single writer. The extension rechecks the snapshot under
its process-local write lease. External writers must be coordinated separately.
S3 requires conditional object creation. If the response to a PUT is lost,
inspect the timeline and reattach before retrying.

Run the integration check with the matching DuckDB CLI and a local unsigned build.

```sh
cargo build --manifest-path rust/Cargo.toml --locked --release --example seed_copy_test
python3 test/hudi_copy.py /path/to/duckdb /path/to/hudi.duckdb_extension \
  rust/target/release/examples/seed_copy_test
```

To run the same check against an HTTP S3-compatible test endpoint, also pass
the matching httpfs extension path and a fresh prefix in an existing bucket
as fourth and fifth arguments. Set `HUDI_TEST_S3_ENDPOINT` to the test
`host:port`, `HUDI_TEST_S3_ACCESS_KEY` and `HUDI_TEST_S3_SECRET_KEY` to the test
writer credentials, and `HUDI_TEST_S3_READ_ACCESS_KEY` and
`HUDI_TEST_S3_READ_SECRET_KEY` to the read-only credentials. The check creates
two fixture tables at that prefix for inspection. It also creates and
drops separate DuckDB-owned targets for CREATE and CTAS, including a failed
CTAS retry on each table layout.

## Filter pushdown

A `WHERE` on a `hudi_scan` prunes partitions and file slices before any
data is read, and the kernel masks the remaining rows, so a selective query
touches only the files it needs. `EXPLAIN` shows what the kernel received and
what survived pruning:

```
HUDI_SCAN
  Table: /data/orders
  Query: snapshot
  Hudi Filters: region = us AND order_date >= 2024-01-01
  Partitions: 1 / 12
  File Slices: 3 / 40
```

Pushed predicates are `column op literal` (`=`, `!=`, `<`, `<=`, `>`, `>=`),
`IN`, `NOT IN`, `BETWEEN` and `AND` of these, on columns of type BOOLEAN,
TINYINT to BIGINT, VARCHAR, DATE and DECIMAL. When DuckDB compares a column
through a cast it added (an INTEGER column against a BIGINT literal, a DATE
column against a TIMESTAMP), the literal is pushed only if it converts to the
column's type exactly. Other predicates (floats, timestamps, `OR`, `IS NULL`,
`LIKE`, functions, nested fields) are evaluated by DuckDB alone. Every pushed
filter is evaluated by DuckDB as well, so a predicate the kernel cannot use
only costs pruning, never rows. Time travel and incremental reads prune the
same way. Data-column filters on an incremental read mask rows only.

With hudi-rs 0.7, tables with a `column_stats` metadata index can have
unsafe file bounds after a column changes type ([apache/hudi-rs#1279](https://github.com/apache/hudi-rs/issues/1279)).
On these tables the scan keeps partition pruning and can use the record
index for simple string keys. Other data predicates still filter rows but
may read more files. `Hudi Filters` lists the row predicates. Check `File Slices`
to see how many slices the planner kept.

`read_hudi` also accepts DuckDB's table filters, the ones `EXPLAIN` lists under
`Filters` (comparisons, `IN`, `IS NULL`, `OR` on one column, ...), and the
dynamic filters a hash join derives from its build side. The scan applies them
to the merged rows of each batch, so rows that fail never leave the scan and a
join's probe side shrinks before the join.

A scan reports the kernel's row count of the planned file slices as its
estimated cardinality, so DuckDB's optimizer can order joins. It is an
estimate, not an upper bound. hudi-rs extrapolates each base file's
count from its size using one sampled footer, and reads exact counts only when
it reads footers for filter pruning; rows in log files are not counted, and
small files are overcounted. When a planned slice has no base file or a base
file without a count, the scan reports no estimate, which DuckDB treats as the
same 1-row default it uses with the estimate off.
`SET hudi_row_estimate = false` turns the estimate off.

## Table cache

A session keeps the tables `read_hudi` opens, keyed by path, `hudi_option` and
whether the reads are routed through DuckDB's file system (see below),
together with the read plans made over them (the file slices a query type,
timestamps and pushed filters select). A later read of the same table lists
its timeline directory once instead of opening the table again, and a repeated
query reuses its plan without listing partitions or files. When the timeline
changed (a commit, rollback, clean or archival), the table is opened again, so
a commit made between two queries is visible to the second.

A statement's `read_hudi` calls read each table at one snapshot, fixed by the
first of them: a self-join, a CTE referenced twice or a table named in two
subqueries checks the timeline once, and every `read_hudi` of the table in that
statement shares the table the check returned, with the cache on or off. A
table here is one cache key: a location read with one `hudi_option`. A trailing
`/`, and on Linux and macOS `file://` before an absolute path (`file:///data/t`
for `/data/t`), leave the key unchanged, and a relative local path is resolved against the
working directory first; another spelling of a location, or another
`hudi_option`, is a separate key read at its own snapshot. Each statement takes
its own snapshot, also inside an explicit transaction, as `read_parquet` reads
files afresh per statement. The metadata functions (`hudi_info`, `hudi_files`,
`hudi_commits`, `hudi_mdt`, `hudi_stats`) open the table on their own, so they
read its latest state and are not tied to that snapshot.

```sql
-- One row per kept table, that is per location and `hudi_option`, so two rows
-- can share a uri: whether DuckDB's file system serves its reads, opens
-- (including reopens after a change), statements served by the kept table after
-- checking its timeline, kept plans, reads served by a kept plan (finished or
-- still being made, including the one the read's own filter pushdown started),
-- kept plans still being made, and plans a read made itself, failed ones
-- included (no plan was kept or started for it, as for EXPLAIN's unfiltered
-- totals).
SELECT uri, duckdb_file_system, opens, hits, plans, plan_hits, running_plans, foreground_plans FROM hudi_table_cache();

-- Open and plan every statement's reads afresh.
SET hudi_table_cache = false;
```

A session keeps up to 32 tables, and per table up to 8 plans covering at most
100,000 file slices in all, dropping the least recently used. Each kept table
also keeps hudi-rs's file listing (its file-system view) for every partition
any of its plans listed, which these limits do not bound. Each connection keeps
its own tables, and none of this is counted against `memory_limit`. After
`SET hudi_table_cache = false`, the next `read_hudi` bind releases what the
session kept.

## Slice read-ahead

Each scan thread opens its next file slice in the background while it reads
the current one, as long as at least twice as many slices are unclaimed as
the scan has threads; the last slices go to whichever thread is free first.
A background open runs on a thread of its own, outside DuckDB's `threads`,
and each scan thread can hold one extra opened slice (its stream and first
batch, plus the log records a Merge-on-Read slice buffers to merge), which is
not counted against `memory_limit`. `EXPLAIN ANALYZE` reports the slices
claimed as `Slices Read` and those opened in the background as
`Slices Opened Ahead`; when a `LIMIT` ends the scan, a slice opened ahead may
be dropped unread.

```sql
-- Open each slice only when a thread reaches it.
SET hudi_slice_readahead = false;
```

## Remote reads through DuckDB's file system

`read_hudi` reads a table's files through DuckDB's file system, and with it
DuckDB's external file cache and DuckDB secrets as `read_parquet` does, only
when all of these hold:

- `hudi_duckdb_file_system` is on (the default);
- the table is on `s3://`, `s3a://`, `gs://`, `az://` or `abfss://`, and the
  extension serving it (`httpfs`, or `azure` for `az://` and `abfss://`) is
  loaded;
- a DuckDB secret matches the table's URI (`CREATE SECRET`);
- `hudi_option` sets no storage option (no key outside `hoodie.*`, such as
  `aws_region` or `aws_endpoint`).

Otherwise every read uses the kernel's own I/O and credentials, so loading
`httpfs` alone never changes how a table authenticates. A matching secret
does: an unscoped `CREATE SECRET (TYPE s3, ...)` matches every `s3://` table,
so those tables' reads are signed with it. When DuckDB is refused access while
opening the table (an HTTP 401 or 403, for example a secret without access to
that bucket), the table is opened again with the kernel's own I/O, and the
session keeps it that way until the table is opened again;
`hudi_table_cache()` shows which one serves it. If that open fails too, the
error shows DuckDB's failure and then the kernel's. Any other DuckDB failure
fails the read. Give the secret a `SCOPE` to keep other buckets off DuckDB's
file system altogether.

```sql
LOAD httpfs;
CREATE SECRET (TYPE s3, PROVIDER credential_chain, SCOPE 's3://bucket/warehouse');
SELECT count(*) FROM read_hudi('s3://bucket/warehouse/table');
```

Base and log files are written once, so their cached blocks are served
without asking the store again, whatever `validate_external_file_cache` says;
the files under `.hoodie/` change in place, so their cached blocks are always
validated. `SET enable_external_file_cache = false` turns the cache off.

Listing the timeline and partitions stays with the kernel. For an `s3://` or
`s3a://` table it lists with the matching secret's credentials, region,
endpoint and URL style, so a `credential_chain` secret over an `aws sso login`
session reaches the table with no credential variables set (name the profile
with `AWS_PROFILE`, or with `CHAIN 'sso', PROFILE '...'` in the secret).
The values are copied when the table is opened: a secret created again with
other credentials reaches listing once the table is opened again. Without a
region in the secret or the environment, the kernel asks S3 for the bucket's
region. `gs://`, `az://` and `abfss://` tables are listed with the kernel's own
credentials (the `AZURE_*` and `GOOGLE_*` environment, or the instance's own
credentials), so both need access to the table. `http(s)://` tables, local
tables and the metadata functions below always use the kernel's I/O.

The kernel allows up to two seconds per EC2 Instance Metadata Service (IMDS)
credential lookup when S3 falls back to instance-profile credentials. On
machines outside EC2, set `AWS_EC2_METADATA_DISABLED=true` before starting
DuckDB to skip IMDS entirely. You can also set
`hudi_option = 'aws_ec2_metadata_disabled=true'` for an individual read.
Explicit S3 credentials, other AWS credential providers, and S3 request
retries keep their usual behavior.

```sql
SET hudi_duckdb_file_system = false;
```
## Background planning

Filter pushdown, which DuckDB runs on each scan while it optimizes a statement,
starts the scan's plan in the background, with the table cache on or off, so
the plans of a statement's scans run side by side. A scan waits for its plan
when it first needs it: in join ordering when `hudi_row_estimate` is on, else
at scan init or in EXPLAIN. A scan that pushdown skips (`WITH ORDINALITY`, or
`filter_pushdown` in `disabled_optimizers`) plans when it first needs the plan.
At most 8 plans run in the background at once in a process. A later one waits
for its turn, unless it is needed first: then the scan, or the end of the
query, makes it in place rather than wait behind other plans.

A plan that fails in the background fails the query that started it with the
planning error, and is not kept, so a later statement plans afresh. A plan
nobody reads (a statement that failed before its scan started) still runs to
the end: DuckDB's end of the query waits for it, after the query commits or
rolls back, and for a query DuckDB expands into several statements, after the
last of them.

PREPARE starts no plan: DuckDB binds a prepared `read_hudi` again at every
EXECUTE and optimizes it only then, so filter pushdown starts the plans in the
EXECUTE's own query. With the table cache on, an EXECUTE whose filters match a
kept plan, from an earlier EXECUTE or query, reads that plan instead.

A later optimizer pass (filter statistics, the push into a materialized CTE)
can add filters to a scan whose plan the first pass already started. The scan
then reads a second plan for the new filters, which waits for the first one to
finish, as the plans of one table run one at a time, and the end of the query
waits for both. The first plan has usually begun listing by then, so it is not
stopped; with the cache on, it is kept for a later read with the same filters.

## Supported tables

Verified end-to-end on DuckDB 2.0.1 (unsigned, `LOAD`) against the hudi-rs
sample tables:

- **Storage formats**: Parquet base files (the in-repo fixtures); HFile metadata-table
  files (the v9 metadata-table fixture); Lance base files (the kernel's reader supports
  them; no in-repo fixture exercises that path in CI).

- **Table types**: Copy-on-Write and Merge-on-Read (real base+log merge).
- **Layouts**: partitioned (hivestyle / time-based / non-hivestyle) and
  non-partitioned, v6/v8/v9.
- **Timeline**: empty tables (0 rows, correct schema), rollbacks, and transactional
  tables.

A zero-row read (empty table, or an incremental window with no new commits)
returns the table's schema with no rows rather than erroring.

## Metadata functions

Two scalar functions report table structure, all sourced from the kernel (no
hand-rolled timeline parsing):

```sql
-- One-line summary: table type, base file format, latest commit, counts.
SELECT hudi_info('/path/to/table');
-- → Hudi table: type=MERGE_ON_READ base_format=parquet latest_commit=2025… commits=2 files=2

-- One line per file slice: full path, COW/MOR/LOG kind, size, log-file count.
SELECT hudi_files('/path/to/table');
```

`hudi_files` distinguishes each slice: `COW` (base only), `MOR` (base + log),
and `LOG` (log-only slices a slice written straight to log files).

## Hudi indexes & timeline

Two table functions expose Hudi's index / timeline data as queryable rows — the
first step in "more Hudi indexes under DuckDB SQL". Both are kernel-sourced (no
hand-rolled parsing) and bridge through the same Arrow path as `hudi_scan`.

```sql
-- The commit timeline, one row per completed commit. `timestamp` is the
-- requested time; `completion` is the completion time (NULL on some older
-- entries). Incremental watermarks use `completion` on v8+ tables and
-- `timestamp` on older ones, so an incremental job can save its cursor from
-- the right column:
SELECT timestamp, action, completion, epoch_millis
FROM hudi_commits('/path/to/table');
-- → 20250117083125837 | commit | NULL | 1737131485837

-- The table's `files` index: one row per data file (partition, name, size, tombstone).
SELECT partition_path, file_name, size, is_deleted
FROM hudi_mdt('/path/to/table')
WHERE is_deleted = false;
```

`hudi_mdt` decodes the metadata table's `files` index (the per-file map Hudi
maintains for file discovery) into flat rows, so the index content is usable in
SQL. Only the `files` index is exposed in this release: the other index
partitions (`record_index`, `bloom_filters`, `column_stats`, `partition_stats`,
`secondary_index_*`) are stored as an Avro union-of-records that (a) hudi-rs's
`avro_to_arrow` cannot yet decode through the public read path (`AvroSchema::Ref`
unimplemented) and (b) DuckDB cannot import as a dense Arrow union. Exposing them
needs a small hudi-rs visibility PR plus per-index decoders — see
[DESIGN.md](DESIGN.md). `hudi_mdt` reports a clean error on tables without a
metadata table enabled.

`hudi_stats` exposes the **column statistics** index a different way: instead of
reading the (union-of-records) metadata table, it reads each parquet file's footer
and hands it to the kernel's own `StatisticsContainer::from_parquet_metadata` — the
same code path the kernel's file pruner uses — so the min/max values are the
kernel's, not a second implementation. One row per (data file, column):

```sql
-- Per-file column stats: the index Hudi uses to skip whole files.
SELECT file, "column", data_type, min_value, max_value, num_rows
FROM hudi_stats('/path/to/table')
WHERE "column" = 'txn_date';
```

The min/max are rendered as strings (via Arrow's display) so the column stays
queryable across heterogeneous types; `WHERE min_value < ...` works on the
string form for fixed-width numerics and ISO dates.

## Testing

- **Rust unit tests** (`rust/src/kernel.rs`): `hudi_option` parsing, the
  `as_of`/`start`/`end` to query-type mapping, filter mapping, batch alignment,
  and a planned, filtered, projected scan of the in-repo fixtures checked
  against the kernel's own `Table::read`.

  ```sh
  cd rust && cargo test
  ```

- **sqllogictests** (`test/sql/`): the query surface, the metadata functions,
  and filter pushdown (pruned results equal unpruned ones on partitioned COW,
  MOR and hive-style tables, NULL semantics per operator, EXPLAIN output),
  and the session table cache.
  The partitioned tables live as zip archives under `test/fixture`, each with
  a note on how it was written; `make test_release` inflates them first.

  ```sh
  make test_release
  ```

- **Table cache freshness** (`scripts/table_cache_freshness.sh`): completes a
  commit between two queries of one CLI session and checks the second sees it.

  ```sh
  scripts/table_cache_freshness.sh build/release/duckdb
  ```

- **Statement snapshot** (`scripts/statement_snapshot.py`): completes a commit
  between two reads of one table in one statement, from a Python UDF DuckDB
  runs while binding the second read, and checks both reads see one snapshot.
  Needs the `duckdb` Python package of the extension's DuckDB version and
  `numpy`.

  ```sh
  python scripts/statement_snapshot.py build/release/extension/hudi/hudi.duckdb_extension
  ```

- **Prepared statement freshness** (`scripts/prepared_statement_freshness.sh`):
  completes a commit and deletes the file slice it replaced between two
  executions of a prepared `read_hudi` and `hudi_commits`, and checks the
  second execution reads the new snapshot.

  ```sh
  scripts/prepared_statement_freshness.sh build/release/duckdb
  ```

- **Background plan failure** (`scripts/background_plan_failure.sh`): makes a
  partition unreadable while a statement plans in the background, restores it
  from the same CLI session, and checks the next statements read the table;
  then checks that a filtered query and EXECUTE read the plan an identical
  earlier query kept before the partition directory lost read permission.
  Skipped as root.

  ```sh
  scripts/background_plan_failure.sh build/release/duckdb
  ```

- **SQL gate** (`scripts/gate.sh`): drives the loadable extension through a
  DuckDB CLI with known-good values.

  ```sh
  scripts/gate.sh build/release/extension/hudi/hudi.duckdb_extension build/release/duckdb
  ```

## Building

The build follows DuckDB's extension template: CMake builds DuckDB from the
`duckdb` submodule (pinned to v2.0.1) together with the extension, and runs
`cargo` for the Rust library. `hudi-rs` transitively pulls Lance, whose build
script needs `protoc`; the build uses `$PROTOC`, else one on `PATH`, else
downloads a pinned release under `third_party/protoc`.

```sh
git submodule update --init
GEN=ninja OVERRIDE_GIT_DESCRIBE=v2.0.1 make release
# -> build/release/extension/hudi/hudi.duckdb_extension (loadable)
# -> build/release/duckdb (CLI with the extension statically linked)
```

DuckDB 2.0 stamps a build with a dev version unless `OVERRIDE_GIT_DESCRIBE`
names the release, and a release CLI refuses to load a dev-stamped extension.

Load the artifact in an **unsigned** DuckDB of the same version:

```sh
duckdb -unsigned -c "LOAD '/abs/path/hudi.duckdb_extension'; SELECT * FROM hudi_scan('/path/to/table');"
```

`hudi` is built with `default-features = false`, dropping `spill-rocksdb` (the
MOR merge spill layer). COW reads and typical MOR merges need no spill; re-enable
the feature for very large MOR merges that would otherwise spill. Without it
there is no spill fallback: a single file slice whose log files exceed available
memory cannot be merged in the shipped build — keep such tables compacted on the
writer side, or build the extension with `spill-rocksdb` enabled.

### Windows

Builds on Windows (MSVC + Ninja, `x86_64-pc-windows-msvc` Rust target). One
caveat, kernel-side and tracked at
[apache/hudi-rs#825](https://github.com/apache/hudi-rs/issues/825):

- **Local tables must be addressed as `file://` URIs.** The kernel's storage
  layer rejects bare Windows paths (`Unable to recognise URL "d:\..."`):

  ```sql
  SELECT * FROM hudi_scan('file:///D:/data/orders_hudi/');
  ```

## Design & status

See [DESIGN.md](DESIGN.md) for the kernel-based design and its phase plan. The
query surface (`as_of`, `start`/`end`, `hudi_option`), the metadata functions
(`hudi_info` / `hudi_files` / `hudi_commits` / `hudi_mdt` / `hudi_stats`) and
filter pushdown are complete and verified; cloud credentials pass through
`hudi_option`.
