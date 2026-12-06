# Upgrade and rollback guide

This guide covers upgrades of a SQLite/libSQL database already containing
Timeless virtual tables and upgrades of the three Rust signal servers. It does
not turn the server binaries into readers for an unrelated Rust block-store
directory; that conversion belongs to the higher-order product that owns the
legacy format and must write through the public Timeless batch/SQL contracts.

Use the [publication status](ARTIFACTS.md#current-publication-status) to select
a published bundle and the [compatibility contract](COMPATIBILITY.md) for the
current source versions and pairing floors. Never mix archives from different
versions. Changes marked unreleased below require builds from `main`; they
are not claims about the latest downloadable binaries. Historical versions in
this guide describe migration boundaries, not installation recommendations.

## Invariants

- Upgrade the telemetry extension and all deployed Rust signal binaries as
  one compatibility set.
- Stop the current owner before replacing a database or extension artifact.
- Keep the pre-upgrade database and its coordinated backup until rollback is
  no longer required.
- Never copy, delete, rename, or selectively import private shadow tables.
- Never test a downgrade against the only copy of production data.
- A green `--version` string is not enough; require the complete capability,
  database-ledger, readiness, and semantic checks below.

Opening an older `timeless_traces` table with this extension adds a private
duration-extrema side table. Existing payloads and indexes are not
rewritten during startup. Unknown blocks remain exactly queryable through the
decode fallback; schedule `INSERT INTO traces(traces) VALUES ('optimize')` (or
the bounded `optimize:<max source spans>` form) to populate them. Observe
`duration_unknown_blocks` reaching zero through `timeless_stats('traces')`.
Keep the pre-upgrade backup: an older extension is not expected to understand
the additive private schema even though stored block payloads retain their
codec and data-ABI meaning.

Starting with `0.5.0`, rich-logs `optimize()` writes template-compressed
message blocks (codec byte 8). Nothing is rewritten at open — the new codec
appears only as background or scheduled optimize re-encodes rich blocks — but
once it has, a pre-`0.5.0` extension refuses those blocks with a loud decode
error naming the unknown codec; it never returns partial or flattened rows.
Rolling back the extension after a `0.5.0` optimize therefore requires
restoring the pre-upgrade backup (or re-importing through the public batch
contracts with the older binary). Upgrade every binary that opens the same
database file as one set before allowing optimize to run, exactly as the
invariants above require.

Log-schema maintenance in `0.8.4` records configuration freshness in the
inventory. Reindexing refreshes the owned discovery companions transactionally;
reopen and run the explicit `schema` command to repair stale companions from an
older extension. Merely opening a database never repairs or replaces views.

Logs binaries from `0.8.4` support `TIMELESS_LOGS_TIMESTAMP_UNIT=ms|us` (default
`us`). Select `ms` to serve a default SQL-created logs database without converting
its data. Unit mismatches now stop startup before policy or ledger changes.
The revised SQL quickstart explicitly declares microseconds for new tables.

## 1. Inventory the current installation

Metrics servers from `0.8.4` enforce the configured `TIMELESS_METRICS_PROMQL_MAX_*`
budgets on native latest, range, export, and discovery routes, including
Prometheus discovery aliases. Previously unbounded requests may now fail with
an explicit budget error. Narrow the selection, increase the range step, split
exports by time, or configure a larger deployment budget as needed. The server
requires bounded catalog and latest/raw-frame capabilities at startup; upgrade
the extension and server together. See the
[metrics query limits](../servers/crates/timeless-metrics-api/README.md#query-limits).

Record the current artifact identities and complete database paths. For a
current server binary:

```sh
timeless-metrics-api --version
timeless-logs-api --version
timeless-traces-api --version
```

For an extension that already exposes the handshake:

```sh
sqlite3 /absolute/path/telemetry.db <<'SQL'
.load /absolute/path/libtimeless_ext
.mode json
SELECT timeless_capabilities() AS capabilities;
SELECT name, sql
  FROM sqlite_schema
 WHERE name = '_timeless_schema_migrations';
SQL
```

An old extension may fail the first statement with “no such function.” That
is an identified old artifact, not permission to skip preflight in the new
deployment. If the inventory query reports the ledger table, record its rows
with `SELECT * FROM _timeless_schema_migrations ORDER BY signal, version`.

Also record:

- database, `-wal`, and `-shm` paths and sizes;
- signal table names and creation SQL from `sqlite_schema`;
- configured timestamp units, retention, and log index keys;
- current row/series/time-range counts obtained through public tables/TVFs;
- artifact checksums and the deployed configuration/policy files.

## Auth default change — read before upgrading the servers

Signal server binaries now start with authentication **disabled** unless
`TIMELESS_AUTH_MODE=required` is set explicitly. Before this line, an unset
`TIMELESS_AUTH_MODE` demanded a policy file and refused to start without one,
so any deployment that ran at all either set `required` (still enforced,
nothing changes — this includes every `timeless_stack` deployment) or set
`disabled` (already open, nothing changes). The deployment that must act is
one that *relied on the refusal-to-start as a safety net*: after upgrading,
such a binary starts open instead of failing. If you want token verification,
set `TIMELESS_AUTH_MODE=required` with `TIMELESS_AUTH_POLICY_FILE` — one
line, and the enforcement is exactly as before.

## 0.11 behavior changes

Nothing is done to the database at the first start; the changes are to
native metrics `query_range` answers. Upgrade the extension and servers
together — the 0.11 handshake refuses a 0.10 partner.

**Wide ranges may answer from rollups.** With `range_source=auto`, the default,
a configured and populated rollup tier is used when the window holds at
least 100 tier buckets, combined with raw samples where no stored bucket
covers the window. A dashboard that must see raw samples sends
`range_source=raw`. The response reports which source answered. (0.11.0
called these controls `source` and `resolution`; 0.11.1 renamed them so
`source` and `resolution` filter on labels again. Late raw writes stored
before 0.11.1 are not recorded as stale.)

**An omitted `step` is inferred, on an epoch-aligned grid.** It is at least
60 seconds and targets about 1,000 points per series, rather than always
60 seconds, and buckets start at Unix-epoch multiples of the step, so the
first timestamp may precede `start`. A client that needs a fixed grid
sends an explicit `step`, which is exact and anchored to `start`.

**More requests are refused instead of answered approximately.** An invalid
`step`, a result over a query limit, and an explicit
`range_source=rollup` over a window a late raw write made stale are 400
errors with no partial result.

**0.11.3: scraped series gain `job` and `instance`.** Series written by the
built-in scraper now carry `job` (the target's `job_name`) and `instance`
(its address) unless the target's labels or the sample set them, so after
the upgrade each scraped metric continues as a new series. Queries that
select by name and other labels still match both; a dashboard that groups
by every label sees the old and new series side by side until the old ones
age out. To keep the old identity, set `job` and `instance` explicitly in
the target's labels.

**0.11.3: MetricsQL explicit windows and export infinities.** On the
MetricsQL route `rate(x[5m])` and the other rollups with an explicit window
now use MetricsQL's previous-sample, no-extrapolation rule, as the
window-less forms already did; PromQL routes are unchanged. `/api/v1/export`
writes +Inf and -Inf as `"Infinity"` and `"-Infinity"` rather than `null`.

## 0.10 behavior changes

Five things change for an existing deployment, and none of them is done to
the database at the first start.

**A body sent twice is kept once.** A duplicate timestamp is kept once, with
the last write winning, in every query path. A sender that re-sends its
body after a lost reply no longer double-counts; a dashboard that reads
`count_over_time` over a re-sent window reads the older sample's value
only once, not twice. The catalog still counts stored rows, so
`/api/v1/series`' point figures can exceed the number a query returns.

**Instant selectors charge one point per series.** A bare instant selector
or the instant-sum fast path charges one point against `max_work_points`
per series, not every point in the lookback. A query that previously
refused on `work point limit` because of a large lookback is now answered
at the default limits. `max_storage_points` still bounds what is decoded
to find the answer, unchanged.

**`POST /api/v1/import/prometheus` answers 200 with counts when the body
carries lines it could not read.** A sender doing a literal status check
now sees a non-204 response for such a body — the logs plane's
partial-success shape. A fully readable body keeps the 204 contract; a
sender that ignores the body is no worse off than before.

**New commands and routes.** Additive only:

- `retention:<n>[s|m|h|d]` on `timeless_metrics` and `timeless_traces` —
  mirrors the logs command; persists to `_meta` and applies to the live
  engine at once.
- `delete-scope:<start>:<stop>:<metric>:<filter-json>` on `timeless_metrics`,
  and `POST /api/v1/admin/delete` on the metrics server (maintenance scope,
  admin key). Chunk-granular: a chunk straddling an edge is deleted whole.
- `after_series_id=<id>` on both series-discovery routes — a keyset cursor,
  not a page-num; a caller pages by series id and rows at or below the
  cursor are never materialized.
- A sample whose value is `StaleNaN` over text import is the stale marker,
  honored by the PromQL route. The native dashboard routes do not honor it.

The stale marker, the instant work charge, and the last-write-wins dedupe
are not new features — they move previously-buggy behavior onto the
documented contract, so a 0.9.x deployment gains them without an
intentional change to its written-to data.

## Metrics storage contract change in 0.9.0

Three things change for a metrics table, and one of them is done to the
database at the first start.

**The indexes are read from the database, always.** Before 0.9.0 a table
with `index_cache='unbounded'`, or one created before the setting existed
(every metrics server database unless `TIMELESS_METRICS_INDEX_CACHE` named
a size), held its series catalog and chunk index in memory and had no
on-disk chunk index. The first connection that can write to such a table
under 0.9.0 builds two partial indexes on the chunks table, and the label
index if the table predates it: about four seconds for 700,000 series and
7.9 million chunks, once, in free pages if the file has them. It also
rewrites the stored `index_cache` from the word `unbounded` to the largest
number, which 0.8.12 to 0.8.17 read as a budget and leave the indexes alone
for. Until a writable connection has done this, a read-only connection on
that table fails with "open it once with a connection that can write":
start the writer first. A server's start then takes under a second and a
few tens of megabytes whatever the store holds, where it took seconds and
gigabytes; reads that touch very many series cost somewhat more (a count
over 98,000 series: 103 ms against 67 ms).

**A committed point is stored.** Points are no longer held in memory after
their transaction commits: commit writes a chunk for each series the
transaction wrote to. An embedded host that commits a point, or a few, at
a time and relied on the 60-second `flush_interval` to batch them now
writes a chunk at every commit. Nothing is lost and compaction merges them,
but the insert rate is about a quarter and the store larger until it does.
Wrap what you would have let the timer gather in one transaction (see the
guide, section 3). `flush_interval` now only says whether the table takes a
compaction step for itself at commit; `off` if the host compacts.
`buffered_points` reads 0 outside an open transaction.

**A read never waits for a writer.** A read on another connection is no
longer refused with a busy-style error while a write transaction is open;
it reads what is committed. Code that retried on that error keeps working
and never retries. Code that relied on another connection seeing committed
points *before* a flush is unaffected (it sees them at commit); code that
relied on another connection seeing a transaction's points before its
commit, through the shared buffer, will not see them until the commit.

An in-place return to 0.8.17 works: it reads and writes the database, keeps
the indexes, and runs with its index on disk. Use the matching server and
extension, as always; the 0.9 servers and extension refuse 0.8 partners.

## Metrics retention default change — 0.8.4

The metrics server no longer applies an implicit seven-day wall-clock cutoff.
By default it preserves the table's declared retention, which the extension
measures from the newest queryable data timestamp. This keeps historical
imports replayable and honors windows such as `retention='30d'`.

Deployments that want the previous additional seven-day wall-clock expiry
must set `TIMELESS_METRICS_RAW_RETENTION_SECS=604800`. Unset or `0` disables
that additional policy; a table without declared retention then keeps data
until explicitly pruned. A positive override can shorten the table's window,
but cannot lengthen it. Startup logs and `/select/metrics/stats` expose both
policies (`table_retention_seconds` and `raw_retention_seconds`). Existing
table definitions are not rewritten.

## Companion view upgrades — 0.8.4

Opening or reading a signal table no longer refreshes companion views. On a
writable connection, run `INSERT INTO metrics(metrics) VALUES ('schema')`
for each source that needs its companions installed or upgraded (substitute
the actual table name). Fresh `CREATE VIRTUAL TABLE` statements still install
companions automatically. The command preserves user objects, fails on unowned
name collisions, and rolls back both DDL and inventory on error. Run it before
deploying updated companion queries to read-only replicas. The full lifecycle
and attached-database examples are in the
[observability schema reference](OBSERVABILITY_SCHEMA.md#installation).

Schema version 2 changes the metrics series companion to a read-only catalog
table with the same visible columns. Run the `schema` command for each metrics
source to replace its version-1 view; other companions remain at version 1.
This fixes attached-database queries and preserves binding through standalone
opens and backup copies. Load the updated extension wherever these catalogs
are queried before upgrading them.

## Block-size table in 0.11.10

Logs and traces tables gain a private `<table>_block_sizes` shadow table that
records each block's decoded size. `optimize` uses it to cap merges at 32 MiB
of decoded data as well as 8,192 entries. A table created by an older
extension refuses to open until it is upgraded. Run this on a writable
connection, once per table, before any read-only replica opens it:

```sql
SELECT timeless_upgrade('logs');
SELECT timeless_upgrade('traces');
```

The logs and traces servers run this upgrade at writer startup themselves.
Blocks written before the upgrade have no size row. Until `optimize`
rewrites them, they are planned by entry count alone, as before.

## Trace layout remap in 0.12.0

Trace blocks now hold whole traces. Before, each flush wrote one block per
span status, so the spans of one trace were spread over up to three blocks.
Traces that contain an error span are still kept in blocks of their own, so
`status = 'error'` reads as few blocks as before. Parent ids are stored as
references to rows of the same block (block format generation 4), and the
`<table>_trace_blocks` index is keyed by the last 8 bytes of each trace id.

A traces table written by an older extension refuses to open until it is
remapped. Run this on a writable connection, once per table:

```sql
SELECT timeless_upgrade('traces');
```

The traces server runs this at writer startup. The remap decodes and
rewrites every block of the table in one transaction. On an Apple M-series
machine it took about 1.4 seconds per million spans (14 seconds for a
10-million-span table), and the process peaked at about 750 MB of memory
whatever the table's size. Until the next checkpoint, the WAL grows by about
the size of the table's data. Queries return the same rows afterwards; only the order
of rows from a query without `ORDER BY` can change.

An older extension cannot read a remapped table, and the 0.12 handshake
refuses a 0.11 partner: upgrade the extension and servers together. To roll
back, restore the backup taken in step 2.

## Metrics timestamp exceptions in 0.15.0

Metrics chunks whose timestamps keep one step but for a few odd ones (a
missed scrape, a restart, a scrape that crossed a second boundary) store the
step and only the odd steps. In 0.14 such a chunk fell back to a compressed
timestamp stream. Reads and compaction of these chunks skip that
decompression. On demo data with 0.2% of scrapes missed, reads are 13% to
18% faster and the table 5.5% smaller; data without gaps is unchanged.
Queries return the same rows.

No upgrade step is needed. Existing chunks stay readable, and they move to
the new form only as compaction rewrites them.

The change is one-way: a 0.14 or older extension cannot decode a chunk the
0.15 extension has written, and the 0.15 handshake refuses a 0.14 partner.
Upgrade the extension and servers together. To roll back, restore the backup
taken in step 2.

## Metrics chunk encoding in 0.14.0

Metrics chunks use a new payload encoding. Timestamps on a fixed scrape
step are stored as their first value and the step, and values that are all
exact decimals (`12.5`, `1024`) are stored as integers. How much this saves
depends on the data: about 5% to 11% on demo data with fixed-step
timestamps and one-decimal gauges, nothing on jittered timestamps or
full-precision floats. Queries return the same rows.

No upgrade step is needed. Existing chunks stay readable, and they move to
the new encoding only as compaction rewrites them.

The change is one-way: a 0.13 or older extension cannot decode a chunk the
0.14 extension has written, and the 0.14 handshake refuses a 0.13 partner.
Upgrade the extension and servers together. To roll back, restore the backup
taken in step 2.

## Block encodings in 0.13.0

Logs and traces blocks use smaller string-column encodings: dictionary
codes take 1, 2 or 4 bytes instead of an 8-byte run/code pair, and a
metadata or attribute key that every entry of a block has no longer stores a
presence bitmap. On a typical logs table this is about 17% less storage, and
about 5% on traces; queries return the same rows and are no slower.

No upgrade step is needed. Existing blocks stay readable, and they move to
the new encodings only as flush and optimize rewrite them.

The change is one-way: a 0.12 or older extension cannot decode a block the
0.13 extension has written, and the 0.13 handshake refuses a 0.12 partner.
Upgrade the extension and servers together. To roll back, restore the backup
taken in step 2.

## 2. Drain and create the rollback point

For a Rust signal server, stop producers, call its flush route
(authenticated only if you enabled auth),
then use its verified backup route while it still owns the database. The
backup operation flushes, performs signal maintenance, requires a complete
WAL checkpoint, uses SQLite's online-backup API, validates the result, fsyncs,
and publishes without overwrite. Exact request/response behavior is in the
[server API reference](SERVER_API_REFERENCE.md#flush-backup-restore-and-wal).

Then stop the server normally and wait for it to exit. SIGINT/SIGTERM drains
accepted HTTP requests, places a final flush behind admitted writes,
checkpoints WAL with `TRUNCATE`, joins workers, and releases its owner lease.
Do not use SIGKILL as an upgrade procedure.

For a directly embedded host, stop every writer and either use SQLite's
online-backup API before shutdown or perform a coordinated complete WAL
checkpoint before copying the entire database. A bare copy of the main file
while WAL frames are outstanding is not a rollback point.

## 3. Preflight the new artifacts on a copy

Verify checksums, place the new extension and matching signal binaries beside
the old artifacts, and retain the old files for rollback. Do not overwrite the
only known-good copy.

Load the new extension against a copy of the database:

```sh
sqlite3 /absolute/path/telemetry-upgrade-check.db <<'SQL'
.load /absolute/path/libtimeless_ext
.mode json
SELECT timeless_capabilities() AS capabilities;
PRAGMA quick_check;
SELECT name, sql
  FROM sqlite_schema
 WHERE type = 'table' AND sql LIKE '%USING timeless_%'
 ORDER BY name;
SQL
```

Require the extension identity to match the selected artifact manifest and
both binaries to satisfy the pairing floors in the
[compatibility contract](COMPATIBILITY.md). Check `data_abi`,
`sql_surface_version`, the expected signal batch generations, and every query
work guard required by the intended server. The canonical field inventory is in the
[SQL API reference](SQL_API_REFERENCE.md#capability-and-version-handshake).

Run representative public queries on the copy for every signal and compare
counts, identities, timestamp extrema, float bits where relevant, labels,
severity/metadata, trace relationships, and rich-span fields with the
pre-upgrade inventory. Flush/maintain/checkpoint, close SQLite, reopen cold,
and repeat the semantic checks. Do not treat `quick_check` alone as semantic
parity.

## 4. Replace and start in dependency order

1. Confirm the old owner is stopped and no process holds the signal lease.
2. Install the new extension and matching server binaries atomically or under
   a deployment-level maintenance lock.
3. Start one signal owner with its existing database path and policy.
4. Let the writer preflight the extension and database, initialize/connect the
   public virtual table, and add the idempotent schema-ledger v1 row when the
   database is pre-ledger schema 0.
5. Require `/live`, `/ready` (unauthenticated probe endpoints), and signal
   stats (authenticated when auth is enabled) to report the expected build,
   data ABI, table, queue, and storage state.
6. Resume producers only after readiness succeeds.
7. Repeat for each independently owned signal database/process.

Startup must fail closed for a missing capability function, extension below
the server's floor, server below the extension's floor, wrong data ABI, missing rich batch
generation, required query guard absence, future schema ledger, incompatible
timestamp/retention policy, corruption, or another owner lease.

## 5. Post-upgrade verification

After admitting a bounded test batch:

- call the ordered flush barrier and require completed watermarks;
- execute exact latest/range metrics queries and at least one applicable
  PromQL expression;
- execute a bounded log read/count and verify all expected typed fields;
- fetch a complete trace and verify parent relationships and rich-span fields;
- inspect public stats for failures, queue growth, decoded work, WAL/checkpoint
  state, and storage accounting;
- for upgraded traces, require `duration_unknown_blocks=0` after the planned
  optimize backfill and verify an impossible duration filter reports zero
  candidate blocks and decoded spans;
- when a newly created trace table declares `attribute_indexes`, verify
  `attribute_index_fields`, `attribute_bloom_rows`, and
  `attribute_bloom_bytes`, then compare one hidden-filter result with its
  public JSON1 control. Existing tables do not acquire an allowlist merely by
  opening them; changing fields is a side-by-side public row/batch migration;
- restart normally and repeat the reads cold; and
- retain the rollback backup and old artifacts for the documented support
  window.

Do not silently route an unsupported query to another process during this
verification.

## Rollback

Rollback is backup restoration, not an in-place binary downgrade:

1. Stop producers and the new signal owner normally.
2. Preserve the failed/new database, WAL, SHM, logs, and build identities for
   diagnosis.
3. Restore the coordinated pre-upgrade backup to a new path or replace the
   stopped database using an atomic operator-controlled operation.
4. Restore the previous extension and server binaries as the same known-good
   set.
5. Start against the restored database, require its normal compatibility
   checks/readiness, and run the pre-upgrade semantic oracle.
6. Resume producers only after verification.

Never point an older server at a database already mutated by a newer server
and call that rollback, even when `data_abi` has not changed. The older server
may not understand additive schema, batch, query, limit, or lifecycle
contracts. Restore the matching backup.

## Source-state table

| Detected source | Action |
|---|---|
| Fresh database | Create the public signal vtab with the desired timestamp/index/retention options; record schema ledger v1 through the writer. |
| Current SQLite/libSQL database and compatible extension/server bundle | Start normally after backup; full handshake and schema preflight remain mandatory. |
| Pre-ledger SQLite telemetry database | Back up, preflight with the new extension on a copy, then allow the new writer to add ledger v1 idempotently. |
| Database created by tagged `v0.3.0` | Replace the extension with the current line before starting a release server; validate all signals on a copy because the old tag has no capability document. |
| Future ledger or different data ABI | Stop. Use a compatible newer binary or an explicit versioned migration; do not mutate/downgrade. |
| Corrupt database or failed semantic parity | Stop and retain both source and candidate; restore/continue the old deployment. |
| External legacy Rust block store | Use the owning higher-order library's explicit converter. These signal binaries do not read it and must not recreate its storage format. |
| Ambiguous multiple candidate/production databases | Stop and require operator selection; never choose by newest mtime or largest file. |

## SQLite/libSQL, WAL, backup, and replication

All durable Timeless state, including compressed blocks, indexes, rollups, and
private metadata, is stored in the containing SQLite database and WAL. Use a
whole-database SQLite/libSQL backup or replication mechanism. Timeless does
not add a second replication protocol and does not claim that an arbitrary
file copy made during active WAL writes is valid.

Replication compatibility does not replace application-level verification:
open a replica with the same extension generation, require the capability
handshake, and compare public semantic queries after the host reports the
expected replication/checkpoint boundary.
