# SQLite extension API reference

This is the canonical reference for the SQL surface exported by
`timeless-libsql` 0.7.x. It covers both the telemetry loadable artifact
(`libtimeless_ext`) and the separate health artifact (`libdbhealth_ext`). The
[query-language matrices](QUERY_FEATURES.md) describe PromQL, MetricsQL, and
LogsQL behavior in the Rust signal APIs; they do not change the SQL contracts
defined here. Binary launch, HTTP routes, authentication, runtime limits,
shutdown, and coordinated backup are in the
[Rust signal server API reference](SERVER_API_REFERENCE.md).
Artifact/database pairing rules are in the
[compatibility statement](COMPATIBILITY.md), and replacement procedures are
in the [upgrade and rollback guide](UPGRADE.md).

All implementation-owned shadow tables are private. Applications must use
the virtual tables, table-valued functions, scalar, commands, and batch
formats in this reference. A name such as `metrics_chunks`, `logs_blocks`,
`traces_trace_blocks`, or `traces_duration_bounds` is an implementation detail
even though SQLite stores it in the same database file.

## Loading and embedding

Build and load the telemetry artifact:

```sh
cargo build --release -p timeless-ext
sqlite3 telemetry.db ".load ./target/release/libtimeless_ext.so"
```

Linux uses `.so`; macOS uses `.dylib`. The artifact exports
`sqlite3_extension_init`, `sqlite3_timelessext_init`, and
`sqlite3_timeless_ext_init`. A Rust host can instead link the `timeless-ext`
crate with `default-features = false, features = ["embedded"]` and call
`timeless_ext::register_telemetry(&connection)`. The complete executable
procedure is in the [embedded Rust guide](EMBEDDED_RUST.md). That embedding
call installs the production telemetry modules and capability scalar, but not
the compatibility-only `timeless_spike` module or dbhealth.

Build `dbhealth` independently with `cargo build --release -p dbhealth-ext`.
Its artifact registers only `dbhealth` and its `timeless_health` alias. A Rust
host can call `timeless_ext::register_dbhealth(&connection)` explicitly.
Loading both artifacts into one connection is supported; linking both
loadable entry points into one Rust test binary is not, because each artifact
must export SQLite's conventional `sqlite3_extension_init` symbol.

## Capability and version handshake

Probe before creating or opening telemetry tables:

```sql
SELECT timeless_capabilities();
```

The result is deterministic JSON. These fields are contractual:

- `extension_version`: semantic version of the loaded extension.
- `data_abi`: on-disk/public data compatibility generation. It is `1` for
  the entire pre-1.0 series so far; additive SQL or JSON fields do not
  change it.
- `sql_surface_version`: generation of the advertised SQL inventory. It is
  `1` for the surface documented here.
- `minimum_server_version`: oldest compatible Timeless Rust signal server.
- `build`: commit, target triple, and profile compiled into the artifact.
- `signals`: storage module, authoritative batching, timestamp units, and
  fidelity declarations for metrics, logs, and traces.
- `query_surfaces`: packed result formats and required work-limit/report
  capabilities.
- `sql_surfaces`: the exact production scalar, storage-module, and query-module
  inventory installed by `register_telemetry`.

Consumers must reject an unsupported `data_abi` or a missing capability they
require. They must tolerate additive object members and array entries. The
compatibility-only `timeless_spike` module is intentionally omitted from
`sql_surfaces`; it is not a production storage contract.

The traces signal advertises `duration_block_pruning.version=1`. Its extrema
and query bounds are inclusive, blocks written by older extensions retain an
exact decode fallback, and the ordinary public `optimize` command backfills
missing extrema without rewriting compressed payloads.

It advertises `attribute_equality.version=1` when bounded, opt-in trace
attribute equality is available. `configuration`, `hidden_input`, `scopes`,
`path`, `typed_scalars`, `max_fields`, and `legacy_decode_fallback` describe
the public contract. This is an SQLite predicate surface, not TraceQL syntax.

It also advertises `projection_decode.version=1`. SQLite's requested-column
mask is honored for generation-2 and generation-3 adaptive columnar blocks: predicate columns
are decoded first and requested rich values are materialized only for matching
rows. The ten rich-span-v2 fields form one late-materialized projection group
because SQLite `idxNum` is signed 32-bit. Raw, zstd, and generation-1 blocks remain exact through the conservative
full-decoder fallback. This is an additive read optimization and does not
change the data ABI.

## Registered SQL symbol inventory

The following table is machine-checked against the Rust registration source.

<!-- public-sql-symbols:start -->

| SQL symbol | Kind | Artifact or embedding call | Purpose |
|---|---|---|---|
| `timeless_capabilities` | scalar | telemetry | Machine-readable build, ABI, batching, format, and SQL-surface handshake. |
| `timeless_pins` | scalar | telemetry | Count of engines pinned by this connection (P1 diagnostics; deterministic test observable). |
| `timeless_upgrade` | scalar | telemetry | Explicitly apply additive legacy shadow-schema upgrades to `table` or `schema.table` on a writable connection. |
| `timeless_metrics` | stored virtual-table module | telemetry | Compressed float metric series. |
| `timeless_series_catalog` | read-only virtual-table module | telemetry | A series catalog bound to a source table in its own database; powers the metrics companion and survives attachment aliases. |
| `timeless_logs` | stored virtual-table module | telemetry | Compressed rich logs with exact severity and typed metadata. |
| `timeless_traces` | stored virtual-table module | telemetry | Compressed rich spans with trace and term indexes. |
| `timeless_aggregate` | eponymous TVF | telemetry | One scalar aggregate row per non-empty metric series. |
| `timeless_aggregate_frame` | eponymous TVF | telemetry | All scalar aggregate results in one `TAF1` frame. |
| `timeless_grid` | eponymous TVF | telemetry | Last sample on an evaluation grid. |
| `timeless_label_names` | eponymous TVF | telemetry | Label names a metrics table's series carry, from the label index. |
| `timeless_label_values` | eponymous TVF | telemetry | Distinct metric-label values. |
| `timeless_latest` | eponymous TVF | telemetry | Newest metric point per series. |
| `timeless_latest_frame` | eponymous TVF | telemetry | All newest points in one `TLF1` frame. |
| `timeless_log_buckets` | eponymous TVF | telemetry | Counts grouped into forward time buckets. |
| `timeless_log_count` | eponymous TVF | telemetry | Exact bounded scalar log count. |
| `timeless_log_query_stats` | eponymous TVF | telemetry | Single-use request-local report for the preceding log scan. |
| `timeless_log_values` | eponymous TVF | telemetry | Bounded distinct log-field discovery. |
| `timeless_raw` | eponymous TVF | telemetry | Matcher-aware metric rows for a bounded range. |
| `timeless_raw_batches` | eponymous TVF | telemetry | One legacy packed point blob per metric series. |
| `timeless_raw_frame` | eponymous TVF | telemetry | A complete wide metric result in one `TRF1` frame. |
| `timeless_rollup` | eponymous TVF | telemetry | One stored metric-rollup aggregate at a selected tier. |
| `timeless_rollup_batches` | eponymous TVF | telemetry | All stored rollup fields in one `TRB1` blob per series. |
| `timeless_rollup_plan` | eponymous TVF | telemetry | Per-series rollup coverage and late-write staleness for a window. |
| `timeless_series` | eponymous TVF | telemetry | Durable metric-series catalog and ranges. |
| `timeless_stats` | eponymous TVF | telemetry | Extension, storage, maintenance, and query counters. |
| `timeless_trace_buckets` | eponymous TVF | telemetry | Exact span/error/duration bucket statistics. |
| `timeless_trace_operations` | eponymous TVF | telemetry | Distinct trace operation names, optionally by service. |
| `timeless_trace_services` | eponymous TVF | telemetry | Distinct trace service names. |
| `timeless_window` | eponymous TVF | telemetry | Per-series metric window reductions on a grid. |
| `timeless_window_batches` | eponymous TVF | telemetry | Per-series window results in `TWB1` frames. |
| `timeless_spike` | compatibility/reference vtab | telemetry loadable artifact only | Compiling virtual-table reference; not installed by `register_telemetry` and not a production telemetry surface. |
| `dbhealth` | stored virtual-table module | dbhealth | Database-health metrics and companion views. |
| `timeless_health` | stored virtual-table alias | dbhealth | Alias for `dbhealth`, retained for existing databases. |

<!-- public-sql-symbols:end -->

### Legacy shadow-schema upgrades

Opening or querying a legacy timeless table never changes its shadow schema.
When an additive upgrade is required, the read fails with the exact maintenance
statement to run on a writable connection:

```sql
SELECT timeless_upgrade('metrics');
SELECT timeless_upgrade('archive.traces');
```

The argument is `table` or `schema.table`. The scalar detects whether metrics,
logs, or traces owns the table, applies only that module's idempotent additive
upgrade, and returns the module name. Run it before opening the table on a
read-only replica; unknown tables and non-additive corruption still fail.

Logs and traces tables created before 0.11.10 need this upgrade. It adds the
block-size table that `optimize` uses to cap a merge at 32 MiB of decoded
data as well as 8,192 entries (see the
[upgrade guide](UPGRADE.md#block-size-table-in-01110)).

## Shared SQL conventions

All three stored signal modules support the `schema` maintenance command:
`INSERT INTO metrics(metrics) VALUES ('schema')` (substitute the actual table
name, and qualify its schema when attached). It explicitly installs missing
companion views or upgrades older owned definitions, atomically with their
inventory records. Current definitions are idempotent, newer ones are preserved,
and unowned name collisions fail without changing any objects. Reads never
install or upgrade companions. See the [observability schema lifecycle](OBSERVABILITY_SCHEMA.md#installation).

Eponymous TVFs may be called positionally, as in
`timeless_raw('metrics', 'cpu', NULL, :start, :stop)`, or through equality
constraints on their hidden inputs. A required hidden input must be bound
directly on every virtual-table scan. Do not rely on SQLite propagating a
value from a joined CTE into a hidden virtual-table input.

`tbl` accepts `table` in `main` or `schema.table` for an attached database.
Metric `filter` inputs are JSON objects. A string value means equality; matcher
objects are `{"neq":"v"}`, `{"re":"pattern"}`, or
`{"nre":"pattern"}`. Regular expressions use Rust's RE2-family engine and
are fully anchored; a pattern must parse on its own. Every matcher, equality
included, treats an absent label as the empty string: `{"host":""}` matches
a series without `host`.

Metric raw, aggregate, latest, rollup, and catalog bounds are inclusive unless
the individual entry says otherwise. Grid lookback and window reduction
ranges are `(T-width,T]`. Logs use the table's persisted millisecond or
microsecond unit. Metrics use epoch seconds. Traces use epoch nanoseconds.
All integer parsing and size arithmetic is checked; malformed, overflowing,
or unknown values fail rather than wrapping or being ignored.

## Stored telemetry virtual tables

### `timeless_metrics`

```sql
CREATE VIRTUAL TABLE metrics USING timeless_metrics(
  retention='14d',
  rollups='5m@90d,1h@0',
  index_cache='64MB'
);
```

Columns are `name TEXT`, `ts INTEGER`, `value REAL`, `labels TEXT`, hidden
`series_id INTEGER`, and the hidden command column named after the created
table. `ts` is epoch seconds. `labels` is a canonical flat JSON object of
string values; omitted labels become `{}`. An empty or whitespace-only
labels string also means `{}` on row insert, matching the batch path
(empty labels field) and TVF filters. Float values retain all IEEE-754
bits through binary ingestion and packed queries. Ordinary SQLite REAL
projection follows SQLite's NaN behavior.

Creation arguments:

- `retention=<n>[s|m|h|d]`: raw data-time window; a bare integer is seconds.
  The window is measured back from the newest stored timestamp, but never
  from more than a day past the wall clock, so a stray far-future sample
  cannot push every cutoff past the real data.
- `flush_interval=off|<n>[s|m|h]`: whether the table maintains itself, and
  how often. Points are stored when their transaction commits whatever this
  says (see [Transactions, durability, and
  concurrency](#transactions-durability-and-concurrency)); the name is from
  when it also timed a flush. With an interval, the table takes one bounded
  compaction step for itself as a transaction commits, at most once an
  interval, so that an embedded host with no maintenance of its own is
  still compacted. A table with no setting uses 60 seconds. `off` (or `0`)
  leaves compaction to the host; a host that runs its own maintenance, as
  the metrics server does, sets it. `timeless_stats` reports
  `flush_interval` in seconds. A step that fails does not fail the commit
  that ran it: `timeless_stats` counts it in `self_maintenance_errors`, and
  the table tries again an interval later.
- `rollups=RESOLUTION@RETENTION,...`: ascending, divisible resolution ladder;
  `0` or `forever` retains a tier indefinitely.
- `index_cache=<size>|unbounded`: how much memory the table may use to
  remember series. The series catalog (names, labels and the label index)
  and the chunk index are always read from the database: nothing is held in
  memory per series or per chunk, opening a table does not read the store,
  and memory does not grow with the number of series. Within the budget
  (`64MB`, `16MB`, `0`; `KB`/`MB`/`GB` are powers of 1024) a cache maps a
  series' identity to its id for ingest, at about 48 bytes a series, and
  an eighth of the budget (64 MiB at most) remembers the answers to
  repeated selections (a metric and its label matchers) until the set of
  series next changes, so a dashboard's repeated reads skip the label
  index. `0` caches nothing. `unbounded` sets no limit on the identity
  cache, for a server that ingests every series every scrape. **A table
  created without the argument uses `64MB`.** The bundled metrics server
  leaves an existing table's setting alone unless told otherwise
  (`TIMELESS_METRICS_INDEX_CACHE`). `timeless_stats` reports the setting.

  Before 0.9.0 `unbounded` meant "hold the whole catalog and chunk index in
  memory", and a table created before the setting existed behaved that
  way. There is no such mode now. Such a table is unbounded in the sense
  above, and the first connection that can write to it under this version
  builds what it reads from: the label index if the table predates it, and
  two partial indexes on the chunks table (`<t>_chunks_series_ts` over raw
  rows and `<t>_rollups_series_ts` over rollup rows), about four seconds
  for 700,000 series and 7.9 million chunks. A connection that cannot
  write (read-only, or `query_only`) fails with a message saying so until
  one that can has opened the table. The setting is stored as a number,
  `unbounded` as the largest there is, because versions 0.8.12 to 0.8.17
  drop those two indexes when they read the word.

Writes are append-only. Insert rows with `(name,ts,value,labels)` or with a
previously resolved `series_id`. Use the hidden command column for:

- `resolve`, supplied with `name` and optional `labels`, returns the durable
  table-scoped series id through `last_insert_rowid()`.
- `flush` stores whatever the open transaction has buffered, as raw chunks,
  and applies retention. Outside a transaction there is nothing buffered,
  since a commit stores it. Scheduled or explicit compaction performs the
  CPU-heavy first compression later.
- `compact` drains eligible size-tiered metric work in bounded internal steps
  and runs declared rollups.
- `compact-step:<series>[:<points>:<bytes>][:<cutoff>]` performs one
  maintenance step for at most that many metrics series and that many
  `(rollup tier, series)` groups written, looking at up to 64 times as many
  groups to find those with a settled bucket to roll up. Metrics source work also defaults to 262,144
  points and 4 MiB of encoded payload; the optional positive point/byte values
  override those ceilings. One pre-existing oversized source is admitted as a
  progress exception. It returns `1` through `last_insert_rowid()` when another
  step remains in the current cycle, otherwise `0`. Commit between repeated
  steps so readers and ingestion can enter between maintenance transactions.
  The optional `cutoff` (Unix seconds; `compact-step:<series>:<cutoff>` is
  also accepted) is the sweep's: a chunk whose newest sample is at or past it
  is left for the next sweep, so that a sweep over a store being written to
  ends. Pass the time the sweep began on every step of it: the sweep is
  planned for that cutoff a stretch of series at a time, read from the chunk
  index as the sweep goes, and a step costs its budget, not the size of the
  store. Without a cutoff every
  chunk is eligible, and a store that is flushed between steps keeps a sweep
  going. `timeless_stats` reports `compaction_plans` and
  `compaction_planned_groups`.
- `flush_interval:off|<n>[s|m|h]` records a new `flush_interval` and
  applies it at once.
- `retention:<n>[s|m|h|d]` records a new retention window for the whole
  table and applies it to the live engine at once. Enforcement happens at
  the next flush/compaction boundary — the same boundary the CREATE-time
  window uses. A bare integer is seconds.
- `index_cache:<size>|unbounded` records a new `index_cache` budget. It
  takes effect the next time the table is opened by a process, not under
  the engine that is running. No data is rewritten.
- `rollup` builds settled buckets for the declared ladder.
- `rollups:none` disables future persisted rollup production;
  `rollups:<ladder>` transactionally replaces the declared ladder.
- `clear-rollups` removes at most 65,536 persisted rollup chunks and refuses
  to run until the ladder is disabled. Repeat until `timeless_stats` reports
  `rollup_chunks = 0`.
- `clear-rollups-step:<chunks>` uses an explicit smaller transaction budget
  and the same `last_insert_rowid()` continuation marker.
- `prune:<unix-seconds>` removes whole raw chunks older than the explicit
  cutoff. Declared rollup retention is applied by maintenance; use the
  bounded `clear-rollups` command for an explicit full-tier removal.
- `delete-scope:<start>:<stop>:<metric>:<filter-json>` deletes every raw and
  rollup chunk of the series matching the filter whose coverage overlaps
  `[start, stop]` — chunks are the deletion unit, so a chunk straddling an
  edge is deleted whole and the window is widened to whole chunks. The
  metric segment is optional: empty means the whole catalog. The filter JSON
  is the same shape `timeless_series` takes for a pushdown filter. Series
  left with no chunk, no rollup chunk, and no buffered point are removed
  from the catalog in the same transaction. `last_insert_rowid()` reports
  the number of chunks deleted (raw + rollup).
- Retention also removes every series it has left nothing of: no raw chunk,
  no rollup chunk, and no buffered point. The catalog row and its label
  postings go in the same transaction and come back on rollback. A series with
  a rollup chunk in a tier kept `forever` is therefore kept forever.
- `rollup` and `compact` merge a series' small rollup chunks into large
  ones as they accumulate, size-tiered, so a bucket is rewritten a few times
  over its life; the merged chunks read exactly as the pieces did.
- Compaction merges a series' small compressed chunks the same way: smallest
  first, a chunk joining a run only while it is no larger than what the run
  holds, and a run of four or more, or of at least half the target, merged.
  A series written a few points a flush and compressed once a sweep therefore
  stays a handful of chunks, and a large chunk is never rewritten for a small
  arrival. A series not written in the last hour has ended, as a process's
  does, and a run of two of its chunks is merged, so what it leaves is one.
- `prune-after:<unix-seconds>` removes whole raw and rollup chunks whose
  coverage *begins* after the explicit cutoff, across every persisted tier.
  This is the repair path for samples stored under a mistaken timestamp unit
  (for example milliseconds in a seconds table): they land far in the future,
  never match a query, and are newer than every retention cutoff, so retention
  can never remove them. Block-granular, so a chunk straddling the cutoff is
  retained. Returns `1` through `last_insert_rowid()` while more rollup chunks
  remain to sweep; repeat until it returns `0`.

The authoritative per-series flush threshold is 4,096 points. A successful
command participates in the surrounding SQLite transaction; rollback restores
the prior live and durable state.

### `timeless_logs`

```sql
CREATE VIRTUAL TABLE logs USING timeless_logs(
  index_keys='service,path,status',
  retention='7d',
  message_index='trigram',
  timestamp_unit='us'
);
```

Fixed columns are `ts INTEGER`, `level TEXT`, `message TEXT`, and
`metadata TEXT`. Every `index_keys` entry becomes a hidden TEXT projection and
equality input. Hidden `message_contains TEXT` performs exact
case-insensitive substring filtering; hidden `max_work_entries INTEGER`
applies a positive inclusive pre-decode work cap. The final hidden command
column is named after the table.

SQLite itself folds two different literal or bound equalities on the one
column (`message_contains = 'a' AND message_contains = 'b'`) to false before
the table sees them, so require a second needle with `message LIKE '%b%'`
instead. `message_contains IN (...)`, and an `OR` of equalities on that one
column, which SQLite rewrites to `IN`, return each row containing any of the
needles once. That takes SQLite 3.38 or newer (libSQL included); an older
host returns a row once per needle it contains, so there use an `OR` of
`message LIKE` patterns.

Values follow SQLite's column affinities: `ts` accepts an integer, integral
text, or an integral REAL (`'103'`, `104.0`); `level`, `message`, and index-key
columns accept TEXT or INTEGER, an INTEGER standing for its digits, so
`status = 200` matches a stored `"200"` or `200`. `level = 'warn'` matches
`warning` rows, as the TVFs and LogsQL do. An index-key column holds the
value's text projection: a JSON string's text, any other value's JSON
(`200`, `true`, `null`, `{"a":1}`), so `200` and `"200"` read alike and JSON
`null` reads as the text `'null'`, not SQL NULL. Use
`json_extract(metadata, '$.key')` or `json_type(...)` for typed tests. Index-key and `level` equalities are pushed
down only under the BINARY collation; under another one (`COLLATE NOCASE`)
SQLite filters every row itself. A row's `rowid` is a hash of the fields the
statement reads, stable within the statement (SQLite uses it to merge the
branches of an `OR` across columns); it is not a durable row identity.

Creation arguments:

- `index_keys=a,b,...`: metadata keys to index and expose as hidden columns;
  the empty string means none. `tg` (the trigram index's namespace) and keys
  containing `:` are refused here and by `reindex:`.
- `retention=<n>[s|m|h|d]`: data-time retention in the persisted timestamp
  unit. The window is measured back from the newest stored timestamp, but
  never from more than a day past the wall clock, so a stray far-future row
  cannot push every cutoff past the real data; that row, and the block it
  was flushed in, outlive retention instead.
- `message_index=none|trigram`: optional conservative trigram block pruning.
  `message LIKE` prunes only for an ASCII pattern on a connection that uses
  SQLite's built-in LIKE; under ICU or an application-defined LIKE function,
  every block stays a candidate.
- `timestamp_unit=ms|us`: persisted row and batch timestamp unit; default
  `ms`.

The exact severity vocabulary is `debug`, `info`, `notice`, `warning`,
`error`, `critical`, `alert`, and `emergency`. `metadata` is canonical typed
JSON and preserves missing, null, empty, scalar, array, and nested-object
distinctions. Writes are append-only. Commands are `flush`, `optimize`,
`optimize:<positive max source entries>`, `prune:<timestamp>`,
`prune-after:<timestamp>` (delete every entry newer than the timestamp,
buffered or stored, rewriting a block that also holds older entries: the
repair for a stray far-future row, which retention never expires and which
keeps its block's real rows past retention),
`reindex:<keys>` (rewrite every block's postings against a new `index_keys`
allowlist, persist it, and reconcile owned fields/services companions atomically;
blocks flushed afterwards on any session are indexed under the new list, and
a rollback restores the old one; reconnect existing sessions to load the new
hidden-column layout), `retention:<n>[s|m|h|d]` (persist a
new retention window and apply it to the live engine; enforcement happens at
the next flush/optimize boundary), and `message_index:<none|trigram>`
(persist the trigram opt-in or opt-out; `none` drops every `tg:` posting
immediately, `trigram` takes effect for new blocks at the next connect and
backfills existing blocks via `reindex:<keys>`). The default path needs no
command: a store without the trigram opt-in sheds any `tg:` postings at its
first optimize. A bounded optimize may finish one merge
cohort beyond the requested entry budget so it always makes progress. The
authoritative ingest buffer is 8,192 entries.

### `timeless_traces`

```sql
CREATE VIRTUAL TABLE traces USING timeless_traces(
  retention='72h',
  attribute_indexes='[
    {"scope":"span","path":"/http.method"},
    {"scope":"resource","path":"/deployment.environment"}
  ]'
);
```

Columns are `trace_id BLOB`, `span_id BLOB`, `parent_span_id BLOB`,
`name TEXT`, `service TEXT`, `kind TEXT`, `status TEXT`, `start_ts INTEGER`,
`duration_ns INTEGER`, `attributes TEXT`, `status_description TEXT`,
`events TEXT`, `resource TEXT`, `instrumentation_scope TEXT`, `links TEXT`,
`trace_state TEXT`, `trace_flags INTEGER`, `dropped_attributes_count INTEGER`,
`dropped_events_count INTEGER`, `dropped_links_count INTEGER`,
`resource_schema_url TEXT`, `scope_schema_url TEXT`,
`resource_dropped_attributes_count INTEGER`,
`scope_dropped_attributes_count INTEGER`, hidden query input
`attribute_filter TEXT`, and the hidden command column named after the table.

Trace/span/parent IDs accept packed 16/8/8-byte BLOBs or 32/16/16-digit hex
TEXT and are returned as BLOBs. An all-zero parent means no parent. `kind` is
`internal|server|client|producer|consumer`; `status` is
`unset|ok|error`. `start_ts` and `duration_ns` use nanoseconds. `name` and
`service` are at most 65,535 bytes; a longer one fails the INSERT.
Values follow SQLite's column affinities on insert and in filters: `start_ts`,
`duration_ns`, `trace_flags` and the counts accept an integer, integral text,
or an integral REAL (`'1000'`, `1000.0`); the text columns accept TEXT or
INTEGER, an INTEGER standing for its digits (`service = 200` matches `'200'`).
A REAL bound compares numerically (`start_ts > 1500.5`), and text equalities
under a collation other than BINARY are evaluated by SQLite.
`attributes`, `resource`, and `instrumentation_scope` are typed JSON objects;
`events` and `links` are typed JSON arrays. `trace_flags` and all dropped-value
counts are lossless unsigned 32-bit values represented as non-negative SQLite
INTEGERs. On row insert, `NULL` for any of these six columns stores `0`:
0 is the OTel default, so a missing value and an explicit `0` are
contractually identical (batch blobs always carry explicit `u32`s).
Legacy rows default links to `[]`, strings to empty, and counts/flags
to `0`. Service identity uses the stored
`service.name` precedence documented in the [user guide](GUIDE.md#6-storing-traces).

Creation arguments:

- `retention=<n>[s|m|h|d]`: data-time retention in nanoseconds; a bare
  integer is interpreted as nanoseconds. As for logs, the window is measured
  from the newest stored timestamp but never from more than a day past the
  wall clock.
- `attribute_indexes=<JSON array>`: immutable allowlist of zero through eight
  unique fields. Each element has exactly `scope` (`span`, `resource`, or
  `scope`) and `path` (a non-empty RFC 6901 JSON Pointer no longer than 256
  UTF-8 bytes). Events and links are not valid scopes.

Writes are append-only. `attribute_filter` is query-only and an attempt to
insert it fails explicitly. Commands are `flush`, `optimize`,
`optimize:<positive max source spans>`, `prune:<epoch-nanoseconds>`,
`prune-after:<epoch-nanoseconds>` (delete every span starting after it,
buffered or stored, rewriting a block that also holds older spans: the repair
for a stray far-future span),
`retention:<n>[s|m|h|d]` (records a new retention window for the whole table
and applies it to the live engine at once; enforcement happens at the next
flush/optimize boundary — the same boundary the CREATE-time window uses).
The authoritative ingest buffer flushes at 8,192 spans or 32 MiB of span
data, whichever comes first.
Flush and optimize persist exact duration extrema per block. Inclusive
`duration_ns` lower/upper predicates use those extrema to reject a block only
when it cannot contain a match; exact filtering still occurs per span. Older
blocks with unknown extrema remain readable and decode conservatively. A
normal `optimize` computes the missing metadata in bounded block-sized work,
updates only the metadata, and preserves payload/index bytes. The positive
entry budget also bounds this backfill and always permits one block when it
is the first maintenance unit.

### Bounded typed attribute equality

For an allowlisted field, bind one JSON object to the hidden
`attribute_filter` input:

```sql
SELECT lower(hex(trace_id)), lower(hex(span_id)), start_ts
  FROM traces
 WHERE start_ts >= :start_ns
   AND start_ts <= :stop_ns
   AND attribute_filter = :filter_json
 ORDER BY start_ts, span_id;
```

For a span string predicate, `:filter_json` is, for example,
`{"scope":"span","path":"/http.method","value":"GET"}`. The value must
be one JSON scalar: null, boolean, string, or number. Arrays, objects,
malformed JSON, unknown keys, and fields absent from `attribute_indexes` fail
explicitly. Missing, JSON null, empty string, string `"1"`, integer `1`, real
`1.0`, and boolean `true` remain distinct. Stored arrays and objects never
match this equality primitive.

To require several attributes, bind a JSON array of filter objects; a span
must match every one:
`[{"scope":"span","path":"/http.method","value":"GET"},{"scope":"span","path":"/http.status_code","value":200}]`.
A query with two `attribute_filter` equalities is refused: SQLite folds them
into a comparison of the two literals before the table could intersect them.

The table evaluates `attribute_filter` itself; SQLite cannot. AND it with the
scan's other filters, or OR it only with constraints the table indexes
(`start_ts`, `duration_ns`, `service`, `name`, `kind`, `status`, `trace_id`).
A query that would make SQLite compare it, such as an OR with `name LIKE`, fails
with an error instead of returning no rows for that branch.

Every persisted block has one fixed 4,096-byte probabilistic negative filter
per configured field. A negative result skips that block; every survivor is
decoded and rechecked exactly, so collisions can cost work but cannot change
rows. Metadata reads use fixed 256-block chunks. A missing legacy filter row
falls back to exact decode; a bad version, size, or checksum fails closed.
Buffer rows are checked exactly. Flush, optimize, retention, rollback, and
reopen publish or remove filter rows with their payload blocks.

The configuration is a table data property and cannot be changed through
replayed `CREATE` arguments. Create a side-by-side table and copy through the
public row or batch surface when a different allowlist is required; do not
edit shadow tables.

Direct users who do not configure an index can express the same scalar-row
predicate with SQLite JSON1. Here `:json1_path` uses SQLite JSON-path syntax,
`:json_type` is one of `null|true|false|integer|real|text`, and
`:scalar_json` is an encoded JSON scalar such as `"GET"`, `1`, `1.0`, or
`null`:

```sql
SELECT lower(hex(trace_id)), lower(hex(span_id)), start_ts
  FROM traces
 WHERE start_ts >= :start_ns
   AND start_ts <= :stop_ns
   AND json_type(attributes, :json1_path) = :json_type
   AND attributes -> :json1_path = json(:scalar_json)
 ORDER BY start_ts, span_id;
```

That is the exact public control, but JSON1 cannot reject blocks before the
public attributes column is decoded. Use JSON1 for existence, containers,
non-equality comparisons, and unconfigured fields. Use `attribute_filter`
only when the measured reduction in decoded blocks justifies its fixed
write/storage cost. Trace quantifiers, structural relationships, event/link
predicates, and TraceQL parsing remain higher-order Rust-library work.

### Retained trace summaries

The extension does not claim to know when an OTLP trace is complete. OTLP
exports spans without a finalization marker or retry identity, and the
append-only table intentionally preserves repeated `(trace_id, span_id)`
rows. Use ordinary SQL when a summary of the currently retained rows is
useful. This parameterized recipe benefits from the existing trace-ID block
index and uses no private shadow table:

```sql
-- ?1 is a packed 16-byte trace_id (use unhex(?) when starting from hex text).
WITH retained AS (
  SELECT span_id, parent_span_id, name, service, status, start_ts, duration_ns,
         CASE
           WHEN duration_ns >= 0
            AND start_ts <= 9223372036854775807 - duration_ns
           THEN start_ts + duration_ns
         END AS valid_end_ts
    FROM traces
   WHERE trace_id = ?1
)
SELECT count(*) AS span_rows,
       count(DISTINCT span_id) AS distinct_span_ids,
       count(*) FILTER (WHERE status = 'error') AS error_rows,
       min(start_ts) AS start_ts,
       max(valid_end_ts) AS end_ts,
       CASE
         WHEN count(*) = 0
           OR count(*) FILTER (WHERE valid_end_ts IS NULL) <> 0 THEN NULL
         WHEN min(start_ts) >= 0 THEN max(valid_end_ts) - min(start_ts)
         WHEN max(valid_end_ts) <= 9223372036854775807 + min(start_ts)
           THEN max(valid_end_ts) - min(start_ts)
       END AS duration_ns,
       count(*) FILTER (WHERE valid_end_ts IS NULL) AS invalid_end_rows,
       count(*) FILTER (WHERE parent_span_id IS NULL) AS root_rows,
       CASE WHEN count(*) FILTER (WHERE parent_span_id IS NULL) = 1
         THEN lower(hex(min(span_id) FILTER (WHERE parent_span_id IS NULL)))
       END AS root_span_id,
       CASE WHEN count(*) FILTER (WHERE parent_span_id IS NULL) = 1
         THEN min(name) FILTER (WHERE parent_span_id IS NULL)
       END AS root_name,
       CASE WHEN count(*) FILTER (WHERE parent_span_id IS NULL) = 1
         THEN min(service) FILTER (WHERE parent_span_id IS NULL)
       END AS root_service,
       CASE count(*) FILTER (WHERE parent_span_id IS NULL)
         WHEN 0 THEN 'missing'
         WHEN 1 THEN 'unique'
         ELSE 'ambiguous'
       END AS root_state,
       count(DISTINCT service) AS service_count,
       'unknown' AS completeness
  FROM retained;
```

`span_rows` and `error_rows` count retained rows, including retries.
`distinct_span_ids` is an additional diagnostic and never silently replaces
the physical count. Envelope duration is `NULL` when a direct-SQL row has a
negative duration or its end/difference cannot fit in signed 64-bit storage.
The root fields are populated only for exactly one retained root row. A
distributed trace's services are a set; list them without choosing a false
scalar owner:

```sql
SELECT DISTINCT service
  FROM traces
 WHERE trace_id = ?1
 ORDER BY service;
```

For broad snapshots, group the same retained fields by `trace_id`. Timeless
does not persist that aggregate today: it cannot accelerate the established
span-filtered Jaeger search without changing its results, and exact optimize
and retention support would require a second per-block contribution index
without making completeness observable. The decision and prerequisites for a
future versioned complete-trace search are in the
[trace query matrix](2026-08-08_trace_query_matrix.md).

## Ingestion batch formats

Every integer and float word below is little-endian. Flags and reserved words
must be zero. The complete blob is length-, UTF-8-, type-, vocabulary-, and
reference-validated before any row is buffered; a malformed blob stores
nothing.

Insert a batch into the table's hidden command column. The first byte selects
the format:

| Signal and name | Version byte | Body after common header |
|---|---:|---|
| metrics `named-v0` | `0x01` | `n_series:u32`, `n_points:u32`; each series is `name_len:u32`, UTF-8 name, `labels_len:u32`, flat labels JSON; then `series_index:u32[n]`, `ts:i64[n]`, `value_bits:u64[n]`. |
| metrics `resolved-v1` | `0x02` | `n_points:u32`, then `series_id:i64[n]`, `ts:i64[n]`, `value_bits:u64[n]`. Every id must already exist in the same table. |
| logs `flat-v0` | `0x01` | `n_entries:u32`, `ts:i64[n]`, four-level byte `level:u8[n]`, then length-prefixed UTF-8 messages and flat string-only metadata JSON. Timestamps are milliseconds. |
| logs `rich-v1` | `0x02` | `n_entries:u32`, `ts:i64[n]`, then length-prefixed exact eight-level severities, messages, and canonical typed metadata JSON. Timestamps follow the table's persisted `timestamp_unit`. |
| traces `span-v0` | `0x01` | `n_spans:u32`; packed trace/span/parent ids, length-prefixed names/services, `kind:u8[n]`, `status:u8[n]`, `start_ts:i64[n]`, `duration_ns:i64[n]`, and flat attributes JSON. |
| traces `rich-span-v1` | `0x02` | The complete v0 prefix with typed attributes, followed by length-prefixed status descriptions, events arrays, resource objects, and instrumentation-scope objects. |
| traces `rich-span-v2` | `0x03` | The complete v1 prefix, followed by length-prefixed links arrays and trace states; `trace_flags:u32[n]`, span dropped-attribute/event/link counts; length-prefixed resource/scope schema URLs; and resource/scope dropped-attribute counts. Exact order and link/event JSON shape are in the [rich-span v2 contract](2026-08-08_trace_rich_span_v2_contract.md). |

The common prefix is `version:u8`, `flags:u8=0`, `reserved:u16=0`. A
length-prefixed string is `length:u32` followed by that many UTF-8 bytes.
Empty JSON payloads mean the format-specific empty object or array. Existing
version bytes remain readable; unknown versions fail explicitly.

## Metrics query modules

`R` means required; `O` means optional. `series_id` is an optional equality
constraint on row-oriented per-series modules where listed.

| Module | Output columns | Hidden inputs in positional order |
|---|---|---|
| `timeless_raw` | `series_id, labels, ts, value` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R; `series_id` O constraint. |
| `timeless_raw_batches` | `series_id, labels, points` | Same as `timeless_raw`; `series_id` O constraint. |
| `timeless_raw_frame` | `frame` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R, `max_work_points` O. |
| `timeless_aggregate` | `series_id, labels, value` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R, `agg` R; `series_id` O constraint. |
| `timeless_aggregate_frame` | `frame` | Same inputs as `timeless_aggregate`. |
| `timeless_latest` | `series_id, labels, ts, value` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R, `max_work_points` O; `series_id` O constraint. |
| `timeless_latest_frame` | `frame` | Same hidden inputs as `timeless_latest`. |
| `timeless_grid` | `labels, ts, value`; hidden `series_id` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R, `step` R, `lookback` R, `fill` O. |
| `timeless_window` | `labels, ts, value`; hidden `series_id` | `tbl` R, `metric` R, `filter` O, `start` R, `stop` R, `step` R, `window` R, `agg` R, `fill` O, `max_work_points` O. |
| `timeless_window_batches` | `series_id, labels, buckets` | Window inputs plus `max_work_points` O. |
| `timeless_rollup` | `labels, ts, value`; hidden `series_id` | `tbl` R, `metric` R, `filter` O, `resolution` R, `start` R, `stop` R, `agg` R. |
| `timeless_rollup_batches` | `series_id, labels, buckets` | `tbl` R, `metric` R, `filter` O, `resolution` R, `start` R, `stop` R. |
| `timeless_rollup_plan` | `series_id, buckets, covered_from, covered_to, late` | Same arguments as `timeless_rollup_batches`. |
| `timeless_series` | `name, labels, series_id, min_ts, max_ts, points, chunks, buffered` | `tbl` R, `metric` O, `filter` O, `max_work_points` O, `max_catalog_bytes` O. |
| `timeless_label_values` | `value` | `tbl` R, `metric` O, `key` R, `filter` O (requires `metric`). Without `metric`, values across every series; `key` `__name__` yields metric names. |
| `timeless_label_names` | `name` | `tbl` R, `metric` O. Includes `__name__`; without `metric`, across every series. |
| `timeless_stats` | `key, value` | `tbl` R. |

Raw/aggregate/latest bounds are inclusive. Empty series emit no row.
`timeless_aggregate` supports `avg|sum|min|max|count`; count is SQLite
INTEGER. `timeless_window` supports `sum|min|max|count|avg|delta|increase|rate`,
exact nearest-rank `pNN`, and `tavg:N`. These kernels are storage reductions,
not complete PromQL; language lookback, staleness, extrapolation, labels, and
result typing belong to the Rust metrics API. `timeless_window` and
`timeless_window_batches` skip a sample whose value is the Prometheus stale
marker (NaN payload `0x7ff0000000000002`, written by `StaleNaN` text ingest);
every other NaN is a value.

Grid/window `fill` is `none` (default sparse) or `null` (dense grid points for
series present on the grid). `max_work_points` must be a positive integer and
is an inclusive conservative pre-decode limit; failure returns no partial
frame. For `timeless_window` and `timeless_window_batches` it also bounds
the samples folded, counted once for every window that holds them, after
decoding and before any window is folded: a wide window on a fine step
folds each sample many times. The row forms `timeless_grid` and
`timeless_raw` take no work limit; use `timeless_window_batches` or
`timeless_raw_frame` where a bound is needed.

Latest queries count a metadata-only chunk candidate as one work point;
candidates requiring payload decoding count their stored points. The check runs before payload reads. Catalog queries count
examined series, including those rejected by label filters. An exact metric
name narrows the catalog before this accounting. `max_catalog_bytes` bounds
the total matching metric-name, label-key, and label-value UTF-8 bytes before
copying catalog metadata. These optional limits must be positive integers;
omitting them preserves the existing SQL call behavior. Their availability is
advertised in `timeless_capabilities().query_surfaces`.

## Logs and traces query modules

| Module | Output columns | Hidden inputs in positional order |
|---|---|---|
| `timeless_log_count` | `n` | `tbl` R; `filter`, `message_contains`, `start`, `stop`, `max_work_entries` O. |
| `timeless_log_values` | `value` | `tbl` R, `key` R; `filter`, `message_contains`, `start`, `stop`, `max_values`, `max_work_entries` O. |
| `timeless_log_buckets` | `bucket_ts, group_key, n` | `tbl` R, `group_by` R, `filter` O, `start` R, `stop` R, `step` R, `max_work_entries` O. |
| `timeless_log_query_stats` | eighteen INTEGER report columns | `tbl` R. Reports the last scan of `tbl` on the same connection; reading consumes the report. A scan stopped early (by `LIMIT`, or by an error elsewhere in its statement, such as a failing expression over its rows) reports the work it did; a scan that itself fails, and any later `timeless_log_count`, `timeless_log_values`, or `timeless_log_buckets` call on the table, leaves no report. |
| `timeless_trace_services` | `value` | `tbl` R. |
| `timeless_trace_operations` | `value` | `tbl` R, `service` O. |
| `timeless_trace_buckets` | `bucket_ts, service, spans, errors, dur_sum, dur_min, dur_max, dur_p50, dur_p95, dur_p99` | `tbl` R, `service_filter` O, `start` R, `stop` R, `step` R, `max_work_entries` O. |

### Public storage accounting

`timeless_stats(tbl)` is the only public interface for extension-owned
physical accounting. Signal servers and embedded applications must not query
shadow tables or reconstruct their names. Its `key, value` rows are an
additive contract: consumers select the keys they understand and tolerate new
keys. Every module also reports `module`, `retention` (native timestamp
units, NULL when unset), and `index_keys` (the persisted indexed-metadata
allowlist, comma-joined, NULL when the module has none) — the public way for
hosts to compare desired store policy against the store's persisted policy.
`index_bytes` is retained as an additive compatibility key but is `NULL` for
all three signals. Exact per-index allocation requires a complete `dbstat`
walk, so routine stats deliberately omit it. Whole-database page, freelist,
WAL, and file accounting remains available from SQLite and the signal servers.
Equality on `key` is pushed into the TVF, so capability probes such as
`WHERE key='module'` avoid constructing unrelated statistics.

Logs and traces maintain their payload, optimizer-source, and posting-list
totals transactionally in table metadata. Trace duration, trace-id, and
attribute-Bloom totals use the same counters. A database created by an older
extension is aggregated once per process and cached; its next storage mutation
persists the counters in the same host transaction.

| Signal | Public storage and maintenance keys |
|---|---|
| metrics | `series`, raw `chunks`, `rollup_chunks`, `rollup_single_bucket_chunks` (rollup chunks not yet merged), `disk_points`, `buffered_points`, `bytes_on_disk`, `index_bytes`, `ts_min`, `ts_max`, the `compaction_raw_*` / `compaction_merge_*` phase counters, `retention_series_removed`, `rollup_merge_chunks_removed`, `rollup_merge_chunks_written`, the `raw_batch_query_*` / `window_batch_query_*` work counters, and the catalog's `index_cache` (the setting, or NULL for a table that predates it), `series_on_disk` (1 when the catalog is read from disk), `series_resolve_cache_entries` and `selection_cache_entries`. |
| logs | `blocks`, `raw_blocks`, `compressed_blocks`, `block_mean_ts_span`, `block_max_ts_span`, `block_over_target_count`, `buffered_entries`, `disk_entries`, `total_entries`, `bytes_on_disk`, `raw_bytes`, `compressed_bytes`, `ingest_raw_bytes_total`, `terms`, `index_bytes`, `ts_min`, `ts_max`, `optimize_source_entries`, `optimize_source_bytes`, and the ingest/query/optimize/gate counter families. |
| traces | `blocks`, `raw_blocks`, `block_mean_ts_span`, `block_max_ts_span`, `block_over_target_count`, `buffered_spans`, `disk_spans`, `total_spans`, `bytes_on_disk`, `ingest_raw_bytes_total`, `duration_bounded_blocks`, `duration_unknown_blocks`, `attribute_index_fields`, `attribute_bloom_rows`, `attribute_bloom_bytes`, `terms`, `trace_index_rows`, `index_bytes`, `ts_min`, `ts_max`, `optimize_source_entries`, `optimize_source_bytes`, and the query/discovery/optimize/gate counter families, including `query_decoded_columns`, `query_decoded_column_bytes`, `query_materialized_values`, `query_materialized_rich_values`, and `optimize_duration_backfill_{blocks,entries,input_bytes,total_ns}`. |

For metrics, `buffered_points` and the `buffered` column of `timeless_series`
are 0 except to a connection reading inside its own open transaction, and
then only until that read stores them: what a transaction has written and
not yet stored is not another connection's to see. `series_on_disk` and
`chunks_on_disk` are always 1, kept for hosts that read them when a table
could hold its indexes in memory.

`bytes_on_disk` and `bytes_per_point` are payload only: the encoded chunk or
block bytes. No index is part of them, in any signal: not the metrics label
index, not posting lists, trace-id rows or Bloom filters. An index growing
never changes a compression figure; index size is reported separately.

Both `timeless_logs` and `timeless_traces` accept `auto_optimize='off'` (or a
positive flush count) at CREATE, and the runtime command
`auto_optimize:<off|n>`; either persists to `_meta` and survives reconnects.
It controls the FLUSH-PATH compaction pass only — the one that rides an
ingesting statement inside the host's write transaction. Hosts that schedule
`optimize:<max_entries>` themselves should turn it off rather than compact the
same backlog twice; hosts that only ever send `flush` should leave it on,
since it is what keeps their raw blocks from accumulating forever. The default
is unchanged, so a store created before this argument existed keeps the
behaviour it has always had.

The logs merge planner additionally refuses, in an OPEN window, any
compressed merge that would widen a block far past the span its sources
actually cover (it pairs blocks by size, which is blind to time). Closed
windows still coalesce unconditionally, so stragglers are deferred rather
than stranded.

The logs/traces `block_mean_ts_span` / `block_max_ts_span` report block WIDTH
in the table's timestamp unit, and `block_over_target_count` counts blocks
holding more than the merge target. Block pruning is by ts range, so block
width — not block count — decides how many blocks a range query must decode.
Compaction that merges blocks which are adjacent but not contiguous in time
produces a block spanning the union of its sources; repeated, that widens
spans and degrades pruning while block count, bytes, and entry counts all
still look healthy. A rising `block_over_target_count` means the
compressed-merge path is re-merging already-compressed blocks.

The logs/traces `ingest_raw_bytes_total` is the persistent lifetime total of
logical row bytes made durable by flushes — ts + level + message + metadata
per entry, 50 fixed bytes plus every string field per span — the
definition-exact raw side of a compression ratio; optimize, merges,
retention, and rollback-then-reopen never move it.

The logs/traces `optimize_source_*` values use the extension's current raw-or-
undersized source predicate and authoritative 8,192-entry/span merge target.
They are a current size sample for bounded maintenance planning, not a promise
that one optimize command rewrites exactly that many rows. Index allocation
and optimizer-source totals remain correct after flush, optimize, transaction
rollback, and reopen because they are derived inside the extension from the
calling connection's visible state.
`duration_bounded_blocks + duration_unknown_blocks = blocks`. Backfill work
counters describe completed decode/update attempts; the visible coverage rows
remain the authoritative transactional state if a surrounding transaction is
rolled back.

Trace projection counters are cumulative per process. `query_decoded_columns`
counts physical column-decoder invocations and `query_decoded_column_bytes`
counts their stored column bytes. `query_materialized_values` counts values
owned by predicate or result vectors; `query_materialized_rich_values` is the
subset from attributes, status description, events, resource,
instrumentation scope, and the rich-span-v2 fidelity group. The conservative legacy/raw fallback charges every
physical column and the complete block bytes because it intentionally uses the
full decoder. Take before/after snapshots only for isolated diagnostics; these
global counters are not request-local under concurrent readers.

Log `filter` is a flat JSON object: `level` selects severity and other string
members are indexed metadata equality predicates. `message_contains` is the
same exact predicate as the base table. Missing count/value bounds mean the
full integer range. A positive `max_work_entries` is charged before a
candidate block decodes and fails without partial rows. `max_values` bounds
retained distinct strings.

`timeless_log_query_stats` exposes `query_total_ns`, `query_snapshot_ns`,
`query_materialize_ns`, `snapshot_payload_bytes`, `payload_bytes_read`,
`candidate_blocks`, `processed_blocks`, `blocks_skipped_by_bound`,
`buffered_entries_processed`, `decoded_entries`, `processed_entries`,
`matched_entries`, `returned_entries`, `values_read`, `timestamps_read`, and
`stable_location_snapshot`. A new, failed, cancelled, or partially consumed
scan cannot expose a stale report.

Bucket intervals are `[bucket_ts,bucket_ts+step)`, aligned to `start`.
Percentiles in `timeless_trace_buckets` are exact nearest-rank durations. They
hold every matching span's duration until the query ends, so memory follows
the matching spans; `max_work_entries` refuses, before any block is decoded, a
query whose candidate blocks and buffered spans hold more spans than that. At
most 1,000,000 `(bucket_ts, service)` groups are returned: a sparse range is
fine however many buckets its grid has, and a query that would produce more
groups fails. `start > stop` returns no rows.
Its `service_filter` NULL (or omitted) covers every service; `''` selects
spans whose service is empty, as `service = ''` does on the table.

## Packed query-result formats

Packed query blobs are transport results, never on-disk shadow formats. A
decoder must reject unknown magic/version, nonzero reserved bits, impossible
counts, trailing bytes, and noncanonical validity padding. Do not guess a
future layout.

| Surface | Format | Contract |
|---|---|---|
| `timeless_raw_batches.points` | `raw-series-v0` (legacy, no magic) | `count:u32`, `timestamp:i64[count]`, `value_bits:u64[count]`. Use only when the selected SQL module is known; prefer `TRF1` for a self-identifying wide result. |
| `timeless_raw_frame.frame` | `TRF1` | magic, `series_count:u32`, `total_points:u64`, series ids, per-series counts, timestamps, and value bits. |
| `timeless_window_batches.buckets` | `TWB1` | magic, `count:u32`, timestamps, low-bit-first validity bitmap, value bits. |
| `timeless_rollup_batches.buckets` | `TRB1` | magic, `count:u32`, then bucket timestamp, exact count, avg/sum/min/max bits, last timestamp, and last-value bits. |
| `timeless_aggregate_frame.frame` | `TAF1` | magic, aggregate kind, zero flags/reserved, count, series ids, validity bitmap, and typed value words. |
| `timeless_latest_frame.frame` | `TLF1` | magic, count, series ids, timestamps, validity bitmap, and value bits. |

Exact byte layouts and copyable SQL live in the
[query cookbook](QUERIES.md#packed-window-batches). Strict public Rust
decoders for `TAF1` and `TLF1` are
`timeless_ext::query_frame::decode_aggregate_frame` and
`decode_latest_frame`. Row-oriented TVFs remain the portability floor.

## Transactions, durability, and concurrency

**Metrics.** Points are stored when their transaction commits, a chunk for
each series it wrote to, and are then durable to whatever the host's journal
and synchronous policy make a commit. Inside an open transaction they are
held in memory until one of: the commit; a savepoint (which SQLite also
opens for a statement that inserts more than one row); a read of the table
by the same connection; a maintenance command; 4,096 points for one series;
or 256 MiB buffered in all. Any of those stores what is buffered, in the
transaction, so a transaction reads its own writes from rows like everything
else. Rollback, of the transaction or to a savepoint, undoes the rows and
drops what was still buffered. `last_insert_rowid()` is left as the
statement set it.

A read on another connection takes no lock in the engine and waits for no
writer: it reads its own connection's snapshot, as it would an ordinary
table. It sees a transaction when it has committed and not before, and
`timeless_stats` reports what is stored as that connection sees it. Under
SQLite's WAL journal a reader and the writer do not block each other; with
a rollback journal SQLite's own locking applies. A connection that wrote
points and then set `PRAGMA query_only` cannot store them before it reads,
and its read fails saying so.

Because a chunk is written per series per transaction, a host that commits
one point at a time writes one chunk a point until compaction merges them.
Group writes into transactions: a scrape, a poll, a batch.

**Logs and traces.** Inserted rows go to a buffer in the process-owned
engine, up to 8,192 rows or spans per table (traces also flush at 32 MiB),
and queries through that engine see them at once. **COMMIT does not store
them**: a committed row that has not been flushed lives only in process
memory, and a crash loses it. The durability point is `flush`
(`INSERT INTO t(t) VALUES ('flush')`), a full buffer, or the logs/traces
server's periodic flush, and then only once the transaction containing the
flush commits, under the host's journal and synchronous policy. Flush before
committing whatever must survive a crash.

A clean close also flushes, best effort. When the last connection in the
process that uses a logs or traces table closes with no transaction open,
the table flushes its buffer in a transaction of its own before the engine
is freed. The flush is skipped, and the buffer lost, when:
- a transaction is still open at close (it rolls back);
- the database's schema changed since the connection last read or wrote
  the table (another connection's DDL): flushing could make SQLite reload the
  schema in the middle of closing; reading the table again before closing
  re-enables it;
- the flush fails (a busy or read-only database, `SQLITE_DBCONFIG_DEFENSIVE`,
  which makes shadow tables read-only outside a statement).

A connection that used a table keeps its engine until it closes, so another
connection's DDL no longer drops the buffer when SQLite reconnects the
table. This differs from metrics, which
stores points at commit. Rollback restores
buffers, blocks, terms, trace indexes, and maintenance swaps. A reader that
would observe another connection's transaction-private locations receives a
retryable busy-style error instead of inconsistent rows. Queries merge
committed blocks with the caller's visible buffer.

Connections in one process that open the same database file, attached schema,
table, and durable instance id share one engine. Writers are serialized by a
five-second bounded owner gate.

Backup and replication operate on the containing SQLite/libSQL database, not
on individual shadow tables. Use SQLite's online backup API or a coordinated
WAL checkpoint; do not copy only the visible virtual-table rows and do not
selectively omit shadow tables. Retention never deletes the legacy/source file
or any external backup.

## Errors and compatibility rules

- Unknown creation arguments, commands, severities, kinds, statuses, batch
  versions, flags, and malformed JSON fail explicitly.
- `DELETE` and ordinary `UPDATE` fail because telemetry tables are
  append-only.
- Optional limits must be positive integers when supplied; a rejected limit
  produces no partial result.
- Additive SQL modules, hidden inputs, capability members, stats keys, and
  versioned frame formats may appear in compatible releases.
- Existing batch bytes and frame magics retain their meaning. A new
  incompatible storage encoding requires a new readable version and an
  advertised capability; it does not repurpose an existing version.
- Shadow schemas and physical block codecs may evolve additively. They are not
  an application API and must never be queried by a signal server.

Every SQL recipe linked from the feature matrices is executable in
[the SQL-equivalence cookbook](QUERY_SQL_EQUIVALENTS.md), and the real
extension runs all of them in `tests/cli.sh` section 45.
