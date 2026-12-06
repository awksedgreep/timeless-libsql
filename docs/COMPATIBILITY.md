# Compatibility statement

This document defines what `timeless-libsql` means by compatible. It covers
the loadable SQLite/libSQL extension, the separately packaged `dbhealth`
extension, the three Rust signal servers, public SQL/batch/frame contracts,
and databases containing Timeless virtual tables. Language parity is defined
separately by the [query feature maps](QUERY_FEATURES.md).

## Current contract generations

This marked inventory is checked against both Cargo workspaces and the Rust
constants that enforce the handshake.

<!-- public-compatibility-versions:start -->

| Contract key | Current value | Meaning |
|---|---:|---|
| `extension_workspace` | `0.15.0` | Current extension/core/dbhealth source line. |
| `server_workspace` | `0.15.0` | Current metrics/logs/traces server source line. |
| `extension_data_abi` | `1` | Stored/public telemetry data compatibility generation. |
| `sql_surface_version` | `1` | Advertised public SQL inventory generation. |
| `extension_minimum_server` | `0.15.0` | Oldest server accepted by the current extension document. |
| `server_data_schema` | `1` | Additive `_timeless_schema_migrations` ledger generation. |
| `server_required_data_abi` | `1` | Data ABI required by all current signal servers. |
| `server_minimum_extension` | `0.15.0` | Oldest extension semantic version considered by current servers. |

<!-- public-compatibility-versions:end -->

The capability document, not the semantic version alone, decides whether two
artifacts can run together. A server requires all of the following before it
creates/connects a signal virtual table or binds a listener:

1. `timeless_capabilities()` exists and decodes.
2. `data_abi` is exactly 1.
3. The extension semantic version is at least the server floor.
4. The server semantic version is at least the extension floor.
5. The required signal and batch generation are advertised.
6. Every public query work guard needed by that server exists.
7. The database schema ledger is not newer and has the expected data ABI.

Unknown/additive capability object members and array entries must be
tolerated. Missing required members fail closed.

## Version policy

The project is pre-1.0. A minor version selects a public compatibility line;
a patch version fixes behavior without intentionally removing a documented
surface. Extension and Rust server workspaces advance together whenever their
minimum pairing changes. The changelog calls a source version “unreleased”
until a matching tag is reachable from `main`. A tag and Cargo metadata prove
source identity, not that a complete native artifact set was published. The
[artifact guide](ARTIFACTS.md) records that separate status.

These independent versions must not be conflated:

- Cargo semantic version identifies source/artifacts.
- `data_abi` identifies persisted/public data compatibility.
- `sql_surface_version` identifies the advertised inventory schema.
- each batch and packed frame carries—or, for `raw-series-v0`, externally
  receives—its own format generation.
- the server data-schema ledger identifies additive server-owned metadata,
  not a private replacement storage engine.
- PromQL/MetricsQL/LogsQL matrix rows identify language compatibility.

### Behavior changes on the 0.7 line

- Signal server binaries start with authentication **disabled** unless
  `TIMELESS_AUTH_MODE=required` is set explicitly. A binary upgraded across
  this boundary stops requiring auth unless that variable is set; see the
  [upgrade guide](UPGRADE.md) warning. Deployments that set the mode
  explicitly (either value) are unaffected.

### Behavior changes on the 0.8 line

- `POST /api/v1/flush` is the only flush route on every signal server;
  `GET` returns `405`. The admin key (`TIMELESS_ADMIN_KEY`) is accepted
  only via the `x-timeless-admin-key` header; query-string keys fail
  closed. Metrics ingest reports insert failures to the ingesting
  caller directly. See the [changelog](../CHANGELOG.md) for the full
  list and the [server API reference](SERVER_API_REFERENCE.md) for the
  updated routes.

### Behavior changes on the 0.9 line

- A metrics point is stored when its transaction commits; nothing committed
  waits in a buffer, and `flush_interval` no longer times a flush.
- The metrics catalog and chunk index are read from the database for every
  table. `index_cache='unbounded'` no longer holds them in memory; the
  first writable open of a table that 0.8 did builds its indexes.
- A metrics read on another connection is not refused while a write
  transaction is open; it reads what is committed.

The data ABI is unchanged: a 0.9 database is read and written by 0.8.12 to
0.8.17, and the reverse. See the [upgrade
guide](UPGRADE.md#metrics-storage-contract-change-in-090).

### Behavior changes on the 0.10 line

- A body sent twice is kept once: a duplicate timestamp is kept once with
  the last write winning, in range, batch, prefix, latest, window, aggregate
  and compaction paths alike, and in the chunks themselves. Previously the
  first point won, so a resent body double-counted.
- An instant selector charges one point per series against
  `max_work_points`, not every point in the lookback. The storage bound
  still bounds what is decoded to find the answer.
- `POST /api/v1/import/prometheus` answers 200 with
  `{"points":N,"errors":M}` whenever the body carries lines it could not
  read; a body fully read keeps the 204 contract.
- New commands and routes are additive: the `delete-scope` command and
  `POST /api/v1/admin/delete` (maintenance, metrics only), the
  `after_series_id` keyset cursor on both series-discovery routes, the
  `retention` command for metrics and traces, and the stale marker over
  text import. Logs and traces do not take a scoped delete — their records
  age out via retention or are truncated outright.
- The scrape report reports the stored point count as `samples_scraped`,
  not an estimated line count.

The data ABI is unchanged: 0.10 servers and extensions both read and
write a 0.9 database and vice versa, but the handshake refuses a mixed
0.10/0.9 pairing — use the matching server and extension, as always; the
0.10 servers and extension refuse 0.9 partners. See the [upgrade
guide](UPGRADE.md).

### Behavior changes on the 0.11 line

- Native metrics `query_range` may answer from a configured, populated
  rollup tier when `range_source` is `auto` (the default);
  `range_source=raw` keeps the raw-only behavior. 0.11.0 named these
  controls `source` and `resolution`; from 0.11.1 those are label
  matchers again. Tiered and inferred responses report `source` and
  `effective_step`; tiered ones also report `resolution` and `coverage`.
- Without a `step`, the route infers one (at least 60 seconds, about 1,000
  points per series) instead of using 60 seconds, and aligns the output
  grid to Unix-epoch multiples of that step, so the first timestamp may
  precede `start`. An explicit `step` is exact and anchored to `start`.
- An invalid `step`, a result over a query limit, and an explicit
  `range_source=rollup` over a window a late raw write made stale are client
  errors with no partial result; a default request over such a window is
  answered from raw samples.

The data ABI is unchanged: 0.11 servers and extensions both read and
write a 0.10 database and vice versa, but the handshake refuses a mixed
0.11/0.10 pairing — use the matching server and extension, as always. See
the [upgrade guide](UPGRADE.md).

### Behavior changes on the 0.12 line

- Traces tables store whole traces per block, traces with an error span in
  blocks of their own, parents as in-block references (block generation 4),
  and a trace index keyed by the last 8 bytes of each trace id. A traces
  table written by an older extension refuses to open until
  `timeless_upgrade` remaps it; the 0.12 traces server does this at startup.
- Queries return the same rows. Rows of a query without `ORDER BY` can come
  back in a different order.

The data ABI is unchanged, but the remap is one-way: an older extension
cannot open a remapped traces table. The handshake refuses a mixed
0.12/0.11 pairing. See the
[upgrade guide](UPGRADE.md#trace-layout-remap-in-0120).

### Behavior changes on the 0.15 line

- Metrics chunks whose timestamps keep one step but for a few odd ones (a
  missed scrape, a restart, a scrape that crossed a second boundary) store
  the step and only the odd steps, instead of a pco stream. Older chunks
  stay readable and move to the new form only as compaction rewrites them.
- Queries return the same rows.

The data ABI is unchanged, but the change is one-way: a 0.14 or older
extension cannot decode a chunk the 0.15 extension has written. The
handshake refuses a mixed 0.15/0.14 pairing. See the
[upgrade guide](UPGRADE.md#metrics-timestamp-exceptions-in-0150).

### Behavior changes on the 0.14 line

- Metrics chunks written by the 0.14 extension use a new payload encoding:
  timestamps on a fixed step are stored as their first value and step, and
  values that are all exact decimals as integers. Older chunks stay
  readable and move to the new encoding only as compaction rewrites them;
  nothing is remapped.
- Queries return the same rows.

The data ABI is unchanged, but the change is one-way: a 0.13 or older
extension cannot decode a chunk the 0.14 extension has written. The
handshake refuses a mixed 0.14/0.13 pairing. See the
[upgrade guide](UPGRADE.md#metrics-chunk-encoding-in-0140).

### Behavior changes on the 0.13 line

- Logs and traces blocks written by the 0.13 extension store dictionary
  string codes 1, 2 or 4 bytes wide instead of 8-byte run/code pairs, and
  shredded metadata or attribute columns omit the presence bitmap of a key
  every entry has. Older blocks stay readable and are rewritten in the new
  encodings only as flush and optimize rewrite them; nothing is remapped.
- Queries return the same rows.

The data ABI is unchanged, but the change is one-way: a 0.12 or older
extension cannot decode a block the 0.13 extension has written. The
handshake refuses a mixed 0.13/0.12 pairing. See the
[upgrade guide](UPGRADE.md#block-encodings-in-0130).

## Supported artifact pairings

| Extension | Rust server | Verdict | Reason |
|---|---|---|---|
| current `0.15.x` | matching current `0.15.x` | supported when the full capability preflight passes | Both sides require data ABI 1 and the same release floor. |
| tagged `0.4.x`–`0.14.x` | current `0.15.x` server | unsupported | The current servers declare a `0.15.0` extension floor: an older extension cannot decode a metrics chunk the 0.15 extension has written. |
| `0.15.x` | tagged `0.3.x`–`0.14.x` server | unsupported | The current extension declares a `0.15.0` server floor; an older server cannot prove it understands the current API/resource contract. |
| tagged `0.4.x`–`0.13.x` | `0.14.x` server | unsupported | The 0.14 servers declare a `0.14.0` extension floor: an older extension cannot decode a metrics chunk the 0.14 extension has written. |
| `0.14.x` | tagged `0.3.x`–`0.13.x` server | unsupported | The 0.14 extension declares a `0.14.0` server floor; an older server cannot prove it understands the current API/resource contract. |
| tagged `0.4.x`–`0.12.x` | `0.13.x` server | unsupported | The 0.13 servers declare a `0.13.0` extension floor: an older extension cannot decode a block the 0.13 extension has written. |
| `0.13.x` | tagged `0.3.x`–`0.12.x` server | unsupported | The 0.13 extension declares a `0.13.0` server floor; an older server cannot prove it understands the current API/resource contract. |
| tagged `0.4.x`–`0.11.x` | `0.12.x` server | unsupported | The 0.12 servers declare a `0.12.0` extension floor: an older extension cannot open a traces table the 0.12 extension has remapped. |
| `0.12.x` | tagged `0.3.x`–`0.11.x` server | unsupported | The 0.12 extension declares a `0.12.0` server floor; an older server cannot prove it understands the current API/resource contract. |
| `0.11.10` or older | `0.11.11` server | supported | The 0.11.11 extension fix is absent: table-valued functions take up to 7 µs longer per call to resolve their table. The server does not depend on it. |
| `0.11.10` or `0.11.11` | `0.11.9` or older server | supported after `timeless_upgrade` | A logs or traces table from an older extension refuses to open until its block-size table exists. A 0.11.10 server adds it at startup, but an older server does not: run `SELECT timeless_upgrade('logs')` and `SELECT timeless_upgrade('traces')` on the database first (see the [upgrade guide](UPGRADE.md#block-size-table-in-01110)). |
| `0.11.9` or older | `0.11.10` server | supported | The 0.11.10 extension fixes are absent. Optimize merges are bounded by entry count only. A collated text equality or a REAL/TEXT timestamp value can return wrong rows. An `OR` across projections can repeat rows. Unlimited ordered scans hold every row. A second `attribute_filter` is silently ignored. Schema names are case-sensitive and modules are guessed from shadow tables. `timeless_trace_buckets` has a grid cap rather than `max_work_entries`. Fixed-width columns inflate to the generic cap. The server's startup `timeless_upgrade` finds nothing to add. |
| `0.11.8` or older | `0.11.9` server | supported | The 0.11.9 extension fixes are absent: a traces engine can plan writes against a span block index another engine on the same file has changed, a zero attribute filter misses `-0.0` through the bloom, empty-service spans vanish from search after flush and `timeless_trace_buckets` cannot select them, an over-65,535-byte span name or service is accepted, the span buffer flushes only by count, and a clean close discards committed, unflushed logs and traces rows. The server uses none of these: it refuses oversized names itself, and against an older extension only the span buffer's byte bound is missing. |
| `0.11.7` or older | `0.11.8` server | supported | The 0.11.8 extension fixes are absent: typed SQL values on logs filters and inserts are rejected, `level = 'warn'` returns nothing, read-gate conflicts are SQLITE_ERROR rather than SQLITE_BUSY, the query TVFs match table names case-sensitively and can return a stale query report, REAL and `ts =` bounds scan every block, LIKE pruning assumes the built-in LIKE, `message_contains IN (...)` repeats rows, an `OR` across columns of a traces or metrics table drops and repeats rows, and logs and traces lack `prune-after:`. The server uses none of these. |
| `0.11.6` or older | `0.11.7` server | supported | The 0.11.7 logs extension fixes are absent: index-key and `level` equalities under a non-BINARY collation miss rows, an `OR` across columns drops and repeats rows, a `tg` index key is accepted, long zero-padded numbers are missed in optimized blocks, an unbounded `ORDER BY` holds every row in memory, `timeless_log_buckets` holds its read permit and lacks `max_work_entries`, and a same-connection write mid-scan fails the scan. The server does not use `timeless_log_buckets.max_work_entries`. |
| `0.11.5` | `0.11.6` server | supported | 0.11.6 changes only the servers (LogsQL grouped filters, tail shutdown and auth streaming, pipe and ingest memory bounds); the 0.11.5 extension lacks nothing. |
| `0.11.4` or older | `0.11.5` server | supported | The 0.11.5 logs and traces extension fixes are absent: savepoints opened before the table's first write are not honored, one far-future row lets retention delete everything else, a rolled-back `retention:` stays in force, a batch over 2^20 rows at one level flushes an unreadable block, `reindex:` leaves the live engine on the old keys, a second writer process can leave the block index stale, and optimized `critical`/`notice` rows are bucketed under their storage level. |
| `0.11.3` or older | `0.11.4` server | supported | The 0.11.3 extension reads a regex matcher's label values within the metric even when the metric holds most of the table, which is several times slower; 0.11.2 and older read them table-wide, slower for a narrow metric beside a wide one. Results are the same. |
| `0.11.2` or older | `0.11.3` server | supported | The 0.11.3 extension fixes are absent: window percentiles and trimmed means off by one for some sizes, label regexes that escape anchoring or lack `\d`/`\w`/`\s`, empty-equality filters that miss series lacking the label, and `timeless_window` without `max_work_points`. |
| `0.11.1` or older | `0.11.2` server | supported | Window functions answered by the window kernel (`*_over_time` on an exact metric name) count Prometheus stale markers as samples, unlike the raw path; the 0.11.2 extension skips them. |
| `0.11.0` | `0.11.1` server | supported, without rollup tiers | The 0.11.1 server reads rollup tiers only through `timeless_rollup_plan`; without it, every native range is answered from raw samples and an explicit `range_source=rollup` is refused. |
| tagged `v0.3.0` | `0.7.x` | unsupported | The tag predates `timeless_capabilities()` and the release-server query guards. |
| tagged `0.4.x`–`0.10.x` | `0.11.x` server | unsupported | The 0.11 servers declare a `0.11.0` extension floor, the release line they were verified against; they also expect a metrics write to be stored at commit and a read never refused; a pre-`0.5.0` extension additionally cannot decode codec-8 blocks a later optimize may already have written. |
| `0.11.x` | tagged `0.3.x`–`0.10.x` server | unsupported | The 0.11 extension declares a `0.11.0` server floor; an old server cannot prove it understands the current API/resource contract. |
| any version with a different `data_abi` | current servers | unsupported | The server refuses before virtual-table initialization. |
| current extension with a future-schema database | current servers | unsupported/fail closed | The server does not downgrade or mutate a future ledger. |
| current extension loaded directly by SQLite/libSQL | no Timeless server; host-owned | supported | The host must negotiate capabilities and own maintenance, backup, concurrency, and limits. |
| current `timeless-ext` linked into a Rust host with only the `embedded` feature | no Timeless server; embedded host-owned | supported | The host registers every connection and owns the same maintenance, backup, concurrency, and limit duties; `entrypoints` and `embedded` are mutually exclusive build modes. |

The `minimum_*_version` fields are necessary but not sufficient. An artifact
at the numeric floor can still be rejected for a missing signal batch or
query-surface capability.

## Database and storage compatibility

The public contract is the virtual-table schema, batch formats, command
behavior, query TVFs/scalars, capability document, and versioned packed
frames. Shadow-table names, columns, and physical codecs are private. Never
copy selected shadow tables, query them from a server, or use them as a
migration API.

Within data ABI 1:

- previously published batch versions and block codecs remain readable;
- a new incompatible batch or result encoding receives a new version/magic;
- additive SQL modules, hidden inputs, capability members, stats keys, and
  frame formats are allowed;
- existing frame magics and batch version bytes never change meaning;
- metrics/logs/traces timestamp units are persisted/negotiated as documented;
- rich logs do not fabricate severities already collapsed by an older source;
- rich traces do not fabricate fields absent from an older span format; and
- trace duration extrema are additive private metadata: legacy blocks without
  a metadata row decode exactly, current writers publish both bounds atomically,
  and public optimize backfills them without changing the stored span payload;
- the 0.15 metrics timestamp form (a fixed step with exception steps) is a
  new form byte inside the 0.14 chunk encoding; every earlier form still
  decodes, and the 0.15 floors keep an older reader from meeting it;
- the 0.14 metrics chunk encoding (a form byte before each column:
  regular-step timestamps and exact-decimal values) is a new private chunk
  encoding id; every earlier chunk encoding still decodes, and the 0.14
  floors keep an older reader from meeting a chunk in the new encoding;
- the 0.13 string-column encodings (narrow dictionary codes and presence
  bytes before shredded-key bitmaps) are new private codec choices inside
  existing block codecs; every earlier encoding still decodes, and the 0.13
  floors keep an older reader from meeting a block in the new encodings;
- the 0.12 trace layout (whole-trace blocks, generation-4 parents, and the
  suffix-keyed trace index) is entered once through `timeless_upgrade`, which
  reads every older block generation and rewrites it; a table without the
  layout marker refuses to open rather than being read in the old layout;
- trace attribute equality is opt-in immutable table metadata: configured
  current writers publish fixed-size filter rows atomically, a missing legacy
  row decodes and rechecks exactly, corrupt filter metadata fails closed, and
  existing tables without an allowlist remain readable but reject the hidden
  predicate;
- transaction, rollback, flush, optimize/compact, rollup, retention, and
  authoritative batching remain extension-owned.

A pre-ledger database is server schema 0. The current writer adds only the
idempotent ledger-v1 record after extension and database preflight; readers
require that record. This ledger does not convert an external Rust block
directory. The signal-server binaries contain no private legacy block reader.
An owning higher-order product must perform any non-SQLite conversion through
the public batch/SQL interfaces before selecting the database.

## Query-language compatibility

Prometheus is the stable PromQL oracle, VictoriaMetrics is the MetricsQL
oracle, and VictoriaLogs is the LogsQL oracle at the immutable versions in
[the oracle manifest](QUERY_ORACLES.md). “Supported” means the individual
matrix row is shipped and its pinned semantic/API evidence passes. It does not
mean every feature of the upstream product.

Intentional differences—strict unknown-parameter handling, typed log values,
resource ceilings, unsupported distributed partial results, and deferred
stream/native-histogram models—are recorded per row. Unsupported syntax fails
explicitly and never delegates to Elixir, Rocket, another server, or private
storage.

## Platform and SQLite/libSQL boundary

The release-tool target inventory covers x86-64/AArch64 Linux GNU and
x86-64/AArch64 macOS. The [artifact guide](ARTIFACTS.md#current-publication-status)
records the latest published version and verified archive matrix separately
from the current source versions above.

The extension uses SQLite's loadable-extension ABI and stores ordinary SQLite
pages/WAL records. A host may use SQLite backup, libSQL replication, or sqld
around the complete database. Timeless does not claim that copying only
virtual rows or shadow-table subsets creates a compatible replica.

**Host SQLite requirement.** Supported hosts are SQLite 3.38 or newer and
current libSQL (the release gates run Homebrew SQLite 3.54 and libSQL).
Older hosts are not supported. The extension may still load in one, but
features built on newer SQLite APIs fall back or are missing: for example,
`message_contains IN (...)` needs `sqlite3_vtab_in` (3.38) to return each
row once. New work targets current releases and states its requirement here.

See the [upgrade guide](UPGRADE.md) before replacing artifacts, the
[SQL API reference](SQL_API_REFERENCE.md) for the exact public surface, and
the [embedded Rust](EMBEDDED_RUST.md), [sqld](SQLD.md), and
[artifact](ARTIFACTS.md) guides for each host boundary.
