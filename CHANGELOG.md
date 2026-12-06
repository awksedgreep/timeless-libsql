# Changelog

This file records public `timeless-libsql` extension, SQL, storage, and Rust
signal-server changes. Development-session documents are evidence, not a
substitute for this release history.

The repository follows semantic versioning while it is in the `0.x` series:
the minor component is the compatibility release line. The machine-readable
capability document remains authoritative for a particular binary pairing.
See the [compatibility statement](docs/COMPATIBILITY.md) and
[upgrade guide](docs/UPGRADE.md).

<!-- release-target: 0.15.0 -->

## [Unreleased]

## [0.15.0] — 2026-12-06

Both workspaces move to the 0.15 compatibility line with matching handshake
floors; the data ABI is unchanged.

### Changed

- Metrics storage: a chunk whose timestamps keep one step but for a few odd
  ones (a missed scrape, a restart, a scrape that crossed a second
  boundary) stores the first timestamp, the step and only the odd steps,
  instead of a pco stream. On demo data with 0.2% of scrapes missed, 74% of
  chunks fell back to pco in 0.14.0; now none do. Timestamps are 73%
  smaller (the table 5.5%), and the reads that decode them 13% to 18%
  faster, flush 20% and compaction 15%. Data without gaps or boundary
  crossings is unchanged.

### Tools

- The metrics benchmarks (`bench`, `bench-cardinality`, `t2micro`) and
  demogen write metrics timestamps in epoch seconds, the unit the metrics
  server stores; the benchmarks generate Prometheus-like scrape times.
  `BENCH_TS_UNIT=ms` runs a benchmark in milliseconds. demogen's
  millisecond metrics had shown far-future times in the observability
  views and never aged out under retention.

### Upgrade

- Nothing to run: earlier chunks stay readable and are rewritten in the new
  form by compaction. The change is one-way, so an older extension cannot
  read a metrics table this one has compacted. See the
  [upgrade guide](docs/UPGRADE.md#metrics-timestamp-exceptions-in-0150).

## [0.14.0] — 2026-12-06

Both workspaces move to the 0.14 compatibility line with matching handshake
floors; the data ABI is unchanged.

### Changed

- Metrics storage: new chunks store timestamps on a fixed step as their
  first value and step, and values that are all exact decimals as pco
  integers when that is smaller. On demo data with 15-second scrapes this is
  0.15 to 0.07 bytes a point of timestamps and about 8% less for values
  (a table 5% to 11% smaller); jittered timestamps and full-precision floats
  are stored as before.

### Performance

- `timeless_window`, `timeless_grid` and `timeless_rollup` share each
  series' rendered labels across its rows instead of copying them into
  every row.
- A scan of the metrics table reads a metric's series in batches of 256
  instead of one at a time; each single-series read compiled the store's
  chunk statement again.
- Range and window reads decode chunks into reused buffers, straight into
  the series' points, and skip the dedupe sort for points already in
  order.
- Together, on a 21,600-series table: `rate` over every series -31%, a
  10-minute raw range -65%, a whole metric -12% to -41%; the query-read benchmark's
  raw, grid and window reads are 6% to 11% faster.

### Upgrade

- Nothing to run: earlier chunks stay readable and are rewritten in the new
  encoding by compaction. The change is one-way, so an older extension
  cannot read a metrics table this one has compacted. See the
  [upgrade guide](docs/UPGRADE.md#metrics-chunk-encoding-in-0140).

## [0.13.0] — 2026-12-06

Both workspaces move to the 0.13 compatibility line with matching handshake
floors; the data ABI is unchanged.

### Changed

- Storage: dictionary-encoded string columns store each code in 1, 2 or 4
  bytes (by dictionary size), one per row or run-length encoded, whichever
  compresses smaller, instead of 8-byte run/code pairs. Logs metadata and
  span attribute columns no longer store a presence bitmap for a key every
  entry of the block has. A logs table is about 17% smaller (metadata 53%
  smaller) and a traces table about 5% smaller; queries return the same rows
  and are no slower.

### Upgrade

- Nothing to run: earlier blocks stay readable and are rewritten in the new
  encodings by flush and optimize. The change is one-way, so an older
  extension cannot read a table this one has written to. See the
  [upgrade guide](docs/UPGRADE.md#block-encodings-in-0130).

## [0.12.0] — 2026-12-05

Both workspaces move to the 0.12 compatibility line with matching handshake
floors; the data ABI is unchanged.

### Changed

- Trace storage: blocks hold whole traces instead of one block per span
  status, with traces that contain an error span in blocks of their own. A
  trace lookup reads one block instead of about two, and `status = 'error'`
  still skips every block without errors. Optimize reunites a trace whose
  spans arrived in several flushes.
- Trace blocks are format generation 4: a span's parent is stored as a
  reference to a row of the same block where it can be, instead of the
  parent's 8-byte id. Generations 1 to 3 remain readable.
- The `<table>_trace_blocks` index is keyed by the last 8 bytes of each
  trace id, as an integer.

### Upgrade

- Existing traces tables must be remapped by `timeless_upgrade` before they
  open (the traces server does this at startup). The remap rewrites every
  block, and an older extension cannot read the result. See the
  [upgrade guide](docs/UPGRADE.md#trace-layout-remap-in-0120).

## [0.11.11] — 2026-12-05

### Fixed

- Table-valued functions: 0.11.10 made each call read the catalog up to
  three times to resolve its table, which cost about 7 µs per call
  (`timeless_log_count` was 14% slower). A plain `main` or `temp` schema no
  longer looks up `PRAGMA database_list`, and the logs and traces functions
  take the table's module from the same catalog read as its name.
- Traces server: since 0.11.10 the live tail parsed each span's attributes
  and resource JSON twice to find its service (#284), which slowed ingest
  while a tail was connected. Each is parsed once again.

## [0.11.10] — 2026-12-05

### Changed

- Logs and traces: `optimize` capped a merge by entry count alone, so 8,192
  large spans (a 64 KiB resource each) were decoded and re-encoded as one
  group of about 512 MB. Merges now also stop at 32 MiB of decoded data, and
  a block that large is no longer merged further. Block sizes live in a new
  private `<table>_block_sizes` shadow table. Tables from older extensions
  refuse to open until `SELECT timeless_upgrade('<table>')` is run; the
  logs and traces servers run it at startup. Blocks written before the
  upgrade are planned by entry count, as before (#312).

### Fixed

- Traces: a write on the scanning connection between two rows of an
  unordered scan (`optimize`, `prune:`, `prune-after:`) failed the scan with
  `block row N read failed`, or, once a block id was reused, fed it spans
  written after it began. Before removing a block, the engine now reads its
  payload into any open scan that still needs it, as logs does since #234
  (#271).
- Traces table: `service`, `name`, `kind` and `status` equalities under a
  collation other than BINARY (`service = 'checkout' COLLATE NOCASE`) were
  compared byte for byte, missing rows. They are now left to SQLite, as on
  the logs table since #229 (#272).
- Traces table: filters and inserts follow SQLite's column affinities. An
  INTEGER `service`/`name`/`kind`/`status` value compares as its digits, a
  REAL `start_ts`/`duration_ns` bound compares numerically instead of failing,
  `'1000'` and `1000.0` insert as integers, and a value SQLite must recheck no
  longer lets a pushed LIMIT stop early. `start_ts = v` now prunes blocks like
  a range (#273).
- Traces table: an OR between `attribute_filter` (or `duration_ns`) and
  another column returned a span twice once flushed, because the branches
  decoded different columns and hashed them into different rowids. Rowids now
  hash only the columns the query uses, which every branch shares. An OR with a `duration_ns`
  branch is split instead of scanned, and a query that would leave SQLite to
  compare `attribute_filter` itself fails instead of dropping that branch's
  rows (#274).
- Traces table: an `ORDER BY start_ts` whose LIMIT cannot bound the scan
  (`LIMIT -1`, or a filter SQLite must recheck) collected every matching span
  before returning one. It now streams through a time-ordered block merge
  that holds only overlapping blocks: 300k spans, 192 MB peak RSS before,
  20 MB after. Ties on `start_ts` and `span_id` now keep block order on every
  ordered path (#275).
- Traces table: `attribute_filter` accepts a JSON array of filter objects,
  all of which a span must match. Two `attribute_filter` equalities ANDed
  together returned nothing (SQLite folds them into `'A' = 'B'`) and are now
  refused with an error pointing at the array form (#276).
- TVFs and `timeless_upgrade`: a schema name in another case
  (`'MAIN.traces'`) built a second engine over the same shadow tables, which
  missed buffered rows and reported stale stats. The schema now resolves
  case-insensitively, like the table (#277).
- TVFs and `timeless_upgrade`: a table's module is read from its own
  `CREATE VIRTUAL TABLE ... USING` declaration. It was guessed from
  shadow-table names, so a logs table `foo` beside a table `foo_trace` was
  taken for traces, and `timeless_upgrade` then added traces shadow tables to
  it. Trace discovery and bucket TVFs also check the module before opening an
  engine (#278).
- Float attributes could change by one ULP at ingest: serde_json's default
  float parser is not correctly rounded, so filtering on the inserted value
  found nothing. Every crate that parses telemetry JSON now enables
  `float_roundtrip` (#281).
- Traces server: a 32-byte trace or span id containing a multi-byte
  character panicked the request handler; ids are now checked digit by digit
  and answered with the OTLP 400 (a leading `+` in a byte pair is refused
  too) (#282).
- Traces: a small corrupt span block could force about 1.6 GB of allocation
  on read, because every zstd column inflated to the 64 MiB text cap before
  fixed-width lengths were checked. Fixed-width columns now inflate only up
  to `n × width`, and parent ids up to `n × 9` (#280).
- `timeless_trace_buckets` takes an optional `max_work_entries`, checked
  before any block is decoded: exact percentiles hold every matching span's
  duration (1M spans at step 1 peaked at 446 MB). Its undocumented
  1,000,000-bucket grid cap, which refused sparse ranges, is now a documented
  cap of 1,000,000 output groups (#279).
- Traces and logs servers: a live-tail client that stopped reading held
  shutdown for the full 30 s and the final flush was skipped. A closing tail
  stream now ends at once, its buffered lines dropped, and shutdown waits at
  most 20 s for HTTP connections before flushing anyway (#283).
- Traces server: the live tail derived `service` from the resource only, so
  tail filters and search disagreed. It now uses the stored service: the
  span attribute's `service.name`, then the resource's, then `unknown`
  (#284).
- Traces server: an empty OTLP AnyValue (`"value":{}`, as the Collector
  sends it) or a missing value rejected the whole request with a 400; it is
  now stored as null (#285).
- Traces server: Jaeger trace-by-id and search reported traces, not spans,
  in the result-row count, so `max_query_rows` let a 3,000-span trace
  through. They now count spans, as the native and dashboard reads do (#286).
- Traces server: reads went to readers in a fixed rotation, so `/health`,
  `/metrics` and stats queued behind slow searches (5.3 s with six large
  searches in flight). Readers now take from one shared queue, and `stats()`
  gives up after 5 seconds, as on the logs server (#287).
- Traces server: a Jaeger `end` bound now covers its whole microsecond; a
  span later in that microsecond was dropped (#288).
- Traces server: Jaeger `minDuration`/`maxDuration` accept Go duration
  syntax (`1.5ms`, `1m30s`, `250us`, `1µs`, `1h`) and refuse negative
  durations (#289).

## [0.11.9] — 2026-12-05

### Fixed

- Traces: another process or ATTACH alias that flushed, pruned or optimized
  the same table left this connection's block index stale. Block ids are
  reused, so a later `prune:`, or retention after a flush, deleted the other
  writer's fresh spans, and optimize failed reading blocks it had already
  removed. The span store now keeps a block generation in `_meta`, as logs
  has since #216. The engine reloads its index before planning when the
  generation has moved. Logs and traces also stop trusting the generation
  they recorded inside a rolled-back transaction, which another writer could
  reach again (#263).
- Traces: an `attribute_filter` on `0.0` missed a flushed span whose value
  was `-0.0`, or the reverse. Matching treats the two as equal, but the
  block bloom keys on the JSON text and pruned the block. A zero filter now
  probes both spellings, so blocks already written stay correct (#264).
- Traces: spans with an empty service matched `service = ''` only until
  they were flushed. After that, the table, `timeless_trace_operations('t',
  '')` and buckets found nothing, because such spans carry no `service:`
  term. An empty service is now filtered per row instead of through the term
  index. `timeless_trace_buckets` with `service_filter = ''` now selects
  these spans; it used to mean every service, which NULL still does (#265).
- Traces: a span whose name or service was over 65,535 bytes was accepted,
  then failed every flush, so the good spans buffered beside it were never
  stored and were lost at close. The table now refuses such a span at
  INSERT, and the traces server answers the OTLP request with 400, which
  exporters do not retry, instead of 500 (#266).
- Traces server: a 44 KB gzip request could take the server to 3.3 GB.
  Every span held its own copy of its resource and scope attributes, and the
  queue gate charged only the compressed wire size. Now:
  - spans share their group's resource and scope in memory;
  - a request that expands past 256 MiB of stored span data fails with 413
    before anything is stored;
  - a larger request is admitted in batches of at most 8,192 spans or 16 MiB,
    each charged to the gate at its encoded size;
  - at most 20 MiB of decompressed requests are parsed at once;
  - the extension's span buffer also flushes at 32 MiB, not only at 8,192
    spans.

  Six concurrent 10 MiB requests now peak at 1.1 GB instead of 3.25 GB
  (#267).
- Traces tail: the ingest handler built rows and ran every subscriber's
  filter under the hub lock, any number of streams could be opened, and each
  could buffer 1,024 spans of any size. Now the logs tail bounds apply (#239):
  - an admitted batch goes to the hub's own fan-out thread through a queue
    bounded at 256 batches and 64 MiB, and a batch that does not fit is
    dropped and counted;
  - each stream buffers at most 2 MiB as well as 1,024 lines;
  - at most 128 streams can be open, and one more gets `503`
    `tail_subscribers_exhausted` (#268).
- Traces reads: a Jaeger search built every row's parsed JSON, a JSON tree of
  the whole response and the response bytes before checking
  `max_response_bytes`. A 94 MB response took the server to 1.89 GB, and six
  at once to 4.56 GB. Now:
  - a read stops with the response-limit error as soon as the stored bytes it
    will render pass the cap;
  - responses are encoded one trace or span at a time;
  - JSON columns stay text until rendered, and each distinct resource or
    scope text is held once.

  The same reads now peak at 506 MB and 1.31 GB, with byte-identical
  responses (#269).
- Logs and traces: a clean close discarded committed rows that had not been
  flushed, which only a crash should do. When the last connection in the
  process that uses a logs or traces table closes with no transaction open,
  the table now flushes its buffer in a transaction of its own first. Best
  effort: the flush is skipped when a transaction is open, when another
  connection changed the schema since this one last read or wrote the table,
  or when it fails (busy, read-only, defensive mode). A connection now keeps
  its engine until it closes, so another connection's DDL no longer drops
  the buffer when SQLite reconnects the table (#270).

## [0.11.8] — 2026-12-05

### Changed

- The SQL reference now states plainly that COMMIT does not make buffered
  logs and traces rows durable: they are stored by `flush`, a full buffer,
  or the server's periodic flush, as the logs server already documented.
  The behaviour is unchanged (#258).

### Fixed

- The logs table rejected values of another storage class with "Invalid
  filter parameter type": `status = 200` on an index-key column, `level =
  1`, and inserts with `ts = '103'` or `104.0` or an integer message or key.
  It now applies SQLite's TEXT and INTEGER affinities (#242).
- `WHERE level = 'warn'` returned nothing although the engine filtered for
  `warning`, because SQLite rechecked the stored `'warning'` against
  `'warn'`; the engine's answer now stands, as in the TVFs (#243).
- Documented that index-key columns hold a value's text projection (JSON
  `null` reads as `'null'`), with `json_extract` for typed tests (#244).
- A logs, traces, or TVF read blocked by another connection's write
  transaction failed with SQLITE_ERROR although its message says to retry as
  for SQLITE_BUSY; it now returns SQLITE_BUSY (#245).
- The query TVFs and `timeless_log_query_stats` matched table names
  case-sensitively, so `timeless_log_count('logs')` failed for a table
  created as `Logs`; they now resolve names as SQL does (#246).
- `timeless_log_query_stats` could return an earlier scan's report after a
  `timeless_log_count`, `timeless_log_values`, or `timeless_log_buckets`
  call on the table; those calls now clear it. The reference now says
  which statements leave a report: a scan stopped by LIMIT or by an error
  outside the scan reports the work it did (#247).
- REAL timestamp bounds (`ts >= 39990.0`) and `ts = ?` on a logs table
  scanned every block; they now prune blocks and bound LIMIT scans like
  integer ranges (#248).
- With `message_contains`, `max_work_entries` was charged after a
  non-template block had been decoded in full; that decode is now charged
  before it runs (#249).
- Trigram pruning for `message LIKE` assumed SQLite's ASCII-only LIKE, so
  with ICU or an application `like()` it could skip a block holding a
  Unicode case variant. It now prunes only for ASCII patterns under the
  built-in LIKE (#250).
- A standalone build of the logs server rejected `\w`, `\s` and `\b` in
  LogsQL regexps; the needed regex feature came only from the metrics
  server in a workspace build. The logs server now enables it itself. The
  classes are Unicode-aware, unlike RE2's ASCII ones; the LogsQL feature
  matrix says so (#251).
- LogsQL absolute time bounds finer than a table's unit (`…:00.0005Z` on a
  millisecond table) were truncated before the open/closed adjustment,
  toward zero before 1970, so a bound could drop a row on its side or keep
  one past it. Bounds are now rounded toward their side from the exact
  instant, nanosecond integers included (#252).
- LogsQL `_time` filters in pipes compared a row's `_time` truncated to the
  table's unit, so after `time_add` or an `offset` a row just past a `>`
  bound was dropped; they now compare the exact instant against the exact
  window. `_time:day_range` was wrong before 1970, and an `offset` finer
  than the table's unit was truncated. Literal `replace` and `split` now use
  a linear substring search instead of trying every position (#253).
- A live tail's `in(...)` subquery ran with no deadline and returned 500
  for every failure; it now runs under the query deadline and maps errors
  as queries do (422 for a work limit, 503 for storage contention) (#254).
- The servers' five-minute WAL checkpoint ran on the writer and waited the
  full 5 s busy timeout behind active readers, stalling ingest. It now runs
  a PASSIVE checkpoint, then gives TRUNCATE at most 50 ms (#256).
- Logs ingest now reads `_msg_field` and `_time_field` as VictoriaLogs does:
  a comma-separated list, first present field wins, with dotted paths into
  nested objects. A fractional epoch `_time` is honoured instead of being
  replaced with the receipt time, and `_time: 0` means the receipt time
  instead of 1970. `_stream_fields` is documented as accepted and ignored
  (#255).
- An `OR` across two columns of a traces or metrics table (`service = 'a'
  OR status = 'error'`) dropped or repeated rows: SQLite runs it as one scan
  per branch merged by rowid, and the rowid was the scan position. Rowids
  now come from the row's content, as the logs table's do since #230 (#261).
- `message_contains IN (...)` (and an `OR` of `message_contains`
  equalities) returned a row once per needle it contains. The logs table now
  takes the whole list in one call through `sqlite3_vtab_in`, read from the
  host's API table without rusqlite's `modern_sqlite`, so loading into
  libSQL and older SQLite still works; hosts older than SQLite 3.38 keep the
  old behaviour. The libSQL gate checks it (#262).
- The compatibility contract now states the host requirement: SQLite 3.38
  or newer, or current libSQL. Older hosts are unsupported.

### Added

- `prune-after:<ts>` on logs and traces tables deletes every row newer than
  the timestamp, buffered or stored, rewriting a block that also holds older
  rows. It repairs a stray far-future row (say microseconds written to a
  millisecond table), which retention never expires and which kept its
  block's real rows past retention. Metrics already had it (#260).
## [0.11.7] — 2026-12-05

### Fixed

- The LogsQL `service:` shortcut took any value literally, so
  `service:api*`, `service:~"api.*"`, `service:i(api)` and
  `service:exact(api)` matched nothing. Only a plain word or a quoted value
  takes the shortcut now; every other value is a field filter (#226).
- A repeated `level:`, `service:` (or indexed `host`/`path`/`status`)
  term replaced the earlier one, so `level:error level:info` returned every
  info row. Every such term now applies (#227).
- Any LogsQL word starting with `range` (`ranges`, `host:rangeland`) was
  rejected as a malformed numeric range; only `range(` and `range[` open
  one now (#241).
- LogsQL phrase, `seq`, `contains_*` and phrase-prefix filters skipped a
  match overlapping an earlier hit that failed the word-boundary check, so
  `"ab-ab"` did not match `xab-ab-ab`. Every overlapping hit is tried, as in
  VictoriaLogs (#236).
- Logs ingest mapped only exact lowercase severity names: `ERROR`, `Warn`,
  `fatal`, `crit`, `trace` or a syslog number were all stored as `info`,
  and the source value was dropped. `level` now matches case-insensitively,
  with common aliases and syslog numbers 0-7; an unrecognized value is still
  stored as `info` but kept as `level_original` (#237).
- A logs ingest client that disconnected after its batch was queued released
  the batch's queue-bytes charge while the batch still waited for the writer,
  so disconnecting clients could queue far past `TIMELESS_LOGS_QUEUE_BYTES`.
  The charge now travels with the batch and is released once it is applied,
  as for traces (#238).
- The logs server sent reads to its readers in a fixed rotation, so one slow
  query stalled every request routed to its reader while another idled, and
  `stats()` (behind the unauthenticated `/health` and `/metrics`) could wait
  indefinitely. Readers now take from one shared queue, as for metrics
  (#190), and `stats()` gives up after 5 seconds (#240).
- Logs live tail decoded each row and ran every subscriber's filter on the
  writer thread, so many tails or a costly regexp slowed ingest for everyone,
  and each stream could buffer 1,024 lines of up to ~10 MiB. Fan-out now runs
  on its own thread behind a bounded queue, each stream buffers at most 2 MiB,
  and at most 128 streams are open at once; one more gets `503`
  `tail_subscribers_exhausted` (#239).
- The same LogsQL `in(subquery)` text under a different inherited
  `time_offset` or `global_filter` shared one cached value list, so the
  second use got the first's values. The cache key now includes the
  inherited scope (#228).
- The logs table pushed index-key and `level` equalities to the engine
  whatever their collation, so `service = 'API' COLLATE NOCASE` missed
  rows; only BINARY comparisons are pushed now (#229).
- An `OR` across columns on the logs table (`service = 'a' OR level =
  'error'`) dropped and duplicated rows, because SQLite merges its branches
  by rowid and the rowid was the scan position; it is now a hash of the
  fields the statement reads, stable within the statement (#230).
  `message_contains IN (...)` still returns a row once per needle it
  contains (#262).
- A logs index key named `tg` shared the trigram index's `tg:` postings, so
  an optimize purged them (`tg = 'web'` found nothing) or a value was read
  as a trigram marker. `tg` and keys containing `:` are now refused by
  `CREATE VIRTUAL TABLE` and `reindex:`; an existing table keeps opening,
  and should `reindex:` away from such a key (#233).
- `message_contains` missed a zero-padded number longer than 19 digits in an
  optimized (template) block, because its pruning compared such digit runs
  only against values of at most 19 digits (#232).
- An `ORDER BY` the logs table could not consume with a bounded `LIMIT` (a
  `LIKE` filter, ordering by another column, no `LIMIT`) collected every
  matching row in memory before SQLite's sorter saw one: 156 MB peak for a
  400k-row `LIKE … ORDER BY ts DESC LIMIT 1`. Those rows now stream through a
  time-ordered merge of blocks in the same canonical order (12 MB) (#235).
- `timeless_log_buckets` held its read permit for the whole computation,
  so a long bucket query over a large range made a writer wait its full 5 s
  and fail busy, and it could not be cancelled. It now releases the permit
  once its snapshot is taken, checks cancellation per block, counts rows as
  it decodes them, and accepts an optional `max_work_entries` cap
  (advertised as `timeless_log_buckets.max_work_entries`) (#231).
- An unordered logs scan read its blocks one at a time by id, so an
  `optimize`, `prune:` or retention on the same connection between two rows
  failed it ("block row read failed") or, once ids were reused, fed it rows
  written after it started. Before blocks are deleted or replaced, an open
  scan still holding one by id now reads its payload first (#234).

## [0.11.6] — 2026-12-05

### Fixed

- LogsQL regexp (`host:~"web.*"`), prefix (`host:web*`), substring
  (`host:*eb*`) and `i(...)` field filters inside `AND`/`OR`/`NOT` groups,
  `| filter`, `options(global_filter=...)` and live tail were compiled as
  exact matches on the raw text, so they matched nothing. They now mean the
  same as at the top level (#218).
- Lowercase `and`, `or` and `not` inside a grouped filter were searched as
  words; LogsQL operators are case-insensitive, as in VictoriaLogs (#219).
- `offset` after a plain `_time:` filter (`_time:5m offset 1h`) was read as
  two search words; it now shifts the window back, as for `day_range` and
  `week_range` (#220).
- `-field:(a OR b)` searched a field literally named `-field` and dropped
  the negation; it now negates the group (#221).
- An open live-tail connection (logs or traces) never ended, so graceful
  shutdown waited out its 30-second deadline and then abandoned the drain:
  no final flush, no WAL checkpoint, exit code 1, and rows buffered under a
  long flush interval were lost. The shutdown signal now ends every tail
  stream first (#224).
- With token auth on, live tail (logs and traces) never delivered a row:
  the auth layer read the whole response before sending it, which an
  endless stream never finishes, and held the request's admission slot
  meanwhile. Tail responses now stream through the auth layer and end once
  the claim's `max_response_bytes` has been sent (#225).
- Row-wise LogsQL pipes gave every row a fresh `max_response_bytes` state
  budget, so a pipe that grows each row could multiply memory without bound:
  5,000 rows through `format "<_msg>"` ×100 peaked at 627 MB. Pipes that add
  values now charge one budget for the whole row set, and `replace` /
  `replace_regexp` charge the bytes their rewrites add (#222).
- One 10 MiB `/insert/jsonline` request of tiny lines drove the logs server
  to ~2.8 GB: the whole body was parsed before admission, and the queue gate
  charged each entry a flat 96 bytes. A request is now parsed and admitted
  8,192 entries at a time, each batch charged what its entries actually
  hold; the same request peaks at ~150 MB. A request that fails partway
  keeps the batches already admitted (#223).

## [0.11.5] — 2026-12-05

### Fixed

- Logs and traces tables ignored `ROLLBACK TO` and `RELEASE` of a savepoint
  opened before the table's first write in the transaction, because SQLite
  reports only savepoints opened after a table joins. Rolled-back rows were
  committed, a flush inside the savepoint left the engine indexing a block
  SQLite had removed, and a stale frame let a later rollback wipe committed
  rows. Such a savepoint now covers everything written since the join, as
  metrics has done since #158 (#207).
- A LogsQL `sort`, `first`, `last`, textual `quantile` or `json_values`
  over values of mixed shapes (durations, sizes, numbers and words) could
  panic the Rust sort, because VictoriaLogs' value order is not transitive
  (`1h < 1x < 2m < 1h`). The panic left the reader thread dead and every
  later query routed to it failed with 500. These sorts now use a merge
  sort that finishes whatever the order, with the same results as before
  for consistent values, and a panic in any logs read fails only that
  request (#208).
- `unpack_logfmt`, `unpack_syslog`, `copy` and `join` split dotted names
  taken from log data into nested fields with no depth limit, so one log
  line with a key of 60,000 dotted segments overflowed the stack and
  aborted the logs server. A name from data deeper than 64 levels now stays
  one flat field, and a deeper path written in the query is refused
  (#209).
- A LogsQL filter nested thousands of levels deep (`((((…))))`, repeated
  `NOT`, or `field:(` groups), about 10 KB of query, overflowed the stack
  and aborted the logs server. Filters may now nest 128 levels, and a
  deeper one is refused with a 400, in queries, `| filter`, live tail and
  `global_filter` (#210).
- The logs server's writer thread exited on its first failed ingest, flush
  or optimize (a full disk, say). Every later ingest then failed with 500
  until a restart, and rows still buffered were lost at shutdown. A failed
  command is now reported to its caller and the writer carries on; a
  failure no caller received is reported by the next explicit flush,
  backup or shutdown, and the latest one appears as `last_error` in stats
  (#211).
- Logs and traces retention measured its cutoff from the newest stored
  timestamp with no limit, so one row from a bad clock, or in microseconds
  in a millisecond table, deleted every other row at the next flush. As for
  metrics (#159), the high water is now held to a day past the wall clock;
  such a row outlives retention instead (#212).
- A `retention:` command on a logs or traces table that was rolled back
  (with its transaction or a savepoint) left the new window in force on
  the live engine, so the next flush pruned with it. The window, and the
  retention floor a rolled-back prune advanced, are now restored on
  rollback, as for metrics (#166) (#213).
- A logs or traces flush of more than 1,048,576 entries at one level (or
  span status), from a single large batch, wrote one block over the limit
  every read path enforces; with `auto_optimize:off` it committed, and
  every query overlapping it and every optimize then failed. Flush now
  splits such a run into blocks of at most that size, and the encoders
  refuse a larger block (#214).
- `reindex:` on a logs table rewrote existing postings and saved the new
  `index_keys`, but the live engine kept flushing under the old list, so
  blocks written afterwards lacked postings for the new keys and the next
  connection pruned them from queries. The engine now switches to the new
  list at once (and back again if the reindex is rolled back) (#215).
- A logs table written by two processes (or two attachments of one file)
  planned flush, optimize, prune and retention from a block index loaded
  at connect, so one process could optimize blocks the other had already
  pruned ("block row N read failed") or prune a fresh block the other had
  written under a reused id. Every block change now advances a `block_gen`
  counter in `_meta`, and an engine reloads its index before a write when
  the counter has moved since its own last write (#216).
- `timeless_log_buckets` counted an optimized block of rich rows (stored
  with the template codec) from its metadata, labelling every row with its
  storage level: 1,000 `critical` rows came back as `error`, and a
  `critical` filter found none. Every rich codec is now decoded there, as
  the other fast paths already did (#217).

## [0.11.4] — 2026-12-05

### Fixed

- 0.11.3 read a regex matcher's label values within the queried metric
  (#185), which made a selective regex query about 4.7 times slower when
  the metric held most of the table: 0.89 ms became 4.2 ms over 12,000
  series. The values are read within the metric only when the key has more
  than four values table-wide per series of the metric; otherwise the
  table-wide list, one index scan, is the hint again. A narrow metric
  beside a wide one keeps the 0.11.3 gain (9.3 ms to 0.11 ms for 50 series
  beside 100,000 hosts).

## [0.11.3] — 2026-12-05

### Fixed

- Window `pNN` percentiles and `tavg:N` trimmed means computed their rank
  as `(q / 100) · n` in floating point, which landed one past or short of
  an exact integer for some pairs: `p7` of 1..100 answered 8 and `tavg:29`
  over 100 values trimmed 28 a side. The rank is now `q · n / 100` and
  exact for every integer `q` (#174).
- A label regex was wrapped as `^(?:pattern)$` without checking the pattern
  on its own, so an unbalanced one such as `a)|(b` was accepted and
  matched "starts with a or ends with b". A pattern that does not parse
  alone is now refused, in SQL filters and in PromQL/MetricsQL matchers
  (#175).
- Regex classes `\d`, `\w` and `\s` failed to compile ("Unicode-aware Perl
  class not found"), and the server answered a matcher using one with a
  422. They now work (#176).
- `SELECT ... FROM m WHERE series_id = ? LIMIT n` failed with
  "xBestIndex malfunction": the series id and the limit were given the same
  argument slot (#177).
- A table that maintains itself ran its compaction step inside the commit
  of whatever transaction came due, and a step that failed — on one
  unreadable chunk, say — failed that unrelated commit; with work left from
  an earlier step, every commit failed until a restart. A failed step is
  now counted in `timeless_stats` key `self_maintenance_errors`, the commit
  goes ahead, and the table waits an interval before trying again (#178).
- A sample at a timestamp so near `i64::MIN` that its rollup bucket cannot
  be represented made every rollup call fail, so no series in the table was
  rolled up. Such a sample now stays raw and the rest roll up (#179).
- An embedded host that buffered more than 2^20 points for one series wrote
  them as one chunk, which no read could decode ("chunk claims ... points"),
  and compaction failed on it too. A flush now splits such a partition into
  chunks the read path accepts (#180).
- A filter `{"host": ""}` matched only series whose `host` was explicitly
  empty, so a series without `host` matched neither `host = ""` nor
  `host != ""`. It now also matches a series without the label, as the
  documented "absent label is the empty string" rule and PromQL's `host=""`
  say (#181).
- A query table function's argument columns read back as NULL, so a
  constraint on one that the function did not take as its argument — a
  second `=` such as `timeless_raw('m', ...) WHERE tbl = 'm'`, or
  `WHERE start > 5` — made the result silently empty. Such a constraint is
  now an error (#182).
- `max_work_points` on `timeless_window_batches` bounded the samples read
  but not the work of folding them: every window is folded afresh, so a
  wide window on a fine step folds each sample many times, and a query
  inside its limit could take seconds. The limit now also counts the
  samples every window folds. The row form `timeless_window` takes the
  same optional `max_work_points` argument (#183).
- A scan of the metrics table copied the metric name and labels into every
  row it held, more than 100 bytes a point, so `SELECT count(*) FROM m` over
  a large table could exhaust memory. A row is now 24 bytes, with the name
  and labels held once per series. The scan still holds its whole result
  before the first row; for bounded reads use `LIMIT` or the frame
  functions (#184).
- Metrics maintenance (#185): raw retention deletes at most 4,096 expired
  chunks a pass, as rollup retention does, instead of every expired chunk
  in one transaction. A rollup tier no longer rolls up buckets its own
  retention would delete at once, so an idle series whose tier data
  expired is not rolled up and deleted again every cycle. A label regex
  reads the label's values within the queried metric, not across the
  table. A recent-window chunk lookup still walks the series' chunk index
  from its start, measured at 0.47 ms over 20,000 chunks of one series;
  bounding it needs a stored chunk-span field, left for a format change.
- A metrics backup ran a full, unbounded compaction on the writer before
  copying pages, so at 3.3 million uncompacted chunks it took 14 seconds
  and ingest waited behind it. A backup now flushes and copies; compaction
  stays with scheduled maintenance's bounded steps (#186).
- Scraped series had no `job` or `instance` label, so two targets exposing
  the same metric wrote into one series and corrupted its rates. Scraped
  series now carry `job` and `instance` unless the target's labels or the
  sample set them (#187).
- Adding a scrape target's labels spliced them in at the first `}` of a
  line, so a label value containing `}` or `,` corrupted the line and the
  sample was dropped while the target reported up. The label set is now
  parsed with its quoting (#188).
- A scrape target whose address did not resolve when its loop started was
  marked down and never tried again until the target set was replaced. It
  is now tried again every interval (#189).
- The metrics server sent each read to a fixed reader in rotation, so a
  slow query held up every read queued behind it on that reader, health
  and stats included, while another reader idled. Readers now take requests
  from one shared queue (#190).
- An ingest error, already returned to the caller that sent the batch, was
  also latched and returned by whichever flush, barrier or backup came
  next, failing an unrelated caller. Only an error no caller received is
  latched now (#191).
- PromQL functions, unary minus, `label_replace`, `label_join`, subqueries
  and `timestamp()` could return two series with one labelset (two metrics
  with the same labels, once `__name__` is dropped). They now merge, or are
  the "vector cannot contain metrics with the same labelset" error
  Prometheus reports when the two share a timestamp (#192).
- `max_storage_points` was applied to each metric a regex or nameless
  selector matched, so `{__name__=~".+"}` could read the full allowance
  once per metric. It now bounds the whole request (#193).
- The label routes refused `start`, `end` and `limit`, and the query
  routes refused `timeout` and `nocache`, so Grafana's label lookups
  failed with 400. Label names and values now honour `start`/`end` (only
  series with samples in the window) and `limit`; the query routes accept
  `timeout`, `nocache` and `limit=0` and refuse a positive `limit` (#194).
- MetricsQL `range_*` and `running_*` functions were "unknown function" as
  operands of a binary operator or inside a subquery, as in
  `range_sum(x) + 1`. They now compose like other functions (#196).
- Export wrote NaN, +Inf and -Inf all as `null`, and import refused `null`
  and dropped the line, so an export/import round trip lost every
  non-finite sample. Export now writes NaN as `null` and the infinities as
  `"Infinity"`/`"-Infinity"`, and import reads those back along with
  `"NaN"`, `"+Inf"`, `"Inf"` and `"-Inf"` (#198).
- Three query parsing gaps (#197): MetricsQL `keep_metric_names` was
  accepted only at the very end of an expression, so `rate(x)
  keep_metric_names + 1` failed; it now applies to the call it follows
  anywhere. Backtick raw strings had escapes applied, so
  ``{path=~`a\d*`}`` was "unknown escape sequence"; they are now raw. A
  numeric offset out of range panicked the parser and reset the
  connection; it is now a parse error.
- On the MetricsQL route a rollup with an explicit window, such as
  `rate(x[5m])`, ran PromQL's extrapolating kernel while `rate(x)` used
  MetricsQL's previous-sample rule, so the two disagreed over the same
  window. Explicit windows now take MetricsQL semantics too; PromQL routes
  are unchanged (#195).

## [0.11.2] — 2026-12-05

### Fixed

- A `LIMIT` on `timeless_raw` or on the metrics table read a prefix of each
  series without the last-write-wins dedupe, so a timestamp written twice
  came back with both values; any limit, even one larger than the result,
  changed the answer. A limited read is now always a prefix of the full
  answer (#164).
- `LIMIT`/`OFFSET` pages of `timeless_raw` and `timeless_raw_batches` took
  series in id order and sorted them by labels afterwards, so consecutive
  pages repeated some rows and never returned others. Series are now read in
  the output's labels order (#165).
- A `retention:` or `flush_interval:` command rolled back with its savepoint
  or transaction kept applying: a rolled-back retention window was enforced
  by a later flush in the same transaction and deleted data, and a
  rolled-back flush interval stayed in effect. Both are now journaled like
  the rollup ladder, and the flush interval is reloaded with the other
  settings at the start of each write transaction, so another connection's
  change is seen too (#166).
- The metrics scraper buffered a whole response before checking its 10 MiB
  cap, so any target could grow the server by gigabytes. It now stops
  reading at the cap (#167).
- The metrics scraper followed redirects, past the address validation and
  pinning that keep scrapes away from link-local and instance-metadata
  addresses. Redirects are no longer followed; a 3xx is a failed scrape
  (#168).
- MetricsQL lowering was quadratic in the query's length — a backward scan
  from the start of the query at every digit, and a scan ahead to the
  matching parenthesis for every anonymous one — and runs before the
  request's deadline, so a few hundred KiB held a server thread for seconds
  and 1.6 MB for nearly two minutes. Both scans are now linear, and a query
  longer than 256 KiB is refused with a 400 before parsing (#169).
- On the MetricsQL route, a prefix aggregation whose argument used MetricsQL
  syntax — `sum by (job) (rate(x[5m]))` with the window defaulted, or
  `topk by (job) (1, ...)` — failed with "invalid promql query". The
  argument list keeps its parentheses and each argument is lowered on its
  own (#170).
- On the MetricsQL route, an `offset`, `@` or label filter written after a
  MetricsQL-only call — `rate(x[5m]) @ T`, `rate(x) offset 5m`,
  `label_set(...){x="y"}` — was dropped, and the query answered for the
  current time and every series with a 200. These are now refused with a
  400; written inside the call's argument they work as before (#171).
- Reading one work counter from `timeless_stats` — the `compaction_*` and
  `prometheus_ingest_*` keys — refreshed the catalog and recomputed its
  totals, a scan of every chunk after each write. The metrics server reads
  them around every Prometheus-text ingest and, with telemetry on, every
  compaction step, so their cost grew with the table: about 5 ms per
  request at 400k chunks and 100–190 ms at 3.3M. A counter asked by key is
  now an in-memory read (0.05 ms at 200k chunks, against 7 ms before), and
  the server asks only for the counters it needs (#172).
- The window kernels (`timeless_window`, `timeless_window_batches`) counted
  and folded Prometheus stale markers as samples, so `count_over_time`,
  `sum_over_time` and the other window functions on an exact metric name
  disagreed with the same query through a regex selector: 3 against 2, NaN
  against 3. The kernels now skip the exact stale-marker payload; ordinary
  NaNs are unchanged. A range selector no longer returns the marker as a
  `NaN` sample (#173).
- A timestamp written twice kept the value from the chunk that started
  later rather than the one written later: write `{100, 200}`, then
  `{50, 200}`, and every read returned the first value at 200. Duplicates
  now resolve by write order (chunk row id) in range, batch, latest,
  aggregate and window reads. Compaction could also bring an overwritten
  value back, because its merged chunk is written last and so won over a
  newer overlapping chunk left out of the merge; a merge that would do so
  is now skipped until the overlapping chunks can merge together (#204).

## [0.11.1] — 2026-12-05

### Changed

- Native metrics `query_range` names its range controls `range_source`
  (`auto`, `raw`, `rollup`) and `rollup_resolution` (seconds), replacing the
  0.11.0 `source` and `resolution` parameters. `source` and `resolution` are
  label matchers again on this route, as on every other native route. The
  response fields keep their names.
- A late raw write — a sample stored after its rollup bucket was written —
  no longer fails a default `query_range`: the range is answered from raw
  samples, late sample included. Only an explicit
  `range_source=rollup&rollup_resolution=<seconds>` over a stale window is
  refused (400), since rollups are never re-rolled.

### Added

- `timeless_rollup_plan(tbl, metric, filter, resolution, start, stop)`
  reports, per selected series, the stored rollup buckets overlapping a
  window, the span they cover, and whether a late raw write has made them
  stale. The engine records late writes in the same transaction as the raw
  chunk; the marks are dropped with the raw samples they cover and when the
  rollups are cleared. Late writes stored before 0.11.1 are not recorded.

### Fixed

- 0.11.0 judged rollup freshness by comparing shadow-table row ids, so a
  compaction after batched ingest — the server's normal write path — looked
  like a late write and every default `query_range` over rolled windows
  returned 400. The server now reads `timeless_rollup_plan` and no longer
  queries the extension's shadow tables.
- A tiered range whose stored buckets used the whole work budget while the
  raw tail still needed reading returned a 500; it is now a 400 work point
  limit error.
- The rollup candidate count, read in a separate statement, no longer fails
  a range on its own; the decoded buckets are what is enforced.
- Raw fill for a tiered range reads each series' uncovered head and tail
  once, sharing one query across series with the same window, instead of one
  query per empty bucket.
- An inferred grid with a one-point target could return two points; the
  step now widens until one epoch-aligned bucket holds the window.
- `timeless_rollup_plan` checked late writes against the requested window,
  but a rollup read returns every bucket overlapping it; a window starting
  mid-bucket could be served a stale bucket. The check now covers the whole
  buckets read (#156).
- Retention dropped a late-write mark once the mark ended before the cutoff,
  even when the raw chunk holding the late sample straddled the cutoff and
  survived. A mark now stays while any surviving raw chunk of its series could
  hold it (#157).
- `ROLLBACK TO` a savepoint opened before the metrics table joined the
  transaction was ignored: SQLite reports only savepoints opened after the
  join. The rolled-back points were then stored at commit under a series id
  the rollback had freed, so the next new series inherited them and the
  table could fail to open with "the series catalog does not identify every
  persisted chunk". A multi-row INSERT inside a savepoint, or nested
  savepoints rolled back to the outer one, was enough (#158). Tables already
  affected need their orphaned chunks removed.
- Metrics retention measured its cutoff from the newest stored timestamp with
  no bound, so one sample in the wrong unit (milliseconds in a seconds
  table) deleted every series and every windowed rollup at the next flush.
  The high water is now held to one day past the wall clock; such a sample
  outlives retention instead, and `prune-after` remains its repair (#159).
- A PromQL or MetricsQL query with a very long operator chain or very deep
  bracketing overflowed a worker thread's stack while parsing and aborted the
  metrics server. Queries holding more than 1,024 operators and brackets
  (outside strings and comments) are now refused with a 400 before parsing;
  the evaluator's nesting limit of 16 already refused every such query
  after parsing (#160).
- A histogram bucket bound of NaN made the `histogram_quantile` /
  `histogram_fraction` bucket sort panic once a group held more than 20
  buckets, on both the PromQL and MetricsQL routes. The reader thread died
  and was never replaced, so every later read routed to it was refused until
  restart. A NaN bound now makes the histogram invalid (the result is NaN),
  and a panicking read is reported to its caller as an internal error while
  its reader keeps serving (#161).
- Native time bounds (`start`/`from`, `end`/`to` on export and range, and
  `start`/`end` on `admin/delete`) silently fell back to their defaults, or
  to whatever their leading digits read as, when they could not be parsed.
  An RFC 3339 `start` on `admin/delete` therefore deleted from the epoch.
  They now accept Unix seconds (fractions rounded down), RFC 3339, `now`, and
  `-<duration>`, and any other value is a 400 (#162).
- An empty `TIMELESS_METRICS_ROLLUPS` (for example `${UNSET_VAR}` in a
  compose file) was read as `none`, and maintenance then deleted every stored
  rollup without a word. Empty now means unset, so the stored ladder stays;
  an explicit `none` still disables rollups and now logs the ladder it
  disables (#163).

## [0.11.0] — 2026-12-04

### Added

- Native metrics `query_range` selects a configured, populated rollup tier
  automatically (`source=auto`, the default) when the window has at least
  100 tier buckets and the effective grid fits the result limits. Stored
  buckets are combined with raw samples in uncovered windows, including the
  live tail. `source=raw` disables tier selection, and
  `source=rollup&resolution=<seconds>` requests a configured tier
  explicitly. Tiered output reports `source` (`rollup`, `raw` or `mixed`),
  `resolution`, `effective_step`, and `coverage` counts; inferred raw output
  reports `source` and `effective_step`. `first` and reset-aware `rate`
  always use raw samples, which stored rollups cannot reproduce exactly.

### Changed

- Native `query_range` without a `step` infers one from the window and the
  selected series — at least 60 seconds, targeting about 1,000 points per
  series — instead of defaulting to 60 seconds. Output buckets on an
  inferred grid are aligned to Unix-epoch multiples of the effective step on
  both the raw and tiered paths, so the first timestamp may precede `start`;
  an explicit `step` stays anchored to `start` and is exact.
- An explicit `step` that is not a positive whole number of seconds is a
  query error. A range that would exceed a query limit returns an error with
  no partial result. A late raw write overlapping a stored rollup bucket is
  a query error until rollup maintenance runs; `source=raw` remains
  available. These refusals — and an over-wide range, an explicit step or
  start a requested tier cannot preserve, and rollup work or storage limit
  overruns — are 400 client errors.
- The extension and servers move to the 0.11 compatibility line together:
  each declares a `0.11.0` floor for the other. The data ABI is unchanged.

### Fixed

- Native `query_range` without an explicit `step`: with a `start` off a
  tier's grid, tiered results were bucketed differently from raw ones;
  both paths now share one epoch-aligned output grid, and every stored
  rollup bucket falls inside exactly one output bucket.

## [0.10.0] — 2026-11-28

### Added

- `delete-scope:<start>:<stop>:<metric>:<filter-json>` — a hidden-column
  command that deletes every raw and rollup chunk of the series matching a
  label scope, from a window, and then removes any series left with no
  data. The window is widened to whole chunks: a chunk straddling either
  edge is deleted whole. The metric segment is optional and empty for a
  global scope; `last_insert_rowid()` reports the number of chunks deleted
  (raw + rollup). Pairs with `POST /api/v1/admin/delete` on the metrics
  server — `metrics:maintenance`, same as `flush` and `backup`. The logs
  and traces planes do not take this command: their records either age out
  via retention or are truncated outright.
- `after_series_id=<id>` on both series-discovery routes
  (`/api/v1/series` and `/prometheus/api/v1/series`): a keyset cursor that
  returns only series with ids strictly greater than `id` in the route's
  canonical order. Rows at or below the cursor are never materialized, so a
  page keeps memory proportional to the page. Invalid, negative, or
  out-of-range cursors are a query-validation error / an empty page.
- `retention:<n>[s|m|h|d]` on `timeless_metrics` and `timeless_traces`,
  mirroring the logs command: the same value grammar as the CREATE arg,
  persisted to `_meta`, applied to the live engine at once, and enforced at
  the next flush/optimize boundary.
- A stale marker over text import: a sample whose value is `StaleNaN` is
  the stale marker — a real stored sample with the marker's bit pattern,
  not an ordinary NaN. The PromQL route honors it: a series whose newest
  sample within the lookback is the marker is not in the instant vector,
  and a range shows no points for the marker and nothing after it until the
  next sample arrives. Aggregates and rate/increase windows exclude it too.
  Native dashboard routes (`/api/v1/query`, `/api/v1/export`) and native
  series/label discovery do not.

### Changed

- `POST /api/v1/import/prometheus` answers `200` with
  `{"points":N,"errors":M}` when the body carries lines it could not read
  (the logs plane's partial-success shape); a body fully read keeps the
  `204` contract. The scrape report's `samples_scraped` now reports the
  stored point count instead of an estimated line count.
- An instant selector and the instant-sum fast path now charge one point
  per series against `max_work_points`, not every point in the lookback
  window. Storage-point accounting (`max_storage_points`) is unchanged and
  still bounds what is decoded to find the answer, so an instant selector
  no longer refuses on a window whose points are all decoded to answer one
  point per series.
- A duplicate timestamp across chunks is kept once, with the last write
  winning — in range, batch, prefix, latest, window, aggregate and
  compaction paths alike, and in the chunks themselves. The series
  catalog counts raw rows as stored, so `/api/v1/series`' point figures
  can still exceed the number of points a query returns.
- Out-of-order writes (a chunk whose coverage starts before an existing
  chunk's start — backfill re-ingesting an overlapping export) are kept
  once per timestamp, in a stable engine order, with later writes winning.

### Removed

- The scrape-side sample-line counter (`count_samples`, `trim_ascii`) is
  gone; the scrape path reports the stored point count instead.

## [0.9.0] — 2026-10-11

A new compatibility line: the metrics engine's storage contract changes.
The 0.9 extension and servers require each other. Read the [upgrade
guide](docs/UPGRADE.md#metrics-storage-contract-change-in-090) first: the
first start builds indexes on a database an earlier version held in memory,
and an embedded host that commits a point at a time should batch.

### Changed

- **Metrics points are stored when their transaction commits.** A committed
  point is durable and is a row; nothing committed waits in a buffer, and
  the 60-second flush timer is gone. A chunk is written for each series a
  transaction wrote to. Inside an open transaction points are buffered
  until the commit, a savepoint, the connection's own read of the table, a
  maintenance command, 4,096 points for a series, or the buffer budget.
  `flush_interval` now only says whether a table takes a compaction step
  for itself at commit.
- **One index, read from the database (#149).** The series catalog, the raw
  chunk index and the rollup index are no longer copied into memory, for
  any table. `index_cache` bounds the cache of series identities and
  remembered selections; `unbounded` means no bound on that cache. Opening
  a table reads nothing of the store: on a copy of a store with 703,000
  series and 7.9 million chunks a server is ready in 0.8 s with 77 MiB,
  where 0.8.17 took 7.9 s and 1,961 MiB with its index in memory.
- **A metrics read does not wait for a writer (#143).** A read on another
  connection takes no permit and no engine lock and reads its connection's
  snapshot; it is not refused while a write transaction is open and sees
  the transaction once it commits. With four readers beside ingest and a
  sweep at 548,000 series: 18,707 reads, none refused, p99 2.4 ms, where
  0.8.17 answered 3,420, refused 38 after five seconds of retries, and had
  a p99 of 5.1 s. `timeless_stats` reports what is stored as the calling
  connection sees it.
- **A sweep is planned a stretch of series at a time (#148).** Compaction
  and rollup merges read the index 16,384 series ids a step instead of all
  of it in one, and the pass after a sweep's first looks only at the series
  it compacted. Rollup merges are planned only when a rollup chunk may have
  changed. The longest maintenance step at 548,000 series is 265 ms (523 ms
  for 0.8.17 with its index in memory, 1,267 ms with it on disk).
  `compaction_plans` now counts sweeps planned.
- **Batched reads fetch labels for the series that answer**, not for every
  candidate: `timeless_latest`, `timeless_aggregate`, the grid and window
  kernels and the rollup batches. A timeless-acct frame of 33 metrics, each
  with about 16,000 series of which 280 are live: 56 ms, where 0.8.17 took
  119 ms.
- The metrics server's sweep no longer waits between steps for reads in
  flight; `compact_yield_count` and `compact_yield_total_ns` stay at zero.
- `series_on_disk` and `chunks_on_disk` in `timeless_stats` are always 1.

### Removed

- The in-memory index mode, its transaction journal, the reload and append
  delta for another process's writes, and the legacy filesystem chunk store
  (`FsStore`) with its `import` benchmark tool. `Engine::new` is replaced by
  `Engine::in_memory`, over an in-memory store for tests and tools.

### Fixed

- A rollback discards a compaction or rollup merge plan made from rows it
  undid, and a plan's chunks are identified by more than their row id,
  which SQLite gives out again.
- A read no longer overwrites the retention and rollup ladder a writer has
  changed and not yet committed.
- `last_insert_rowid()` is what the statement set, whatever the table
  stored for it at commit.

## [0.8.17] — 2026-10-11

Upgrade notes: a metrics table whose index is on disk (`index_cache` a
size; the extension's default for a table it creates) has its raw chunk
index rebuilt with more columns and gains a rollup chunk index the first
time a connection that can write opens it: a few seconds per several
million chunk rows, once. Until then a read-only connection reads from
memory, as before. An older extension opening the store afterwards works
with the new indexes. A table read `unbounded`, as the metrics server's is
unless `TIMELESS_METRICS_INDEX_CACHE` says otherwise, has no chunk index and
is not touched.

The merge target of a compressed metrics chunk is now 2,048
points (was 32,768). Maintenance cuts existing larger chunks down to it, a
bounded step at a time, the first time it runs on a store that has them; on
a 582-million-point store that was two minutes of work in all. A table
sampled no more often than every five minutes with a seven-day raw window
has no chunk that large and is not rewritten. Raw retention removes whole
chunks, so a store whose chunks spanned days may shrink to its configured
window at the same time.

### Added

- A metrics table whose catalog is on disk (`index_cache` a size) now reads
  its rollup chunk index from disk too, and so holds nothing in memory per
  rollup chunk (#144). The store gains a second partial index,
  `<t>_rollups_series_ts`, over rollup rows, and the raw one,
  `<t>_chunks_series_ts`, now also covers `ts_max`, `point_count` and
  `encoding`, so chunk totals, retention's search and a compaction plan are
  answered from the index instead of from chunk rows. On a store of 702,000
  series, 3.9 million raw chunks and 5.5 million rollup chunks:

  | | `unbounded` | size, 0.8.16 | size, now |
  |---|---|---|---|
  | server ready after start | 8.7 s | 5.0 s | 0.8 s |
  | heap after start | 1,945 MiB | 475 MiB | 40 MiB |

  Results are the same in both modes, through rollup passes, merges,
  retention of a tier, rollback and clearing.
- `TIMELESS_METRICS_INDEX_CACHE` tells the metrics server where to read the
  index from (`unbounded`, or a size). It applies to an existing database
  during startup, in one start. Unset, nothing changes: new databases are
  `unbounded` and existing ones keep their setting.
- A second process reading a table beside its writer no longer reloads the
  whole index each time the writer compacts, merges rollups or applies
  retention, when the table's index is on disk (#146). A reader's first
  read after such a change took 1.85 s on a 228,000-series store with the
  index in memory, and takes 42 ms with it on disk. With the index in
  memory the reload is as it was.

### Changed

- A rollup cycle passes over a tier it has already rolled up to the same
  coverage end: an hourly tier's coverage end moves once an hour, so at a
  five-minute sweep eleven cycles in twelve had nothing to do for it and
  still looked at every series. A tier is looked at again when a sample
  older than what it covers arrives, a transaction rolls back, rollup chunks
  are deleted, another process writes, or the ladder changes. Sweep CPU in
  the 548,000-series fleet benchmark: 119.1 s over 26 rounds before, 112.8 s
  after, with the index in memory.
- With the index on disk, a maintenance sweep reads the index a stretch of
  series at a time instead of a statement a series. The same benchmark:
  144.5 s of sweep CPU (it took about five times the in-memory figure
  before), for the same chunks; ingest is faster there (28.5 s against
  37.3 s), so the writer's work in all is 193 s against 168 s. Its longest
  step is longer than in memory (1.3 s against 0.5 s), because a plan
  reads the index from disk.
- A compressed metrics chunk holds at most 2,048 points, and a larger one is
  cut down by compaction. A read decodes a chunk whole, so reading one moment
  of a densely sampled series' older data cost a decode of up to 32,768
  points a series. On a 10-second-interval store of 230,000 series, the 33
  `timeless_latest` reads behind one screen of a moment three days back took
  866 ms before and 184 ms after; at six days, 977 ms and 176 ms. Storage is
  unchanged within noise (payload 98 MiB before, 103 MiB after), for 419,000
  raw chunks instead of 252,000 (#145).

### Fixed

- The servers create their databases with `auto_vacuum = INCREMENTAL`, as
  they always meant to. The pragma was issued after `journal_mode = WAL`,
  which writes the header, and SQLite only takes `auto_vacuum` before that:
  every database a server created had `auto_vacuum = 0`, and `PRAGMA
  incremental_vacuum` (which `dbhealth` recommends) did nothing. Databases
  created by earlier servers keep mode 0 until a one-time `VACUUM` (#79).
- OTLP/JSON `intValue` is stored as a number whether it arrives as a JSON
  number or, as the protobuf JSON mapping spells a 64-bit integer, as a
  decimal string. It was stored as it arrived, so the attributes of a span
  sent as JSON by a standard exporter were strings where the same span sent
  as protobuf had numbers. A value that is not a 64-bit integer is rejected
  (#80).
- A label index was called stale after the newest series was removed (by
  retention, for a series nothing had been stored for), because the
  catalog's highest id was then below the index's watermark. A connection
  that could not rebuild it, a read-only reader beside the writer, read the
  whole catalog into memory instead until enough new series were created.
- A metrics table whose catalog is on disk (`index_cache` a size) no longer
  reads its raw chunk totals again after every flush and compaction step.
  The totals are an aggregate over every raw chunk row, and rollup
  settling and every statistics read ask for them, so the first of either
  after a write scanned the chunks table: about 1.5 s for one scan of a
  store with 3.9 million raw chunks. They
  are now moved by what each flush and compaction wrote, and read again
  only after a rollback, a retention delete, or another process's append.
  Opening such a table no longer reads them at all; the first statistics
  read or retention pass does (#144).

## [0.8.16] — 2026-10-11

Upgrade notes: the first writable open of a metrics table settles its
`<t>_chunks_series_ts` index. A table whose catalog is held in memory
(`index_cache='unbounded'`, which the metrics server uses) drops it; a table
whose catalog is on disk has it rebuilt over raw rows only, once (a few
seconds per several million chunk rows). An older extension opening the
store afterwards works with either shape.

### Added

- **The metrics server reports how long things take, and how long it was
  blocked (#141).** `/select/metrics/stats` carries duration histograms for
  maintenance steps, scheduled flushes, and reads (a count per bucket from
  10 ms to above 10 s, total, and longest), with the writer thread's CPU time
  beside the two writer-side ones: wall time less CPU time is time blocked on
  a lock, the disk, or kernel write throttling. It also reports the most
  recent sweep (`compact_last_*`), time reads spent refused behind a writer
  (`api_read_wait_ns`), the write-ahead log's high water
  (`wal_high_water_bytes`), busy write retries, and
  `rollup_single_bucket_chunks`. `/metrics` serves them as
  `timeless_metrics_maintenance_step_seconds`,
  `timeless_metrics_scheduled_flush_seconds`, and
  `timeless_metrics_read_seconds` histograms with their CPU, error, retry,
  and last-sweep series. `timeless_stats` gains `rollup_single_bucket_chunks`.
- **Signal servers warn at startup when their database is on btrfs with
  copy-on-write (#142),** where rewritten pages fragment the file and the
  kernel can stall the writer for seconds; the servers README says where to
  put a database and how to convert one.

### Fixed

- **A write refused as busy is tried again (#140).** The metrics writer
  waits up to five seconds for reads in flight before a transaction. When
  that ran out (one long read is enough), the ingest batch was failed back to
  its sender, a flush was skipped until the next interval, or a maintenance
  sweep was abandoned. Each is now attempted up to five more times before its
  error is reported; the refusal comes before the statement has changed
  anything.

### Changed

- **A metrics table keeps its `(series_id, ts_min)` chunk index only while
  it is read, and then over raw rows only (#138).** Every flush inserts a
  chunk row per active series, and their index entries land all over the
  index, so each flush and each compaction step rewrote essentially the
  whole index into the WAL and again at checkpoint. With the catalog in
  memory nothing reads that index: the engine builds its chunk index from
  the rows when it opens. Such a table now has no index, and a table whose
  catalog is on disk indexes `WHERE resolution = 0`, which every chunk-index
  query asks for. The index follows `index_cache` at the next open. On a
  copy of a 700,000-series store, the flush of one 400,000-point scrape wrote
  46–49 MiB, where 0.8.14 wrote 620 MiB. In plain SQLite on that store, the
  same flush writes 237 MB of WAL with the old index, 121 MB with a raw-only
  index, and 24.5 MB with none.

## [0.8.15] — 2026-10-11

Upgrade notes: the first maintenance sweep after upgrading merges a store's
backlog of one-bucket rollup chunks, in bounded steps. On a 700,000-series
store with 61 hours of hourly rollups that was one 134-second sweep writing
about 6.5 GB, once.

### Fixed

- **Rollup chunks of a live series merge as they arrive (#137).** A group's
  chunks were merged as one run in time order, and only once the run was
  twice its largest member, so a 64-bucket chunk held back every newer
  one-bucket chunk until there were 64 of them. On a 700,000-series store
  after 61 hours, 9.2 million of 9.8 million hourly rollup chunks held a
  single bucket, and the rollup tiers held more payload than the raw data.
  Runs are now built from the newest chunk backwards over neighbours of
  similar size, so a group holds a logarithmic number of chunks. The first
  sweep after upgrading merges the backlog in bounded steps: on a copy of
  that store, 11.7 million rollup chunks became 3.3 million in one 134 s
  sweep whose longest step was under a second, with rollup query results
  unchanged.

## [0.8.14] — 2026-10-11

Upgrade notes: a metrics table used directly through the extension now
flushes and compacts for itself. Once the oldest buffered point has waited
`flush_interval` (60 seconds unless set), the next ingest statement flushes
every buffer and takes one bounded compaction step. Before, points were
flushed only when a series had buffered 4,096 of them or on the `flush`
command, and nothing was compacted unless asked. An embedder that runs its
own flush and compaction passes `flush_interval='off'` (or issues the
`flush_interval:off` command) to keep that. The metrics server does so.

### Added

- `timeless_metrics(flush_interval=...)`, the `flush_interval:` command, the
  `flush_interval` key of `timeless_stats`, and the capability
  `query_surfaces.timeless_metrics.flush_interval`.
- `timeless_stats` reports `write_buffers`, `released_series` and
  `chunks_on_disk`.

### Changed

- A metrics table whose catalog is on disk (`index_cache` a size) also reads
  its raw chunk index from the store's chunk rows rather than holding it in
  memory (#132). At two million series such a table opens holding about
  6 MB.
- Metrics write buffers no longer hold memory for series that are not being
  written: a drained buffer is released, a committed transaction's large
  journal frames are dropped, and a buffer's first point needs no
  allocation (#132).
- Reads of a metrics table whose catalog is on disk are faster where they
  are selective: chunk metadata and payloads come from one read, small
  label and chunk-bound fetches are primary-key lookups, and an eighth of
  `index_cache` remembers the series a repeated selection found until the
  set of series changes (`selection_cache_entries` in `timeless_stats`). A
  19-series raw frame at 500k series: 173 -> 101 us (70 with the catalog
  in memory).
- Metrics buffered points over the 256 MiB buffer budget are flushed,
  largest buffers first, at the end of an ingest statement.

## [0.8.13] — 2026-10-10

Upgrade notes: a 0.8.13 metrics server asks the extension for
`index_cache='unbounded'`, so a paired upgrade keeps the series catalog in
memory as before. The first start builds each existing metrics store's label
index once before serving (about 9 s per million series). A table created
directly through the 0.8.13 extension, without the argument, reads its
catalog from disk behind a 64 MB cache; an embedder that wants the previous
in-memory behaviour for a new table passes `index_cache='unbounded'`. That
includes a pre-0.8.13 server run against the 0.8.13 extension, which does
not pass it.

### Added

- **The metrics series catalog lives on disk, and how much of it is held in
  memory is a setting (#132).** Every metrics table now keeps a label index
  beside its series catalog (`<t>_labels`, `<t>_postings`), maintained in
  the same transaction as each series created or removed. The new
  `index_cache` argument and `index_cache:<value>` command choose how the
  catalog is read: a size (`64MB`, `0`, ...) reads it from disk behind a
  cache of that size that maps a series' identity to its id, so memory no
  longer grows with the number of series; `unbounded` also holds the whole
  catalog in memory for the lowest read latency. **A table created without
  the argument uses `64MB`**; the bundled metrics server asks for
  `unbounded`, and records it on existing stores. A table created by an
  older extension has no setting and behaves as `unbounded`, exactly as
  before, and its label index is built on its first writable open (in
  20,000-series batches; about 9 s per million series, once).
  `timeless_stats` reports `index_cache`, `series_on_disk` and
  `series_resolve_cache_entries`, and the capability document advertises
  `query_surfaces.timeless_metrics.index_cache`.

  At 2 million series with the catalog on disk and a full cache, against
  the catalog in memory: a steady ingest cycle 8.5 s against 9.5 s; a fresh
  process opens in 4.0 s holding 1.9 GB against 13.8 s and 4.6 GB;
  selective reads within about 2x of memory, and large catalog reads about
  2x. With no cache at all, ingest is 5.4% of a five-minute interval.
  [Measurements](tools/bench/results/2026-10-10_index_cache_engine.md).

### Fixed

- **A selective label selector no longer costs the whole metric (#133).**
  The bounded `timeless_series` path, the one servers use, examined every
  series of the metric and tested its labels; it now takes its candidates
  from the label index, as the unbounded path did, and the in-memory lookup
  no longer copies the metric's whole posting list first. At 2 million
  series a 19-series selection fell from 102 ms to under 0.3 ms. **The
  catalog work budget counts the candidates examined**, so a selector with
  an equality matcher that selects one series now examines one.

### Changed

- **Creating a series costs more.** Each new series also writes its label
  index rows (about nine): at 500,000 new series, 8.9 s with the catalog on
  disk and 10.2 s in memory, against about 6.5 s before. Steady ingest is
  unaffected. The metrics database grows by about 100 bytes a series.
  Index bytes are never part of a compression figure: `bytes_on_disk` and
  `bytes_per_point` remain payload only (#136 tracks the creation cost).

## [0.8.12] — 2026-10-08

### Added

- **Selector-less label discovery answers from the label index.**
  `timeless_label_values` takes `metric` as optional: without it, it returns
  the values a key takes across every series, and key `__name__` returns
  metric names. A filter still requires a metric. A new
  `timeless_label_names(tbl [, metric])` lists label names. Both are
  advertised as `all_series` in the capability document. Metrics servers use
  them for `/api/v1/labels` and `/api/v1/label/<name>/values` without
  selectors, falling back to the catalog pass against an extension that does
  not advertise them. On a 628k-series live store these requests fell from
  2.7–3.6 s to 5–10 ms, with byte-identical responses.

### Fixed

- **The 10-second metrics flush no longer walks the whole store (#125).** Each
  scheduled flush computed the retention high water by walking every chunk and
  partition buffer, and walked every partition to find buffered points, even
  when nothing had arrived. At 628k series that averaged 238 ms per tick, about
  a third of the writer's time. Retention now checks its advance guard against
  a never-lowered upper bound on the newest timestamp first, so the walk runs
  only when the high water may have moved a slice. A flush with nothing
  buffered returns at once. An idle flush at that scale fell from 110 ms to
  5 ms.

- **Victoria-compatible request forms are accepted (#129).**
  `GET /api/v1/export` takes Prometheus/VictoriaMetrics `match[]` selectors
  as well as `metric=`; several selectors are a union, each series exported
  once, and label parameters still narrow the result.
  `/select/logsql/query` takes LogsQL by `GET` (`query=`) as well as `POST`,
  and both take VictoriaLogs' `start`, `end`, and `limit` arguments: the
  range intersects the query's own `_time` filter and accepts unix, RFC 3339,
  `now`, or a duration such as `15m`; a positive `limit` caps the result as a
  final `| limit` would. A `GET` without `query` is the native parameter API,
  unchanged.
- **LogsQL exact filters on fields other than `level` no longer read the
  whole time range (#130).** A filter the API rechecks itself (`kind:="exit"`,
  `service:="..."`) asked the extension for every row the work limit allowed,
  so the window was ordered and decoded to return the first page. Candidates
  are now read in pages that grow from the requested limit and stop when it
  is met, bounded by timestamp so ingest between pages cannot repeat or skip
  a row. On a local 86,828-entry plane (in-process, median of 10),
  `kind:="exit" | limit 100` fell from 54 ms to 7 ms and a common
  `service:=` from 136 ms to 7 ms.
- An exact string match on any key in `TIMELESS_LOGS_INDEX_KEYS`, not only
  `service`, `host`, `path`, and `status`, now prunes blocks by posting list:
  a rare value (`kind:="recording"`) fell from 209 ms to 11 ms with `kind`
  indexed. A rare value on an unindexed key still reads the window.

## [0.8.11] — 2026-10-07

Metrics maintenance at fleet scale: hundreds of thousands of series, at most
one sample each per scrape (#118, #126). On a synthetic copy of a live
547,763-series fleet scraped every five minutes with the 1h/1d/30d rollup
ladder (`metrics_sparse_compaction_bench`, #119), compared with 0.8.10 and
#120 alone, over 37 five-minute slots: sweep CPU 2,712 s → 236 s, sweep wall
time 6,870 s → 309 s, bytes written 523 GB → 24 GB, transactions 310,580 →
5,244, worst sweep 234 s → 29 s. #120 alone was already ~10× below 0.8.10 in
sweep CPU. Over 72 slots the longest single maintenance step is 0.63 s, where
the 4-hourly rollup merge used to hold the writer for 50 s.

### Fixed

- **Beginning a transaction no longer walks every series (#120).** Each
  SQLite transaction took a buffer mark for every partition, so every
  compaction step and ingest batch paid O(series); at 558k series that was
  ~72% of the writer's CPU. Marks are now recorded on a partition's first
  change in the transaction, and rollback restores only those.
- **A rollup merge no longer runs as one transaction (#123).** Every four
  hours the 1h tier merged a chunk per series in a single step (50.6 s at
  547k series). Merges are now planned when a sweep's rollup cycle completes
  and taken a bounded batch per step.

### Changed

- **Rollup maintenance runs at most one cycle per sweep (#123).** A sweep
  restarted the cycle — an index walk, a pass over every (tier, series) group,
  and a merge — each time it wrapped. `compact-step` accepts an optional fifth
  field, the sweep number, and the metrics server sends it. **Servers now
  require extension 0.8.11 or newer** (`server_minimum_extension`).
- **Compaction steps take up to 1,024 series and stop after 100 ms (#121).**
  The 64-series cap set the transaction count (~8,900 per sweep at 550k
  series). Steps now go in series order and read their sources in one
  statement; a step past its time budget leaves the rest of its selection at
  the front of the plan.
- **Flushes persist in series order, in batched store calls (#124).** Rows
  were inserted in hash order, so each compaction step rewrote hundreds of
  scattered pages, nearly all of a sweep's ~12–15 GB of writes at 550k series.
  Flush time at that scale fell from 11–14 s to ~1 s.
- **Scheduled compaction collects one-point raw chunks into runs (#122).**
  `compact-step` leaves the raw chunks of a series still being written until
  it has four of them or 1,024 points, then compresses them together in one
  rewrite. An explicit `compact` and the embedded engine still compress every
  raw chunk (`MetricsCompactionBudget::raw_min_chunks`, default 1).
- **A sweep is planned a series at a time (#125),** copying out only the
  chunks that form a group, instead of copying every eligible chunk first.

### Added

- `metrics_sparse_compaction_bench`: a high-cardinality, sparse compaction
  benchmark through the server write path (#119).

## [0.8.10] — 2026-10-07

### Fixed

- **A metrics compaction step no longer costs more as the store grows
  (#118).** To decide which replaced chunks could be deleted, every bounded
  step walked the entire chunk index and hashed every surviving chunk, so a
  64-series step took about a second at 6.7 million raw chunks. A fleet
  writing ~390,000 points every five minutes across ~1 million series built a
  backlog compaction could never clear and held a core between imports. A
  chunk stored as its own row is now deleted directly; the index is consulted
  only for chunks packed into a shared file, and only for those files. One
  64-series step over 4.8 million chunks fell from 1,142 ms to 1.3 ms and no
  longer depends on index size.

### Changed

- Native release bundles now target Linux x86-64, Linux AArch64, and macOS
  Apple Silicon. Intel macOS users can build the extension and servers from
  source; future releases no longer wait for an Intel macOS package job.
  Existing release assets, including `v0.8.9`, are unchanged.

## [0.8.9] — 2026-10-03

### Fixed

- **Selective metrics reads skip unrelated chunk-index gaps (#116).** The
  batch reader introduced in 0.8.8 scanned every chunk between its first and
  last selected series. Exact-name PromQL queries could therefore slow down
  as unrelated series accumulated. The reader now seeks past long gaps while
  scanning short gaps sequentially. Paired local SQL benchmarks with 161
  matching series in a 152,000-series catalog are 8.2–8.4× faster; broad and
  half-catalog queries remain within −2.4% to +3.2% of the previous reader.
  Results, ordering, and work-limit behavior are preserved. See the
  [baseline and comparison](tools/bench/results/2026-10-03_catalog_growth.md).

### Added

- Reproducible catalog-growth benchmarks with dense, sparse, and
  single-series controls, plus alternating reads through two extensions on
  the same database to check performance without fixture or load-order bias.

## [0.8.8] — 2026-10-03

### Fixed

- **Strict trace bounds, batch units, and batch reserved bytes (#98, #99,
  #100).** `WHERE start_ts/duration_ns >/</>>` on traces no longer
  collapses to inclusive bounds (plan-suffix normalization with checked
  ±1, mirroring logs). `flat-v0` log batches (documented milliseconds)
  scale ×1000 into `timestamp_unit='us'` tables instead of silent
  1000× time-travel. Nonzero batch reserved bytes are rejected on all
  batch paths per the must-be-zero contract.
- **Upgrade capability and dotted-table routing (#101, #102).**
  `capabilities()` advertises `timeless_upgrade`, and its spec resolves
  against `PRAGMA database_list` so bare dotted table names stay in
  `main` (one quote layer stripped from schema-qualified names).
- **FFI panic audit (#103).** Every `unwrap`/`expect`/index reachable
  from virtual-table callbacks now returns a SQL error: bounds-checked
  batch decoding, fallible frame decoders, checked cursor rows and argv
  slots, a fallible schema planner, and a panic-free scheduler tick.
- **Insert-contract pins (#104, #105).** `NULL` for trace flags and
  dropped-value counters is documented as storing `0` (the OTel
  default); empty/whitespace metric labels mean `{}` on row insert,
  matching batches, TVF filters, and omitted labels.

### Improved

- **Batch ingestion and query pruning, all A/B-measured on Ultra 9 185H
  (#106–#115, `tools/bench/results/2026-10-03_pre_perf_baseline.md`).**
  Tier-1 admission +25–33% (flat-JSON byte cursor), Tier-2 admission
  ~2.3× (partitioned bulk append), regex-filtered queries ~2–4×
  (process-wide regex cache, filter-before-clone), wide batch range
  ~−10% (single-sweep index walk), substring pruning −7–16% (no
  materialization), logs Tier-1 ~+10% (single-parse metadata).
  Neutral-kept: chunked term inserts, batched single-series reads,
  batched flush persist. One reorder attempt (ordinal join) regressed
  +25% and was reverted with evidence.

## [0.8.7] — 2026-10-03

### Fixed

- **A compaction sweep ends, is planned once, and merges small chunks
  (#92, #93).** A store written to at a steady cadence by thousands of
  series kept its sweep going: every step planned afresh over the whole
  chunk index, took the few raw chunks flushed since the last, and
  compressed them by themselves, and nothing merged chunks that small. On
  a workstation after 13.6 hours of per-process series that was 3.3
  million chunks of 3.8 points, one core, two gigabytes, and queries
  refused as busy. Three changes:
  - The metrics server passes the time a sweep began as its cutoff
    (`compact-step:…:<cutoff>`, new optional argument): a chunk whose newest
    sample is at or past it waits for the next sweep, so a sweep over a
    store being written to ends. Direct SQLite hosts pass the same.
  - A sweep is planned once from the index for its cutoff and stepped
    through; a step costs its budget, not the size of the store. A group
    whose chunks retention has taken meanwhile is passed over, and a sweep
    found empty is not planned again until a chunk has been added. The
    bounded rollup cycle that shares the sweep's steps reads its series
    from the index once, at the cycle's start, where every step walked
    every chunk. `timeless_stats` reports `compaction_plans` and
    `compaction_planned_groups`; `/metrics` has them as
    `timeless_metrics_compaction_plans_total` and
    `timeless_metrics_compaction_planned_groups`.
  - Compressed chunks of one series merge size-tiered by count as well as
    by fill: smallest first, a chunk joining a run only while it is no
    larger than what the run holds, and a run of four or more merged.
    Thirty-point chunks become one chunk a day in about six rewrites of
    each point; a large chunk is never rewritten for a small arrival. A
    series not written in the last hour has ended, as a process's does,
    and its pieces are put together once, however few. The fixed
    1,024-point arrival of the size-tiered fixture is now rewritten 2.5
    times over its life rather than 1.5.
- **A sweep's step no longer walks the index.** With the sweep planned once,
  three walks of the whole chunk index were still made at every step: the
  metrics server read the extension's statistics before and after each
  step, to say what the step had done, and the bounded rollup cycle found
  the newest sample again. On a two-day store of 139,484 series and 433,001
  chunks, 3,300 steps a sweep, that was a quarter of a core. The server now
  reads the counters only for a traced sweep; the rollup cycle keeps the
  newest sample of its start; and a rollup step writes at most its budget
  of chunks, looking at up to 64 times as many groups to find them, so the
  groups with nothing to roll up no longer take a transaction each.
- **A sweep yields to reads (#94).** A read is several statements, each
  admitted only while no writer holds or waits for the gate, and begun
  again from the first when one is refused; a sweep whose steps followed
  each other ten milliseconds apart refused a PromQL read every time for as
  long as it ran, and the read was answered `storage is temporarily busy`
  after five seconds. Between two steps the metrics server now waits, for
  up to half a second, while a read is in flight. `compact_yield_count` and
  `compact_yield_total_ns` say how often and how long.
- **Retention removes the series it has left nothing of (#82).** When a
  maintenance pass prunes the last raw and rollup chunk of a series, the
  series goes too: its catalog row, its registry entry, and its label
  postings, inside the same transaction and journaled for rollback. A store
  whose series come and go (processes, containers, jobs) no longer holds
  every series it has ever seen in memory and on disk. Series with buffered
  points, or created in the pruning transaction, are kept. `timeless_stats`
  reports `retention_series_removed`; `ChunkStore` gains `delete_series`.
- **Rollup chunks are merged (#81).** Each rollup pass wrote one chunk per
  series and tier, and nothing merged them: a 5-minute bucket cost 13 bytes
  and an hourly one 44 on a day-old store. `rollup` and `compact` now merge
  a group's neighbouring chunks size-tiered (four or more, together at least
  twice the largest, cut at 256 buckets, since retention is chunk-granular
  and a tier may overrun its window by a chunk), and a series with no raw chunk
  left has its pieces put together once. On a 26-hour store of 44,654 series,
  406,241 rollup chunks became 104,923 in six seconds and the rollup payload
  halved; every bucket reads as before. `timeless_stats` reports
  `rollup_merge_chunks_removed` and `rollup_merge_chunks_written`.
- **A changed window applies at the next maintenance pass.** `rollups:` and
  `retention:` reset the retention floor, so a shortened tier is pruned at
  the next flush or compaction rather than once the newest sample has moved
  a slice of the old window.
- **Strict log time bounds retain limit pushdown (#89).** Integer `<` and `>`
  bounds, including half-open ranges and one-sided paging, now use the same
  bounded ordered scan as equivalent inclusive bounds. Empty ranges and i64
  overflow edges return no rows. SQLite rechecks non-integer bound values.
- **Series discovery accepts time windows (#88).** Both series routes accept
  inclusive Unix-seconds or RFC 3339 `start`/`end` bounds and return only series
  with a raw sample in the window. Catalog timestamps prove recent activity
  without decoding chunks; bounded public-SQL probes resolve historical gaps.
  Omitting both bounds preserves catalog discovery, including empty series.
- **Unordered logs stream projected blocks (#77).** Unordered SQL scans and
  the logs API's metadata reductions retain one decoded block plus the live
  buffer snapshot. Unused messages and metadata are skipped, rich metadata
  avoids an unused string-pair projection, and SQL no longer duplicates each
  row's metadata JSON. Existing typed filters, grouping, work limits and
  cancellation remain in force. New public capabilities and counters expose
  streaming and retained-row work without changing the storage format.

## [0.8.6] — 2026-09-29

### Changed

- **Stored points decoded and points kept are bounded apart.** One bound,
  `..._MAX_WORK_POINTS`, covered both what a query decoded from storage and
  what it held while evaluating. A chunk is decoded whole, so a query about
  one moment inside a chunk of 16,384 points was charged all of them for the
  few it kept, and a ranking over a history of large chunks was refused for
  what it threw away. Measured, decoding costs about 5 ms a million points;
  it is the points kept that memory depends on. Decoding is now bounded by
  `TIMELESS_METRICS_PROMQL_MAX_STORAGE_POINTS` (default `5,000,000`), checked
  from the chunk index before any payload is read, and `..._MAX_WORK_POINTS`
  (default `100,000`, unchanged) bounds the points a query keeps from the
  windows it reads and every intermediate vector. The native range, export,
  latest, and window routes bound their storage reads by the new setting
  too. A query refused for what it kept says so: `work point limit N
  exceeded (M points kept from storage)`. (`servers/crates/timeless-metrics-api`)

## [0.8.5] — 2026-09-26

### Added

- **Bounded `prune-after:<unix-seconds>` repair command for metrics.** It
  removes whole raw and rollup chunks whose coverage begins after the cutoff,
  sweeping every persisted tier. This is the operator path for samples stored
  under a mistaken timestamp unit: a collector that emitted milliseconds into
  a seconds table lands samples tens of thousands of years out, they never
  match a query, and — being newer than every retention cutoff — retention can
  never remove them. Block-granular; returns `1` while more rollup chunks
  remain. (`crates/timeless-core`, `crates/timeless-ext`)

### Changed

- **Metrics catalog reads get dedicated, decoupled limits.** The 0.8.4 query
  budget charged catalog metadata against `..._MAX_RESPONSE_BYTES` and
  `..._MAX_WORK_POINTS`, so a small discovery response could fail on a
  high-cardinality store, and raising the catalog ceiling forced the response
  cap up with it. Catalog reads now use `..._MAX_CATALOG_SERIES` (default
  `1,000,000`) and `..._MAX_CATALOG_BYTES` (default `256 MiB`); `0` disables
  either ceiling. The PromQL selector catalog is bounded by them too, where it
  was previously unbounded. Catalog rejections now name the setting to raise.
  Defaults and sizing guidance are documented in the
  [server API reference](docs/SERVER_API_REFERENCE.md#cardinality-and-query-limits).
  (`timeless-metrics-api`)
- **Metrics catalog reads stream rows instead of materializing the whole
  catalog.** `timeless_series` records the ordered series ids in `xFilter` and
  builds one row per `xNext`, so a full-catalog read no longer clones every
  series' labels into memory at once; ordering is unchanged
  (`metric_name`, `series_id`). The native discovery routes that only
  accumulate distinct label names or values now stream the catalog through a
  visitor instead of building a `Vec<SeriesMeta>`. Row order is unchanged.
  (`crates/timeless-core`, `crates/timeless-ext`, `timeless-metrics-api`)

### Fixed

- **The metrics VictoriaMetrics import rejects implausible timestamps.** The
  wire contract is milliseconds, so a value outside 1900..=2100 is a unit
  mistake (seconds, microseconds, or nanoseconds). Such a line is counted as
  an import error and skipped instead of being stored, which previously let a
  single mistaken sample poison the reported `oldest/newest_timestamp_seconds`
  range and the UI's data range. (`timeless-metrics-api`)

## [0.8.4] — 2026-09-13

### Added

- **Sampled HTTP request spans with W3C trace-context propagation (issue
  #54, first slice).** `TIMELESS_<SIGNAL>_OTEL_TRACES_REQUEST_SAMPLE_RATIO`
  turns on `Server` spans named `<METHOD> <route template>` for requests that
  fail with a 5xx, take at least `..._REQUEST_SLOW_MS` (default 1000), or
  carry a sampled `traceparent`, plus the configured fraction of the rest.
  The attribute set is fixed: signal, method, route template, status code,
  duration, sampling reason, and the result-row count header; never paths,
  query strings, headers, bodies, identities, or client addresses. The layer
  wraps auth so rejections are visible by status, excludes health/readiness/
  self-metrics and the OTLP ingest route, and shares the bounded exporter
  queue. Unset leaves request tracing off with no cost; the unsampled
  decision path costs about 3 µs per request in a debug-build microbenchmark.
  Per-request storage-contention attributes are not yet included.

- **Logs and traces maintenance sweeps emit one bounded OpenTelemetry span
  each (issue #53).** `TIMELESS_LOGS_OTEL_TRACES_ENDPOINT` and
  `TIMELESS_TRACES_OTEL_TRACES_ENDPOINT` enable a `timeless.logs.optimize` /
  `timeless.traces.optimize` span per scheduled optimize/retention sweep,
  carrying the backlog the sweep saw, the budget it chose, the extension's
  before/after block, entry, byte, and elapsed-time deltas, the result, and
  an event only when the pass takes at least 50 ms. Nothing per request,
  entry, span, block, or ingest is traced, so a traces server may export
  into its own OTLP route without recursing (a real-extension test pins
  this). The exporter, its `..._HEADERS`/`..._CA_CERT`/sampling/bounds
  settings, `StorageStats.otel_traces`, `/health.otel_traces_state`, and the
  `timeless_<signal>_otel_traces_*` self-metrics are shared with the metrics
  server through `timeless-api-common`.

- **The metrics OpenTelemetry exporter is observable and configurable
  (issue #55).** `StorageStats.otel_traces`, `/health`'s `otel_traces_state`,
  and new `timeless_metrics_otel_traces_*` self-metrics report the exporter
  as `disabled`, `starting`, `healthy`, `dropping`, or `failing`, with exact
  queued, enqueued, dropped, attempted, succeeded, failed, and exported span
  counts, the last success/failure times, and a bounded last-error text. New
  `TIMELESS_METRICS_OTEL_TRACES_HEADERS` / `..._HEADERS_FILE` carry
  authentication headers without placing credentials in the URL or logs,
  `..._CA_CERT` pins a private CA, `..._SAMPLE_RATIO` samples sweeps, and
  `..._QUEUE_SPANS`, `..._BATCH_SPANS`, `..._EXPORT_DELAY_MS`, and
  `..._EXPORT_TIMEOUT_MS` bound the transport. Out-of-range or unusable
  settings fail startup with an error that names the setting and never a
  header value.

### Changed

- **The metrics OTLP transport is the server's own `reqwest` client.** The
  exporter previously pulled in a second `reqwest` major version with no TLS
  support, so an `https://` endpoint passed validation but could never
  connect. Export now runs on one bounded worker thread with an exact
  drop-on-full queue; ending a span never blocks maintenance, a stalled
  collector costs at most the export timeout per request, and shutdown
  flushes for at most twice that timeout before counting the remainder as
  dropped.

### Fixed

- **Installation and onboarding instructions agree (issue #67).** Published
  release status has one canonical source, separate from unreleased features
  and compatibility floors. The install commands select and checksum the
  native archive on Linux/macOS. Server examples describe opt-in auth and
  POST-only flush; dbhealth examples build and load its separate extension.
  A documentation gate executes the SQL examples and checks cold reopen.
- **Environment contracts expand shared OpenTelemetry settings (issue #68).**
  The scanner reads the actual constructor prefixes and suffixes, including
  shared production helpers and grouped documentation rows. Undocumented
  settings and unused documentation entries still fail validation.
- **Shell verification runs directly on Linux and macOS (issue #69).** CLI,
  correctness, crash, and dbhealth suites select the native library suffix
  and support explicit existing-library overrides. Backup assertions compare
  canonical paths, and legacy fixtures follow the owned catalog table.

- **SQL-created logs can be served with their stored timestamp unit (issue
  #66).** `TIMELESS_LOGS_TIMESTAMP_UNIT=ms|us` selects the unit, defaulting to
  `us`. Mismatches fail before policy, writer-PRAGMA, or ledger changes and
  name the required setting. The quickstart declares microseconds and shows
  serving the same database over HTTP; existing millisecond tables need no
  data conversion.
- **Log discovery follows index-key changes (issue #65).** Reindexing
  transactionally refreshes the owned fields/services companions, including
  adding and removing them. Configuration freshness is recorded in the
  inventory; explicit schema maintenance repairs older stale definitions.
  User objects, newer definitions, and unchanged companions are preserved.

- **OTLP trace ingestion follows request encoding (issue #64).** JSON and
  protobuf both accept bounded gzip requests. Full success leaves partial
  success unset and returns the matching export-response encoding; empty
  exports succeed. Errors, including authentication and size-limit failures,
  use OTLP Status messages. Unsupported content encodings return HTTP 415.

- **All metrics read routes enforce configured budgets (issue #61).** Native
  latest, export, range, and discovery requests, including Prometheus
  discovery aliases, now enforce result, work, response-byte, and deadline
  limits. Catalogs stop before unbounded metadata copying, latest queries
  check work before payload reads, and response serialization stays bounded.
  Rejected requests release their reader for subsequent queries. The metrics
  server requires the matching extension's bounded query capabilities at
  startup; range-grid limits do not restrict raw export lengths.
- **Metrics companion catalogs read their owning database (issue #62).**
  `timeless_<source>_series` is now a read-only catalog table with unchanged
  visible columns. It remains bound to its local source across attachment
  aliases, standalone reopens, and backup copies. The explicit `schema`
  command upgrades only this companion from version 1 to version 2; other
  objects remain at version 1. The dbhealth extension supports it too.
- **Server ownership follows the resolved database path (issue #63).**
  File and directory symlink aliases use the same lease and SQLite WAL path.
  A shared lease rejects a second server across all signals, and legacy
  per-signal locks remain held for compatibility. Linux and macOS reject
  hard-linked databases. Documentation now states that embedded applications
  do not participate in server leases and require an explicit owner handoff.
- **Reading a signal table preserves user views and schema (issue #59).**
  Companion installation and upgrades now run only during table creation or
  through the explicit `schema` maintenance command. Name collisions fail
  before mutation, DDL and inventory roll back together on failure, current
  definitions are idempotent, and newer definitions are never downgraded.
  Inventory ownership follows the database file across attached aliases.
- **Metrics retention preserves declared windows and historical imports
  (issue #58).** The server's implicit seven-day wall-clock prune is disabled
  by default. The extension continues to apply the table's data-time policy;
  optional additional expiry requires `TIMELESS_METRICS_RAW_RETENTION_SECS`.
  Startup logs and JSON stats report both policies. See the upgrade guide
  before upgrading a deployment that relies on the previous cutoff.
- **Ingest byte budgets remain bounded under contention (issue #60).** Queued
  requests reserve their full rounded size against the configured capacity,
  including when another request holds some or all permits. Oversized requests
  reserve the whole gate; cancelled waiters return their partial reservations.

- **The dbhealth-only extension no longer breaks `ALTER TABLE` on its host
  database (issue #56).** `CREATE VIRTUAL TABLE ... USING dbhealth` installs
  the metric companion view `timeless_<table>_series`, which selects from the
  `timeless_series` table-valued function, but `libdbhealth_ext` registered
  only the health modules. The view was unresolvable, and because SQLite
  validates every view on `RENAME COLUMN`, `DROP COLUMN`, and `RENAME TO`,
  every such ALTER on any table in the database failed with
  `no such table: main.timeless_series`. The dbhealth registration now also
  registers `timeless_series`; existing databases need no migration because
  the view definition is unchanged and resolves as soon as a fixed extension
  is loaded. The standalone dbhealth gate now proves the companion views and
  all three ALTER forms on fresh and reopened databases.

## [0.8.3] — 2026-09-10

### Added

- **Optional, deliberately scoped OpenTelemetry tracing for scheduled metrics
  compaction.** Setting `TIMELESS_METRICS_OTEL_TRACES_ENDPOINT` emits one
  OTLP/HTTP protobuf span per compact/rollup sweep and events only for committed
  steps taking at least 50 ms. The span records step totals, the maximum step,
  reader retries during the sweep, transaction budgets, and success or error.
  Export uses a 256-span drop-on-full background queue, 64-span batches, and a
  two-second timeout, so unavailable observability cannot backpressure the data
  plane. HTTP requests, individual samples/chunks, the logs and traces servers,
  and other OTel signals remain explicitly out of this initial slice.

### Fixed

- **Metrics compaction is size-tiered and bounded by actual source work
  (issue #52).** Metrics flushes now persist raw chunks for a cheap first
  durability boundary; maintenance compresses raw peers separately from
  compressed merges. Compressed chunks merge only when the result is at least
  half full and at least twice the largest input, preventing each new append
  from rewriting one growing tail. Scheduled transactions are capped at 64
  series, 262,144 input points, and 4 MiB of encoded input, and cumulative
  raw/merge step, chunk, point, byte, and elapsed-time counters are available
  through `timeless_stats`, the metrics stats API, and compaction spans.

- **Timeless-native HTTP errors now use one versioned contract (issue #46).**
  Native query, discovery, administration, and maintenance failures contain
  stable `error` and `reason` codes, with optional client-safe detail and no
  leaked storage internals. Invalid administration JSON now fails in that
  envelope, and overlapping backups use `backup_in_progress`. Prometheus,
  MetricsQL, Jaeger, OTLP, Victoria-compatible ingest, and Prometheus text
  exposition retain their established compatibility shapes.

- **Native logs query parameters fail closed (issue #46).** Malformed or
  overflowing `start`/`end` bounds now return a stable 400 response instead of
  disappearing into an unbounded query, and unsupported `order` values no
  longer silently select descending order. The `field_values` default remains
  1,000 but is explicitly clamped by the deployment result ceiling, while an
  over-limit value supplied by the client is rejected.

- **Writer-gate ownership survives SQLite connection-pointer reuse (issue
  #48).** Write holders and read permits now compare a connection's raw address
  together with a monotonically assigned registration generation. Virtual
  tables and cursors retain that exact identity through teardown, and late
  connection-scope cleanup cannot remove a newer registration at the same
  address.

- **The LogsQL `replace`/`replace_regexp` cancellation contract no longer has
  a 1 ms pre-reader race in its production-gate regression (issue #49).** The
  HTTP deadline includes request parsing and regex compilation, but the storage
  cancellation counter begins only after reader admission. The focused test
  now leaves the same small amount of pre-reader headroom already used by its
  `extract_regexp` sibling, while still forcing and verifying cancellation of
  the 16,384-row transform.

- **LogsQL field-qualified text matchers retain their actual semantics (issue
  #51).** The simple non-boolean parser path handled exact, typed, and several
  function filters directly but accidentally skipped case-insensitive, regex,
  substring, and prefix matchers after a field name, compiling inputs such as
  `_msg:~"(?i)bootfile"` as literal exact values. Those matchers now use the
  same typed predicate forms as logical/filter-pipeline expressions. The POST
  form also rejects unsupported `_time`, `time`, `start`, and `end` parameters
  explicitly instead of ignoring them; time bounds remain part of the LogsQL
  expression. Retryable query read conflicts return HTTP 503 with
  `Retry-After`, and unexpected executor faults carry the non-sensitive
  `query_execution` reason instead of an unclassified internal envelope.

- **Scheduled metrics compaction no longer holds the sole writer gate for an
  entire production-scale sweep (issue #50).** Live diagnosis found 64
  compact/rollup passes averaging 7.2 seconds while discovery retried writer
  conflicts for only five seconds. The metrics server now drains raw
  compaction and rollup work through resumable SQLite transactions capped at
  64 raw series and 64 rollup groups
  transactions, with a reader-admission pause between commits. Rollup
  watermark lookup is constant-time instead of scanning every historical
  chunk in a group. JSON stats expose maintenance step count, maximum step
  time, and read retries separately from stats retries. A conflict that still
  exhausts the bounded retry window is returned as retryable HTTP 503 with
  `Retry-After: 1`, rather than a raw internal 500, and a successful read
  clears a latched transient busy error.

## [0.8.2] — 2026-09-07

### Fixed

- **The first logs or traces flush after upgrading a legacy database no
  longer self-locks while initializing durable storage counters.** `v0.8.1`
  issued a nested `INSERT ... SELECT` from the virtual table's `xUpdate`
  callback when the new `stats_*` metadata rows were absent. SQLite blocked
  that nested write against its own shadow-table reads, leaving the writer
  gate held and making health and query requests fail with retryable busy
  errors until the process was killed. The migration now computes the same
  exact baseline with a read-only scan and writes it with a separate `VALUES`
  statement before applying the current flush delta. A cold-reopen regression
  covers both legacy logs and traces stores.

## [0.8.1] — 2026-09-07

### Changed

- **The auth audience convention is pinned to `timeless-<signal>` (issue
  #46).** `authctl policy init` already wrote it and `authctl mint` copies the
  policy's `audience` into the token, so authctl-managed deployments were
  always self-consistent; the verifier compares only `claims.aud` against
  `policy.audience` and never had a canonical value. What was missing was a
  documented convention for hand-written policies and third-party minters, and
  verifier fixtures that modelled a shared `timeless-data-plane` audience the
  tool never produces. The fixtures now use the per-signal form, an authctl
  round-trip test pins the shape where it is produced, and
  SERVER_API_REFERENCE.md states the convention along with the fact that the
  verifier does not enforce it (the separate `signal` check is the primary
  control; a per-signal audience is defence in depth).

### Added

- **Backpressure rejections carry `Retry-After` (issue #46).** A bare 429 or
  503 tells a client it was throttled but not when to return, and guessing is
  what turns backpressure into a retry storm. `queue_wait_exceeded` (429) and
  `queue_unavailable` (503) now send `Retry-After` in whole seconds, derived
  from the subject's own `max_queue_ms` rather than a guessed constant, with a
  1-second floor since RFC 9110 has no sub-second form. Rejections a retry
  cannot fix — bad credentials, wrong tenant, oversized payload — deliberately
  carry no hint. `RateLimit-*` headers are deliberately not sent: they
  describe a quota over a time window, while the limit enforced here is
  `max_concurrent_requests`, a concurrency cap with no window.

### Fixed

- **LogsQL caps user-supplied regex source length (issue #46).** All three
  user-facing pattern entry points — the `~"..."` filter, `replace_regexp`,
  and `extract_regexp` — bounded the compiled program with `size_limit` but
  not the pattern text, so an unauthenticated request could hand the parser an
  arbitrarily long expression and pay compile cost proportional to it. They
  now share one `compile_user_regex` helper carrying a 1 KiB source cap,
  matching `MAX_REGEX_PATTERN_BYTES` in the metrics server (whose comment
  already claimed to mirror the LogsQL posture — it does now). The rejection
  echoes only a bounded prefix of the offending pattern.

- **Overlapping backups are refused instead of queued (issue #46).** A backup
  occupies a signal's single writer for its whole duration — flush, the entire
  optimize backlog, a WAL checkpoint, then the copy — so every queued ingest
  waits behind it. Concurrent `POST /api/v1/backup` requests each queued
  another full backup, letting an authorized caller stall ingest for as long
  as it kept calling. All three signals now admit one backup at a time and
  answer `409 Conflict` with reason `backup_in_progress` otherwise,
  making a repeated request O(1) for the writer. The route is already behind
  the maintenance scope, so this closes the remaining half of the finding.

- **Token clock-skew tolerance is now symmetric (issue #46).** The verifier
  granted `CLOCK_SKEW_SECONDS` (30 s) of leeway to `nbf`, `iat` and
  `not_before`, but compared `exp` against the raw clock, so a minting clock
  running even slightly behind the verifier produced tokens rejected as
  `expired_token` while still inside their stated lifetime. `exp` now carries
  the same bounded allowance. Leeway applies to CLAIMS only: `exp`/`iat`/`nbf`
  come from the minting side and need a second clock reconciled, while
  `key.not_before`, `key.expires_at` and `key.revoked` come from the policy
  file this verifier reads — revocation in particular must take effect
  promptly rather than be softened by a skew allowance.

### Added

- **`auto_optimize` is now a table argument and a runtime command on
  `timeless_logs` and `timeless_traces`.** `auto_optimize='off'` at CREATE, or
  `INSERT INTO t(t) VALUES ('auto_optimize:off')` at any time; both persist to
  `_meta` and survive reconnects, and a positive value retunes the flush
  interval instead of disabling it. This controls only the FLUSH-PATH pass,
  which rides whichever statement happens to fill the buffer, inside the
  host's write transaction. The default is unchanged and no meta row is
  written when the argument is absent, so existing stores and hosts that only
  send `flush` keep exactly the behaviour they have.

### Changed

- **The logs and traces servers now opt out of flush-path compaction.** Both
  already run a budgeted, backlog-driven `optimize:<budget>` every 30 s
  through their writer queue, so the extension's flush-path pass was
  compacting the same backlog a second time — inline on an ingesting
  statement. They now issue `auto_optimize:off` on every writer boot (after
  the schema and capability checks, so an incompatible table still fails with
  its own error) and pass `auto_optimize='off'` at CREATE, which also corrects
  databases created before the argument existed. Measured on 1M log entries,
  M1 Max: ingest 4.18 s -> 2.20 s (1.90x) and p99 write latency 87 ms -> 23 ms
  (3.8x), with total work unchanged (4.21 s vs 4.24 s combined) — the
  compaction moves to the scheduled connection, where it drains in budgeted
  passes averaging 68 ms instead of stalling an insert.

### Changed

- **Persisted metrics rollups are opt-in for newly-created standalone API
  databases.** The HTTP query implementation reads the raw/window batch
  surfaces and does not consume the extension's persisted rollup tiers, so
  creating millions of unused rollup rows only spent memory and I/O. Set
  `TIMELESS_METRICS_ROLLUPS` to a ladder such as `1h@30d,1d@365d` to opt in;
  new databases default to none. Unset configuration preserves an existing
  database's ladder, while explicit `none` disables future rollup production
  and lets scheduled compact maintenance drain historical rollup rows in
  bounded 65,536-row transactions.

### Fixed

- **Signal servers no longer treat the graceful-shutdown deadline as a
  30-second uptime limit.** Metrics, logs, and traces wrapped the complete
  Axum serve future in the drain timeout, so a healthy process exited after 30
  seconds without receiving SIGTERM or Ctrl-C. The deadline now starts only
  after the shutdown signal is observed; normal serving is unbounded, while
  maintenance teardown, final flush/checkpoint, and storage joins retain the
  same 30-second ceiling. The production fault gate now also captures child
  exit status and log tails when a server disappears.

- **Metrics rollup indexes now scale as compact grouped arrays instead of a
  per-row metadata B-tree.** Each `(series, resolution)` owns one sorted vector
  of 32-byte row entries, preserving duplicate timestamps by durable rowid
  while removing raw-chunk floats, locations, repeated keys, and B-tree node
  overhead from every rollup. SQLite recovery streams rows directly into the
  grouped index instead of staging a second all-rollups vector, and automatic
  rollup retention deletes at most 4,096 rows per maintenance pass.

- **Metrics readiness and routine stats no longer scan the complete chunk
  table.** `/ready` is a constant-time process/readiness probe, startup
  validates virtual-table ownership without invoking `timeless_stats`, and
  payload row/byte totals are maintained transactionally in `_meta` (with one
  cached aggregate fallback for legacy databases). Rollup counts come from the
  in-memory index, and metrics omits exact per-index `dbstat` accounting because
  computing it would make every health or Prometheus scrape scale with the
  database.

- **Logs and traces now use the same bounded observability model.** Their
  `/ready` endpoints report only process readiness and build identity, while
  `/health`, `/metrics`, and stats endpoints retain the detailed operational
  view. Payload, optimizer-source, posting-list, duration, trace-index, and
  attribute-Bloom totals are maintained transactionally in table metadata,
  with a cached one-time aggregate fallback for legacy databases. Routine
  stats no longer count multi-million-row indexes or walk `dbstat`;
  `index_bytes` is now `NULL` at the SQL boundary and the server compatibility
  gauges report `0`.

## [0.8.0] — 2026-09-03

### Added

- **Observability schema v1: friendly companion views install with every
  signal table.** Creating a `timeless_metrics`, `timeless_logs`, or
  `timeless_traces` virtual table now installs a family of public views in
  the same transaction, so ordinary SQL users get stable, readable shapes
  without reproducing expert recipes (MySQL Performance Schema spirit;
  #20, #21, #27). Naming is deterministic — `timeless_<source>_<kind>` —
  and every object is recorded with its schema version and a human
  description in a shared `timeless_schema_inventory` table, which is the
  source of truth for removal and the capability query for what is
  installed. Traces: `_spans` (hex IDs, native plus human-readable UTC
  timing), `_summary` (per-trace counts, envelope timing, root
  rows/state, ordered service set, `completeness` always `'unknown'` —
  the exact `TSQ-04`/`TSQ-05` retained-snapshot semantics), `_services`,
  `_operations`, `_errors`, `_roots`. Logs: `_entries` (verbatim typed
  metadata, unit-baked friendly time), `_services` and `_fields` (only
  for declared index keys). Metrics: `_series` (catalog reads only) and
  `_latest` (exact arg-max join; tied timestamps return all tied rows).
  Every body reads only public surfaces — no shadow tables, no new
  evaluators — and is validated against the object catalog in
  `docs/OBSERVABILITY_SCHEMA.md` by the query-contract harness.

### Changed

- **Companion-view lifecycle.** Installs are collision-safe (a foreign
  object at a derived name fails the `CREATE` before anything is
  touched), idempotent, and rollback-safe; `DROP TABLE` removes exactly
  the objects the inventory attributes to that source. Opening a
  database refreshes stale definitions best-effort — per object, by
  version — so releases migrate views automatically with no separate
  upgrade step; read-only opens keep working with what is installed,
  and stale shapes fail loudly at query time rather than returning
  wrong rows. View bodies never schema-qualify their sources, so
  installed views survive direct opens, backup copies, and `ATTACH`
  under any alias. All three signal vtabs are now marked Innocuous
  (metrics already was), so companion views resolve under
  `trusted_schema=off` in a stock `sqlite3` shell. Traces and logs
  base-table reads through the views are vtab scans with their existing
  pushdowns; `timeless_capabilities()` gains an `observability_schema`
  key. Lifecycle and compatibility policy:
  `docs/OBSERVABILITY_SCHEMA.md`.

- **The query-limit body pre-check is now scoped to form-urlencoded
  request bodies.** The authorization middleware scanned every request
  body for `limit=`/`max_rows=`-style fields regardless of content
  type, so an ingest payload whose message text contained
  `limit=999999` could be spuriously rejected with `422
  query_rows_exceeded`. The pre-check now applies only to
  `application/x-www-form-urlencoded` bodies (the Prometheus POST
  shape); other content types skip it, and actual result rows remain
  enforced downstream by the verified result-row header. Requests
  POSTing query forms without a content type lose only the redundant
  pre-check — the server-side limit still applies.

- **User-supplied regular expressions are budgeted on the metrics
  server.** Label matchers and `label_replace()` patterns compiled with
  the regex crate's defaults (10 MiB program budget, no length cap) on
  an unauthenticated request path. Patterns are now capped at 1024
  bytes with a 1 MiB compiled-program budget — the posture the LogsQL
  side already had — and oversized patterns return a clean `400`
  before any compile work. Legitimate label filters are unaffected.

- **Ingest admission is now bounded by queued payload bytes, not just
  batch count.** The writer command channels held up to
  `queue_batches` × 10 MiB of body bytes (2.5 GiB by default) before
  backpressuring producers. All three servers add a bytes-based
  admission gate — 128 MiB by default, configurable via
  `TIMELESS_<SIGNAL>_QUEUE_BYTES` — that admits ingest requests while
  queued payload stays under the bound and holds each request's
  reservation until the writer applies its batch. A batch larger than
  the whole gate is admitted alone rather than deadlocking the
  producer. The metrics plane additionally now reports insert failures
  to the ingesting caller directly instead of deferring them to the
  next flush, backup, or barrier.

- **`POST /api/v1/flush` is now the only flush route on all three
  servers.** The logs server accepted `GET` only and the traces server
  `GET, POST`; a state-changing durability barrier behind `GET` is
  crawlable, prefetchable, and cacheable, so any unauthenticated
  request — a browser preload, a link scanner — could trigger WAL
  flushes on an open deployment. Metrics was already `POST`-only.
  `GET` now returns `405`; update scripts and dashboards that issued
  `GET`.

- **The admin key is header-only.** `TIMELESS_ADMIN_KEY` previously
  also accepted `?admin_key=` on administrative routes; a key in the
  URL leaks into access and proxy logs, browser history, and `Referer`
  headers. Present it via the `x-timeless-admin-key` header instead.
  Keys are constrained to visible ASCII (an HTTP header-value
  constraint); query-string attempts now fail closed.

## [0.7.9] — 2026-09-02

### Added

- **`timeless_stats` reports block ts-span shape for logs and traces.**
  New keys `block_mean_ts_span`, `block_max_ts_span` and
  `block_over_target_count`. Block pruning is by ts range, so block WIDTH —
  not block count — decides how many blocks a range query must decode.
  Nothing in the stats surface reported width, so a pruning regression was
  invisible while block counts, byte totals and the optimize counters all
  looked healthy. A rising `block_over_target_count` means the
  compressed-merge path is re-merging already-compressed blocks. Additive:
  existing consumers select stats keys by name.

### Fixed

- **Incremental log compaction no longer welds time-distant blocks
  together.** `plan_compressed_segment` sorts candidates by entry count so
  similar-sized tiers pair up and satisfy the 2x growth rule; that pairing
  is blind to time, and merging two blocks an hour apart produced one block
  spanning the union of their ranges, gap included. Range pruning then paid
  that width on every overlapping query. Open-window merges now also
  require the merged span to stay within `merge_span_growth_limit` (2x) of
  the span the sources actually cover. Closed windows remain exempt and
  still coalesce unconditionally, so a straggler is deferred to its
  window's close rather than stranded. On the 1M-entry `bench-logs`
  fixture: mean block span 198,935 ms -> 55,777 ms, max 2,948,717 ms ->
  98,635 ms, blocks over target 15 -> 0, the service+level+range query
  15.9 ms -> 6.9 ms, and `optimize` 263.8 ms -> 29.6 ms, for +0.7%
  storage (9.03 -> 9.09 B/entry). Ingest throughput is unchanged. Traces
  is deliberately untouched: `SpanEngine` has no closed-window exemption,
  so the same guard could strand blocks there, and its queries never
  regressed.

## [0.7.8] — 2026-08-30

### Changed

- **All three signal servers now bound the WAL with the same embedded
  profile.** Every writer connection sets `wal_autocheckpoint = 1000` — a
  passive checkpoint attempt near ~16 MiB of WAL on metrics and traces
  (16 KiB pages) and ~4 MiB on logs (default 4 KiB pages) — replacing the
  metrics/traces value of 10000 and the logs writer's inherited SQLite
  default, plus `journal_size_limit = 67108864` so checkpoints truncate the
  WAL file back to at most 64 MiB instead of leaving it at its high-water
  size. Both are per-connection settings applied on the writer's open path
  every boot (the logs store-creation connection gets the same two bounds).
  The logs writer additionally gains the `cache_size = -128000`,
  `mmap_size = 2147483648`, and `temp_store = MEMORY` tuning the metrics and
  traces writers already had, so the three planes' writer profiles match.
- **Each server runs a periodic truncating checkpoint.** A new maintenance
  task sends a `WalCheckpoint` command through the writer queue every 300 s;
  the writer executes one best-effort `PRAGMA wal_checkpoint(TRUNCATE)`
  (shared `periodic_wal_checkpoint` in `timeless-api-common`), bounded by
  the connection's existing 5 s busy timeout. A complete pass is silent; a
  busy pass surfaces its `(busy, log, checkpointed)` counts through the
  maintenance-error log line and is retried on the next interval. Previously
  no plane truncated the WAL outside the backup and shutdown paths. Server
  behavior only; no extension, SQL, or data-ABI change. GUIDE §8 now
  documents the recommended embedded WAL profile and checkpoint cadence.
- Storage virtual tables and raw table-valued functions now push a plain SQL
  `LIMIT` down as a scan bound when no offset or residual filter can require
  more rows. Small exploratory queries no longer decode an entire matching
  range merely to discard it above the virtual-table boundary.
- Authentication route classification is explicit, including read scope for
  both live-tail POST routes, and admin keys supplied in query parameters are
  decoded before comparison.
- The extension FFI panic policy is documented: exported callbacks contain
  Rust panics at the SQLite boundary, while invariant-only internals remain
  fail-fast during development.

### Fixed

- Hardened untrusted-input paths: batch reservations and string decoding are
  allocation-bounded, batch byte arithmetic is checked on 32-bit targets,
  and batch result ordering is validated in release builds before results are
  associated with requests.
- Log virtual tables now reject the wrong shadow-table module reliably, and
  trace attribute filtering handles stored JSON `null` without confusing it
  with a missing key.
- Dropping storage pins now reclaims retired blocks promptly instead of
  waiting for unrelated later work.
- Legacy schemas are upgraded through explicit supported transitions rather
  than being silently accepted by newer code.
- Spike shadow-table identifiers are quoted safely, and dbhealth maintenance
  has a single scheduler owner with canonical database-path matching.
- CI actions are pinned to immutable revisions, and new Rust compiler
  warnings in the batch path have been removed.

## [0.7.7] — 2026-08-23

### Added

- `timeless_stats` gained a persistent `ingest_raw_bytes_total` key for logs
  and traces: the lifetime logical row bytes made durable by flushes (ts +
  level + message + metadata per entry; 50 fixed bytes plus every string
  field per span — the demogen ground-truth definition). It accrues in the
  same transaction that first persists the entries' blocks, so a rolled-back
  ingest never counts, and optimize, merges, retention, and reopen never move
  it. Additive stats key; no data-ABI change. Metrics deliberately has no
  counter — its raw side is exactly `16 × total_points`.

- **All three signal servers now export the honest storage split.** Each
  plane's `/metrics` exposition and stats JSON publish, as separate series:
  `timeless_<signal>_storage_bytes` (engine data-block payload only),
  `timeless_<signal>_index_bytes`, `timeless_<signal>_wal_bytes`, and a raw
  comparator — `timeless_metrics_raw_ingested_bytes` (16 B x total points)
  and `timeless_logs|traces_raw_ingested_bytes_total` (the engine's
  persisted ingest-raw counter). Logs and traces additionally export their
  persisted `compression_input|output_bytes_total`. A compression ratio is
  raw versus storage bytes; index, WAL, freelist, and whole-file sizes are
  operational series and never part of one. Additive gauges; storage
  contract tests reconcile every value against the public `timeless_stats`
  surface. (Pre-existing `*_disk_size_bytes` / `*_index_size_bytes` gauges
  are unchanged for scraper compatibility.)

- `tools/demogen`: on-demand synthetic telemetry for demos — a detached
  CLI plus a `libtimeless_demogen` loadable extension driving seed /
  tick / follow / report from a sqlite3 prompt through the public Tier 2
  batch surface. Repo tooling only; not part of the release artifacts.

### Fixed

- With auth enabled, `POST` to the live-tail routes (`/select/logsql/tail`,
  `/select/timeless/api/spans/tail`) now requires the `:read` scope its GET
  twin and the documentation already claimed, instead of falling through the
  path heuristics to `:write`. A tail streams admitted data; its POST form
  only carries the filter parameters.

## [0.7.6] — 2026-08-20

### Added
- **Traces gained a live tail**: `GET|POST /select/timeless/api/spans/tail`
  streams admitted spans as `application/x-ndjson`, the streaming twin of
  `/select/timeless/api/spans`. Logs have had one since the query surface
  landed; traces had no route and no hub behind one, so a subscriber had
  nothing to attach to and simply received nothing — indistinguishable from a
  system producing no spans.

  Filters are the search surface's live-matchable parameters under the same
  names — `service`, `name`, `kind`, `status` — so one filter moves between a
  search and a tail unchanged. Time bounds and paging are deliberately absent:
  a live stream is already bounded by now, and there is no page to skip to.
  `attributes` additionally takes a JSON object of span attributes that must
  all match exactly, which is how a stream pins itself to one host.

  Matching happens server-side, per subscriber, before serialisation. A row
  carries the dashboard row shape plus `service`, so a streamed span and a
  searched one describe the span identically. A `kind` or `status` outside the
  enumerated set, or an `attributes` value that is not a JSON object of
  scalars, is rejected rather than ignored: accepting `kind=srever` would
  stream nothing and look exactly like a system with no matching spans.

  Spans publish only once storage has durably accepted the batch, so a
  subscriber never sees a span a search would not return. Slow consumers drop
  spans rather than backpressuring ingest.

- `timeless_traces_tail_spans_sent_total`,
  `timeless_traces_tail_spans_dropped_total` and
  `timeless_traces_tail_active_subscribers` in the traces `/metrics`
  exposition — what distinguishes a quiet system from a saturated subscriber.

## [0.7.5] — 2026-08-20

Recorded after the fact; the release itself carried no changelog entry.

### Fixed
- The metrics scrape endpoint reported `samples: 0` for every successful
  scrape. Samples are now counted from the body before it moves into the
  ingest queue, so the number reflects what was actually scraped.

## [0.7.4] — 2026-08-15

Deploy verification of v0.7.3 on production caught the CLP pruning work
landing one layer too low for LogsQL, plus a long-standing merge-planner
flaw the investigation surfaced. Same-day patch, verified against a
production backup before tagging.

### Fixed

- LogsQL word/phrase filters now reach the storage layer: a word-bounded
  match implies substring containment, so the phrase (or the longest
  message literal a predicate's top-level conjunction requires) rides
  the `message_contains` pushdown as a pruning superset while the exact
  word-boundary postfilter keeps its semantics. Previously every LogsQL
  text filter decoded the full window regardless of storage-layer
  pruning — the issue #2 failure shape at a different layer.
- Closed-window final compaction: low-volume level partitions could
  never reach the merge fill floor, stranding trickle blocks in every
  closed hour forever (a production store had 7,655 stranded ~20-entry
  blocks, growing ~2,400/day). A window that ended a full merge span
  before the store's newest data now coalesces unconditionally; open
  windows keep the anti-amplification guards. The production store
  converged 8,030 -> 709 blocks in two optimize passes.
- `message_contains` absence is now provable on every codec: non-template
  blocks scan their self-contained message column alone (no timestamp,
  level, or metadata work), so absent needles prune codec-1/2/4/5/6/7
  blocks too. On the production backup with the default 100k work cap:
  a 6-day absent-needle query went from erroring to 0 entries decoded in
  436ms with all 709 blocks pruned, and decoded work now equals matched
  rows for real needles.

## [0.7.3] — 2026-08-15

### Added

- Prometheus self-metrics: `GET /metrics` on each data plane's own port
  serves the `/health` operational stats in text exposition format
  (version 0.0.4) — counters with `_total` suffixes, gauges for storage,
  queue, and file accounting, and a `timeless_build_info` info-metric
  carrying the plane's build identity (name, version, commit, target,
  profile) so version drift between environments is visible on any
  Prometheus-compatible dashboard. The endpoint is exempt from
  authentication exactly like the probe endpoints; it exposes the same
  data `/health` already serves unauthenticated. New stat surface only —
  no new instrumentation.

- Grouped aggregation: `stats by (fields...)` in LogsQL — one output row
  per distinct group-value tuple, every existing stats function supported
  (the grouped path partitions rows and runs the ungrouped kernel per
  partition, so semantics are identical by construction). Group output is
  ordered lexicographically by group values; combine with
  `first N by (alias desc)` for top-N. Group cardinality is bounded by
  the existing state-item and state-byte limits.
- Logs store policy without SQL: `TIMELESS_LOGS_INDEX_KEYS` (create new
  stores with the allowlist; reindex an existing store once at startup
  when it differs) and `TIMELESS_LOGS_RETENTION` (`<n>[s|m|h|d]`, unit
  suffix required; applied to new and existing stores). New extension
  command `retention:<n[s|m|h|d]>` persists and applies a retention
  window on a live logs store; shadow-meta reads now accept TEXT or
  BLOB representations of the same value.

### Changed

- Trigram message-index upgrade path: a store that did NOT opt into
  `message_index='trigram'` sheds any `tg:` postings automatically at its
  first optimize after upgrade — opt-in is the only way to carry the
  index's storage cost. Opted-in stores are untouched and now compose
  with CLP-dictionary pruning. New command `message_index:<none|trigram>`
  makes the opt-out (immediate posting drop, ~27% of index weight on
  measured corpora) and re-opt-in explicit.
- `message_contains` queries prove absence and skip decode work using the
  CLP dictionaries codec-8 blocks already store. Block-level: a needle
  that cannot occur in a block (template text is digit-free; every
  variable carries a digit; token-confined needles like IPs and hex ids
  resolve as full literals against the Str-variable dictionary) skips the
  block entirely. Sub-block: rows whose template provably cannot render a
  matching message advance the decode cursors without materializing
  strings, and rich metadata parses only for rows that actually match.
  `max_work_entries` now charges the rows actually decoded, so
  wide-window selective queries succeed under budgets far smaller than
  the window. Measured on a 2.1M-entry production corpus: every needle
  class 3–12x faster, zero storage cost. New `timeless_stats` keys:
  `query_clp_pruned_blocks`, `query_clp_skipped_rows`.

## [0.7.2] — 2026-08-12

### Added

- Live tail for logs: `GET/POST /select/logsql/tail` streams admitted
  entries as NDJSON, filtered by one LogsQL filter expression (the full
  filter vocabulary — `host:x`, boolean combinations, query-backed lists
  resolved once at subscribe). VictoriaLogs-compatible endpoint shape.
  Fan-out is in-memory from the ingest admission path; slow consumers drop
  entries rather than backpressuring ingest, with
  `tail_active_subscribers` / `tail_entries_sent` / `tail_entries_dropped`
  exposed in stats. The extension is untouched — this is server-only.

## [0.7.1] — 2026-08-12

The `v0.7.0` tag records source only: its artifact run failed the release
tool's binary identity check because `timeless-authctl` — newly added to
the bundle inventory — did not implement the `--version` JSON contract the
other binaries speak (the v0.4.0/v0.6.3 precedent: the bad tag stays, the
fix is the next patch). authctl now emits the same identity document, built
from the same build-script env, and the packaging step is exercised locally
before tagging.

## [0.7.0] — 2026-08-12 (source-only tag)

This minor selects a new compatibility line because a documented public
surface changed intentionally: the signal server binaries no longer require
authentication by default (AUTH_OPT_IN_PLAN.md, implemented in full). Per
the pre-1.0 policy the pairing floors move with the line — the 0.7.0
extension floors servers at 0.7.0 and the 0.7.0 servers floor extensions at
0.7.0. Storage data ABI 1 and all batch/frame formats are unchanged; reading
older databases is unaffected.

### Changed

- The three signal server binaries now start with authentication **disabled**
  by default, matching the library `Config::default()` and every comparable
  telemetry server. Set `TIMELESS_AUTH_MODE=required` with
  `TIMELESS_AUTH_POLICY_FILE` to enable token verification. Previously an
  unset `TIMELESS_AUTH_MODE` required a policy file and the binary exited
  with code 2 without one. **Operators who relied on the previous default
  must now set `TIMELESS_AUTH_MODE=required` explicitly.** Deployments that
  already set it explicitly — including every `timeless_stack` deployment —
  are unaffected.
- `/ready` and `/health` no longer require a token, so container and load
  balancer probes work without minted credentials. `/live` was already
  exempt.

### Added

- `timeless-authctl`: Ed25519 keygen, policy scaffolding, and token minting,
  so enabling auth no longer requires implementing a JWS signer or running
  the Elixir control plane. A round-trip test pins the minted tokens to the
  servers' verifier.
- `ClaimLimits` and the optional policy fields now have defaults, so a
  policy file need only state the limits it wants to lower; tokens may omit
  the `limits` block entirely.
- `TIMELESS_ADMIN_KEY`: when set, the administrative routes (scrape target
  management, backup, flush, optimize) additionally require it, independent
  of `TIMELESS_AUTH_MODE` — ingest and query stay open while administration
  closes, following the VictoriaMetrics authKey precedent.

### Fixed

- `GET /api/v1/scrape/targets` no longer returns stored scrape bearer tokens
  or basic-auth passwords. The response reports whether credentials are
  configured without disclosing them.
- Scrape targets can no longer be pointed at link-local addresses (including
  cloud instance metadata), and scrape connections are pinned to their
  validated resolved addresses, closing a server-side request forgery path.
- Backup destinations are confined to a backup root (`TIMELESS_BACKUP_DIR`,
  defaulting to `backups/` beside the database file).

## [0.6.4] — 2026-08-11

The `v0.6.3` tag records source only: its artifact run failed on every
platform because the version bump shipped without refreshed lockfiles and
the release builds use `--locked` (the v0.4.0 precedent — the bad tag
stays, the fix is the next patch). This release is that source plus the
lockfile refresh and the documentation the contract gate flagged:
`docs/COMPATIBILITY.md` pairing keys had been left at the 0.5 line through
three 0.6 releases, and `timeless_pins` was registered without an inventory
row. `docs/RELEASING.md` now records the full pre-tag checklist.

Also defuses a time bomb in the production fault gate: fixture timestamps
were offsets from a hardcoded 2026-08-02 base while the metrics server
prunes at wall-clock now minus 7 days, so from 2026-08-09 the gate failed
everywhere with "overlap snapshot outside admission window" on any commit —
including tags that had passed it before. The base is now the most recent
UTC midnight (alignment and determinism preserved; data at most 24h old).

### Fixed (as unreleased `0.6.3`)

### Fixed

- Compression totals now credit merge passes on the output side
  (`out += merge_out - merge_in`, input unchanged). The 0.6.2 accounting
  excluded merges entirely, freezing the reported ratio at the first-pass
  compression of trickle-sized blocks — low-traffic stores displayed ~1.3x
  while their data sat at its true (order-of-magnitude better) density.
  The output total now tracks the current compressed footprint, so the
  ratio converges to the store's real figure as merges consolidate blocks.
  Transition note: merging blocks compressed before 0.6.2 subtracts bytes
  never added; a saturating floor bounds the skew and retention ages the
  affected blocks out.

## [0.6.2] — 2026-08-11

### Added

- Durable compression totals: each optimize pass persists cumulative
  raw-bytes-in / compressed-bytes-out in the store's `_meta`, in the same
  host transaction as the block swap (raw-compression phase only — merge
  passes re-read compressed input and would distort the ratio).
  `timeless_stats` exports them as `compression_input_bytes_total` /
  `compression_output_bytes_total` for logs and traces, and the signal
  servers expose matching fields. The process-local `optimize_raw_*`
  profile counters reset on restart, so a compression-ratio display backed
  by them read "pending" on a fully compressed store after every restart.
  Pre-upgrade stores start counting from their next optimize.

## [0.6.1] — 2026-08-11

Both workspaces move to the 0.6 compatibility line together: the v0.6.0
extension tag had left the signal servers on 0.5.0, and the capability
baseline moved extension-side only. Servers now version 0.6.1 and floor
extensions at 0.6.0; the extension keeps its 0.6.0 server floor.

### Added

- Auto-optimize in the logs and traces block engines: every 30th flush
  call (including empty heartbeat flushes) consults the exact optimize
  planner and runs one budgeted pass (32,768 entries) when it finds
  actionable work; a raw backlog at or past the budget triggers the pass
  on the same flush instead of waiting out the interval. An extension has
  no timer of its own, so maintenance now rides the one call every host
  already makes on a heartbeat — previously a host that only ever issued
  `flush` (the embedded Elixir engines) accumulated raw blocks forever,
  paying full-size storage and raw-scan query costs until retention
  deleted the data uncompressed. Hosts that schedule `optimize`
  externally (the API services) are unaffected beyond finding an emptier
  backlog. Engine-level opt-out: `auto_optimize_interval_flushes: 0`.
- `timeless_stats('traces')` now exports `compressed_blocks`, `raw_bytes`,
  and `compressed_bytes` (additive), matching the keys the logs stats
  already had — embedded hosts read these to display compression state.

## [0.5.0] — 2026-08-08

The tag points at `daabaf7d39e867be551e04f8a315f130fbe8fd27`. Its
tag-triggered artifact run (`31285260705`) built, identity-checked,
install/remove-drilled, and uploaded all four native archives, produced and
verified the complete outer checksum set, and published the `v0.5.0` GitHub
Release with the four archives plus `SHA256SUMS` as permanent release assets.

### Added

- CLP-style template compression for rich log message columns
  (`CODEC_RICH_TEMPLATE`, codec byte 8; `CLP_PLAN.md`). `optimize()` now
  requests codec 8 for rich log groups: messages split into a per-block
  template dictionary plus typed variable columns (numeric variables ride
  the same pco/zstd encoders as every other column). Every block is
  measured against the codec-7 encoding and silently falls back when
  templates lose, so no block is ever larger than before. Real-corpus
  whole-block wins: 1.29–2.44× on message-dominated rich blocks, ~1.03×
  when the metadata envelope dominates. Ingest/flush is unchanged; all
  prior codecs remain decodable.

### Compatibility

- This minor selects a new compatibility line because of stored-data
  forward compatibility: after this extension runs rich-logs `optimize()`,
  the database contains codec-8 blocks that pre-`0.5.0` extensions refuse
  to decode (they fail loudly, matching the codec-6/7 posture). Reading
  older databases is unaffected — every prior codec stays decodable, and
  no migration runs at open.
- Storage data ABI 1, SQL-surface generation 1, and the batch/frame
  formats are unchanged. The extension/server pairing floors advance with
  the line, as the pre-1.0 policy requires: the `0.5.0` extension floors
  servers at `0.5.0` and the `0.5.0` servers floor extensions at `0.5.0`,
  so a compatibility set upgrades as one unit. Servers load the extension
  in-process, so any handshake-accepted pairing decodes codec 8 through
  the loaded extension; the rollback caveat is a pre-`0.5.0` extension
  pointed at a database already optimized by `0.5.0` (see the upgrade
  guide).

## [0.4.2] — 2026-08-08

The tag points at `abb3787ffba54b2c02dc2e43a6b9e2d6c371bc91`. Its
tag-triggered artifact run (`31281301520`) passed all four native package
jobs and the aggregate checksum gate and published this repository's first
GitHub Release, validating the release path fixed below.

### Fixed

- Completed the tag release path: after all four native package jobs and the
  aggregate checksum gate pass, the workflow now re-verifies the complete
  asset set and publishes the archives plus `SHA256SUMS` as a GitHub Release.
  Write permission is scoped only to the final publication job.

### Compatibility

- Storage data ABI 1, SQL-surface generation 1, batch/frame formats, and the
  minimum `0.4.0` extension/server pairing remain unchanged. This patch only
  advances package identity and release publication behavior.

## [0.4.1] — 2026-08-08

The tag points at `d14a59503d2f54f608a6d424dca3d62b31d9ce34`. Its
tag-triggered artifact run built and uploaded all four intended Linux/macOS
archives and the complete outer checksum set. These are workflow-retained
artifacts; the workflow did not create a GitHub Release.

### Added

- A dedicated deferred-work index covering every non-shipped PromQL,
  MetricsQL, LogsQL, trace-query, and TraceQL row by stable ID, with links to
  its authoritative matrix, regressions, SQL recipes, evidence, findings, and
  resumption prerequisites.

### Changed

- Reworked the root and signal-server READMEs as current product entry points
  while retaining the complete 216-row query record in the maintained
  matrices and evidence documents.
- Updated compatibility, artifact, upgrade, testing, server, and release
  documentation to distinguish source tags, workflow candidates, and complete
  published artifact sets.
- Linked the release tool against its own bundled SQLite so macOS artifact
  identity verification does not depend on Apple's restricted system SQLite.

### Compatibility

- Storage data ABI 1, SQL-surface generation 1, batch/frame formats, and the
  minimum `0.4.0` extension/server pairing remain unchanged. This patch does
  not intentionally remove or reinterpret a public storage or query surface.

## [0.4.0] — 2026-08-08

`v0.4.0` was tagged from `main` at commit
`512f995a038fb4d9ac21ffc4df3df2d3b5b1a217`. Its manually dispatched query
and production gates passed. The tag-triggered artifact run produced and
validated both Linux candidate bundles, but both macOS jobs failed while
linking the release tool against Apple's restricted system SQLite. The
incomplete matrix did not produce the outer checksum set, and no GitHub
Release was published. See the [artifact guide](docs/ARTIFACTS.md) for the
current distribution status; the tag records source, not a complete binary
release.

### Added

- Three standalone Rust signal servers for metrics, logs, and traces, with
  bounded queues/readers, loopback TCP defaults, explicit authentication,
  request/query/resource limits, graceful drain, verified backup, build
  identity, and fail-closed extension/schema negotiation.
- `timeless_capabilities()` with data ABI 1, SQL-surface generation 1,
  exact signal batching/fidelity declarations, public query/result-format
  capabilities, and a source-checked SQL module inventory.
- Stable PromQL float-series evaluation and an explicitly separate MetricsQL
  compatibility tier in the metrics server. Coverage and intentional
  differences are row-addressed in the public feature matrices.
- Strict LogsQL parsing, filtering, transformations, statistics, sorting, and
  pipelines over rich logs. Unsupported syntax fails explicitly instead of
  disappearing between parser and storage.
- Public storage-aware SQL surfaces for packed raw/latest/aggregate/window/
  rollup metrics, bounded log count/value/query statistics, and trace
  service/operation/time-bucket discovery.
- Additive trace-block duration extrema with inclusive pruning, conservative
  legacy decode fallback, bounded metadata-only optimize backfill, capability
  negotiation, and public coverage/work statistics.
- Opt-in exact typed trace-attribute equality for up to eight configured
  span, resource, or instrumentation-scope JSON Pointers. Fixed-size
  per-block negative filters avoid false negatives, surviving spans are
  rechecked exactly, legacy missing metadata decodes conservatively, and
  public stats expose field/row/byte cost.
- Executable SQL equivalents for every matrix row that honestly has a public
  SQL foundation, plus pinned Prometheus, VictoriaMetrics, and VictoriaLogs
  semantic oracles and measured query evidence.
- Rich log batch/codec versions preserving all eight severities,
  microsecond timestamps, and typed nested metadata, while retaining legacy
  log formats.
- Rich trace batch/codec versions preserving parents, kind/status and status
  description, typed attributes, events, resource, and instrumentation scope,
  while retaining legacy span formats.
- An executable in-process Rust embedding mode that registers the same three
  production SQL/storage/query surfaces without HTTP, a NIF, or a sidecar,
  plus a direct libSQL gate covering typed logs, complete rich spans,
  multi-connection reads, and durable reopen.
- Canonical source-checked SQL, server, compatibility, upgrade, embedded-Rust,
  sqld, and artifact/install references that distinguish unreleased source
  capability from actually published artifacts.
- A source-checked final query release report with exact matrix dispositions,
  pinned-oracle coverage, Session 0 versus final evidence, storage findings,
  artifact inventory, deferred prerequisites, and higher-order Elixir
  interface recommendations. Rust contracts keep the append-only finding IDs,
  table structure, terminal statuses, and reported range synchronized and
  reject inconsistent columns in every tracked Markdown table.

### Changed

- Advanced extension and server source versions together from the tagged
  pre-handshake `0.3.0` line to `0.4.0`. The storage data ABI
  remains 1; this prevents an old `v0.3.0` artifact from masquerading as a
  compatible release-server peer.
- Kept PromQL, MetricsQL, and LogsQL parsing in the Rust signal APIs. The
  SQLite extension exposes reusable storage pruning, reductions, packed
  results, and work guards rather than language-specific syntax.
- Made query work, result cardinality, response bytes, cancellation, and
  deadlines bounded before expensive decode/materialization where the public
  surface can enforce them.
- Removed signal-server reads of private shadow tables. Servers now use only
  public virtual tables, scalars, commands, capabilities, and stats. Metrics
  and traces now obtain index allocation and trace optimizer-source sampling
  from additive `timeless_stats` rows, matching the existing logs boundary.
- Preserved extension-owned authoritative batching: 4,096 metric points per
  series, 8,192 log entries, and 8,192 rich spans.
- Split the default loadable-extension feature from opt-in linked Rust
  embedding. The default `.so`/`.dylib` ABI is unchanged; embedded hosts use
  `default-features = false, features = ["embedded"]`.

### Compatibility

- Existing batch/frame magics retain their meanings. New rich batches and
  packed frames use distinct advertised versions; the unversioned
  `raw-series-v0` result remains readable but is not self-identifying.
- A pre-ledger SQLite telemetry database is schema 0. A `0.4.x` signal writer
  adds the idempotent schema-ledger version 1 row only after extension and
  database preflight succeeds.
- A tagged `v0.3.0` extension is not a valid peer for the `0.4.x` Rust signal
  servers because it predates `timeless_capabilities()`. Replace the extension
  and matching servers together.
- Native histogram storage and VictoriaLogs stream identity remain deferred
  until explicit typed storage designs exist. TraceQL is not part of this
  release line.

### Fixed

- Eliminated full trace-block decode for duration filters whose inclusive
  bounds prove that no persisted block can match, while retaining exact legacy,
  rollback, cold-reopen, corruption, and rich-span behavior.
- Corrected query boundary, lookback, staleness, reset/extrapolation,
  IEEE-754, label/name, timestamp, ordering, warning/info, typed-value,
  cancellation, durability, and cold-reopen defects as recorded—without
  deletion—in [the storage findings log](docs/QUERY_STORAGE_FINDINGS.md).
- Corrected public documentation that implied an unavailable Unix-socket
  server transport or an unimplemented default trace-retention duration.
- Corrected a public Rust embedding API that compiled in loadable-extension
  mode but could not initialize SQLite in an ordinary host, and replaced a
  compatibility-spike libSQL smoke with complete production-signal coverage.
- Removed floating sqld `main`/`latest`, private-shadow inspection, implicit-
  transaction, and unbounded replication claims from the deployment guide.

## [0.3.0] — 2026-07-30

Added the public SQL query tier: complete window reductions for the retained
float model, trace duration percentiles, metric label matchers and value
discovery, gap filling, and the first machine-executed query cookbook.

This tag predates the release-server capability handshake. Its semantic
version must not be used alone to select a peer for the `0.4.x` servers.

## [0.2.0] — 2026-07-26

Added storage-aware query kernels and introspection, automated retention and
metric rollups, public batch blobs for all three signals, log trigram search,
and the first verified filesystem-store importer waist.

## [0.1.1] — 2026-07-26

Hardened statement atomicity, savepoints, multi-process series identity,
attached schemas, transactional drop, filesystem compaction, deadlock
avoidance, extreme timestamps, and performance parity.

[Unreleased]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.9...HEAD
[0.8.9]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.8...v0.8.9
[0.8.8]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.7...v0.8.8
[0.8.7]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.6...v0.8.7
[0.8.6]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.5...v0.8.6
[0.8.3]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/awksedgreep/timeless-libsql/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.9...v0.8.0
[0.7.9]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.8...v0.7.9
[0.7.8]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.7...v0.7.8
[0.7.7]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.6...v0.7.7
[0.7.6]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.5...v0.7.6
[0.7.5]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.4...v0.7.5
[0.7.4]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.3...v0.7.4
[0.7.3]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/awksedgreep/timeless-libsql/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/awksedgreep/timeless-libsql/compare/v0.6.4...v0.7.0
[0.6.4]: https://github.com/awksedgreep/timeless-libsql/compare/v0.6.2...v0.6.4
[0.6.2]: https://github.com/awksedgreep/timeless-libsql/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/awksedgreep/timeless-libsql/compare/v0.6.0...v0.6.1
[0.5.0]: https://github.com/awksedgreep/timeless-libsql/compare/v0.4.2...v0.5.0
[0.4.2]: https://github.com/awksedgreep/timeless-libsql/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/awksedgreep/timeless-libsql/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/awksedgreep/timeless-libsql/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/awksedgreep/timeless-libsql/releases/tag/v0.3.0
[0.2.0]: https://github.com/awksedgreep/timeless-libsql/releases/tag/v0.2.0
[0.1.1]: https://github.com/awksedgreep/timeless-libsql/releases/tag/v0.1.1
