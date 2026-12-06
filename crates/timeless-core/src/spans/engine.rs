//! SpanBlockEngine: buffer → raw span block → optimized block state
//! machine plus the query path — the traces twin of blocks/engine.rs,
//! kept deliberately diff-able against it (same method names, same
//! locking, same greedy merge). One instance per traces vtab.
//!
//! Concurrency model — identical, and identically NON-NEGOTIABLE: every
//! public method takes &self, guards state with Mutexes, and NOTHING in
//! here uses rayon or spawns threads (PLAN.md Session 3 lesson: store
//! calls re-enter SQLite on the host connection whose mutex the vtab
//! callback thread holds; a worker thread touching the store would
//! deadlock).
//!
//! Differences from BlockEngine, all traced to the trace-store design:
//!   - partitions are by TRACE, not level: blocks hold whole traces, and
//!     traces with an error span are kept in blocks of their own;
//!   - query terms are always service:/kind:/status:/name: (no index_keys —
//!     see spans/mod.rs for why span dimensions need no allowlist);
//!     exact service/operation discovery adds compound catalog terms;
//!   - every persisted block carries its deduped TRACE-ID set, and the
//!     query path has a second entrance: query() with a trace_id uses
//!     store.query_trace() instead of the term index.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Instant;

use crate::blocks::MergeTarget;

use super::codec::{
    decode_span_block, decode_span_block_projected, encode_span_block, SpanPredicateRow,
    CODEC_COLUMNAR_V2, CODEC_RAW,
};
use super::{
    build_span_attribute_blooms, status_name, BlockLoc, BlockMeta, EncodedSpanBlock,
    SpanAttributeFilter, SpanAttributeIndex, SpanAttributeScope, SpanBlockStore, SpanColumnMask,
    SpanDecodeProfile, SpanDurationBounds, SpanEntry,
};

/// Tuning knobs. All ts_* values are in the SAME opaque unit as
/// SpanEntry.start_ts — the engine never assumes a unit (the traces
/// vtab feeds it nanoseconds and passes 1h-in-ns for the merge cap).
pub struct SpanEngineConfig {
    /// Buffered spans that trigger an automatic flush inside push().
    pub flush_threshold: usize,
    /// Buffered span bytes (`SpanEntry::raw_ingest_bytes`) that also
    /// trigger it, so a few large spans (a big resource repeated on every
    /// span) do not hold gigabytes until the count threshold (#267).
    pub flush_threshold_bytes: u64,
    /// zstd level for compressed blocks (7 = the measured sweet spot;
    /// codec 4's per-column zstd strategies use it too).
    pub zstd_level: i32,
    /// optimize() aims for merged blocks of ~this many spans.
    pub merge_target_entries: usize,
    /// optimize() also bounds merges by decoded bytes (`BlockMeta::raw_bytes`):
    /// a group stops at this many, a block this large is no longer a merge
    /// source, and a merge may overshoot by a quarter, like the entry
    /// target (#312). 0 disables the byte bound.
    pub merge_target_bytes: u64,
    /// HARD CAP on the ts span of a MERGED block — the retention
    /// boundary rule (PLAN.md "Pruning & retention"), same as logs.
    /// Default uncapped (unit-agnostic engine can't pick a default).
    pub merge_max_ts_span: i64,
    /// Native timestamp ticks per second (10^9 for nanosecond spans). As
    /// for logs, retention's high water is held to a day past the wall
    /// clock in these units; 0, the default, leaves it uncapped.
    pub native_per_second: i64,
    /// Exact JSON-Pointer fields that receive fixed-size per-block negative
    /// filters. Empty preserves the historical trace storage layout.
    pub attribute_indexes: Vec<SpanAttributeIndex>,
    /// Run a budgeted optimize from inside flush() every this many flush
    /// calls (when the exact planner reports actionable work). 0 disables.
    /// Same rationale as BlockEngineConfig: the extension has no timer, so
    /// maintenance rides the flush heartbeat every host already provides.
    pub auto_optimize_interval_flushes: usize,
    /// Span budget per auto-optimize pass, and the raw-backlog size that
    /// triggers a pass immediately instead of waiting out the interval.
    pub auto_optimize_budget_entries: usize,
}

impl Default for SpanEngineConfig {
    fn default() -> Self {
        SpanEngineConfig {
            flush_threshold: 8192,
            flush_threshold_bytes: 32 * 1024 * 1024,
            zstd_level: 7,
            merge_target_entries: 8192,
            merge_target_bytes: 32 * 1024 * 1024,
            merge_max_ts_span: i64::MAX,
            native_per_second: 0,
            attribute_indexes: Vec::new(),
            auto_optimize_interval_flushes: 30,
            auto_optimize_budget_entries: 32_768,
        }
    }
}

/// One F4 bucket row from SpanBlockEngine::bucket_stats.
#[derive(Clone, Debug, PartialEq)]
pub struct TraceBucketStat {
    pub bucket_ts: i64,
    pub service: String,
    pub spans: u64,
    pub errors: u64,
    pub dur_sum: i64,
    pub dur_min: i64,
    pub dur_max: i64,
    /// F7: exact NEAREST-RANK duration percentiles over the bucket's
    /// spans (rank = ceil(q/100 × n), 1-indexed; i64 durations, no
    /// float subtlety). THE trace dashboard numbers.
    pub dur_p50: i64,
    pub dur_p95: i64,
    pub dur_p99: i64,
}

/// One query. ts range is always present (i64::MIN / i64::MAX for
/// "unbounded", like the other vtabs). `trace_id` switches the plan:
/// when set, candidate blocks come from the TRACE INDEX, not the term
/// posting lists — that is the hero pushdown.
#[derive(Clone, Debug)]
pub struct SpanQuery {
    pub ts_min: i64,
    pub ts_max: i64,
    pub trace_id: Option<[u8; 16]>,
    pub service: Option<String>,
    /// Exact kind match (0..=4).
    pub kind: Option<u8>,
    /// Exact status match (0..=2).
    pub status: Option<u8>,
    /// Exact operation-name match.
    pub name: Option<String>,
    /// Exact typed scalar equalities over configured JSON Pointers; a span
    /// must match every one (#276).
    pub attributes: Vec<SpanAttributeFilter>,
}

/// Ordering guaranteed by the bounded query path. Equal timestamps use the
/// packed span id as the public deterministic tie-breaker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanQueryOrder {
    Asc,
    Desc,
}

struct SpanQueryBlockSnapshot {
    payload: Option<Vec<u8>>,
    location: Option<BlockLoc>,
    meta: BlockMeta,
    sequence: usize,
}

type PendingSpanBlocks = Arc<Mutex<VecDeque<SpanQueryBlockSnapshot>>>;

struct SpanQuerySnapshot {
    blocks: Vec<SpanQueryBlockSnapshot>,
    buffered: Vec<SpanEntry>,
    candidate_blocks: u64,
    payload_bytes: u64,
    stable_locations: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct QuerySequence {
    source: usize,
    row: usize,
}

struct BoundedSpan {
    entry: SpanEntry,
    sequence: QuerySequence,
    order: SpanQueryOrder,
}

impl PartialEq for BoundedSpan {
    fn eq(&self, other: &Self) -> bool {
        self.entry.start_ts == other.entry.start_ts
            && self.entry.span_id == other.entry.span_id
            && self.sequence == other.sequence
            && self.order == other.order
    }
}

impl Eq for BoundedSpan {}

impl PartialOrd for BoundedSpan {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for BoundedSpan {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        debug_assert_eq!(self.order, other.order);
        let key = |entry: &SpanEntry| (entry.start_ts, entry.span_id);
        match self.order {
            SpanQueryOrder::Asc => key(&self.entry)
                .cmp(&key(&other.entry))
                .then_with(|| self.sequence.cmp(&other.sequence)),
            SpanQueryOrder::Desc => key(&other.entry)
                .cmp(&key(&self.entry))
                .then_with(|| self.sequence.cmp(&other.sequence)),
        }
    }
}

/// Incremental unbounded cursor state. At most one decoded block and the
/// 8,191-entry live buffer generation are owned at once; database-sized
/// result vectors are never constructed.
pub struct SpanQueryStream {
    query: SpanQuery,
    duration_min: i64,
    duration_max: i64,
    projection: SpanColumnMask,
    /// Blocks still to read. Shared with the engine, which reads the payload
    /// of any block held here only by location before deleting or replacing
    /// it, so a write on this connection between two rows of the scan
    /// cannot make it fail or read a reused id (#271, as logs #234).
    blocks: PendingSpanBlocks,
    /// Set for an ordered stream: blocks open in time order and their rows
    /// merge through `merge` (best row on top), which holds only the rows of
    /// blocks overlapping what is still to be returned, instead of every
    /// matching row (#275, as logs #235).
    order: Option<SpanQueryOrder>,
    merge: BinaryHeap<std::cmp::Reverse<BoundedSpan>>,
    merge_peak: usize,
    next_source: usize,
    buffered: std::vec::IntoIter<SpanEntry>,
    decoded: std::vec::IntoIter<SpanEntry>,
    started: Instant,
    payload_blocks_read: u64,
    payload_bytes_read: u64,
    decoded_spans: u64,
    decode_profile: SpanDecodeProfile,
    matched_spans: u64,
    returned_spans: u64,
    finished: bool,
}

/// The most (bucket, service) groups `bucket_stats` returns (#279).
pub const MAX_TRACE_BUCKET_GROUPS: usize = 1_000_000;

impl SpanQueryStream {
    /// Spans the stream has still to examine: its pending blocks' entries
    /// and its buffered spans.
    pub fn pending_work(&self) -> usize {
        let blocks = self.blocks.lock().unwrap_or_else(|e| e.into_inner());
        blocks
            .iter()
            .map(|block| block.meta.entry_count as usize)
            .sum::<usize>()
            + self.buffered.len()
            + self.merge.len()
    }

    /// The most rows an ordered stream's merge has held at once.
    pub fn merge_peak(&self) -> usize {
        self.merge_peak
    }
}

/// Cumulative successful query work. Direct SQLite/libSQL users can inspect
/// these through `timeless_stats`; hosts take before/after snapshots around a
/// workload rather than inferring work from returned rows.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpanQueryProfileSnapshot {
    pub query_count: u64,
    pub query_cancelled: u64,
    pub query_total_ns: u64,
    pub query_candidate_blocks: u64,
    pub query_payload_blocks_read: u64,
    pub query_payload_bytes_read: u64,
    pub query_decoded_spans: u64,
    pub query_decoded_columns: u64,
    pub query_decoded_column_bytes: u64,
    pub query_materialized_values: u64,
    pub query_materialized_rich_values: u64,
    pub query_buffered_spans_examined: u64,
    pub query_matched_spans: u64,
    pub query_returned_spans: u64,
    pub query_snapshot_ns: u64,
    pub query_snapshot_payload_bytes: u64,
    pub query_snapshot_payload_max_bytes: u64,
    pub query_stable_location_snapshots: u64,
    pub query_bounded_count: u64,
    pub query_bounded_requested_spans: u64,
    pub query_bounded_max_spans: u64,
    pub query_blocks_skipped_by_bound: u64,
    pub discovery_count: u64,
    pub discovery_total_ns: u64,
    pub discovery_payload_bytes_read: u64,
    pub discovery_decoded_spans: u64,
}

#[derive(Default)]
struct SpanQueryProfile {
    query_count: AtomicU64,
    query_cancelled: AtomicU64,
    query_total_ns: AtomicU64,
    query_candidate_blocks: AtomicU64,
    query_payload_blocks_read: AtomicU64,
    query_payload_bytes_read: AtomicU64,
    query_decoded_spans: AtomicU64,
    query_decoded_columns: AtomicU64,
    query_decoded_column_bytes: AtomicU64,
    query_materialized_values: AtomicU64,
    query_materialized_rich_values: AtomicU64,
    query_buffered_spans_examined: AtomicU64,
    query_matched_spans: AtomicU64,
    query_returned_spans: AtomicU64,
    query_snapshot_ns: AtomicU64,
    query_snapshot_payload_bytes: AtomicU64,
    query_snapshot_payload_max_bytes: AtomicU64,
    query_stable_location_snapshots: AtomicU64,
    query_bounded_count: AtomicU64,
    query_bounded_requested_spans: AtomicU64,
    query_bounded_max_spans: AtomicU64,
    query_blocks_skipped_by_bound: AtomicU64,
    discovery_count: AtomicU64,
    discovery_total_ns: AtomicU64,
    discovery_payload_bytes_read: AtomicU64,
    discovery_decoded_spans: AtomicU64,
}

impl SpanQueryProfile {
    fn snapshot(&self) -> SpanQueryProfileSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        SpanQueryProfileSnapshot {
            query_count: load(&self.query_count),
            query_cancelled: load(&self.query_cancelled),
            query_total_ns: load(&self.query_total_ns),
            query_candidate_blocks: load(&self.query_candidate_blocks),
            query_payload_blocks_read: load(&self.query_payload_blocks_read),
            query_payload_bytes_read: load(&self.query_payload_bytes_read),
            query_decoded_spans: load(&self.query_decoded_spans),
            query_decoded_columns: load(&self.query_decoded_columns),
            query_decoded_column_bytes: load(&self.query_decoded_column_bytes),
            query_materialized_values: load(&self.query_materialized_values),
            query_materialized_rich_values: load(&self.query_materialized_rich_values),
            query_buffered_spans_examined: load(&self.query_buffered_spans_examined),
            query_matched_spans: load(&self.query_matched_spans),
            query_returned_spans: load(&self.query_returned_spans),
            query_snapshot_ns: load(&self.query_snapshot_ns),
            query_snapshot_payload_bytes: load(&self.query_snapshot_payload_bytes),
            query_snapshot_payload_max_bytes: load(&self.query_snapshot_payload_max_bytes),
            query_stable_location_snapshots: load(&self.query_stable_location_snapshots),
            query_bounded_count: load(&self.query_bounded_count),
            query_bounded_requested_spans: load(&self.query_bounded_requested_spans),
            query_bounded_max_spans: load(&self.query_bounded_max_spans),
            query_blocks_skipped_by_bound: load(&self.query_blocks_skipped_by_bound),
            discovery_count: load(&self.discovery_count),
            discovery_total_ns: load(&self.discovery_total_ns),
            discovery_payload_bytes_read: load(&self.discovery_payload_bytes_read),
            discovery_decoded_spans: load(&self.discovery_decoded_spans),
        }
    }
}

/// Cumulative successful optimize work. Raw compression and compressed-block
/// merging stay separate so direct hosts can schedule from measured rewrite
/// work rather than treating every maintenance call as one opaque pause.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpanOptimizeProfileSnapshot {
    pub optimize_count: u64,
    pub optimize_total_ns: u64,
    pub optimize_blocks_removed: u64,
    pub optimize_blocks_written: u64,
    pub optimize_budgeted_count: u64,
    pub optimize_budget_entries: u64,
    pub optimize_budget_limited_count: u64,
    pub optimize_raw_groups: u64,
    pub optimize_raw_blocks: u64,
    pub optimize_raw_entries: u64,
    pub optimize_raw_input_bytes: u64,
    pub optimize_raw_output_bytes: u64,
    pub optimize_raw_total_ns: u64,
    pub optimize_merge_groups: u64,
    pub optimize_merge_blocks: u64,
    pub optimize_merge_entries: u64,
    pub optimize_merge_input_bytes: u64,
    pub optimize_merge_output_bytes: u64,
    pub optimize_merge_total_ns: u64,
    pub optimize_duration_backfill_blocks: u64,
    pub optimize_duration_backfill_entries: u64,
    pub optimize_duration_backfill_input_bytes: u64,
    pub optimize_duration_backfill_total_ns: u64,
}

#[derive(Default)]
struct SpanOptimizeProfile {
    optimize_count: AtomicU64,
    optimize_total_ns: AtomicU64,
    optimize_blocks_removed: AtomicU64,
    optimize_blocks_written: AtomicU64,
    optimize_budgeted_count: AtomicU64,
    optimize_budget_entries: AtomicU64,
    optimize_budget_limited_count: AtomicU64,
    optimize_raw_groups: AtomicU64,
    optimize_raw_blocks: AtomicU64,
    optimize_raw_entries: AtomicU64,
    optimize_raw_input_bytes: AtomicU64,
    optimize_raw_output_bytes: AtomicU64,
    optimize_raw_total_ns: AtomicU64,
    optimize_merge_groups: AtomicU64,
    optimize_merge_blocks: AtomicU64,
    optimize_merge_entries: AtomicU64,
    optimize_merge_input_bytes: AtomicU64,
    optimize_merge_output_bytes: AtomicU64,
    optimize_merge_total_ns: AtomicU64,
    optimize_duration_backfill_blocks: AtomicU64,
    optimize_duration_backfill_entries: AtomicU64,
    optimize_duration_backfill_input_bytes: AtomicU64,
    optimize_duration_backfill_total_ns: AtomicU64,
}

impl SpanOptimizeProfile {
    fn snapshot(&self) -> SpanOptimizeProfileSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        SpanOptimizeProfileSnapshot {
            optimize_count: load(&self.optimize_count),
            optimize_total_ns: load(&self.optimize_total_ns),
            optimize_blocks_removed: load(&self.optimize_blocks_removed),
            optimize_blocks_written: load(&self.optimize_blocks_written),
            optimize_budgeted_count: load(&self.optimize_budgeted_count),
            optimize_budget_entries: load(&self.optimize_budget_entries),
            optimize_budget_limited_count: load(&self.optimize_budget_limited_count),
            optimize_raw_groups: load(&self.optimize_raw_groups),
            optimize_raw_blocks: load(&self.optimize_raw_blocks),
            optimize_raw_entries: load(&self.optimize_raw_entries),
            optimize_raw_input_bytes: load(&self.optimize_raw_input_bytes),
            optimize_raw_output_bytes: load(&self.optimize_raw_output_bytes),
            optimize_raw_total_ns: load(&self.optimize_raw_total_ns),
            optimize_merge_groups: load(&self.optimize_merge_groups),
            optimize_merge_blocks: load(&self.optimize_merge_blocks),
            optimize_merge_entries: load(&self.optimize_merge_entries),
            optimize_merge_input_bytes: load(&self.optimize_merge_input_bytes),
            optimize_merge_output_bytes: load(&self.optimize_merge_output_bytes),
            optimize_merge_total_ns: load(&self.optimize_merge_total_ns),
            optimize_duration_backfill_blocks: load(&self.optimize_duration_backfill_blocks),
            optimize_duration_backfill_entries: load(&self.optimize_duration_backfill_entries),
            optimize_duration_backfill_input_bytes: load(
                &self.optimize_duration_backfill_input_bytes,
            ),
            optimize_duration_backfill_total_ns: load(&self.optimize_duration_backfill_total_ns),
        }
    }
}

/// Metadata-only optimizer backlog. Deferred compressed tails do not trigger
/// maintenance until the size-tiered 2x-growth policy can merge them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpanOptimizeBacklog {
    pub raw_blocks: u64,
    pub raw_entries: u64,
    pub merge_ready_groups: u64,
    pub merge_ready_blocks: u64,
    pub merge_ready_entries: u64,
    pub merge_deferred_blocks: u64,
    pub merge_deferred_entries: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SpanOptimizeKind {
    RawCompression,
    CompressedMerge,
}

struct SpanOptimizeGroup {
    sources: Vec<IndexEntry>,
    partition: Option<u8>,
    kind: SpanOptimizeKind,
}

#[derive(Default)]
struct SpanOptimizeOutcome {
    blocks_removed: usize,
    blocks_written: usize,
    budget_limited: bool,
    raw_groups: u64,
    raw_blocks: u64,
    raw_entries: u64,
    raw_input_bytes: u64,
    raw_output_bytes: u64,
    raw_total_ns: u64,
    merge_groups: u64,
    merge_blocks: u64,
    merge_entries: u64,
    merge_input_bytes: u64,
    merge_output_bytes: u64,
    merge_total_ns: u64,
}

#[derive(Default)]
struct SpanDurationBackfillOutcome {
    blocks: u64,
    entries: u64,
    input_bytes: u64,
    total_ns: u64,
    budget_limited: bool,
}

/// One entry in the engine's in-memory block index: persisted metadata
/// plus the TRACE PARTITION tag. Blocks hold whole traces, and traces with
/// an error span live in blocks of their own ([`PARTITION_ERROR_TRACES`]),
/// so `status:error` — 'find the failed requests', THE trace query —
/// prunes every clean block, and a trace lookup reads one block.
///
/// The tag is IN-MEMORY ONLY, re-derived at recovery from the
/// `status:error` posting list (one metadata-only query_terms call, zero
/// new persistence). Compressed blocks merge only within their partition;
/// `None` is never derived and remains only as the planner's "any" bucket.
#[derive(Clone, Copy, Debug)]
struct IndexEntry {
    meta: BlockMeta,
    loc: BlockLoc,
    partition: Option<u8>,
}

/// Transaction journal (PLAN.md risk R5) — the spans twin of the
/// blocks TxnJournal, line-for-line (read blocks/engine.rs for the
/// full story, and the metrics engine.rs for the original design
/// rationale). Block/term/trace-index rows ride the host SQLite
/// transaction; engine memory does not — the journal records enough
/// to undo buffer growth, intra-txn drains (flush) and retains
/// (prune), and index entry adds/removals, so txn_rollback leaves the
/// engine exactly as the host rollback leaves the shadow tables.
/// Dedup rule, preconditions and LOCK ORDER (transition → txn → buffer
/// → store callbacks → index) are identical to blocks.
#[derive(Default)]
struct TxnFrame {
    savepoint: Option<i32>,
    buffer_mark: usize,
    saved: Vec<SpanEntry>,
    added: HashSet<i64>,
    removed: Vec<IndexEntry>,
    /// Retention window before the first change in this frame: the
    /// `_meta` row that records it rolls back with the host, and so must
    /// the live value, or a rolled-back window is still enforced (#213).
    retention_before: Option<i64>,
    /// Retention floor before the first prune in this frame, so a
    /// rolled-back prune does not leave the floor ahead of the data the
    /// rollback brought back.
    retention_floor_before: Option<i64>,
}

#[derive(Default)]
struct TxnJournal {
    frames: Vec<TxnFrame>,
    spares: Vec<TxnFrame>,
}

impl Deref for TxnJournal {
    type Target = TxnFrame;

    fn deref(&self) -> &Self::Target {
        self.frames
            .last()
            .expect("active journal has an undo frame")
    }
}

impl DerefMut for TxnJournal {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.frames
            .last_mut()
            .expect("active journal has an undo frame")
    }
}

pub struct SpanBlockEngine {
    store: Box<dyn SpanBlockStore>,
    config: SpanEngineConfig,
    /// Pins the buffer/store/index generation seen by a complete query.
    transition: RwLock<()>,
    /// Spans pushed but not yet flushed. Queryable (same
    /// queryable-before-flush property as every timeless engine).
    buffer: Mutex<Vec<SpanEntry>>,
    /// `raw_ingest_bytes` of the buffered spans, updated under the buffer
    /// lock; drives the byte flush threshold.
    buffered_bytes: AtomicU64,
    /// In-memory metadata index of every persisted block; optimize()
    /// and prune() plan from this, the query path asks the store.
    index: Mutex<Vec<IndexEntry>>,
    /// The store generation `index` matches (see
    /// [`SpanBlockStore::generation`]); `None` forces a reload at the next
    /// planned write.
    index_generation: Mutex<Option<i64>>,
    /// The pending blocks of every open stream (see `SpanQueryStream`).
    open_streams: Mutex<Vec<std::sync::Weak<Mutex<VecDeque<SpanQueryBlockSnapshot>>>>>,
    /// True between txn_begin and txn_commit/txn_rollback; an atomic
    /// so the no-transaction fast path costs one load.
    txn_active: AtomicBool,
    txn: Mutex<TxnJournal>,
    /// F2 retention window in NATIVE ts units; 0 = disabled.
    retention_native: AtomicI64,
    /// Last retention cutoff applied (advance guard); i64::MIN = never.
    retention_floor: AtomicI64,
    /// Flush calls since the last auto-optimize backlog check.
    flushes_since_auto_optimize: AtomicUsize,
    /// Live copy of SpanEngineConfig::auto_optimize_interval_flushes so a
    /// host can turn the flush-path pass off (or retune it) at runtime and
    /// have it persist, the same way retention does. Hosts that already
    /// schedule optimize themselves — both signal servers run a budgeted,
    /// backlog-driven pass every 30 s — otherwise pay for the same
    /// compaction twice, once inline on an ingesting statement.
    auto_optimize_interval: AtomicUsize,
    query_profile: SpanQueryProfile,
    optimize_profile: SpanOptimizeProfile,
}

impl SpanBlockEngine {
    /// Construct over a store, recovering the block index via scan()
    /// and each block's trace partition via the `status:error` posting
    /// list (see IndexEntry). Safe to call re-entrantly from
    /// xCreate/xConnect — the calling thread already holds the host
    /// connection.
    pub fn new(store: Box<dyn SpanBlockStore>, config: SpanEngineConfig) -> Result<Self, String> {
        let index = Self::load_index(store.as_ref())?;
        let generation = store.generation()?;

        let auto_optimize_seed = config.auto_optimize_interval_flushes;
        Ok(SpanBlockEngine {
            store,
            config,
            transition: RwLock::new(()),
            buffer: Mutex::new(Vec::new()),
            buffered_bytes: AtomicU64::new(0),
            index: Mutex::new(index),
            index_generation: Mutex::new(generation),
            open_streams: Mutex::new(Vec::new()),
            txn_active: AtomicBool::new(false),
            txn: Mutex::new(TxnJournal::default()),
            retention_native: AtomicI64::new(0),
            retention_floor: AtomicI64::new(i64::MIN),
            flushes_since_auto_optimize: AtomicUsize::new(0),
            auto_optimize_interval: AtomicUsize::new(auto_optimize_seed),
            query_profile: SpanQueryProfile::default(),
            optimize_profile: SpanOptimizeProfile::default(),
        })
    }

    /// Every persisted block's index entry, with its trace partition: a
    /// block holding any error span holds traces with errors
    /// ([`PARTITION_ERROR_TRACES`]), every other block clean ones.
    fn load_index(store: &dyn SpanBlockStore) -> Result<Vec<IndexEntry>, String> {
        let scanned = store.scan()?;
        let term = vec![format!("status:{}", status_name(2))];
        let errors: HashSet<i64> = store
            .query_terms(&term, i64::MIN, i64::MAX)?
            .into_iter()
            .map(|(loc, _)| loc.id)
            .collect();
        Ok(scanned
            .into_iter()
            .map(|(meta, loc)| IndexEntry {
                meta,
                loc,
                partition: Some(if errors.contains(&loc.id) {
                    PARTITION_ERROR_TRACES
                } else {
                    PARTITION_CLEAN
                }),
            })
            .collect())
    }

    /// Reload the index if another engine changed the stored blocks since
    /// this one last looked. Call with the transition lock held, before
    /// planning any write: planning from a stale index deleted blocks
    /// another process had just written (reusing a pruned id) and failed
    /// optimize on blocks it had already removed (#263).
    fn refresh_index_if_stale(&self) -> Result<(), String> {
        let Some(current) = self.store.generation()? else {
            return Ok(());
        };
        let mut seen = self
            .index_generation
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *seen == Some(current) {
            return Ok(());
        }
        let index = Self::load_index(self.store.as_ref())?;
        *self.index_lock() = index;
        *seen = Some(current);
        Ok(())
    }

    /// Record that the index matches the store after this engine's own
    /// write, so it does not reload for a change it made itself.
    fn note_own_write(&self) -> Result<(), String> {
        let current = self.store.generation()?;
        *self
            .index_generation
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = current;
        Ok(())
    }

    /// A host rollback also rolls the stored generation back, and another
    /// writer could then advance it to the number this engine last
    /// recorded; forget it so the next planned write reloads.
    fn forget_index_generation(&self) {
        *self
            .index_generation
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub fn config(&self) -> &SpanEngineConfig {
        &self.config
    }

    pub fn query_profile(&self) -> SpanQueryProfileSnapshot {
        self.query_profile.snapshot()
    }

    pub fn optimize_profile(&self) -> SpanOptimizeProfileSnapshot {
        self.optimize_profile.snapshot()
    }

    /// Poison-tolerant locks, same style as the rest of timeless-core.
    fn buffer_lock(&self) -> std::sync::MutexGuard<'_, Vec<SpanEntry>> {
        self.buffer.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn transition_read(&self) -> RwLockReadGuard<'_, ()> {
        self.transition.read().unwrap_or_else(|e| e.into_inner())
    }

    fn transition_write(&self) -> RwLockWriteGuard<'_, ()> {
        self.transition.write().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub(crate) fn block_metas(&self) -> Vec<BlockMeta> {
        self.index_lock().iter().map(|entry| entry.meta).collect()
    }

    fn index_lock(&self) -> std::sync::MutexGuard<'_, Vec<IndexEntry>> {
        self.index.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn txn_lock(&self) -> std::sync::MutexGuard<'_, TxnJournal> {
        self.txn.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Acquire the journal iff a transaction is active. Mutation sites
    /// call this after the transition guard and before buffer/index.
    fn txn_guard(&self) -> Option<std::sync::MutexGuard<'_, TxnJournal>> {
        if !self.txn_active.load(Ordering::SeqCst) {
            return None;
        }
        let journal = self.txn_lock();
        self.txn_active.load(Ordering::SeqCst).then_some(journal)
    }

    // ── Transaction journal API (PLAN.md R5; see blocks/engine.rs) ───

    /// Start journaling — cheap on purpose (one usize mark, capacity-
    /// retaining clears): SQLite calls xBegin before the first write
    /// of EVERY transaction, autocommit statements included. Nested
    /// begins are impossible; savepoints add undo frames instead.
    pub fn txn_begin(&self) {
        let mut j = self.txn_lock();
        debug_assert!(
            !self.txn_active.load(Ordering::SeqCst),
            "txn_begin while a transaction journal is already active (nested xBegin?)"
        );
        while let Some(frame) = j.frames.pop() {
            j.spares.push(frame);
        }
        let frame = j.spares.pop().unwrap_or_default();
        j.frames.push(self.reset_txn_frame(frame, None));
        self.txn_active.store(true, Ordering::SeqCst);
    }

    /// Commit: drop the journal (cleared lazily by the next begin).
    pub fn txn_commit(&self) {
        let mut j = self.txn_lock(); // serialize against in-flight recorders
        while let Some(frame) = j.frames.pop() {
            j.spares.push(frame);
        }
        self.txn_active.store(false, Ordering::SeqCst);
    }

    /// Rollback: truncate txn-era buffered spans, restore drained
    /// pre-txn spans, drop index entries whose block rows vanished,
    /// restore entries whose rows came back (verbatim, partition tag
    /// included — host rollback restores the same rowids).
    pub fn txn_rollback(&self) {
        let _transition = self.transition_write();
        let mut j = self.txn_lock();
        if !self.txn_active.load(Ordering::SeqCst) {
            return; // xRollback without xBegin — nothing recorded
        }
        while let Some(mut frame) = j.frames.pop() {
            self.rollback_txn_frame(&mut frame);
            j.spares.push(frame);
        }
        self.txn_active.store(false, Ordering::SeqCst);
    }

    pub fn txn_savepoint(&self, id: i32) {
        let mut j = self.txn_lock();
        if !self.txn_active.load(Ordering::SeqCst) {
            return;
        }
        debug_assert!(
            j.frames.iter().all(|frame| frame.savepoint != Some(id)),
            "duplicate savepoint id {id}"
        );
        let frame = j.spares.pop().unwrap_or_default();
        j.frames.push(self.reset_txn_frame(frame, Some(id)));
    }

    /// Release `id` and every nested frame, merging their undo records
    /// into the parent so an outer rollback still restores its own start.
    ///
    /// SQLite tells a virtual table only of the savepoints opened after it
    /// joins the transaction. An `id` the journal never saw is older than
    /// the join, so every savepoint frame is nested inside it.
    pub fn txn_release(&self, id: i32) {
        let mut j = self.txn_lock();
        if !self.txn_active.load(Ordering::SeqCst) {
            return;
        }
        let pos = match Self::txn_savepoint_position(&j, id) {
            Some(pos) => pos,
            None if Self::txn_predates_join(&j, id) => 1,
            None => return,
        };
        if pos == 0 || pos >= j.frames.len() {
            return;
        }
        let released = j.frames.split_off(pos);
        for mut child in released {
            {
                let parent = j
                    .frames
                    .last_mut()
                    .expect("savepoint frame has an outer parent");
                Self::merge_txn_frame(parent, &mut child);
            }
            j.spares.push(child);
        }
    }

    /// Restore the state captured by `id`, discard nested frames, and
    /// leave `id` active so SQLite may roll back to it again.
    ///
    /// An `id` the journal never saw was opened before this table joined
    /// the transaction (SQLite reports only savepoints opened after the
    /// join), so everything journaled since the join is undone: the outer
    /// frame too, which then starts again under a frame for `id`.
    pub fn txn_rollback_to(&self, id: i32) {
        let _transition = self.transition_write();
        let mut j = self.txn_lock();
        if !self.txn_active.load(Ordering::SeqCst) {
            return;
        }
        let Some(pos) = Self::txn_savepoint_position(&j, id) else {
            if !Self::txn_predates_join(&j, id) {
                return;
            }
            while let Some(mut frame) = j.frames.pop() {
                self.rollback_txn_frame(&mut frame);
                j.spares.push(frame);
            }
            let outer = j.spares.pop().unwrap_or_default();
            j.frames.push(self.reset_txn_frame(outer, None));
            let frame = j.spares.pop().unwrap_or_default();
            j.frames.push(self.reset_txn_frame(frame, Some(id)));
            return;
        };
        while j.frames.len() > pos {
            let mut frame = j.frames.pop().expect("frame length checked");
            self.rollback_txn_frame(&mut frame);
            j.spares.push(frame);
        }
        let frame = j.spares.pop().unwrap_or_default();
        j.frames.push(self.reset_txn_frame(frame, Some(id)));
    }

    /// The frame of savepoint `id`, if the journal saw it open.
    fn txn_savepoint_position(journal: &TxnJournal, id: i32) -> Option<usize> {
        journal
            .frames
            .iter()
            .position(|frame| frame.savepoint == Some(id))
    }

    /// Whether savepoint `id`, which the journal never saw, was opened
    /// before this table joined the transaction. Savepoint ids are nesting
    /// levels, so it is older than every savepoint the journal saw open.
    fn txn_predates_join(journal: &TxnJournal, id: i32) -> bool {
        journal
            .frames
            .iter()
            .filter_map(|frame| frame.savepoint)
            .all(|seen| seen > id)
    }

    fn reset_txn_frame(&self, mut frame: TxnFrame, savepoint: Option<i32>) -> TxnFrame {
        frame.savepoint = savepoint;
        frame.buffer_mark = self.buffer_lock().len();
        frame.saved.clear();
        frame.added.clear();
        frame.removed.clear();
        frame.retention_before = None;
        frame.retention_floor_before = None;
        frame
    }

    fn rollback_txn_frame(&self, frame: &mut TxnFrame) {
        if self.store.rolls_back_with_host() {
            self.forget_index_generation();
        }
        if let Some(retention) = frame.retention_before.take() {
            self.retention_native.store(retention, Ordering::Relaxed);
        }
        if let Some(floor) = frame.retention_floor_before.take() {
            self.retention_floor.store(floor, Ordering::Relaxed);
        }
        let TxnFrame {
            buffer_mark,
            saved,
            added,
            removed,
            ..
        } = frame;
        {
            let mut buf = self.buffer_lock();
            buf.truncate(*buffer_mark);
            buf.append(saved);
            self.recount_buffered_bytes(&buf);
        }
        {
            let mut index = self.index_lock();
            index.retain(|e| !added.contains(&e.loc.id));
            index.append(removed);
        }
    }

    fn merge_txn_frame(parent: &mut TxnFrame, child: &mut TxnFrame) {
        if parent.buffer_mark > 0 && !child.saved.is_empty() {
            child.saved.truncate(parent.buffer_mark);
            parent.saved.append(&mut child.saved);
            parent.buffer_mark = 0;
        }
        for entry in child.removed.drain(..) {
            if !parent.added.remove(&entry.loc.id) {
                parent.removed.push(entry);
            }
        }
        parent.added.extend(child.added.drain());
        if parent.retention_before.is_none() {
            parent.retention_before = child.retention_before.take();
        }
        if parent.retention_floor_before.is_none() {
            parent.retention_floor_before = child.retention_floor_before.take();
        }
    }

    /// Recompute the buffered byte total after the buffer was rebuilt
    /// (prune, rollback); call with the buffer lock held.
    fn recount_buffered_bytes(&self, buf: &[SpanEntry]) {
        self.buffered_bytes.store(
            buf.iter().map(SpanEntry::raw_ingest_bytes).sum(),
            Ordering::Relaxed,
        );
    }

    /// Append one span. The SQLite boundary has already validated and
    /// canonicalized its JSON fields; the engine validates compact
    /// enums and auto-flushes at the authoritative threshold.
    pub fn push(&self, entry: SpanEntry) -> Result<(), String> {
        validate_span(&entry)?;
        let should_flush = {
            let mut buf = self.buffer_lock();
            let bytes = entry.raw_ingest_bytes();
            buf.push(entry);
            let total = self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
            buf.len() >= self.config.flush_threshold || total >= self.config.flush_threshold_bytes
        };
        if should_flush {
            self.flush()?;
        }
        Ok(())
    }

    /// F5 bulk append — the spans twin of BlockEngine::push_batch: same
    /// validation/normalization and auto-flush contract as push(), one
    /// buffer lock for the batch, invariants re-checked BEFORE anything
    /// is appended (all-or-nothing).
    pub fn push_batch(&self, entries: Vec<SpanEntry>) -> Result<usize, String> {
        for entry in &entries {
            validate_span(entry)?;
        }
        let n = entries.len();
        let bytes: u64 = entries.iter().map(SpanEntry::raw_ingest_bytes).sum();
        let should_flush = {
            let mut buf = self.buffer_lock();
            buf.extend(entries);
            let total = self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
            buf.len() >= self.config.flush_threshold || total >= self.config.flush_threshold_bytes
        };
        if should_flush {
            self.flush()?;
        }
        Ok(n)
    }

    pub fn buffered_count(&self) -> usize {
        self.buffer_lock().len()
    }

    /// Drain the buffer into RAW blocks — TRACE-PARTITIONED: spans laid
    /// out trace by trace, clean traces in one block and traces with an
    /// error span in another, so only the latter carry `status:error`
    /// and a trace lookup reads one block. Each block also records its
    /// deduped trace-id set for the trace index — created in the same
    /// put_blocks operation as the block rows (never dangles). Returns
    /// the number of spans flushed.
    pub fn flush(&self) -> Result<usize, String> {
        let out = self.flush_inner()?;
        self.apply_retention()?;
        self.maybe_auto_optimize()?;
        Ok(out)
    }

    /// Auto-optimize riding the flush path — the spans twin of
    /// BlockEngine::maybe_auto_optimize: every interval-th flush call
    /// (including empty heartbeat flushes) consults the exact planner and
    /// runs one budgeted pass if it found actionable work; a raw backlog
    /// at or past the budget triggers immediately.
    fn maybe_auto_optimize(&self) -> Result<(), String> {
        let interval = self.auto_optimize_interval.load(Ordering::Relaxed);
        if interval == 0 {
            return Ok(());
        }
        let budget = self.config.auto_optimize_budget_entries;
        let calls = self
            .flushes_since_auto_optimize
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if calls < interval {
            let raw_entries: u64 = self
                .index_lock()
                .iter()
                .filter(|entry| entry.meta.codec == CODEC_RAW)
                .map(|entry| entry.meta.entry_count as u64)
                .sum();
            if raw_entries < budget as u64 {
                return Ok(());
            }
        }
        self.flushes_since_auto_optimize.store(0, Ordering::Relaxed);
        let backlog = self.optimize_backlog();
        if backlog.raw_blocks == 0 && backlog.merge_ready_groups == 0 {
            return Ok(());
        }
        self.optimize_budgeted(budget)?;
        Ok(())
    }

    fn flush_inner(&self) -> Result<usize, String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        // Transition is already exclusive; journal before buffer/index, then hold
        // the buffer lock for the whole flush (single-threaded in
        // the vtab anyway; correctness is free). The buffer stays
        // intact if any encode or store call fails.
        let mut j = self.txn_guard();
        let mut buf = self.buffer_lock();
        if buf.is_empty() {
            return Ok(0);
        }
        // R5: this flush drains PRE-txn spans (below the mark) into
        // blocks whose rows roll back with the host transaction — and
        // the sort below scrambles positions anyway. Snapshot the
        // pre-txn prefix into the journal and zero the mark.
        if let Some(j) = j.as_deref_mut() {
            if j.buffer_mark > 0 {
                let mark = j.buffer_mark;
                j.saved.extend_from_slice(&buf[..mark]);
                j.buffer_mark = 0;
            }
        }
        order_by_trace(&mut buf, true);

        let mut blocks: Vec<EncodedSpanBlock> = Vec::new();
        let mut duration_bounds: Vec<SpanDurationBounds> = Vec::new();
        let mut statuses: Vec<u8> = Vec::new(); // partition tag per block
        let error_traces = error_trace_ids(&buf);
        let class_of = |entry: &SpanEntry| trace_partition(&error_traces, entry);
        let mut start = 0usize;
        while start < buf.len() {
            let status = class_of(&buf[start]);
            let end = start
                + buf[start..]
                    .iter()
                    .take_while(|e| class_of(e) == status)
                    .count();
            // At most MAX_BLOCK_ENTRIES a block, the most the read path
            // accepts: a longer partition run is split (#214).
            for run in buf[start..end].chunks(timeless_codec::MAX_BLOCK_ENTRIES) {
                let (data, meta) = encode_span_block(run, CODEC_RAW, self.config.zstd_level)?;
                blocks.push(EncodedSpanBlock {
                    meta,
                    data,
                    terms: extract_terms(run),
                    trace_ids: extract_trace_ids(run),
                    attribute_blooms: build_span_attribute_blooms(
                        run,
                        &self.config.attribute_indexes,
                    )?,
                });
                duration_bounds.push(span_duration_bounds(run)?);
                statuses.push(status);
            }
            start = end;
        }

        let locs = self
            .store
            .put_blocks_with_duration_bounds(&blocks, &duration_bounds)?;
        // The spans just became durable: accrue their logical raw bytes
        // in the same host transaction as the block rows, so a rollback
        // takes the increment with it (see persist_ingest_raw_total).
        let raw_ingest_bytes: u64 = buf.iter().map(SpanEntry::raw_ingest_bytes).sum();
        self.persist_ingest_raw_total(raw_ingest_bytes)?;
        {
            let mut index = self.index_lock();
            for ((block, loc), status) in blocks.iter().zip(&locs).zip(&statuses) {
                // R5: blocks born inside a transaction are journaled so
                // rollback can drop their index entries when their rows
                // (and trace-index rows) vanish.
                if let Some(j) = j.as_deref_mut() {
                    j.added.insert(loc.id);
                }
                index.push(IndexEntry {
                    meta: block.meta,
                    loc: *loc,
                    partition: Some(*status),
                });
            }
        }
        let n = buf.len();
        buf.clear();
        self.buffered_bytes.store(0, Ordering::Relaxed);
        drop(buf);
        drop(j);
        self.note_own_write()?;
        Ok(n)
    }

    /// Two-tier compaction ('optimize' command) — the same pass as
    /// blocks/engine.rs::optimize, with TRACE partitions: raw blocks
    /// are recompressed to CODEC_COLUMNAR_V2 (codec 5, adaptive
    /// per-column strategies + typed JSON string columns — legacy codec-2/4
    /// blocks stay decodable and upgrade whenever a merge rewrites
    /// them) in time-ordered groups within their partition, each group's
    /// spans laid out trace by trace; small blocks merge toward
    /// merge_target_entries WITHIN their partition only, subject to the
    /// merge_max_ts_span retention-boundary cap, all in ONE
    /// replace_blocks call (the SQLite backend rides one host
    /// transaction: new blocks + terms + trace rows in, old ones out,
    /// atomically). Merged blocks recompute BOTH index row sets from
    /// the merged spans. Returns (blocks_removed, blocks_written).
    pub fn optimize(&self) -> Result<(usize, usize), String> {
        self.optimize_with_budget(None)
    }

    pub fn optimize_budgeted(&self, max_entries: usize) -> Result<(usize, usize), String> {
        if max_entries == 0 {
            return Err("optimize span budget must be positive".into());
        }
        self.optimize_with_budget(Some(max_entries))
    }

    fn optimize_with_budget(&self, max_entries: Option<usize>) -> Result<(usize, usize), String> {
        let started = Instant::now();
        let mut out = self.optimize_inner(max_entries)?;
        let rewritten_entries = out.raw_entries.saturating_add(out.merge_entries);
        let backfill_budget = max_entries.map(|budget| {
            budget.saturating_sub(usize::try_from(rewritten_entries).unwrap_or(usize::MAX))
        });
        let backfill = self.backfill_duration_bounds(backfill_budget)?;
        out.budget_limited |= backfill.budget_limited;
        self.apply_retention()?;
        self.optimize_profile
            .optimize_count
            .fetch_add(1, Ordering::Relaxed);
        self.optimize_profile
            .optimize_total_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        self.optimize_profile
            .optimize_blocks_removed
            .fetch_add(out.blocks_removed as u64, Ordering::Relaxed);
        self.optimize_profile
            .optimize_blocks_written
            .fetch_add(out.blocks_written as u64, Ordering::Relaxed);
        if let Some(budget) = max_entries {
            self.optimize_profile
                .optimize_budgeted_count
                .fetch_add(1, Ordering::Relaxed);
            self.optimize_profile
                .optimize_budget_entries
                .fetch_add(budget as u64, Ordering::Relaxed);
        }
        if out.budget_limited {
            self.optimize_profile
                .optimize_budget_limited_count
                .fetch_add(1, Ordering::Relaxed);
        }
        for (counter, value) in [
            (&self.optimize_profile.optimize_raw_groups, out.raw_groups),
            (&self.optimize_profile.optimize_raw_blocks, out.raw_blocks),
            (&self.optimize_profile.optimize_raw_entries, out.raw_entries),
            (
                &self.optimize_profile.optimize_raw_input_bytes,
                out.raw_input_bytes,
            ),
            (
                &self.optimize_profile.optimize_raw_output_bytes,
                out.raw_output_bytes,
            ),
            (
                &self.optimize_profile.optimize_raw_total_ns,
                out.raw_total_ns,
            ),
            (
                &self.optimize_profile.optimize_merge_groups,
                out.merge_groups,
            ),
            (
                &self.optimize_profile.optimize_merge_blocks,
                out.merge_blocks,
            ),
            (
                &self.optimize_profile.optimize_merge_entries,
                out.merge_entries,
            ),
            (
                &self.optimize_profile.optimize_merge_input_bytes,
                out.merge_input_bytes,
            ),
            (
                &self.optimize_profile.optimize_merge_output_bytes,
                out.merge_output_bytes,
            ),
            (
                &self.optimize_profile.optimize_merge_total_ns,
                out.merge_total_ns,
            ),
            (
                &self.optimize_profile.optimize_duration_backfill_blocks,
                backfill.blocks,
            ),
            (
                &self.optimize_profile.optimize_duration_backfill_entries,
                backfill.entries,
            ),
            (
                &self.optimize_profile.optimize_duration_backfill_input_bytes,
                backfill.input_bytes,
            ),
            (
                &self.optimize_profile.optimize_duration_backfill_total_ns,
                backfill.total_ns,
            ),
        ] {
            counter.fetch_add(value, Ordering::Relaxed);
        }
        Ok((out.blocks_removed, out.blocks_written))
    }

    fn backfill_duration_bounds(
        &self,
        max_entries: Option<usize>,
    ) -> Result<SpanDurationBackfillOutcome, String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        let candidates = self.store.blocks_missing_duration_bounds()?;
        if candidates.is_empty() {
            return Ok(SpanDurationBackfillOutcome::default());
        }

        let started = Instant::now();
        let mut selected = Vec::new();
        let mut selected_entries = 0usize;
        let mut budget_limited = false;
        for (location, meta) in candidates {
            let entries = meta.entry_count as usize;
            if max_entries == Some(0)
                || (!selected.is_empty()
                    && max_entries
                        .is_some_and(|budget| selected_entries.saturating_add(entries) > budget))
            {
                budget_limited = true;
                break;
            }
            selected_entries = selected_entries.saturating_add(entries);
            selected.push((location, meta));
        }

        let mut updates = Vec::with_capacity(selected.len());
        let mut input_bytes = 0u64;
        for (location, meta) in &selected {
            let bytes = self.store.read_block(location)?;
            input_bytes = input_bytes.saturating_add(bytes.len() as u64);
            let entries = decode_span_block(&bytes)?;
            if entries.len() != meta.entry_count as usize {
                return Err(format!(
                    "span block {} metadata declares {} entries but payload decoded {}",
                    location.id,
                    meta.entry_count,
                    entries.len()
                ));
            }
            updates.push((*location, span_duration_bounds(&entries)?));
        }
        self.store.update_duration_bounds(&updates)?;
        self.note_own_write()?;

        Ok(SpanDurationBackfillOutcome {
            blocks: updates.len() as u64,
            entries: selected_entries as u64,
            input_bytes,
            total_ns: elapsed_ns(started),
            budget_limited,
        })
    }

    pub fn optimize_backlog(&self) -> SpanOptimizeBacklog {
        let candidates: Vec<IndexEntry> = self
            .index_lock()
            .iter()
            .filter(|entry| {
                entry.meta.codec == CODEC_RAW || self.merge_target().admits(&entry.meta)
            })
            .copied()
            .collect();
        let groups = self.plan_optimize(&candidates);
        let mut backlog = SpanOptimizeBacklog::default();
        let mut ready_compressed = HashSet::new();
        for group in &groups {
            let entries = group
                .sources
                .iter()
                .map(|entry| entry.meta.entry_count as u64)
                .sum::<u64>();
            match group.kind {
                SpanOptimizeKind::RawCompression => {
                    backlog.raw_blocks += group.sources.len() as u64;
                    backlog.raw_entries += entries;
                }
                SpanOptimizeKind::CompressedMerge => {
                    backlog.merge_ready_groups += 1;
                    backlog.merge_ready_blocks += group.sources.len() as u64;
                    backlog.merge_ready_entries += entries;
                    ready_compressed.extend(group.sources.iter().map(|entry| entry.loc.id));
                }
            }
        }
        for entry in candidates.iter().filter(|entry| {
            entry.meta.codec != CODEC_RAW && !ready_compressed.contains(&entry.loc.id)
        }) {
            backlog.merge_deferred_blocks += 1;
            backlog.merge_deferred_entries += entry.meta.entry_count as u64;
        }
        backlog
    }

    fn plan_optimize(&self, candidates: &[IndexEntry]) -> Vec<SpanOptimizeGroup> {
        // Each partition plans on its own, so every group fills its output
        // block to the target in one pass. Flush already writes whole traces
        // into one partition; a trace whose error span arrives in a later
        // flush keeps its earlier spans in a clean block (queries stay
        // exact), and the upgrade remap regroups older tables.
        let mut raw_buckets: [Vec<IndexEntry>; 4] = Default::default();
        let mut compressed_buckets: [Vec<IndexEntry>; 4] = Default::default();
        for entry in candidates {
            let bucket = entry.partition.map_or(3, usize::from);
            if entry.meta.codec == CODEC_RAW {
                raw_buckets[bucket].push(*entry);
            } else {
                compressed_buckets[bucket].push(*entry);
            }
        }
        let mut groups = Vec::new();
        for (bucket, (raw, compressed)) in
            raw_buckets.into_iter().zip(compressed_buckets).enumerate()
        {
            let partition = (bucket < 3).then_some(bucket as u8);
            groups.extend(self.plan_raw_groups(raw, partition));
            groups.extend(self.plan_compressed_groups(compressed, partition));
        }
        groups.sort_by_key(|group| {
            (
                group.kind,
                group
                    .sources
                    .iter()
                    .map(|entry| entry.meta.ts_min)
                    .min()
                    .unwrap_or(i64::MAX),
                group.partition,
            )
        });
        groups
    }

    fn plan_raw_groups(
        &self,
        mut entries: Vec<IndexEntry>,
        partition: Option<u8>,
    ) -> Vec<SpanOptimizeGroup> {
        entries.sort_by_key(|entry| (entry.meta.ts_min, entry.meta.ts_max));
        let mut groups = Vec::new();
        let mut current = Vec::new();
        let mut current_entries = 0usize;
        let mut current_bytes = 0u64;
        let target = self.merge_target();
        let (mut current_min, mut current_max) = (0i64, 0i64);
        for entry in entries {
            let fits = current.is_empty()
                || (target.holds_raw(
                    current_entries.saturating_add(entry.meta.entry_count as usize),
                    current_bytes.saturating_add(entry.meta.raw_bytes),
                ) && Self::merged_span_fits(
                    current_min,
                    current_max,
                    entry.meta,
                    self.config.merge_max_ts_span,
                ));
            if !fits {
                groups.push(SpanOptimizeGroup {
                    sources: std::mem::take(&mut current),
                    partition,
                    kind: SpanOptimizeKind::RawCompression,
                });
                current_entries = 0;
                current_bytes = 0;
            }
            if current.is_empty() {
                current_min = entry.meta.ts_min;
                current_max = entry.meta.ts_max;
            } else {
                current_min = current_min.min(entry.meta.ts_min);
                current_max = current_max.max(entry.meta.ts_max);
            }
            current_entries = current_entries.saturating_add(entry.meta.entry_count as usize);
            current_bytes = current_bytes.saturating_add(entry.meta.raw_bytes);
            current.push(entry);
        }
        if !current.is_empty() {
            groups.push(SpanOptimizeGroup {
                sources: current,
                partition,
                kind: SpanOptimizeKind::RawCompression,
            });
        }
        groups
    }

    fn plan_compressed_groups(
        &self,
        mut entries: Vec<IndexEntry>,
        partition: Option<u8>,
    ) -> Vec<SpanOptimizeGroup> {
        entries.sort_by_key(|entry| (entry.meta.ts_min, entry.meta.ts_max));
        let mut groups = Vec::new();
        let mut segment = Vec::new();
        let (mut segment_min, mut segment_max) = (0i64, 0i64);
        for entry in entries {
            let fits = segment.is_empty()
                || Self::merged_span_fits(
                    segment_min,
                    segment_max,
                    entry.meta,
                    self.config.merge_max_ts_span,
                );
            if !fits {
                self.plan_compressed_segment(std::mem::take(&mut segment), partition, &mut groups);
            }
            if segment.is_empty() {
                segment_min = entry.meta.ts_min;
                segment_max = entry.meta.ts_max;
            } else {
                segment_min = segment_min.min(entry.meta.ts_min);
                segment_max = segment_max.max(entry.meta.ts_max);
            }
            segment.push(entry);
        }
        self.plan_compressed_segment(segment, partition, &mut groups);
        groups
    }

    fn plan_compressed_segment(
        &self,
        mut entries: Vec<IndexEntry>,
        partition: Option<u8>,
        groups: &mut Vec<SpanOptimizeGroup>,
    ) {
        let target = self.merge_target();
        entries.sort_by_key(|entry| {
            (
                target.meta_weight(&entry.meta),
                entry.meta.ts_min,
                entry.meta.ts_max,
            )
        });
        let mut current = Vec::new();
        let mut current_entries = 0usize;
        let mut current_bytes = 0u64;
        for entry in entries {
            let count = entry.meta.entry_count as usize;
            let bytes = entry.meta.raw_bytes;
            if !current.is_empty()
                && !target.holds_merge(
                    current_entries.saturating_add(count),
                    current_bytes.saturating_add(bytes),
                )
            {
                self.push_compressed_group(std::mem::take(&mut current), partition, groups);
                current_entries = 0;
                current_bytes = 0;
            }
            current_entries = current_entries.saturating_add(count);
            current_bytes = current_bytes.saturating_add(bytes);
            current.push(entry);
        }
        self.push_compressed_group(current, partition, groups);
    }

    fn push_compressed_group(
        &self,
        sources: Vec<IndexEntry>,
        partition: Option<u8>,
        groups: &mut Vec<SpanOptimizeGroup>,
    ) {
        if sources.len() < 2 {
            return;
        }
        if self
            .merge_target()
            .filled(sources.iter().map(|entry| &entry.meta))
        {
            groups.push(SpanOptimizeGroup {
                sources,
                partition,
                kind: SpanOptimizeKind::CompressedMerge,
            });
        }
    }

    fn merge_target(&self) -> MergeTarget {
        MergeTarget {
            entries: self.config.merge_target_entries,
            bytes: self.config.merge_target_bytes,
        }
    }

    fn merged_span_fits(
        current_min: i64,
        current_max: i64,
        next: BlockMeta,
        max_span: i64,
    ) -> bool {
        current_max
            .max(next.ts_max)
            .saturating_sub(current_min.min(next.ts_min))
            <= max_span
    }

    fn optimize_inner(&self, max_entries: Option<usize>) -> Result<SpanOptimizeOutcome, String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        let candidates: Vec<IndexEntry> = self
            .index_lock()
            .iter()
            .filter(|e| e.meta.codec == CODEC_RAW || self.merge_target().admits(&e.meta))
            .copied()
            .collect();
        if candidates.is_empty() {
            return Ok(SpanOptimizeOutcome::default());
        }
        let planned = self.plan_optimize(&candidates);
        if planned.is_empty() {
            return Ok(SpanOptimizeOutcome::default());
        }

        let mut selected = Vec::new();
        let mut selected_entries = 0usize;
        let mut budget_limited = false;
        for group in planned {
            let entries = group
                .sources
                .iter()
                .map(|entry| entry.meta.entry_count as usize)
                .sum::<usize>();
            if let Some(budget) = max_entries {
                if !selected.is_empty() && selected_entries.saturating_add(entries) > budget {
                    budget_limited = true;
                    break;
                }
            }
            selected_entries = selected_entries.saturating_add(entries);
            selected.push(group);
        }

        self.apply_optimize_groups(&selected, budget_limited)
    }

    /// Rewrite every block of the table in the trace-grouped layout: the
    /// remap `timeless_upgrade` runs once on tables written before it.
    ///
    /// The table is cut into time slices of about four merge targets of
    /// spans (estimated from block metadata) and at most
    /// `merge_max_ts_span` each. Each span goes to the slice holding its
    /// start time, so it is written exactly once; a trace is split only if
    /// it crosses a slice boundary. Each source block is decoded once and
    /// kept only while it overlaps the current slice, which bounds memory
    /// even when an older layout's blocks overlap in time. New blocks are
    /// written slice by slice and the sources deleted at the end. Run it
    /// outside a virtual-table write transaction: the caller's transaction
    /// makes the remap atomic. Returns (blocks_removed, blocks_written).
    pub fn regroup_all(&self) -> Result<(usize, usize), String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        let mut sources: Vec<IndexEntry> = self.index_lock().clone();
        if sources.is_empty() {
            return Ok((0, 0));
        }
        sources.sort_by_key(|entry| (entry.meta.ts_min, entry.loc.id));
        let target = self.merge_target();
        let cuts = regroup_cuts(
            &sources,
            target.entries.saturating_mul(4) as f64,
            self.config.merge_max_ts_span,
        );
        let mut next = 0usize;
        let mut live: Vec<(i64, Vec<SpanEntry>)> = Vec::new();
        // Each slice's last, under-target block per partition is carried
        // into the next slice instead of written, so slices do not leave
        // small blocks, and a trace crossing the cut is reunited.
        let mut carry: Vec<SpanEntry> = Vec::new();
        let mut written = 0usize;
        for slice in 0..=cuts.len() {
            let high = cuts.get(slice).copied();
            let before_high = |ts: i64| high.is_none_or(|high| ts < high);
            while next < sources.len() && before_high(sources[next].meta.ts_min) {
                let entry = sources[next];
                let spans = decode_span_block(&self.store.read_block(&entry.loc)?)?;
                live.push((entry.meta.ts_max, spans));
                next += 1;
            }
            let mut spans = std::mem::take(&mut carry);
            // Move this slice's spans out of the live blocks (every span
            // still there starts at or after `low`): no copies, and each
            // block shrinks as its spans are written.
            for (_, block) in &mut live {
                let (taken, rest): (Vec<SpanEntry>, Vec<SpanEntry>) = std::mem::take(block)
                    .into_iter()
                    .partition(|span| before_high(span.start_ts));
                *block = rest;
                spans.extend(taken);
            }
            live.retain(|(ts_max, _)| !before_high(*ts_max));
            if spans.is_empty() {
                continue;
            }
            let mut laid_out = layout_group(spans, true, None, target);
            if let Some(high) = high {
                // Keep each partition's tail back while it is small and
                // young enough to share a block with the next slice.
                let tails: Vec<bool> = (0..laid_out.len())
                    .map(|index| {
                        laid_out
                            .get(index + 1)
                            .is_none_or(|next| next.0 != laid_out[index].0)
                    })
                    .collect();
                for index in (0..laid_out.len()).rev() {
                    let is_tail = tails[index];
                    let block = &laid_out[index].1;
                    let oldest = block.iter().map(|span| span.start_ts).min().unwrap_or(high);
                    let bytes = block.iter().map(SpanEntry::raw_ingest_bytes).sum::<u64>();
                    if is_tail
                        && block.len() < target.entries
                        && (target.bytes == 0 || bytes < target.bytes)
                        && high.saturating_sub(oldest) < self.config.merge_max_ts_span
                    {
                        carry.extend(laid_out.remove(index).1);
                    }
                }
            }
            let mut blocks = Vec::new();
            let mut bounds = Vec::new();
            for (_, block) in laid_out {
                let (data, meta) =
                    encode_span_block(&block, CODEC_COLUMNAR_V2, self.config.zstd_level)?;
                bounds.push(span_duration_bounds(&block)?);
                blocks.push(EncodedSpanBlock {
                    meta,
                    terms: extract_terms(&block),
                    trace_ids: extract_trace_ids(&block),
                    attribute_blooms: build_span_attribute_blooms(
                        &block,
                        &self.config.attribute_indexes,
                    )?,
                    data,
                });
            }
            written += blocks.len();
            self.store
                .put_blocks_with_duration_bounds(&blocks, &bounds)?;
        }
        let locs: Vec<BlockLoc> = sources.iter().map(|entry| entry.loc).collect();
        let errors = self.store.delete_blocks(&locs);
        if !errors.is_empty() {
            return Err(format!("regroup: {}", errors.join("; ")));
        }
        *self.index_lock() = Self::load_index(self.store.as_ref())?;
        self.note_own_write()?;
        Ok((sources.len(), written))
    }

    /// Decode each group, lay its spans out by trace (`layout_group`),
    /// and swap the new blocks in for the sources in one replace. The
    /// caller holds the transition lock and has refreshed the index.
    fn apply_optimize_groups(
        &self,
        selected: &[SpanOptimizeGroup],
        budget_limited: bool,
    ) -> Result<SpanOptimizeOutcome, String> {
        let mut adds: Vec<EncodedSpanBlock> = Vec::new();
        let mut add_duration_bounds: Vec<SpanDurationBounds> = Vec::new();
        let mut add_partitions: Vec<Option<u8>> = Vec::new();
        let mut removes: Vec<BlockLoc> = Vec::new();
        let mut outcome = SpanOptimizeOutcome {
            budget_limited,
            ..SpanOptimizeOutcome::default()
        };
        for group in selected {
            let phase_started = Instant::now();
            let expected_entries = group
                .sources
                .iter()
                .map(|entry| entry.meta.entry_count as usize)
                .sum();
            let mut entries: Vec<SpanEntry> = Vec::with_capacity(expected_entries);
            let mut input_bytes = 0u64;
            for source in &group.sources {
                let bytes = self.store.read_block(&source.loc)?;
                input_bytes = input_bytes.saturating_add(bytes.len() as u64);
                entries.extend(decode_span_block(&bytes)?);
            }
            let entry_count = entries.len() as u64;
            let mut output_bytes = 0u64;
            for (partition, block) in
                layout_group(entries, false, group.partition, self.merge_target())
            {
                let (data, meta) =
                    encode_span_block(&block, CODEC_COLUMNAR_V2, self.config.zstd_level)?;
                output_bytes = output_bytes.saturating_add(data.len() as u64);
                adds.push(EncodedSpanBlock {
                    meta,
                    terms: extract_terms(&block),
                    trace_ids: extract_trace_ids(&block),
                    attribute_blooms: build_span_attribute_blooms(
                        &block,
                        &self.config.attribute_indexes,
                    )?,
                    data,
                });
                add_duration_bounds.push(span_duration_bounds(&block)?);
                add_partitions.push(partition);
            }
            removes.extend(group.sources.iter().map(|entry| entry.loc));
            let elapsed = elapsed_ns(phase_started);
            match group.kind {
                SpanOptimizeKind::RawCompression => {
                    outcome.raw_groups += 1;
                    outcome.raw_blocks += group.sources.len() as u64;
                    outcome.raw_entries += entry_count;
                    outcome.raw_input_bytes = outcome.raw_input_bytes.saturating_add(input_bytes);
                    outcome.raw_output_bytes =
                        outcome.raw_output_bytes.saturating_add(output_bytes);
                    outcome.raw_total_ns = outcome.raw_total_ns.saturating_add(elapsed);
                }
                SpanOptimizeKind::CompressedMerge => {
                    outcome.merge_groups += 1;
                    outcome.merge_blocks += group.sources.len() as u64;
                    outcome.merge_entries += entry_count;
                    outcome.merge_input_bytes =
                        outcome.merge_input_bytes.saturating_add(input_bytes);
                    outcome.merge_output_bytes =
                        outcome.merge_output_bytes.saturating_add(output_bytes);
                    outcome.merge_total_ns = outcome.merge_total_ns.saturating_add(elapsed);
                }
            }
        }
        if adds.is_empty() {
            return Ok(outcome);
        }

        // One atomic swap; the callback rewrites the in-memory index at
        // the moment both generations exist in the store.
        //
        // Journal (R5): grabbed BEFORE replace_blocks so the lock order
        // inside the callback stays txn → index. Same rules as blocks:
        // removed pre-txn entries journaled verbatim (host rollback
        // restores their rows — and trace-index rows — under the same
        // rowids), intra-txn blocks cancel their own add, new blocks
        // journal their locs.
        self.pin_stream_payloads(&removes)?;
        let mut j = self.txn_guard();
        let add_metas: Vec<BlockMeta> = adds.iter().map(|b| b.meta).collect();
        outcome.blocks_removed = removes.len();
        outcome.blocks_written = add_metas.len();
        self.store.replace_blocks_with_duration_bounds(
            &adds,
            &add_duration_bounds,
            &removes,
            &mut |new_locs: &[BlockLoc]| {
                let mut index = self.index_lock();
                if let Some(j) = j.as_deref_mut() {
                    for e in index.iter().filter(|e| removes.contains(&e.loc)) {
                        if !j.added.remove(&e.loc.id) {
                            j.removed.push(*e);
                        }
                    }
                }
                index.retain(|e| !removes.contains(&e.loc));
                for ((meta, loc), partition) in add_metas.iter().zip(new_locs).zip(&add_partitions)
                {
                    if let Some(j) = j.as_deref_mut() {
                        j.added.insert(loc.id);
                    }
                    index.push(IndexEntry {
                        meta: *meta,
                        loc: *loc,
                        partition: *partition,
                    });
                }
            },
        )?;
        drop(j);
        self.note_own_write()?;
        self.persist_compression_totals(
            outcome.raw_input_bytes,
            outcome.raw_output_bytes,
            outcome.merge_input_bytes,
            outcome.merge_output_bytes,
        )?;
        Ok(outcome)
    }

    /// Lifetime raw->compressed byte totals in _meta — the spans twin of
    /// BlockEngine::persist_compression_totals (see there for the full
    /// accounting rationale).
    fn persist_compression_totals(
        &self,
        raw_in: u64,
        raw_out: u64,
        merge_in: u64,
        merge_out: u64,
    ) -> Result<(), String> {
        if raw_in == 0 && merge_in == 0 {
            return Ok(());
        }
        let (input_total, output_total) = self.load_compression_totals()?;
        let value = format!(
            "{} {}",
            input_total.saturating_add(raw_in),
            output_total
                .saturating_add(raw_out)
                .saturating_add(merge_out)
                .saturating_sub(merge_in)
        );
        self.store.save_meta("compression_totals", value.as_bytes())
    }

    /// Lifetime logical raw bytes made durable by flushes in _meta — the
    /// spans twin of BlockEngine::persist_ingest_raw_total (50 fixed +
    /// string-field bytes per span; see SpanEntry::raw_ingest_bytes).
    /// Same host transaction as the put_blocks call, so a rolled-back
    /// ingest never leaks an increment; optimize, merges, and retention
    /// never move it.
    fn persist_ingest_raw_total(&self, added: u64) -> Result<(), String> {
        if added == 0 {
            return Ok(());
        }
        let total = self.load_ingest_raw_total()?;
        self.store.save_meta(
            "ingest_raw_bytes_total",
            total.saturating_add(added).to_string().as_bytes(),
        )
    }

    /// Parse the persisted total; absent or malformed reads as zero (a
    /// pre-upgrade store simply starts counting from its next flush).
    pub fn load_ingest_raw_total(&self) -> Result<u64, String> {
        let Some(bytes) = self.store.load_meta("ingest_raw_bytes_total")? else {
            return Ok(0);
        };
        let text = String::from_utf8_lossy(&bytes);
        Ok(text.trim().parse().unwrap_or(0))
    }

    /// Parse the persisted "in out" pair; absent or malformed reads as zero.
    pub fn load_compression_totals(&self) -> Result<(u64, u64), String> {
        let Some(bytes) = self.store.load_meta("compression_totals")? else {
            return Ok((0, 0));
        };
        let text = String::from_utf8_lossy(&bytes);
        let mut parts = text.split_ascii_whitespace();
        let input = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
        let output = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
        Ok((input, output))
    }

    /// Retention: delete every block whose ts_max < cutoff plus any
    /// buffered spans older than the cutoff. The store removes term AND
    /// trace-index rows in the same operation (never-dangle rule).
    /// Returns the number of blocks deleted.
    /// F2: configure the automatic retention window (NATIVE ts units;
    /// None disables). Idempotent per connect.
    /// Current flush-path auto-optimize interval (0 = off).
    pub fn auto_optimize_interval(&self) -> usize {
        self.auto_optimize_interval.load(Ordering::Relaxed)
    }

    /// Retune the flush-path auto-optimize pass for THIS engine instance.
    /// 0 turns it off: no interval pass, no urgent pass.
    pub fn set_auto_optimize_interval(&self, interval: usize) {
        self.auto_optimize_interval
            .store(interval, Ordering::Relaxed);
    }

    /// Retune it and persist the choice for future connects — the
    /// runtime-command counterpart of the CREATE-time `auto_optimize`
    /// argument, mirroring set_retention_persistent.
    ///
    /// A host that schedules optimize itself should turn this off rather
    /// than run both: the flush-path pass rides an ingesting statement
    /// inside the host's write transaction, so its cost lands on write
    /// latency, while a scheduled pass does the same work on its own
    /// connection.
    pub fn set_auto_optimize_interval_persistent(&self, interval: usize) -> Result<(), String> {
        self.store
            .save_meta("auto_optimize", interval.to_string().as_bytes())?;
        self.set_auto_optimize_interval(interval);
        Ok(())
    }

    /// [`Self::set_retention`] inside the host's transaction: a rollback
    /// (outer or to a savepoint) puts the previous window back, as it puts
    /// back the `_meta` row that records it (#213).
    pub fn set_retention_transactional(&self, native: Option<i64>) {
        let mut journal = self.txn_guard();
        if let Some(journal) = journal.as_deref_mut() {
            let before = self.retention_native.load(Ordering::Relaxed);
            journal.retention_before.get_or_insert(before);
        }
        drop(journal);
        self.set_retention(native);
    }

    pub fn set_retention(&self, native: Option<i64>) {
        self.retention_native
            .store(native.unwrap_or(0).max(0), Ordering::Relaxed);
    }

    /// Apply the configured retention window at a maintenance boundary.
    /// Cutoff is DATA time: max queryable ts (ts_range) - retention.
    /// Called by the flush/optimize wrappers AFTER their transition
    /// guard is released (prune takes it again); never under a lock.
    pub fn apply_retention(&self) -> Result<usize, String> {
        let retention = self.retention_native.load(Ordering::Relaxed);
        if retention == 0 {
            return Ok(0);
        }
        // The high water comes from the index: bring it up to date first
        // (prune refreshes again under the same rule).
        {
            let _transition = self.transition_write();
            self.refresh_index_if_stale()?;
        }
        let Some(high_water) = self.ts_range().1 else {
            return Ok(0); // empty
        };
        let high_water = high_water.min(crate::blocks::retention_high_water_cap(
            self.config.native_per_second,
        ));
        let cutoff = high_water.saturating_sub(retention);
        let slice = (retention / 16).max(1);
        let floor = self.retention_floor.load(Ordering::Relaxed);
        if floor != i64::MIN && cutoff < floor.saturating_add(slice) {
            return Ok(0);
        }
        let pruned = self.prune(cutoff)?;
        let mut journal = self.txn_guard();
        let before = self.retention_floor.swap(cutoff, Ordering::Relaxed);
        if let Some(journal) = journal.as_deref_mut() {
            journal.retention_floor_before.get_or_insert(before);
        }
        Ok(pruned)
    }

    pub fn prune(&self, cutoff: i64) -> Result<usize, String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        // Transition is already exclusive; journal before buffer/index. Same
        // prefix-snapshot trick as flush: the buffer retain may drop
        // PRE-txn spans and shifts positions, so preserve
        // buffer[..mark] into `saved` and zero the mark before
        // mutating; index removals journal their entries (host
        // rollback restores the rows).
        let mut j = self.txn_guard();
        let victims: Vec<BlockLoc> = self
            .index_lock()
            .iter()
            .filter(|e| e.meta.ts_max < cutoff)
            .map(|e| e.loc)
            .collect();
        {
            let mut buf = self.buffer_lock();
            if let Some(j) = j.as_deref_mut() {
                if j.buffer_mark > 0 {
                    let mark = j.buffer_mark;
                    j.saved.extend_from_slice(&buf[..mark]);
                    j.buffer_mark = 0;
                }
            }
            buf.retain(|e| e.start_ts >= cutoff);
            self.recount_buffered_bytes(&buf);
        }
        if victims.is_empty() {
            return Ok(0);
        }
        self.pin_stream_payloads(&victims)?;
        let errors = self.store.delete_blocks(&victims);
        if !errors.is_empty() {
            return Err(format!("prune errors: {}", errors.join("; ")));
        }
        {
            let mut index = self.index_lock();
            if let Some(j) = j.as_deref_mut() {
                for e in index.iter().filter(|e| e.meta.ts_max < cutoff) {
                    if !j.added.remove(&e.loc.id) {
                        j.removed.push(*e);
                    }
                }
            }
            index.retain(|e| e.meta.ts_max >= cutoff);
        }
        drop(j);
        self.note_own_write()?;
        Ok(victims.len())
    }

    /// Delete every span that STARTS after `cutoff` (`start_ts > cutoff`):
    /// the repair for a stray far-future span, which retention never
    /// expires (#260). Buffered spans are dropped; a block wholly after the
    /// cutoff is deleted, and one straddling it is rewritten with only its
    /// older spans, in one journaled swap as optimize does. Returns the
    /// number of spans removed from blocks.
    pub fn prune_after(&self, cutoff: i64) -> Result<usize, String> {
        let _transition = self.transition_write();
        self.refresh_index_if_stale()?;
        let mut j = self.txn_guard();
        {
            let mut buf = self.buffer_lock();
            if let Some(j) = j.as_deref_mut() {
                if j.buffer_mark > 0 {
                    let mark = j.buffer_mark;
                    j.saved.extend_from_slice(&buf[..mark]);
                    j.buffer_mark = 0;
                }
            }
            buf.retain(|e| e.start_ts <= cutoff);
            self.recount_buffered_bytes(&buf);
        }
        let victims: Vec<IndexEntry> = self
            .index_lock()
            .iter()
            .filter(|e| e.meta.ts_max > cutoff)
            .copied()
            .collect();
        if victims.is_empty() {
            return Ok(0);
        }
        let mut adds: Vec<EncodedSpanBlock> = Vec::new();
        let mut add_duration_bounds = Vec::new();
        let mut add_partitions: Vec<Option<u8>> = Vec::new();
        let mut removed_spans = 0usize;
        for victim in &victims {
            if victim.meta.ts_min > cutoff {
                removed_spans += victim.meta.entry_count as usize;
                continue;
            }
            let mut entries = decode_span_block(&self.store.read_block(&victim.loc)?)?;
            let before = entries.len();
            entries.retain(|e| e.start_ts <= cutoff);
            removed_spans += before - entries.len();
            if entries.is_empty() {
                continue;
            }
            let (data, meta) =
                encode_span_block(&entries, CODEC_COLUMNAR_V2, self.config.zstd_level)?;
            adds.push(EncodedSpanBlock {
                meta,
                data,
                terms: extract_terms(&entries),
                trace_ids: extract_trace_ids(&entries),
                attribute_blooms: build_span_attribute_blooms(
                    &entries,
                    &self.config.attribute_indexes,
                )?,
            });
            add_duration_bounds.push(span_duration_bounds(&entries)?);
            add_partitions.push(victim.partition);
        }
        let removes: Vec<BlockLoc> = victims.iter().map(|e| e.loc).collect();
        self.pin_stream_payloads(&removes)?;
        let add_metas: Vec<BlockMeta> = adds.iter().map(|b| b.meta).collect();
        self.store.replace_blocks_with_duration_bounds(
            &adds,
            &add_duration_bounds,
            &removes,
            &mut |new_locs: &[BlockLoc]| {
                let mut index = self.index_lock();
                if let Some(j) = j.as_deref_mut() {
                    for e in index.iter().filter(|e| removes.contains(&e.loc)) {
                        if !j.added.remove(&e.loc.id) {
                            j.removed.push(*e);
                        }
                    }
                }
                index.retain(|e| !removes.contains(&e.loc));
                for ((meta, loc), partition) in add_metas.iter().zip(new_locs).zip(&add_partitions)
                {
                    if let Some(j) = j.as_deref_mut() {
                        j.added.insert(loc.id);
                    }
                    index.push(IndexEntry {
                        meta: *meta,
                        loc: *loc,
                        partition: *partition,
                    });
                }
            },
        )?;
        drop(j);
        self.note_own_write()?;
        Ok(removed_spans)
    }

    /// Materialized engine query retained for direct core callers and kernels.
    /// The SQLite vtab uses `query_stream_after_snapshot` for unbounded scans
    /// and this bounded path for ordered LIMIT/OFFSET queries.
    pub fn query(&self, q: &SpanQuery) -> Result<Vec<SpanEntry>, String> {
        self.query_ordered_after_snapshot(q, SpanQueryOrder::Asc, None, || {})
    }

    pub fn query_bounded(
        &self,
        q: &SpanQuery,
        order: SpanQueryOrder,
        max_spans: usize,
    ) -> Result<Vec<SpanEntry>, String> {
        self.query_ordered_after_snapshot(q, order, Some(max_spans), || {})
    }

    pub fn query_ordered_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        order: SpanQueryOrder,
        max_spans: Option<usize>,
        after_snapshot: F,
    ) -> Result<Vec<SpanEntry>, String>
    where
        F: FnOnce(),
    {
        self.query_ordered_with_duration_after_snapshot(
            q,
            i64::MIN,
            i64::MAX,
            order,
            max_spans,
            after_snapshot,
        )
    }

    /// Duration-aware ordered query used by the traces vtab. Duration bounds
    /// are kept out of `SpanQuery` so the existing public core struct remains
    /// source-compatible for direct users.
    pub fn query_ordered_with_duration_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        order: SpanQueryOrder,
        max_spans: Option<usize>,
        after_snapshot: F,
    ) -> Result<Vec<SpanEntry>, String>
    where
        F: FnOnce(),
    {
        self.query_ordered_projected_with_duration_after_snapshot(
            q,
            duration_min,
            duration_max,
            order,
            max_spans,
            SpanColumnMask::ALL,
            after_snapshot,
        )
    }

    /// Projection-aware bounded query used by the SQLite trace vtable. The
    /// returned entries populate the requested columns plus internal predicate
    /// and ordering columns; callers must read only their declared projection.
    #[allow(clippy::too_many_arguments)]
    pub fn query_ordered_projected_with_duration_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        order: SpanQueryOrder,
        max_spans: Option<usize>,
        projection: SpanColumnMask,
        after_snapshot: F,
    ) -> Result<Vec<SpanEntry>, String>
    where
        F: FnOnce(),
    {
        let started = Instant::now();
        let snapshot_started = Instant::now();
        let snapshot = self.snapshot_query(q, duration_min, duration_max)?;
        let snapshot_ns = elapsed_ns(snapshot_started);
        after_snapshot();

        let candidate_blocks = snapshot.candidate_blocks;
        let buffered_spans_examined = snapshot.buffered.len() as u64;
        let snapshot_payload_bytes = snapshot.payload_bytes;
        let stable_locations = snapshot.stable_locations;
        let mut payload_blocks_read = if stable_locations {
            0
        } else {
            candidate_blocks
        };
        let mut payload_bytes_read = snapshot_payload_bytes;
        let mut decoded_spans = 0_u64;
        let mut decode_profile = SpanDecodeProfile::default();
        let mut matched_spans = 0_u64;
        let mut blocks_skipped_by_bound = 0_u64;
        let mut out;

        if let Some(capacity) = max_spans {
            let mut blocks = snapshot.blocks;
            sort_blocks_for_order(&mut blocks, order);
            let mut heap: BinaryHeap<BoundedSpan> = BinaryHeap::new();
            let buffered_source = candidate_blocks as usize;
            for (row, entry) in snapshot.buffered.into_iter().enumerate() {
                matched_spans = matched_spans.saturating_add(1);
                Self::retain_bounded(
                    &mut heap,
                    BoundedSpan {
                        entry,
                        sequence: QuerySequence {
                            source: buffered_source,
                            row,
                        },
                        order,
                    },
                    capacity,
                );
            }
            let block_count = blocks.len();
            for (position, block) in blocks.into_iter().enumerate() {
                let cannot_displace = capacity == 0
                    || (heap.len() == capacity
                        && heap.peek().is_some_and(|worst| match order {
                            SpanQueryOrder::Asc => block.meta.ts_min > worst.entry.start_ts,
                            SpanQueryOrder::Desc => block.meta.ts_max < worst.entry.start_ts,
                        }));
                if cannot_displace {
                    blocks_skipped_by_bound =
                        blocks_skipped_by_bound.saturating_add((block_count - position) as u64);
                    break;
                }
                let (bytes, store_read) = self.query_block_bytes(block)?;
                payload_blocks_read = payload_blocks_read.saturating_add(store_read);
                if store_read != 0 {
                    payload_bytes_read = payload_bytes_read.saturating_add(bytes.len() as u64);
                }
                let predicate_mask = query_predicate_mask(q, duration_min, duration_max);
                let output_mask = projection
                    .union(SpanColumnMask::START_TS)
                    .union(SpanColumnMask::SPAN_ID);
                let (entries, profile) =
                    decode_span_block_projected(&bytes, predicate_mask, output_mask, |row| {
                        predicate_row_matches(row, q, duration_min, duration_max)
                    })?;
                decoded_spans = decoded_spans.saturating_add(profile.examined_spans);
                decode_profile.add(profile);
                for (row, entry) in entries.into_iter().enumerate() {
                    matched_spans = matched_spans.saturating_add(1);
                    Self::retain_bounded(
                        &mut heap,
                        BoundedSpan {
                            entry,
                            sequence: QuerySequence {
                                source: position,
                                row,
                            },
                            order,
                        },
                        capacity,
                    );
                }
            }
            let mut ranked = heap.into_vec();
            // The heap's full order: ties keep block order, as the ordered
            // stream returns them (#275).
            ranked.sort();
            out = ranked.into_iter().map(|ranked| ranked.entry).collect();
        } else {
            out = Vec::new();
            for block in snapshot.blocks {
                let (bytes, store_read) = self.query_block_bytes(block)?;
                payload_blocks_read = payload_blocks_read.saturating_add(store_read);
                if store_read != 0 {
                    payload_bytes_read = payload_bytes_read.saturating_add(bytes.len() as u64);
                }
                let predicate_mask = query_predicate_mask(q, duration_min, duration_max);
                let output_mask = projection
                    .union(SpanColumnMask::START_TS)
                    .union(SpanColumnMask::SPAN_ID);
                let (entries, profile) =
                    decode_span_block_projected(&bytes, predicate_mask, output_mask, |row| {
                        predicate_row_matches(row, q, duration_min, duration_max)
                    })?;
                decoded_spans = decoded_spans.saturating_add(profile.examined_spans);
                decode_profile.add(profile);
                matched_spans = matched_spans.saturating_add(entries.len() as u64);
                out.extend(entries);
            }
            matched_spans = matched_spans.saturating_add(snapshot.buffered.len() as u64);
            out.extend(snapshot.buffered);
            out.sort_by(|a, b| compare_spans(a, b, order));
        }
        self.store
            .check_cancelled()
            .map_err(|error| self.query_error(error))?;
        self.record_query(
            started,
            snapshot_ns,
            candidate_blocks,
            payload_blocks_read,
            payload_bytes_read,
            snapshot_payload_bytes,
            stable_locations,
            decoded_spans,
            buffered_spans_examined,
            matched_spans,
            out.len() as u64,
            decode_profile,
        );
        if let Some(capacity) = max_spans {
            let requested = capacity as u64;
            self.query_profile
                .query_bounded_count
                .fetch_add(1, Ordering::Relaxed);
            self.query_profile
                .query_bounded_requested_spans
                .fetch_add(requested, Ordering::Relaxed);
            self.query_profile
                .query_bounded_max_spans
                .fetch_max(requested, Ordering::Relaxed);
            self.query_profile
                .query_blocks_skipped_by_bound
                .fetch_add(blocks_skipped_by_bound, Ordering::Relaxed);
        }
        Ok(out)
    }

    /// Capture one stable query generation, then let the vtab stream it a
    /// block at a time after releasing the cross-connection read permit.
    pub fn query_stream_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        after_snapshot: F,
    ) -> Result<SpanQueryStream, String>
    where
        F: FnOnce(),
    {
        self.query_stream_with_duration_after_snapshot(q, i64::MIN, i64::MAX, after_snapshot)
    }

    pub fn query_stream_with_duration_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        after_snapshot: F,
    ) -> Result<SpanQueryStream, String>
    where
        F: FnOnce(),
    {
        self.query_stream_projected_with_duration_after_snapshot(
            q,
            duration_min,
            duration_max,
            SpanColumnMask::ALL,
            after_snapshot,
        )
    }

    /// Projection-aware streaming query used by SQLite unbounded scans and
    /// scalar trace kernels.
    pub fn query_stream_projected_with_duration_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        projection: SpanColumnMask,
        after_snapshot: F,
    ) -> Result<SpanQueryStream, String>
    where
        F: FnOnce(),
    {
        self.open_query_stream(
            q,
            duration_min,
            duration_max,
            None,
            projection,
            after_snapshot,
        )
    }

    /// A stream returning the rows `query_ordered_*` returns with no limit,
    /// in the same order (start_ts, span_id, then block order), without
    /// holding them all: blocks open in time order and merge through a heap,
    /// so memory follows the blocks whose time ranges overlap rather than
    /// the result (#275).
    pub fn query_ordered_stream_projected_with_duration_after_snapshot<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        order: SpanQueryOrder,
        projection: SpanColumnMask,
        after_snapshot: F,
    ) -> Result<SpanQueryStream, String>
    where
        F: FnOnce(),
    {
        self.open_query_stream(
            q,
            duration_min,
            duration_max,
            Some(order),
            projection,
            after_snapshot,
        )
    }

    fn open_query_stream<F>(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
        order: Option<SpanQueryOrder>,
        projection: SpanColumnMask,
        after_snapshot: F,
    ) -> Result<SpanQueryStream, String>
    where
        F: FnOnce(),
    {
        let started = Instant::now();
        let snapshot_started = Instant::now();
        let snapshot = self.snapshot_query(q, duration_min, duration_max)?;
        let snapshot_ns = elapsed_ns(snapshot_started);
        after_snapshot();
        self.query_profile
            .query_count
            .fetch_add(1, Ordering::Relaxed);
        self.query_profile
            .query_snapshot_ns
            .fetch_add(snapshot_ns, Ordering::Relaxed);
        self.query_profile
            .query_candidate_blocks
            .fetch_add(snapshot.candidate_blocks, Ordering::Relaxed);
        self.query_profile
            .query_buffered_spans_examined
            .fetch_add(snapshot.buffered.len() as u64, Ordering::Relaxed);
        self.query_profile
            .query_snapshot_payload_bytes
            .fetch_add(snapshot.payload_bytes, Ordering::Relaxed);
        self.query_profile
            .query_snapshot_payload_max_bytes
            .fetch_max(snapshot.payload_bytes, Ordering::Relaxed);
        if snapshot.stable_locations {
            self.query_profile
                .query_stable_location_snapshots
                .fetch_add(1, Ordering::Relaxed);
        }
        let mut blocks = snapshot.blocks;
        let mut merge = BinaryHeap::new();
        let mut buffered = snapshot.buffered;
        let mut matched_spans = 0;
        let projection = match order {
            None => projection,
            Some(order) => {
                sort_blocks_for_order(&mut blocks, order);
                // The live buffer generation is bounded; its matches wait in
                // the merge, ordered after every block on ties.
                matched_spans = buffered.len() as u64;
                for (row, entry) in std::mem::take(&mut buffered).into_iter().enumerate() {
                    merge.push(std::cmp::Reverse(BoundedSpan {
                        entry,
                        sequence: QuerySequence {
                            source: usize::MAX,
                            row,
                        },
                        order,
                    }));
                }
                // The merge compares start_ts and span_id.
                projection
                    .union(SpanColumnMask::START_TS)
                    .union(SpanColumnMask::SPAN_ID)
            }
        };
        Ok(SpanQueryStream {
            query: q.clone(),
            duration_min,
            duration_max,
            blocks: self.register_stream_blocks(blocks),
            order,
            merge_peak: merge.len(),
            merge,
            next_source: 0,
            buffered: buffered.into_iter(),
            decoded: Vec::new().into_iter(),
            started,
            payload_blocks_read: if snapshot.stable_locations {
                0
            } else {
                snapshot.candidate_blocks
            },
            payload_bytes_read: snapshot.payload_bytes,
            decoded_spans: 0,
            decode_profile: SpanDecodeProfile::default(),
            matched_spans,
            returned_spans: 0,
            finished: false,
            projection,
        })
    }

    /// Decode the next pending block's matching rows.
    fn stream_block_entries(
        &self,
        stream: &mut SpanQueryStream,
        block: SpanQueryBlockSnapshot,
    ) -> Result<Vec<SpanEntry>, String> {
        let (bytes, store_read) = self.query_block_bytes(block)?;
        stream.payload_blocks_read = stream.payload_blocks_read.saturating_add(store_read);
        if store_read != 0 {
            stream.payload_bytes_read =
                stream.payload_bytes_read.saturating_add(bytes.len() as u64);
        }
        let predicate_mask =
            query_predicate_mask(&stream.query, stream.duration_min, stream.duration_max);
        let (entries, profile) =
            decode_span_block_projected(&bytes, predicate_mask, stream.projection, |row| {
                predicate_row_matches(row, &stream.query, stream.duration_min, stream.duration_max)
            })?;
        stream.decoded_spans = stream.decoded_spans.saturating_add(profile.examined_spans);
        stream.matched_spans = stream.matched_spans.saturating_add(entries.len() as u64);
        stream.decode_profile.add(profile);
        self.store
            .check_cancelled()
            .map_err(|error| self.query_error(error))?;
        Ok(entries)
    }

    fn ordered_stream_next(
        &self,
        stream: &mut SpanQueryStream,
        order: SpanQueryOrder,
    ) -> Result<Option<SpanEntry>, String> {
        loop {
            // Open the next block while it may hold a row at or ahead of
            // the best one held: blocks are sorted by the bound that says so.
            let next_block = {
                let mut blocks = stream.blocks.lock().unwrap_or_else(|e| e.into_inner());
                let open = blocks.front().is_some_and(|block| {
                    stream.merge.peek().is_none_or(|best| match order {
                        SpanQueryOrder::Asc => block.meta.ts_min <= best.0.entry.start_ts,
                        SpanQueryOrder::Desc => block.meta.ts_max >= best.0.entry.start_ts,
                    })
                });
                if open {
                    blocks.pop_front()
                } else {
                    None
                }
            };
            if let Some(block) = next_block {
                let source = stream.next_source;
                stream.next_source += 1;
                for (row, entry) in self
                    .stream_block_entries(stream, block)?
                    .into_iter()
                    .enumerate()
                {
                    stream.merge.push(std::cmp::Reverse(BoundedSpan {
                        entry,
                        sequence: QuerySequence { source, row },
                        order,
                    }));
                }
                stream.merge_peak = stream.merge_peak.max(stream.merge.len());
                continue;
            }
            if let Some(std::cmp::Reverse(best)) = stream.merge.pop() {
                stream.returned_spans = stream.returned_spans.saturating_add(1);
                return Ok(Some(best.entry));
            }
            self.finish_query_stream(stream);
            return Ok(None);
        }
    }

    pub fn query_stream_next(
        &self,
        stream: &mut SpanQueryStream,
    ) -> Result<Option<SpanEntry>, String> {
        if let Some(order) = stream.order {
            return self.ordered_stream_next(stream, order);
        }
        loop {
            if let Some(entry) = stream.decoded.next() {
                stream.returned_spans = stream.returned_spans.saturating_add(1);
                return Ok(Some(entry));
            }
            let next_block = stream
                .blocks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            if let Some(block) = next_block {
                stream.decoded = self.stream_block_entries(stream, block)?.into_iter();
                continue;
            }
            if let Some(entry) = stream.buffered.next() {
                stream.matched_spans = stream.matched_spans.saturating_add(1);
                stream.returned_spans = stream.returned_spans.saturating_add(1);
                return Ok(Some(entry));
            }
            self.finish_query_stream(stream);
            return Ok(None);
        }
    }

    pub fn finish_query_stream(&self, stream: &mut SpanQueryStream) {
        if stream.finished {
            return;
        }
        stream.finished = true;
        self.query_profile
            .query_total_ns
            .fetch_add(elapsed_ns(stream.started), Ordering::Relaxed);
        self.query_profile
            .query_payload_blocks_read
            .fetch_add(stream.payload_blocks_read, Ordering::Relaxed);
        self.query_profile
            .query_payload_bytes_read
            .fetch_add(stream.payload_bytes_read, Ordering::Relaxed);
        self.query_profile
            .query_decoded_spans
            .fetch_add(stream.decoded_spans, Ordering::Relaxed);
        self.query_profile
            .query_decoded_columns
            .fetch_add(stream.decode_profile.columns, Ordering::Relaxed);
        self.query_profile
            .query_decoded_column_bytes
            .fetch_add(stream.decode_profile.column_bytes, Ordering::Relaxed);
        self.query_profile
            .query_materialized_values
            .fetch_add(stream.decode_profile.materialized_values, Ordering::Relaxed);
        self.query_profile.query_materialized_rich_values.fetch_add(
            stream.decode_profile.materialized_rich_values,
            Ordering::Relaxed,
        );
        self.query_profile
            .query_matched_spans
            .fetch_add(stream.matched_spans, Ordering::Relaxed);
        self.query_profile
            .query_returned_spans
            .fetch_add(stream.returned_spans, Ordering::Relaxed);
    }

    fn snapshot_query(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
    ) -> Result<SpanQuerySnapshot, String> {
        let _transition = self.transition_read();
        self.validate_query(q)?;
        let locs = self.query_locations(q, duration_min, duration_max)?;
        let candidate_blocks = locs.len() as u64;
        let stable_locations = self.store.query_snapshot_keeps_locations_readable();
        let mut blocks = Vec::with_capacity(locs.len());
        let mut payload_bytes = 0_u64;
        for (sequence, (location, meta)) in locs.into_iter().enumerate() {
            if stable_locations {
                blocks.push(SpanQueryBlockSnapshot {
                    payload: None,
                    location: Some(location),
                    meta,
                    sequence,
                });
            } else {
                let bytes = self
                    .store
                    .read_block(&location)
                    .map_err(|error| self.query_error(error))?;
                payload_bytes = payload_bytes.saturating_add(bytes.len() as u64);
                blocks.push(SpanQueryBlockSnapshot {
                    payload: Some(bytes),
                    location: None,
                    meta,
                    sequence,
                });
            }
        }
        let buffered = {
            let buffer = self.buffer_lock();
            let mut selected = Vec::new();
            for entry in buffer.iter() {
                if entry_matches(entry, q, duration_min, duration_max)? {
                    selected.push(entry.clone());
                }
            }
            selected
        };
        Ok(SpanQuerySnapshot {
            blocks,
            buffered,
            candidate_blocks,
            payload_bytes,
            stable_locations,
        })
    }

    fn validate_query(&self, q: &SpanQuery) -> Result<(), String> {
        if q.kind.is_some_and(|kind| kind > 4) {
            return Err(format!("invalid kind {} in query", q.kind.unwrap()));
        }
        if q.status.is_some_and(|status| status > 2) {
            return Err(format!("invalid status {} in query", q.status.unwrap()));
        }
        for filter in &q.attributes {
            if !self
                .config
                .attribute_indexes
                .iter()
                .any(|index| index == filter.index())
            {
                return Err(format!(
                    "trace attribute filter {}:{} is not configured for this table",
                    filter.index().scope().name(),
                    filter.index().path()
                ));
            }
        }
        Ok(())
    }

    fn query_locations(
        &self,
        q: &SpanQuery,
        duration_min: i64,
        duration_max: i64,
    ) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        if duration_min > duration_max {
            return Ok(Vec::new());
        }
        let candidates = match &q.trace_id {
            Some(trace_id) => Ok(self
                .store
                .query_trace_with_duration_bounds(
                    trace_id,
                    q.ts_min,
                    q.ts_max,
                    duration_min,
                    duration_max,
                )
                .map_err(|error| self.query_error(error))?
                .into_iter()
                .filter(|(_, meta)| meta.ts_min <= q.ts_max && meta.ts_max >= q.ts_min)
                .collect()),
            None => {
                let mut terms = Vec::new();
                // A span with an empty service carries no `service:` term
                // (see extract_terms), so an empty service is filtered per
                // row instead of through the term index (#265).
                if let Some(service) = q.service.as_ref().filter(|s| !s.is_empty()) {
                    terms.push(format!("service:{service}"));
                }
                if let Some(kind) = q.kind {
                    terms.push(format!("kind:{}", super::kind_name(kind)));
                }
                if let Some(status) = q.status {
                    terms.push(format!("status:{}", status_name(status)));
                }
                if let Some(name) = &q.name {
                    terms.push(format!("name:{name}"));
                }
                self.store
                    .query_terms_with_duration_bounds(
                        &terms,
                        q.ts_min,
                        q.ts_max,
                        duration_min,
                        duration_max,
                    )
                    .map_err(|error| self.query_error(error))
            }
        }?;
        let mut candidates = candidates;
        for filter in &q.attributes {
            candidates = self
                .store
                .filter_attribute_blocks(filter, &candidates)
                .map_err(|error| self.query_error(error))?;
        }
        Ok(candidates)
    }

    /// Share a stream's pending blocks with the engine (see
    /// [`Self::pin_stream_payloads`]). Blocks already holding their payload
    /// need no protection, so neither does a stream of only those.
    fn register_stream_blocks(&self, blocks: Vec<SpanQueryBlockSnapshot>) -> PendingSpanBlocks {
        let by_location = blocks.iter().any(|block| block.payload.is_none());
        let pending = Arc::new(Mutex::new(VecDeque::from(blocks)));
        if by_location {
            let mut open = self.open_streams.lock().unwrap_or_else(|e| e.into_inner());
            open.retain(|stream| stream.strong_count() > 0);
            open.push(Arc::downgrade(&pending));
        }
        pending
    }

    /// Before blocks are deleted or replaced, give every open stream that
    /// still holds one of them only by location its payload. A stream reads
    /// blocks lazily, one per step, and a write on the same connection
    /// between steps is visible to that connection's reads: the block was
    /// gone ("block row read failed"), or its id reused by a newer block
    /// whose spans the scan then returned (#271).
    fn pin_stream_payloads(&self, removed: &[BlockLoc]) -> Result<(), String> {
        let streams: Vec<PendingSpanBlocks> = {
            let mut open = self.open_streams.lock().unwrap_or_else(|e| e.into_inner());
            open.retain(|stream| stream.strong_count() > 0);
            open.iter().filter_map(std::sync::Weak::upgrade).collect()
        };
        for stream in streams {
            let mut pending = stream.lock().unwrap_or_else(|e| e.into_inner());
            for block in pending.iter_mut() {
                if let (None, Some(location)) = (&block.payload, block.location) {
                    if removed.iter().any(|removed| removed.id == location.id) {
                        block.payload = Some(self.store.read_block(&location)?);
                        block.location = None;
                    }
                }
            }
        }
        Ok(())
    }

    fn query_block_bytes(&self, block: SpanQueryBlockSnapshot) -> Result<(Vec<u8>, u64), String> {
        match (block.payload, block.location) {
            (Some(bytes), None) => Ok((bytes, 0)),
            (None, Some(location)) => self
                .store
                .read_block(&location)
                .map(|bytes| (bytes, 1))
                .map_err(|error| self.query_error(error)),
            _ => Err("invalid span query block snapshot".into()),
        }
    }

    fn retain_bounded(heap: &mut BinaryHeap<BoundedSpan>, span: BoundedSpan, capacity: usize) {
        if capacity == 0 {
            return;
        }
        if heap.len() < capacity {
            heap.push(span);
        } else if heap.peek().is_some_and(|worst| span < *worst) {
            let _ = heap.pop();
            heap.push(span);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_query(
        &self,
        started: Instant,
        snapshot_ns: u64,
        candidate_blocks: u64,
        payload_blocks_read: u64,
        payload_bytes_read: u64,
        snapshot_payload_bytes: u64,
        stable_locations: bool,
        decoded_spans: u64,
        buffered_spans_examined: u64,
        matched_spans: u64,
        returned_spans: u64,
        decode_profile: SpanDecodeProfile,
    ) {
        for (counter, value) in [
            (&self.query_profile.query_count, 1),
            (&self.query_profile.query_total_ns, elapsed_ns(started)),
            (&self.query_profile.query_snapshot_ns, snapshot_ns),
            (&self.query_profile.query_candidate_blocks, candidate_blocks),
            (
                &self.query_profile.query_payload_blocks_read,
                payload_blocks_read,
            ),
            (
                &self.query_profile.query_payload_bytes_read,
                payload_bytes_read,
            ),
            (
                &self.query_profile.query_snapshot_payload_bytes,
                snapshot_payload_bytes,
            ),
            (&self.query_profile.query_decoded_spans, decoded_spans),
            (
                &self.query_profile.query_decoded_columns,
                decode_profile.columns,
            ),
            (
                &self.query_profile.query_decoded_column_bytes,
                decode_profile.column_bytes,
            ),
            (
                &self.query_profile.query_materialized_values,
                decode_profile.materialized_values,
            ),
            (
                &self.query_profile.query_materialized_rich_values,
                decode_profile.materialized_rich_values,
            ),
            (
                &self.query_profile.query_buffered_spans_examined,
                buffered_spans_examined,
            ),
            (&self.query_profile.query_matched_spans, matched_spans),
            (&self.query_profile.query_returned_spans, returned_spans),
        ] {
            counter.fetch_add(value, Ordering::Relaxed);
        }
        self.query_profile
            .query_snapshot_payload_max_bytes
            .fetch_max(snapshot_payload_bytes, Ordering::Relaxed);
        if stable_locations {
            self.query_profile
                .query_stable_location_snapshots
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Exact service discovery from the public posting-list catalog. The
    /// bounded live buffer is merged so queryable-before-flush semantics are
    /// identical to row scans. Stores without catalog discovery fall back to
    /// an exact streamed decode.
    pub fn discover_services(&self) -> Result<Vec<String>, String> {
        let started = Instant::now();
        let (catalog, buffered) = {
            let _transition = self.transition_read();
            let catalog = self
                .store
                .query_term_values("service:")
                .map_err(|error| self.query_error(error))?;
            let buffered = self
                .buffer_lock()
                .iter()
                .map(|span| span.service.clone())
                .filter(|service| !service.is_empty())
                .collect::<Vec<_>>();
            (catalog, buffered)
        };
        let mut payload_bytes_read = 0;
        let mut decoded_spans = 0;
        let mut values = match catalog {
            Some(values) => values.into_iter().collect::<BTreeSet<_>>(),
            None => {
                let mut stream = self.query_stream_projected_with_duration_after_snapshot(
                    &unbounded_span_query(),
                    i64::MIN,
                    i64::MAX,
                    SpanColumnMask::SERVICE,
                    || {},
                )?;
                let mut values = BTreeSet::new();
                while let Some(span) = self.query_stream_next(&mut stream)? {
                    if !span.service.is_empty() {
                        values.insert(span.service);
                    }
                }
                payload_bytes_read = stream.payload_bytes_read;
                decoded_spans = stream.decoded_spans;
                values
            }
        };
        values.extend(buffered);
        self.query_profile
            .discovery_count
            .fetch_add(1, Ordering::Relaxed);
        self.query_profile
            .discovery_total_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        self.query_profile
            .discovery_payload_bytes_read
            .fetch_add(payload_bytes_read, Ordering::Relaxed);
        self.query_profile
            .discovery_decoded_spans
            .fetch_add(decoded_spans, Ordering::Relaxed);
        Ok(values.into_iter().collect())
    }

    /// Exact operation discovery for one service. New blocks carry a
    /// collision-free compound term plus an `operations:` generation marker.
    /// If any selected legacy block lacks the marker, decode fallback keeps
    /// mixed-version databases exact instead of silently omitting operations.
    pub fn discover_operations(&self, service: &str) -> Result<Vec<String>, String> {
        let started = Instant::now();
        let prefix = operation_prefix(service);
        let (catalog, all_marked, buffered) = {
            let _transition = self.transition_read();
            // Empty-service spans carry no service or operation terms
            // (extract_terms): only the scan below can find them (#265).
            let terms_cover_service = !service.is_empty();
            let service_term = format!("service:{service}");
            let candidates = self
                .store
                .query_terms(std::slice::from_ref(&service_term), i64::MIN, i64::MAX)
                .map_err(|error| self.query_error(error))?;
            let marked = self
                .store
                .query_terms(
                    &[service_term, "operations:".to_string()],
                    i64::MIN,
                    i64::MAX,
                )
                .map_err(|error| self.query_error(error))?;
            let catalog = self
                .store
                .query_term_values(&prefix)
                .map_err(|error| self.query_error(error))?;
            let buffered = self
                .buffer_lock()
                .iter()
                .filter(|span| span.service == service)
                .map(|span| span.name.clone())
                .collect::<Vec<_>>();
            (
                catalog,
                terms_cover_service && candidates.len() == marked.len(),
                buffered,
            )
        };
        let mut payload_bytes_read = 0;
        let mut decoded_spans = 0;
        let mut values = match (all_marked, catalog) {
            (true, Some(values)) => values.into_iter().collect::<BTreeSet<_>>(),
            _ => {
                let mut query = unbounded_span_query();
                query.service = Some(service.to_string());
                let mut stream = self.query_stream_after_snapshot(&query, || {})?;
                let mut values = BTreeSet::new();
                while let Some(span) = self.query_stream_next(&mut stream)? {
                    values.insert(span.name);
                }
                payload_bytes_read = stream.payload_bytes_read;
                decoded_spans = stream.decoded_spans;
                values
            }
        };
        values.extend(buffered);
        self.query_profile
            .discovery_count
            .fetch_add(1, Ordering::Relaxed);
        self.query_profile
            .discovery_total_ns
            .fetch_add(elapsed_ns(started), Ordering::Relaxed);
        self.query_profile
            .discovery_payload_bytes_read
            .fetch_add(payload_bytes_read, Ordering::Relaxed);
        self.query_profile
            .discovery_decoded_spans
            .fetch_add(decoded_spans, Ordering::Relaxed);
        Ok(values.into_iter().collect())
    }

    fn query_error(&self, error: String) -> String {
        if error.contains("interrupt") || error.contains("cancel") {
            self.query_profile
                .query_cancelled
                .fetch_add(1, Ordering::Relaxed);
            "span query cancelled".into()
        } else {
            error
        }
    }

    /// F4/F7 bucket kernel (FEATURE_PLAN.md): per-service span stats per
    /// CLOSED-OPEN `[start + k*step, +step)` bucket aligned to the
    /// query's ts_min (histograms bin forward). Per (bucket, service):
    /// span count, error count (status byte == error), and duration
    /// sum/min/max (saturating i64 sums; ns fit comfortably), plus exact
    /// nearest-rank p50/p95/p99. Rows sorted (bucket_ts, service).
    pub fn bucket_stats(
        &self,
        filter: &SpanQuery,
        step: i64,
    ) -> Result<Vec<TraceBucketStat>, String> {
        self.bucket_stats_after_snapshot(filter, step, None, || {})
    }

    /// Streaming bucket kernel with the same ownership callback as row
    /// queries. It retains only duration vectors required for exact
    /// percentiles, never the rich span rowset, and lets SQLite release its
    /// writer gate before decode/sort CPU begins.
    /// Per (bucket, service) span statistics over `[ts_min, ts_max]`.
    ///
    /// Exact percentiles hold every matching span's duration until the end,
    /// so memory follows the matching spans: `max_work_entries` refuses a
    /// query whose candidate blocks and buffered spans exceed it before any
    /// block is decoded (#279). At most [`MAX_TRACE_BUCKET_GROUPS`] groups
    /// are returned; a sparse range of any length is fine.
    pub fn bucket_stats_after_snapshot<F>(
        &self,
        filter: &SpanQuery,
        step: i64,
        max_work_entries: Option<usize>,
        after_snapshot: F,
    ) -> Result<Vec<TraceBucketStat>, String>
    where
        F: FnOnce(),
    {
        if step <= 0 {
            return Err(format!("step must be positive, got {step}"));
        }
        if max_work_entries == Some(0) {
            return Err("max_work_entries must be positive".into());
        }
        let start = filter.ts_min;
        let projection = SpanColumnMask::SERVICE
            .union(SpanColumnMask::STATUS)
            .union(SpanColumnMask::START_TS)
            .union(SpanColumnMask::DURATION_NS);
        let mut stream = self.query_stream_projected_with_duration_after_snapshot(
            filter,
            i64::MIN,
            i64::MAX,
            projection,
            after_snapshot,
        )?;
        if let Some(limit) = max_work_entries {
            let work = stream.pending_work();
            if work > limit {
                self.finish_query_stream(&mut stream);
                return Err(format!(
                    "trace bucket query exceeded max_work_entries={limit} ({work} spans to examine)"
                ));
            }
        }
        // Exact percentiles require duration vectors, but not the rich span
        // rows that previously dominated memory.
        let mut stats: std::collections::BTreeMap<(i64, String), (TraceBucketStat, Vec<i64>)> =
            std::collections::BTreeMap::new();
        loop {
            let s = match self.query_stream_next(&mut stream) {
                Ok(Some(span)) => span,
                Ok(None) => break,
                Err(error) => {
                    self.finish_query_stream(&mut stream);
                    return Err(error);
                }
            };
            let k = (s.start_ts as i128 - start as i128) / step as i128;
            let bucket_ts = (start as i128 + k * step as i128) as i64;
            let key = (bucket_ts, s.service.clone());
            if stats.len() >= MAX_TRACE_BUCKET_GROUPS && !stats.contains_key(&key) {
                self.finish_query_stream(&mut stream);
                return Err(format!(
                    "trace buckets exceed {MAX_TRACE_BUCKET_GROUPS} (bucket, service) groups; \
                     use a larger step or a service filter"
                ));
            }
            let entry = stats.entry(key).or_insert((
                TraceBucketStat {
                    bucket_ts,
                    service: s.service.clone(),
                    spans: 0,
                    errors: 0,
                    dur_sum: 0,
                    dur_min: i64::MAX,
                    dur_max: i64::MIN,
                    dur_p50: 0,
                    dur_p95: 0,
                    dur_p99: 0,
                },
                Vec::new(),
            ));
            entry.0.spans += 1;
            if s.status == 2 {
                entry.0.errors += 1;
            }
            entry.0.dur_sum = entry.0.dur_sum.saturating_add(s.duration_ns);
            entry.0.dur_min = entry.0.dur_min.min(s.duration_ns);
            entry.0.dur_max = entry.0.dur_max.max(s.duration_ns);
            entry.1.push(s.duration_ns);
        }
        let mut result = Vec::with_capacity(stats.len());
        for (mut stat, mut durations) in stats.into_values() {
            self.store
                .check_cancelled()
                .map_err(|error| self.query_error(error))?;
            durations.sort_unstable();
            self.store
                .check_cancelled()
                .map_err(|error| self.query_error(error))?;
            let nearest_rank = |percent: usize| {
                let one_based = (durations.len() * percent).div_ceil(100);
                durations[one_based.clamp(1, durations.len()) - 1]
            };
            stat.dur_p50 = nearest_rank(50);
            stat.dur_p95 = nearest_rank(95);
            stat.dur_p99 = nearest_rank(99);
            result.push(stat);
        }
        Ok(result)
    }

    /// (persisted blocks, raw blocks, buffered spans) — cheap and payload-free.
    pub fn stats(&self) -> (usize, usize, usize) {
        self.stats_with_after_index(|| {})
    }

    /// Store-maintained persisted accounting for routine health surfaces.
    pub fn storage_stats(&self) -> Result<crate::spans::SpanStorageStats, String> {
        self.store.storage_stats()
    }

    /// (persisted spans, buffered spans) from block metadata plus the live
    /// buffer, without decoding payloads. The transition guard prevents a
    /// flush from moving the same spans between both sides mid-snapshot.
    pub fn span_counts(&self) -> (u64, u64) {
        let _transition = self.transition_read();
        let persisted = self
            .index_lock()
            .iter()
            .map(|entry| u64::from(entry.meta.entry_count))
            .sum();
        let buffered = self.buffer_lock().len() as u64;
        (persisted, buffered)
    }

    /// Block ts-span shape, payload-free (index metadata only).
    ///
    /// Block pruning is by ts range, so the WIDTH of a block decides how
    /// often a range query must decode it. Incremental compaction can
    /// merge blocks that are adjacent but not contiguous in time, and the
    /// merged block spans the UNION of its sources — repeated, that
    /// widens spans and silently degrades pruning while every other
    /// counter (block count, bytes, span count) looks healthy. Nothing
    /// else in the stats surface reports it, so this is the observable
    /// that makes that regression visible.
    ///
    /// Returns (blocks, mean_span, max_span, over_target_blocks) where
    /// over_target counts blocks holding more than merge_target_entries
    /// (the merge overshoot allowance, so a non-zero value means the
    /// compressed-merge path has been re-merging already-compressed
    /// blocks). Spans are in the engine's timestamp unit.
    pub fn block_span_stats(&self) -> (usize, i64, i64, usize) {
        let index = self.index_lock();
        let mut total: i128 = 0;
        let mut max_span = 0i64;
        let mut over_target = 0usize;
        for entry in index.iter() {
            let span = entry.meta.ts_max.saturating_sub(entry.meta.ts_min);
            total += i128::from(span);
            max_span = max_span.max(span);
            if (entry.meta.entry_count as usize) > self.config.merge_target_entries {
                over_target += 1;
            }
        }
        let blocks = index.len();
        let mean = if blocks == 0 {
            0
        } else {
            i64::try_from(total / blocks as i128).unwrap_or(i64::MAX)
        };
        (blocks, mean, max_span, over_target)
    }

    /// Queryable start_ts range (blocks + buffer), payload-free. Same
    /// lock discipline as stats(): index scope dropped before the buffer
    /// is read (R7 — flush acquires buffer then index).
    pub fn ts_range(&self) -> (Option<i64>, Option<i64>) {
        let (mut mn, mut mx) = {
            let index = self.index_lock();
            index
                .iter()
                .fold((None, None), |(mn, mx): (Option<i64>, Option<i64>), e| {
                    (
                        Some(mn.map_or(e.meta.ts_min, |m: i64| m.min(e.meta.ts_min))),
                        Some(mx.map_or(e.meta.ts_max, |m: i64| m.max(e.meta.ts_max))),
                    )
                })
        };
        for e in self.buffer_lock().iter() {
            mn = Some(mn.map_or(e.start_ts, |m| m.min(e.start_ts)));
            mx = Some(mx.map_or(e.start_ts, |m| m.max(e.start_ts)));
        }
        (mn, mx)
    }

    fn stats_with_after_index(&self, after_index: impl FnOnce()) -> (usize, usize, usize) {
        // Flush holds buffer through persistence and then takes index.
        // Never retain index while reading the buffered count.
        let (blocks, raw) = {
            let index = self.index_lock();
            let raw = index.iter().filter(|e| e.meta.codec == CODEC_RAW).count();
            (index.len(), raw)
        };
        after_index();
        (blocks, raw, self.buffered_count())
    }

    #[cfg(test)]
    pub(super) fn stats_after_index(&self, after_index: impl FnOnce()) -> (usize, usize, usize) {
        self.stats_with_after_index(after_index)
    }
}

/// Terms for a batch of spans: service:/kind:/status:/name: — ALWAYS
/// all four (no index_keys allowlist; spans/mod.rs explains why traces
/// differ from logs here). Deduplicated + sorted; a block-level index
/// only cares that the term occurs at all. Compound operation terms are
/// additive discovery metadata, not row-filtering dimensions.
/// Every per-span limit the block encoder enforces, checked before the span
/// is buffered. A span the encoder would refuse fails every later flush, and
/// with it every good span buffered beside it (#266).
fn validate_span(entry: &SpanEntry) -> Result<(), String> {
    if entry.kind > 4 {
        return Err(format!(
            "invalid span kind {} (0=internal 1=server 2=client 3=producer 4=consumer)",
            entry.kind
        ));
    }
    if entry.status > 2 {
        return Err(format!(
            "invalid span status {} (0=unset 1=ok 2=error)",
            entry.status
        ));
    }
    for (label, value) in [("name", &entry.name), ("service", &entry.service)] {
        if value.len() > MAX_SPAN_NAME_BYTES {
            return Err(format!(
                "span {label} is {} bytes; the limit is {MAX_SPAN_NAME_BYTES}",
                value.len()
            ));
        }
    }
    for (label, value) in [
        ("attributes", &entry.attributes),
        ("status_description", &entry.status_description),
        ("events", &entry.events),
        ("resource", &entry.resource),
        ("instrumentation_scope", &entry.instrumentation_scope),
        ("links", &entry.links),
        ("trace_state", &entry.trace_state),
        ("resource_schema_url", &entry.resource_schema_url),
        ("scope_schema_url", &entry.scope_schema_url),
    ] {
        if value.len() > u32::MAX as usize {
            return Err(format!("span {label} exceeds u32::MAX bytes"));
        }
    }
    Ok(())
}

/// The longest span name or service the block format stores (a u16 length).
pub const MAX_SPAN_NAME_BYTES: usize = u16::MAX as usize;

fn extract_terms(entries: &[SpanEntry]) -> Vec<String> {
    let mut set = BTreeSet::new();
    for e in entries {
        set.insert(format!("kind:{}", super::kind_name(e.kind)));
        set.insert(format!("status:{}", status_name(e.status)));
        set.insert(format!("name:{}", e.name));
        if !e.service.is_empty() {
            set.insert(format!("service:{}", e.service));
            // `operations:` marks blocks that carry exact
            // service/operation pair terms. The length prefix makes
            // arbitrary UTF-8 service names collision-free without
            // reserving a separator byte.
            set.insert("operations:".to_string());
            set.insert(operation_term(&e.service, &e.name));
        }
    }
    set.into_iter().collect()
}

fn operation_term(service: &str, name: &str) -> String {
    format!("operation:{}:{service}{name}", service.len())
}

fn operation_prefix(service: &str) -> String {
    format!("operation:{}:{service}", service.len())
}

/// Block partitions. A block holds whole traces where it can, and the
/// traces with an error span are kept in blocks of their own, so
/// `status = 'error'` reads only those (the error spans' clean siblings
/// come along, which is what a trace view wants anyway). Derived in
/// memory from the `status:error` postings (see `load_index`).
const PARTITION_CLEAN: u8 = 0;
const PARTITION_ERROR_TRACES: u8 = 2;

fn error_trace_ids(entries: &[SpanEntry]) -> HashSet<[u8; 16]> {
    entries
        .iter()
        .filter(|entry| entry.status == 2)
        .map(|entry| entry.trace_id)
        .collect()
}

fn trace_partition(error_traces: &HashSet<[u8; 16]>, entry: &SpanEntry) -> u8 {
    if error_traces.contains(&entry.trace_id) {
        PARTITION_ERROR_TRACES
    } else {
        PARTITION_CLEAN
    }
}

/// Order spans trace by trace: traces by their first start time, each
/// trace's spans by start time. With `by_partition`, clean traces first,
/// then traces with errors.
fn order_by_trace(entries: &mut [SpanEntry], by_partition: bool) {
    let error_traces = if by_partition {
        error_trace_ids(entries)
    } else {
        HashSet::new()
    };
    let mut first: HashMap<[u8; 16], i64> = HashMap::new();
    for entry in entries.iter() {
        first
            .entry(entry.trace_id)
            .and_modify(|start| *start = (*start).min(entry.start_ts))
            .or_insert(entry.start_ts);
    }
    entries.sort_by_cached_key(|entry| {
        (
            trace_partition(&error_traces, entry),
            first[&entry.trace_id],
            entry.trace_id,
            entry.start_ts,
        )
    });
}

/// Slice boundaries for [`SpanBlockEngine::regroup_all`]: ascending start
/// times that cut the blocks' spans into slices of about `per_slice` spans
/// and at most `max_ts_span` long. Each block's spans are taken as spread
/// evenly over its [ts_min, ts_max]; the estimate only sizes the slices,
/// and every span lands in exactly one slice whatever the cuts.
fn regroup_cuts(sources: &[IndexEntry], per_slice: f64, max_ts_span: i64) -> Vec<i64> {
    // Density changes at each block edge: +rate at ts_min, -rate past ts_max.
    let mut edges: Vec<(i64, f64)> = Vec::with_capacity(sources.len() * 2);
    for entry in sources {
        let (low, high) = (entry.meta.ts_min, entry.meta.ts_max.max(entry.meta.ts_min));
        let width = (high as f64 - low as f64) + 1.0;
        let rate = f64::from(entry.meta.entry_count) / width;
        edges.push((low, rate));
        edges.push((high.saturating_add(1), -rate));
    }
    edges.sort_by_key(|edge| edge.0);
    let max_ts_span = max_ts_span.max(1);
    let mut cuts: Vec<i64> = Vec::new();
    let (mut rate, mut filled) = (0.0f64, 0.0f64);
    let mut slice_start = edges[0].0;
    for (index, &(edge, change)) in edges.iter().enumerate() {
        rate += change;
        let Some(&(end, _)) = edges.get(index + 1) else {
            break;
        };
        let mut at = edge;
        while at < end {
            // Where the slice fills at the current density, or reaches the
            // span cap, whichever is first.
            let fill_at = if rate > f64::EPSILON {
                at.saturating_add(((per_slice - filled) / rate).ceil().max(1.0) as i64)
            } else {
                i64::MAX
            };
            let cut = fill_at.min(slice_start.saturating_add(max_ts_span));
            if cut >= end {
                filled += rate * (end - at) as f64;
                break;
            }
            if cut > slice_start {
                cuts.push(cut);
                slice_start = cut;
            }
            filled = 0.0;
            at = cut.max(at + 1);
        }
    }
    cuts
}

/// The output blocks of one optimize group: its spans split by trace
/// partition (`split`) or kept in the group's own, ordered by trace, and
/// cut into target-sized blocks at trace boundaries ([`trace_chunks`]).
fn layout_group(
    entries: Vec<SpanEntry>,
    split: bool,
    partition: Option<u8>,
    target: MergeTarget,
) -> Vec<(Option<u8>, Vec<SpanEntry>)> {
    let parts = if split {
        let error_traces = error_trace_ids(&entries);
        let (errors, clean): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .partition(|entry| error_traces.contains(&entry.trace_id));
        vec![
            (Some(PARTITION_CLEAN), clean),
            (Some(PARTITION_ERROR_TRACES), errors),
        ]
    } else {
        vec![(partition, entries)]
    };
    let mut out = Vec::new();
    for (partition, mut part) in parts {
        if part.is_empty() {
            continue;
        }
        order_by_trace(&mut part, false);
        for block in trace_chunks(part, target) {
            out.push((partition, block));
        }
    }
    out
}

/// Cut trace-ordered spans into blocks at trace boundaries. A group that
/// fits the merge planner's 1.25x allowance stays one block (so a planned
/// merge writes one block); a larger one is cut into blocks filled to the
/// target, the last holding the rest. A single trace over the target or
/// over the codec's per-block ceiling is split.
fn trace_chunks(mut entries: Vec<SpanEntry>, target: MergeTarget) -> Vec<Vec<SpanEntry>> {
    let limit = timeless_codec::MAX_BLOCK_ENTRIES;
    let sizes: Vec<u64> = entries.iter().map(SpanEntry::raw_ingest_bytes).collect();
    if entries.len() <= limit && target.holds_merge(entries.len(), sizes.iter().sum()) {
        return vec![entries];
    }
    let mut cuts = Vec::new();
    let (mut count, mut bytes) = (0usize, 0u64);
    let mut start = 0usize;
    while start < entries.len() {
        let trace = entries[start].trace_id;
        let end = start
            + entries[start..]
                .iter()
                .take_while(|entry| entry.trace_id == trace)
                .count();
        let run_bytes: u64 = sizes[start..end].iter().sum();
        if count > 0
            && (!target.holds_raw(count + (end - start), bytes.saturating_add(run_bytes))
                || count + (end - start) > limit)
        {
            cuts.push(start);
            (count, bytes) = (0, 0);
        }
        // A trace too big for one block: whole blocks of it, then the rest
        // continues into the next block.
        let mut run_start = start;
        while end - run_start > target.entries.clamp(1, limit) {
            run_start += target.entries.clamp(1, limit);
            cuts.push(run_start);
        }
        count += end - run_start;
        bytes = bytes.saturating_add(run_bytes);
        start = end;
    }
    let mut blocks = Vec::with_capacity(cuts.len() + 1);
    for cut in cuts.into_iter().rev() {
        blocks.push(entries.split_off(cut));
    }
    blocks.push(entries);
    blocks.reverse();
    blocks
}

/// Deduped, sorted trace ids of a batch — the block's trace-index rows.
/// BTreeSet gives dedup + deterministic order in one move ([u8;16] is
/// Ord); a trace with many spans in one block still costs one row.
fn extract_trace_ids(entries: &[SpanEntry]) -> Vec<[u8; 16]> {
    let mut set = BTreeSet::new();
    for e in entries {
        set.insert(e.trace_id);
    }
    set.into_iter().collect()
}

fn span_duration_bounds(entries: &[SpanEntry]) -> Result<SpanDurationBounds, String> {
    let mut durations = entries.iter().map(|entry| entry.duration_ns);
    let Some(first) = durations.next() else {
        return Err("cannot encode duration bounds for an empty span block".into());
    };
    let (minimum, maximum) = durations.fold((first, first), |(minimum, maximum), duration| {
        (minimum.min(duration), maximum.max(duration))
    });
    SpanDurationBounds::new(minimum, maximum)
}

/// Exact per-span filter — the truth the block-level indexes only
/// approximate (a block containing the trace still contains other
/// traces' spans; an error-trace block still holds clean spans).
fn entry_matches(
    e: &SpanEntry,
    q: &SpanQuery,
    duration_min: i64,
    duration_max: i64,
) -> Result<bool, String> {
    if e.start_ts < q.ts_min || e.start_ts > q.ts_max {
        return Ok(false);
    }
    if e.duration_ns < duration_min || e.duration_ns > duration_max {
        return Ok(false);
    }
    if let Some(tid) = &q.trace_id {
        if &e.trace_id != tid {
            return Ok(false);
        }
    }
    if let Some(svc) = &q.service {
        if &e.service != svc {
            return Ok(false);
        }
    }
    if let Some(k) = q.kind {
        if e.kind != k {
            return Ok(false);
        }
    }
    if let Some(s) = q.status {
        if e.status != s {
            return Ok(false);
        }
    }
    if let Some(n) = &q.name {
        if &e.name != n {
            return Ok(false);
        }
    }
    for filter in &q.attributes {
        if !filter.matches_entry(e)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn query_predicate_mask(query: &SpanQuery, duration_min: i64, duration_max: i64) -> SpanColumnMask {
    let mut mask = SpanColumnMask::default();
    if query.trace_id.is_some() {
        mask = mask.union(SpanColumnMask::TRACE_ID);
    }
    if query.name.is_some() {
        mask = mask.union(SpanColumnMask::NAME);
    }
    if query.service.is_some() {
        mask = mask.union(SpanColumnMask::SERVICE);
    }
    if query.kind.is_some() {
        mask = mask.union(SpanColumnMask::KIND);
    }
    if query.status.is_some() {
        mask = mask.union(SpanColumnMask::STATUS);
    }
    if query.ts_min != i64::MIN || query.ts_max != i64::MAX {
        mask = mask.union(SpanColumnMask::START_TS);
    }
    if duration_min != i64::MIN || duration_max != i64::MAX {
        mask = mask.union(SpanColumnMask::DURATION_NS);
    }
    for filter in &query.attributes {
        mask = mask.union(match filter.index().scope() {
            SpanAttributeScope::Span => SpanColumnMask::ATTRIBUTES,
            SpanAttributeScope::Resource => SpanColumnMask::RESOURCE,
            SpanAttributeScope::InstrumentationScope => SpanColumnMask::INSTRUMENTATION_SCOPE,
        });
    }
    mask
}

fn predicate_row_matches(
    row: SpanPredicateRow<'_>,
    query: &SpanQuery,
    duration_min: i64,
    duration_max: i64,
) -> Result<bool, String> {
    if row.start_ts < query.ts_min || row.start_ts > query.ts_max {
        return Ok(false);
    }
    if row.duration_ns < duration_min || row.duration_ns > duration_max {
        return Ok(false);
    }
    if query
        .trace_id
        .as_ref()
        .is_some_and(|value| row.trace_id != value)
    {
        return Ok(false);
    }
    if query
        .service
        .as_deref()
        .is_some_and(|value| row.service != value)
    {
        return Ok(false);
    }
    if query.kind.is_some_and(|value| row.kind != value) {
        return Ok(false);
    }
    if query.status.is_some_and(|value| row.status != value) {
        return Ok(false);
    }
    if query.name.as_deref().is_some_and(|value| row.name != value) {
        return Ok(false);
    }
    for filter in &query.attributes {
        let encoded = match filter.index().scope() {
            SpanAttributeScope::Span => row.attributes,
            SpanAttributeScope::Resource => row.resource,
            SpanAttributeScope::InstrumentationScope => row.instrumentation_scope,
        };
        if !filter.matches_json(encoded)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Blocks in the order an ordered read opens them: by the bound that says
/// whether a block may hold the next row.
fn sort_blocks_for_order(blocks: &mut [SpanQueryBlockSnapshot], order: SpanQueryOrder) {
    match order {
        SpanQueryOrder::Asc => blocks.sort_by_key(|block| (block.meta.ts_min, block.sequence)),
        SpanQueryOrder::Desc => blocks.sort_by(|a, b| {
            b.meta
                .ts_max
                .cmp(&a.meta.ts_max)
                .then_with(|| a.sequence.cmp(&b.sequence))
        }),
    }
}

fn compare_spans(a: &SpanEntry, b: &SpanEntry, order: SpanQueryOrder) -> CmpOrdering {
    let a_key = (a.start_ts, a.span_id);
    let b_key = (b.start_ts, b.span_id);
    match order {
        SpanQueryOrder::Asc => a_key.cmp(&b_key),
        SpanQueryOrder::Desc => b_key.cmp(&a_key),
    }
}

fn unbounded_span_query() -> SpanQuery {
    SpanQuery {
        ts_min: i64::MIN,
        ts_max: i64::MAX,
        trace_id: None,
        service: None,
        kind: None,
        status: None,
        name: None,
        attributes: Vec::new(),
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
