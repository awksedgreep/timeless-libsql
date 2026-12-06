use crate::store::{
    ChunkBytes, ChunkIdentity, ChunkLoc, ChunkMeta, ChunkStore, EncodedChunk, StoredChunk,
    StoredSeries, ENC_PCO_V2, ENC_RAW,
};

use crate::rollup::{decode_rollup_payload, encode_rollup_payload};
use crate::rollup::{rollup_buckets, RollupBucket, RollupTier};
use crate::store::{EncodedRollupChunk, RollupLateMark, SeriesSpan, StoredRollupChunk};
use dashmap::DashMap;
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Helpers that lived below the NIF boundary in the original tms_engine file.
fn partition_vec_memory(timestamps: &[i64], values: &[f64]) -> usize {
    (timestamps.len() + values.len()) * 8
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

pub type EngineResult<T> = Result<T, String>;

const BATCH_CHUNK_SIZE: usize = 1000;

/// The Prometheus stale-marker NaN payload, written by `StaleNaN` text
/// ingest. Window reductions skip it; ordinary NaNs are values.
const STALE_MARKER_BITS: u64 = 0x7ff0_0000_0000_0002;

/// Chunks newer than this are never compacted: the recent window keeps
/// small chunks so narrow dashboard queries stay cheap.
const COMPACT_MIN_AGE_SECS: i64 = 3600;

/// Decoded chunk columns, reused from one chunk decode to the next.
#[derive(Default)]
struct DecodeScratch {
    ts: Vec<i64>,
    val: Vec<f64>,
    /// Decimal-form values before scaling (`ENC_PCO_V2`).
    ints: Vec<i64>,
}

/// Target size of one compressed metrics chunk. Size-tiered compaction may
/// briefly plan up to 125% of this many input points so two half-full peers
/// can converge instead of remaining stranded just above the target.
///
/// A read decodes a chunk whole, so this is what a read of one moment
/// costs per series: about 0.04 ms plus 0.011 ms per thousand points. At
/// the earlier target of 32,768 a densely sampled series' older data cost
/// 0.38 ms a series to read one sample from; at 2,048 it costs 0.07 ms,
/// close to the floor, and a chunk costs so little to store above a
/// thousand points that the extra rows are noise (#145). A series sampled
/// every five minutes holds 2,016 points in seven days, so the usual raw
/// window of a server is still one chunk a series. A chunk also sets the
/// granularity of retention, which removes whole chunks.
pub const METRICS_COMPACTION_TARGET_POINTS: usize = 2 * 1024;

/// Default per-transaction compaction budgets used by the public bounded
/// command. A single pre-existing source larger than either budget is allowed
/// through so maintenance cannot deadlock on legacy/oversized chunks; normal
/// raw and compressed groups are capped by the target above.
pub const METRICS_COMPACTION_STEP_INPUT_POINTS: usize = 256 * 1024;
pub const METRICS_COMPACTION_STEP_INPUT_BYTES: u64 = 4 * 1024 * 1024;

/// Series ids a planning pass reads in one stretch, and the most stretches
/// a step reads when it finds too little to do in them. A stretch is one
/// range read of an index: some tens of milliseconds at the few chunks a
/// series that a maintained store holds.
const PLAN_STRETCH_SERIES: i64 = 16 * 1024;
const PLAN_STRETCHES_PER_STEP: usize = 8;
/// Groups a compaction step tops its plan up to before it selects from it.
const METRICS_PLAN_REFILL_GROUPS: usize = 1024;

/// Compressed chunks of one series it takes to be worth a merge, however few
/// points they hold between them. A series written once a flush and
/// compressed once a sweep makes a chunk of a few points a sweep; counted
/// rather than measured, those are merged size-tiered as they come, and a
/// point is rewritten about log(n) times over its life.
const METRICS_MERGE_MIN_CHUNKS: usize = 4;

/// Raw points of one series that are worth compressing whatever their chunk
/// count; see `MetricsCompactionBudget::raw_min_chunks`. Keeps a dense series
/// from sitting uncompressed while it waits for chunks.
const METRICS_RAW_COMPRESS_MIN_POINTS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricsCompactionBudget {
    pub max_series: usize,
    pub max_input_points: usize,
    pub max_input_bytes: u64,
    /// Wall time after which a step stops taking up its selected groups and
    /// leaves the rest at the front of the plan for the next step. At least
    /// one group is always done. The series, point, and byte budgets bound
    /// what a step selects; how long those groups take depends on how much
    /// each holds, which a fleet's merge ladder varies by orders of
    /// magnitude (#121). None: no time bound.
    pub max_duration: Option<Duration>,
    /// Raw chunks a series still being written (written in the last
    /// COMPACT_MIN_AGE_SECS) needs before they are compressed, together,
    /// into one chunk; METRICS_RAW_COMPRESS_MIN_POINTS points between them
    /// will also do. 1 compresses every raw chunk at once. A series written
    /// a point per flush — a fleet scraped every few minutes — makes
    /// one-point raw chunks, which compression cannot shrink; compressing
    /// each as it came rewrote every sample once for nothing and fed the
    /// merge ladder its smallest rung (#122). A series that has stopped
    /// being written is compressed whatever its count. A sweep's plan is
    /// made for one value; values below 1 are treated as 1.
    pub raw_min_chunks: usize,
}

impl MetricsCompactionBudget {
    pub const fn for_series(max_series: usize) -> Self {
        Self {
            max_series,
            max_input_points: METRICS_COMPACTION_STEP_INPUT_POINTS,
            max_input_bytes: METRICS_COMPACTION_STEP_INPUT_BYTES,
            max_duration: None,
            raw_min_chunks: 1,
        }
    }
}

/// Keep automatic retention work bounded. A large pre-existing backlog is
/// drained over successive maintenance passes instead of allocating and
/// deleting millions of rollup identities in one transaction.
const ROLLUP_RETENTION_DELETE_BATCH: usize = 4096;
/// Raw chunks one retention pass deletes at most.
const RAW_RETENTION_DELETE_BATCH: usize = 4096;
/// Buckets a merged rollup chunk holds at most. Retention is chunk-granular,
/// so this is also how far a tier may overrun its window: at a 5-minute
/// tier 21 hours, at an hourly one 11 days. Per bucket, the row and frame
/// a chunk costs come to well under a byte at this size.
const ROLLUP_MERGE_TARGET_BUCKETS: usize = 256;
/// Neighbouring rollup chunks it takes to be worth a merge.
const ROLLUP_MERGE_MIN_CHUNKS: usize = 4;
/// Groups a bounded rollup step may look at for each one it may write. Most
/// groups of a store whose series come and go have nothing to roll up, and
/// saying so costs a lookup; a step that stopped at its budget of groups
/// looked at took thousands of transactions to get round them.
const ROLLUP_STEP_SCAN_FACTOR: usize = 64;
/// How many groups' watermarks a rollup step reads at once.
const ROLLUP_WATERMARK_STRETCH: usize = 8192;

/// Explicit rollup cleanup can use a larger bounded batch than automatic
/// retention: it is operator-requested and must make practical progress on
/// multi-million-row legacy indexes without one enormous transaction.
const ROLLUP_CLEAR_DELETE_BATCH: usize = 65_536;

// ═══════════════════════════════════════════════════════════════════════
// Core types
// ═══════════════════════════════════════════════════════════════════════

/// Sorted label set. BTreeMap gives deterministic ordering for hashing.
pub type Labels = BTreeMap<String, String>;

/// Ordered newest-point results keyed by durable series ID.
pub type LatestSeriesBatch = Vec<(i64, Option<(i64, f64)>)>;

/// Ordered scalar-summary results keyed by durable series ID.
pub type AggregateSummaryBatch = Vec<(i64, Option<AggregateSummary>)>;

/// Partition key is just a series_id. The series catalog maps
/// (metric_name, labels) → series_id.
#[derive(Hash, Eq, PartialEq, Clone, Debug, Ord, PartialOrd, Copy)]
struct PartitionKey {
    series_id: i64,
}

/// Chunk index key. The trailing sequence number is a per-engine
/// monotonic id (not persisted): two chunks for the same series may
/// legitimately share a min_ts (backfill, duplicate timestamps across
/// flush boundaries, compaction output), and a two-field key would let
/// the second insert silently shadow the first.
/// (Ported from the donor fix in timeless_metrics — see
/// the chunk-index shadowing fix (2026-07-22, see git history).)
type ChunkKey = (PartitionKey, i64, u64);

/// A series' raw-chunk totals: `(min_ts, max_ts, points, chunks)`.
type ChunkStats = (i64, i64, u64, usize);

/// Raw chunks in the store: count, points, oldest and newest timestamp.
type ChunkTotals = (usize, u64, Option<i64>, Option<i64>);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MetricsCompactionKind {
    RawCompression,
    CompressedMerge,
}

struct MetricsCompactionGroup {
    key: PartitionKey,
    sources: Vec<(ChunkKey, ChunkMeta)>,
    kind: MetricsCompactionKind,
}

/// A chunk the planner is considering, borrowed from the index.
type MetricsCandidate<'a> = (&'a ChunkKey, &'a ChunkMeta);

/// Copy a planned group's sources out of the index.
fn owned_sources(sources: &[MetricsCandidate<'_>]) -> Vec<(ChunkKey, ChunkMeta)> {
    sources
        .iter()
        .map(|(key, meta)| (**key, (*meta).clone()))
        .collect()
}

/// A compaction sweep's plan, made a stretch of series at a time.
///
/// Planning reads the raw index, and a store's whole index is millions of
/// entries: read in one step, as it once was, that step held the writer
/// for a second or more (#148). So a pass walks the series in id order, a
/// stretch a step, and the groups it finds are worked off before the next
/// stretch is read.
struct MetricsCompactionPlan {
    cutoff_ts: i64,
    raw_min_chunks: usize,
    /// Groups found and not yet done, in the order they are to be done.
    groups: VecDeque<MetricsCompactionGroup>,
    /// What this pass has still to look at.
    pending: PlanPending,
    /// Series whose chunks this pass replaced. What a merge wrote may
    /// unlock a larger tier, and only for them: the next pass looks at
    /// these again, and the sweep ends with the pass that replaces none.
    touched: Vec<i64>,
    /// The chunk sequence at which the sweep finished, when it has: until
    /// a chunk is added, there is nothing for it to find again.
    drained_at_seq: Option<u64>,
}

/// A store's totals at one committed generation.
#[derive(Clone, Copy)]
struct PublishedTotals {
    generation: (i64, i64),
    raw: ChunkTotals,
    rollups: (usize, usize),
}

/// The series a planning pass has still to read.
enum PlanPending {
    /// Every series from this id up.
    From(i64),
    /// These series, from this position.
    Series(Vec<i64>, usize),
    /// Nothing: the pass has read everything it was to.
    Done,
}

impl MetricsCompactionPlan {
    fn new(cutoff_ts: i64, raw_min_chunks: usize) -> Self {
        MetricsCompactionPlan {
            cutoff_ts,
            raw_min_chunks,
            groups: VecDeque::new(),
            pending: PlanPending::From(i64::MIN),
            touched: Vec::new(),
            drained_at_seq: None,
        }
    }

    /// Whether the sweep has anything left to read or to do.
    fn active(&self) -> bool {
        !self.groups.is_empty()
            || !matches!(self.pending, PlanPending::Done)
            || !self.touched.is_empty()
    }
}

/// Rollup merges a sweep has planned and not yet done, and where its
/// planning pass has got to. Planned a stretch of series a step, as
/// compaction is (#148).
#[derive(Default)]
struct RollupMergePlan {
    groups: VecDeque<RollupMergeGroup>,
    /// The series id the pass reads from next, while one is under way.
    from: Option<i64>,
}

#[derive(Default)]
struct MetricsCompactionOutcome {
    series_compacted: usize,
    chunks_replaced: usize,
    more: bool,
    raw_steps: u64,
    raw_chunks: u64,
    raw_points: u64,
    raw_input_bytes: u64,
    raw_output_bytes: u64,
    raw_total_ns: u64,
    merge_steps: u64,
    merge_chunks: u64,
    merge_points: u64,
    merge_input_bytes: u64,
    merge_output_bytes: u64,
    merge_total_ns: u64,
}

/// A series' rollup chunks at one resolution.
#[derive(Hash, Eq, PartialEq, Clone, Debug, Copy)]
struct RollupGroupKey {
    series_id: i64,
    resolution: i64,
}

/// What planning a merge needs of one rollup chunk row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RollupIndexEntry {
    min_ts: i64,
    rowid: i64,
    point_count: u32,
}

impl RollupIndexEntry {
    fn loc(self) -> ChunkLoc {
        ChunkLoc::Row { rowid: self.rowid }
    }
}

/// One planned rollup merge: a run of a group's chunks to put together.
type RollupMergeGroup = (RollupGroupKey, Vec<RollupIndexEntry>);

/// Full identity of a series for reverse lookups and label queries.
#[derive(Clone)]
pub struct SeriesInfo {
    pub metric_name: String,
    pub labels: Labels,
}

/// One column of a write buffer. Polled telemetry brings one point for a
/// series and is flushed before the next arrives, so the first point is
/// held in place: a buffer allocates only when it holds a second.
#[derive(Default)]
enum Buffered<T> {
    #[default]
    Empty,
    One(T),
    Many(Vec<T>),
}

impl<T: Copy> Buffered<T> {
    fn push(&mut self, value: T) {
        match self {
            Buffered::Empty => *self = Buffered::One(value),
            Buffered::One(first) => *self = Buffered::Many(vec![*first, value]),
            Buffered::Many(values) => values.push(value),
        }
    }

    fn extend_from_slice(&mut self, more: &[T]) {
        match (&mut *self, more) {
            (_, []) => {}
            (Buffered::Empty, [only]) => *self = Buffered::One(*only),
            (Buffered::Many(values), _) => values.extend_from_slice(more),
            _ => {
                let mut values = Vec::with_capacity(self.len() + more.len());
                values.extend_from_slice(self);
                values.extend_from_slice(more);
                *self = Buffered::Many(values);
            }
        }
    }

    fn into_vec(self) -> Vec<T> {
        match self {
            Buffered::Empty => Vec::new(),
            Buffered::One(value) => vec![value],
            Buffered::Many(values) => values,
        }
    }
}

impl<T> std::ops::Deref for Buffered<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        match self {
            Buffered::Empty => &[],
            Buffered::One(value) => std::slice::from_ref(value),
            Buffered::Many(values) => values,
        }
    }
}

/// Chunk payloads a store handed over with their metadata, by chunk row.
type CarriedPayloads = HashMap<i64, ChunkBytes>;

struct PartitionBuffer {
    timestamps: Buffered<i64>,
    values: Buffered<f64>,
    /// Seconds since the engine started (see `seconds_since_start`).
    last_write: u32,
    queued_for_flush: bool,
}

impl PartitionBuffer {
    fn new() -> Self {
        PartitionBuffer {
            timestamps: Buffered::Empty,
            values: Buffered::Empty,
            last_write: 0,
            queued_for_flush: false,
        }
    }
    fn memory_bytes(&self) -> usize {
        (self.timestamps.len() + self.values.len()) * 8
    }
}

// Payload encoding constants (ENC_PCO / ENC_RAW) and ChunkMeta moved to
// the store module — they are shared vocabulary across the seam.

// ═══════════════════════════════════════════════════════════════════════
// The registry blob of the first versions
// ═══════════════════════════════════════════════════════════════════════

/// The series of a registry blob, in id order: how the first versions
/// stored the whole catalog. Read only to bring such a table's series into
/// the catalog rows.
///
/// Format: [count: u32] [id: i64, metric_len: u16, metric: bytes,
///   label_count: u16, [key_len: u16, key, val_len: u16, val]...]...
fn legacy_registry_rows(data: &[u8]) -> Result<Vec<StoredSeries>, String> {
    if data.len() < 4 {
        return Err("series registry file too small".to_string());
    }

    let count = u32::from_be_bytes(data[0..4].try_into().unwrap()) as usize;
    let mut rows: Vec<StoredSeries> = Vec::with_capacity(count.min(data.len() / 10));
    let mut ids: HashSet<i64> = HashSet::new();
    let mut identities: HashSet<(String, Vec<(String, String)>)> = HashSet::new();
    let mut pos = 4;

    for entry_idx in 0..count {
        if pos + 10 > data.len() {
            return Err(format!(
                "series registry truncated at entry {} (pos {} of {})",
                entry_idx,
                pos,
                data.len()
            ));
        }
        let id = i64::from_be_bytes(data[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let ml = u16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if pos + ml > data.len() {
            return Err(format!(
                "series registry truncated: metric name at entry {} (pos {} of {})",
                entry_idx,
                pos,
                data.len()
            ));
        }
        let metric_name = String::from_utf8(data[pos..pos + ml].to_vec())
            .map_err(|e| format!("invalid UTF-8 in metric name at entry {}: {}", entry_idx, e))?;
        pos += ml;

        if pos + 2 > data.len() {
            return Err(format!(
                "series registry truncated: label count at entry {} (pos {} of {})",
                entry_idx,
                pos,
                data.len()
            ));
        }
        let lc = u16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let mut labels = BTreeMap::new();
        for label_idx in 0..lc {
            if pos + 2 > data.len() {
                return Err(format!(
                    "series registry truncated: label key len at entry {} label {} (pos {} of {})",
                    entry_idx,
                    label_idx,
                    pos,
                    data.len()
                ));
            }
            let kl = u16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
            pos += 2;
            if pos + kl > data.len() {
                return Err(format!(
                    "series registry truncated: label key at entry {} label {} (pos {} of {})",
                    entry_idx,
                    label_idx,
                    pos,
                    data.len()
                ));
            }
            let k = String::from_utf8(data[pos..pos + kl].to_vec()).map_err(|e| {
                format!(
                    "invalid UTF-8 in label key at entry {} label {}: {}",
                    entry_idx, label_idx, e
                )
            })?;
            pos += kl;
            if pos + 2 > data.len() {
                return Err(format!(
                    "series registry truncated: label value len at entry {} label {} (pos {} of {})",
                    entry_idx, label_idx, pos, data.len()
                ));
            }
            let vl = u16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
            pos += 2;
            if pos + vl > data.len() {
                return Err(format!(
                    "series registry truncated: label value at entry {} label {} (pos {} of {})",
                    entry_idx,
                    label_idx,
                    pos,
                    data.len()
                ));
            }
            let v = String::from_utf8(data[pos..pos + vl].to_vec()).map_err(|e| {
                format!(
                    "invalid UTF-8 in label value at entry {} label {}: {}",
                    entry_idx, label_idx, e
                )
            })?;
            pos += vl;
            if labels.insert(k.clone(), v).is_some() {
                return Err(format!(
                    "series registry entry {} has duplicate label key {k:?}",
                    entry_idx
                ));
            }
        }

        let labels: Vec<(String, String)> = labels.into_iter().collect();
        if !ids.insert(id) {
            return Err(format!("series registry repeats id {id}"));
        }
        if !identities.insert((metric_name.clone(), labels.clone())) {
            return Err(format!(
                "series registry entry {entry_idx} repeats the series {metric_name:?}"
            ));
        }
        rows.push(StoredSeries {
            id,
            name: metric_name,
            labels,
        });
    }

    if pos != data.len() {
        return Err(format!(
            "series registry has {} trailing bytes",
            data.len() - pos
        ));
    }
    rows.sort_by_key(|row| row.id);
    Ok(rows)
}

// ═══════════════════════════════════════════════════════════════════════
// Engine
// ═══════════════════════════════════════════════════════════════════════

/// Hash core shared by the HashMap path and the fused-ingest path.
/// Pairs MUST be sorted by key and deduplicated — both callers guarantee
/// it — so both paths produce identical hashes for the same series and
/// share the resolve cache.
fn fast_series_hash_pairs(metric: &str, sorted_pairs: &[(&str, &str)]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    metric.hash(&mut hasher);
    for &(k, v) in sorted_pairs {
        k.hash(&mut hasher);
        v.hash(&mut hasher);
    }
    hasher.finish()
}

/// A second identity hash, independent of [`fast_series_hash_pairs`] by
/// its salt. Together they key the resolve cache by 128 bits,
/// which needs no labels to verify a hit (#132): a false hit would merge
/// two series, and at 2^-128 per pair that is not a risk worth labels.
fn check_series_hash_pairs(metric: &str, sorted_pairs: &[(&str, &str)]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    0x7469_6d65_6c65_7373_u64.hash(&mut hasher);
    metric.hash(&mut hasher);
    for &(k, v) in sorted_pairs {
        k.hash(&mut hasher);
        v.hash(&mut hasher);
    }
    hasher.finish()
}

fn identity_key(metric: &str, sorted_pairs: &[(&str, &str)]) -> u128 {
    (u128::from(fast_series_hash_pairs(metric, sorted_pairs)) << 64)
        | u128::from(check_series_hash_pairs(metric, sorted_pairs))
}

fn identity_key_of(metric: &str, labels: &Labels) -> u128 {
    let pairs: Vec<(&str, &str)> = labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    identity_key(metric, &pairs)
}

/// The resolve cache (#132): 128-bit identity → series id, and
/// nothing else, so an entry costs ~48 bytes whatever its labels. Ingest
/// touches every series once a cycle, which defeats recency: a cache
/// smaller than the working set evicts each entry before its reuse. So
/// entries are admitted until the budget is full and then kept, which
/// hits exactly the budget's share of a cycle, the best a cyclic scan
/// allows.
pub(crate) struct ResolveCache {
    map: DashMap<u128, i64>,
    capacity: usize,
    selections: SelectionCache,
}

/// What a selection found, by what was asked: the ids of the series of a
/// metric that carry given labels. A dashboard asks the same few
/// selections again and again, and each costs a statement per label and
/// one to intersect their postings; a repeat is answered from here
/// instead.
///
/// An answer is only as good as the catalog it was read from, so every
/// change to the set of series empties the cache: a series this engine
/// creates or removes, a transaction that did so committing or rolling
/// back, and a reload after another process wrote. An answer is admitted
/// only if no such change happened while it was being worked out.
struct SelectionCache {
    map: DashMap<Vec<u8>, std::sync::Arc<[i64]>>,
    bytes: AtomicUsize,
    capacity: usize,
    epoch: AtomicU64,
}

impl SelectionCache {
    /// Bytes an entry costs beyond its key and its ids.
    const ENTRY_BYTES: usize = 96;

    fn new(capacity: usize) -> Self {
        SelectionCache {
            map: DashMap::new(),
            bytes: AtomicUsize::new(0),
            capacity,
            epoch: AtomicU64::new(0),
        }
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn get(&self, key: &[u8]) -> Option<std::sync::Arc<[i64]>> {
        if self.capacity == 0 {
            return None;
        }
        self.map.get(key).map(|ids| ids.clone())
    }

    /// Keep `ids` for `key` if the catalog has not changed since `epoch`
    /// was read. One answer may take a quarter of the budget at most; a
    /// full cache starts over, since which selections recur is not known
    /// until they do.
    fn admit(&self, key: Vec<u8>, ids: &[i64], epoch: u64) {
        let cost = Self::ENTRY_BYTES + key.len() + std::mem::size_of_val(ids);
        if cost > self.capacity / 4 || self.epoch() != epoch {
            return;
        }
        if self.bytes.load(Ordering::Relaxed) + cost > self.capacity {
            self.map.clear();
            self.bytes.store(0, Ordering::Relaxed);
        }
        if self.map.insert(key, ids.into()).is_none() {
            self.bytes.fetch_add(cost, Ordering::Relaxed);
        }
        // A change that raced the insert emptied the cache before or
        // after it; make it before.
        if self.epoch() != epoch {
            self.map.clear();
            self.bytes.store(0, Ordering::Relaxed);
        }
    }

    fn invalidate(&self) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
        if !self.map.is_empty() {
            self.map.clear();
        }
        self.bytes.store(0, Ordering::Relaxed);
    }
}

impl ResolveCache {
    /// Bytes a cached entry costs, key, value and map overhead.
    const ENTRY_BYTES: u64 = 48;

    fn new(budget_bytes: u64) -> Self {
        // An eighth of the budget remembers selections for reads, up to a
        // size no dashboard's selections need more than; the rest resolves
        // identities for ingest.
        const SELECTIONS_AT_MOST: u64 = 64 << 20;
        let selections = (budget_bytes / 8).min(SELECTIONS_AT_MOST);
        let capacity =
            usize::try_from((budget_bytes - selections) / Self::ENTRY_BYTES).unwrap_or(usize::MAX);
        ResolveCache {
            map: DashMap::new(),
            capacity,
            selections: SelectionCache::new(usize::try_from(selections).unwrap_or(usize::MAX)),
        }
    }

    fn get(&self, key: u128) -> Option<i64> {
        self.map.get(&key).map(|id| *id)
    }

    fn admit(&self, key: u128, id: i64) {
        if self.map.len() < self.capacity {
            self.map.insert(key, id);
        }
    }

    fn clear(&self) {
        self.map.clear();
        self.selections.invalidate();
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

pub struct Engine {
    /// Where everything durable lives: chunk rows, the series catalog and
    /// the indexes over both. The engine keeps no copy of any of them.
    store: Box<dyn ChunkStore>,
    /// Held by whatever is moving data between buffers and the store or
    /// changing what the engine remembers of it: one such at a time. Reads
    /// do not take it: a read sees its own connection's snapshot of the
    /// store, and nothing in memory that a writer is part-way through.
    transition: Mutex<()>,
    flush_threshold: usize,
    min_flush_size: usize,
    compression_level: usize,
    memory_budget: usize,
    /// Raw-first mode: flushes write raw (uncompressed) chunks; the
    /// periodic compactor later merges them into large pco chunks.
    defer_compression: bool,
    partitions: DashMap<PartitionKey, PartitionBuffer>,
    /// When each series whose buffer has been released was last written,
    /// in seconds since `started_at`. A buffer is released as soon as it
    /// drains, so that a series costs a buffer only while it holds points;
    /// this keeps the one thing of it the compaction policy still asks
    /// (was the series written in the last hour?) at a dozen bytes a
    /// series. Entries older than that hour are dropped when a sweep is
    /// planned.
    released_writes: DashMap<i64, u32>,
    started_at: Instant,
    /// How often the table takes a bounded maintenance step for itself at
    /// commit, in milliseconds; 0 leaves maintenance to the host.
    flush_interval_ms: AtomicU64,
    /// A compaction the table started for itself has work left.
    self_compaction_more: AtomicBool,
    /// Self-maintenance steps that failed and were kept out of the commit
    /// that ran them (#178).
    self_maintenance_errors: AtomicU64,
    /// When the table last started a compaction for itself (as above).
    self_compacted_at_ms: AtomicU64,
    /// Counts chunks written: how a drained compaction sweep learns there
    /// is something new to plan.
    chunk_seq: AtomicU64,
    flush_queue: Mutex<Vec<PartitionKey>>,
    buffer_memory: AtomicUsize,
    cold_flush_running: AtomicBool,
    compaction_running: AtomicBool,
    compaction_plan: Mutex<Option<MetricsCompactionPlan>>,
    compaction_plans: AtomicU64,
    /// The series a bounded rollup cycle is walking, read from the index at
    /// the cycle's start, and the newest sample there was then.
    rollup_cycle_series: Mutex<Vec<i64>>,
    rollup_cycle_high_water: AtomicI64,
    compaction_raw_steps: AtomicU64,
    compaction_raw_chunks: AtomicU64,
    compaction_raw_points: AtomicU64,
    compaction_raw_input_bytes: AtomicU64,
    compaction_raw_output_bytes: AtomicU64,
    compaction_raw_total_ns: AtomicU64,
    compaction_merge_steps: AtomicU64,
    compaction_merge_chunks: AtomicU64,
    compaction_merge_points: AtomicU64,
    compaction_merge_input_bytes: AtomicU64,
    compaction_merge_output_bytes: AtomicU64,
    compaction_merge_total_ns: AtomicU64,
    /// Series removed because retention left nothing of them, cumulative.
    retention_series_removed: AtomicU64,
    /// Rollup chunks merged away, and merged chunks written, cumulative.
    rollup_merge_chunks_removed: AtomicU64,
    rollup_merge_chunks_written: AtomicU64,
    /// Series identity → id for ingest, and remembered selections for
    /// reads, within the table's `index_cache` budget (#132).
    identities: ResolveCache,
    /// A series was created or removed since the last commit or rollback:
    /// remembered selections are emptied again when the transaction ends,
    /// for a reader that worked one out meanwhile from its own snapshot.
    series_touched: AtomicBool,
    /// Whole-store raw-chunk totals as the writer sees them, read once
    /// and then moved by what it writes, its uncommitted writes included.
    /// For the writer's own use (maintenance asks for the newest sample at
    /// every step); a statistics read goes through `published_totals`.
    chunk_totals: Mutex<Option<ChunkTotals>>,
    /// Rollup chunks: how many, and how many hold one bucket. Read from
    /// the store once and then moved by what each rollup pass, merge and
    /// delete did, as the raw totals are.
    rollup_chunk_totals: Mutex<Option<(usize, usize)>>,
    /// The totals of the store as committed at one generation: what a
    /// statistics read reports if that is the generation its connection
    /// sees, without the aggregate over every chunk that working them out
    /// takes. Set as a transaction commits, from the writer's totals, and
    /// by a reader that had to work them out.
    published_totals: Mutex<Option<PublishedTotals>>,
    /// Per tier, the coverage end through which a rollup cycle has looked
    /// at every series' group and left nothing undone. While a tier's next
    /// coverage end is still that one (an hourly tier's is, for eleven
    /// sweeps in twelve at a five-minute sweep), there is nothing for the
    /// tier to do and its groups are not looked at again. Forgotten
    /// whenever something could give a settled tier work: a sample older
    /// than what it covers, a rolled-back transaction, deleted rollup
    /// chunks, another process's writes, a changed ladder.
    rollup_settled: Mutex<HashMap<i64, i64>>,
    /// The greatest of `rollup_settled`'s coverage ends, or `i64::MIN`:
    /// what a flush compares a chunk's oldest sample to.
    rollup_settled_max: AtomicI64,
    /// The tier a rollup cycle is in the middle of and the high water it
    /// began that tier at, so a tier is only called settled by the cycle
    /// that looked at all of it.
    rollup_tier_started: Mutex<Option<(i64, i64)>>,
    /// Fused Prometheus ingest telemetry. These cumulative counters are
    /// exposed through timeless_stats so embedding hosts can observe partial
    /// parse success without parsing the exposition body a second time.
    prometheus_ingest_batches: AtomicU64,
    prometheus_ingest_points: AtomicU64,
    prometheus_ingest_errors: AtomicU64,
    prometheus_ingest_total_ns: AtomicU64,
    /// Cumulative profile for the public packed/raw batch read waist. These
    /// counters make pruning and decode cost observable to every SQLite host,
    /// not only to the signal server wrapping the returned frame.
    raw_batch_query_count: AtomicU64,
    raw_batch_query_total_ns: AtomicU64,
    raw_batch_query_series_considered: AtomicU64,
    raw_batch_query_candidate_chunks: AtomicU64,
    raw_batch_query_payload_bytes_read: AtomicU64,
    raw_batch_query_decoded_points: AtomicU64,
    raw_batch_query_buffered_points_considered: AtomicU64,
    raw_batch_query_returned_points: AtomicU64,
    /// Cumulative profile for the public packed window batch waist. Kept
    /// separate from raw reads so direct SQL users can attribute reduction
    /// pruning, decode, and returned-grid work precisely.
    window_batch_query_count: AtomicU64,
    window_batch_query_total_ns: AtomicU64,
    window_batch_query_series_considered: AtomicU64,
    window_batch_query_candidate_chunks: AtomicU64,
    window_batch_query_payload_bytes_read: AtomicU64,
    window_batch_query_decoded_points: AtomicU64,
    window_batch_query_buffered_points_considered: AtomicU64,
    window_batch_query_returned_points: AtomicU64,
    /// True while a transaction journal is recording (between txn_begin
    /// and txn_commit/txn_rollback). An atomic so the hot paths can
    /// skip journal work with a single relaxed-ish load when no
    /// transaction is active (the overwhelmingly common case).
    txn_active: AtomicBool,
    /// The transaction journal itself (PLAN.md risk R5). See txn_begin
    /// for the full design story.
    txn: Mutex<TxnJournal>,
    /// The store's generation as this engine last saw it: read at open,
    /// published by each of this process's own commits
    /// (`txn_commit_published`), and observed by
    /// `refresh_authoritative_state`. A store at another generation was
    /// written by someone else, and what is remembered of it is dropped.
    catalog_gen: Mutex<Option<(i64, i64)>>,
    /// The declared ladder (ascending resolutions). Empty = no rollups.
    rollup_tiers: Mutex<Vec<RollupTier>>,
    /// Next `(tier, series)` ordinal for bounded rollup maintenance. The
    /// cursor is process-local scheduling state, not durable data: completing
    /// one full cycle resets it to zero, and a restart simply begins a fresh
    /// idempotent cycle.
    rollup_maintenance_cursor: AtomicUsize,
    /// The maintenance sweep whose rollup cycle has completed, if any
    /// (`rollup_bounded_for_sweep`). Each step of a sweep runs a bounded
    /// rollup; once the cycle wraps, later steps of the same sweep would
    /// start another full cycle — an index walk, a pass over every
    /// (tier, series) group, and a rollup merge — for data that has not
    /// changed (#123). Process-local, like the cursor.
    rollup_cycle_done_sweep: AtomicU64,
    /// The rollup merges of the sweep whose cycle completed: planned a
    /// stretch of series a step and taken a bounded number of groups a
    /// step by `rollup_bounded_for_sweep` (#123, #148). Process-local.
    rollup_merge_plan: Mutex<RollupMergePlan>,
    /// Whether rollup chunks may have changed since merges were last
    /// planned for every series: a rollup pass wrote some, retention took
    /// a series' last raw chunk, a transaction rolled back, someone else
    /// wrote. While they have not, a sweep's cycle plans no merges: for
    /// eleven sweeps in twelve of an hourly tier at a five-minute sweep,
    /// every group is as the last plan left it.
    rollup_merge_due: AtomicBool,
    /// Per rollup resolution, at least the newest coverage end any series
    /// has at that tier (`None` when the store holds no rollup there), as
    /// far as this process knows: loaded on first need, raised by every
    /// rollup write, and forgotten when someone else writes. Only a raw
    /// chunk that begins at or below it can land in rolled buckets, so the
    /// write path checks a series' own watermark for those chunks alone.
    /// An upper bound is all that correctness needs: a rollback that
    /// leaves it high only costs a precise check that finds nothing.
    rollup_frontier: Mutex<HashMap<i64, Option<i64>>>,
    /// F2 retention window in NATIVE ts units; 0 = disabled. Set from
    /// the persisted table argument after construction (idempotent —
    /// every connection loads the same _meta value).
    retention_native: AtomicI64,
    /// Advance guard: the last retention cutoff actually applied, so
    /// per-maintenance application skips until the cutoff has moved by
    /// a meaningful slice (retention/16). i64::MIN = never applied.
    retention_floor: AtomicI64,
    /// At least the newest raw timestamp the engine holds: the maximum of
    /// every timestamp buffered or loaded into the index, never lowered.
    /// Deletes and rollbacks can leave it above the true high water, which
    /// is the safe side for its one use: telling `apply_retention` that the
    /// high water cannot have advanced far enough to act on, without the
    /// walk over every chunk and buffer that computing it takes (#125).
    raw_ts_upper_bound: AtomicI64,
}

// ═══════════════════════════════════════════════════════════════════════
// Transaction journal
//
// Everything durable is rows in the store, and rows ride the host
// transaction: ROLLBACK removes what a transaction wrote and restores
// what it deleted, index entries included, because the rows are the
// index. So the journal has very little to remember — only what the
// engine holds in memory that a rollback would leave wrong:
//
//   - whether a series was created or removed, since the resolve cache
//     may then hold an id that no longer exists (or miss one that does);
//   - the rollup ladder as it was, when a command changed it.
//
// Write buffers need no journal: they hold only what the open
// transaction wrote and has not stored yet. The host stores them at a
// savepoint and at commit, so a rollback (outer or to a savepoint) just
// drops them. Totals, plans and settled tiers are derived from rows and
// are simply forgotten on rollback, to be worked out again.
//
// SQLite calls xBegin before the FIRST write of ANY transaction —
// including the implicit per-statement transaction wrapping a bare
// INSERT in autocommit mode — so txn_begin is O(1). SQLite never nests
// xBegin; savepoints add frames inside the one outer journal.
//
// LOCK ORDER (deadlock rule): transition → txn journal →
// partitions/flush_queue → store callbacks. Store callbacks re-enter
// only the caller's SQLite connection and never call back into this
// engine, so holding the transition guard across them cannot form an
// engine/connection lock cycle.
// ═══════════════════════════════════════════════════════════════════════

#[derive(Default)]
struct TxnFrame {
    savepoint: Option<i32>,
    /// A series was created or removed inside this frame. The rows come
    /// and go with the host's transaction; the resolve cache may hold an
    /// id that a rollback takes away.
    series_changed: bool,
    /// Ladder value before the first configuration change in this frame.
    /// The matching `_meta` update rides the same SQLite transaction.
    rollup_tiers_before: Option<Vec<RollupTier>>,
    /// Raw retention before the first change in this frame (#166).
    retention_before: Option<i64>,
    /// Flush interval, in milliseconds, before the first change in this
    /// frame (#166).
    flush_interval_before: Option<u64>,
}

#[derive(Default)]
struct TxnJournal {
    /// Frame zero is the outer transaction. Later frames correspond to
    /// SQLite savepoint numbers and receive mutations exclusively until
    /// release or rollback-to.
    frames: Vec<TxnFrame>,
    /// Capacity-retaining frames recycled across autocommit statements
    /// and repeated savepoint use.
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

struct ColdFlushGuard<'a> {
    flag: &'a AtomicBool,
}

impl Drop for ColdFlushGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::SeqCst);
    }
}

impl Engine {
    fn transition_write(&self) -> MutexGuard<'_, ()> {
        self.transition.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn next_chunk_seq(&self) -> u64 {
        self.chunk_seq.fetch_add(1, Ordering::Relaxed)
    }

    // ── Chunk index reads ────────────────────────────────────────────
    //
    // The store's chunk rows are the index. Results are owned and in a
    // series' order: ascending (min_ts, insertion).

    /// Metadata of `series_id`'s raw chunks overlapping `[t_start, t_end]`.
    fn chunk_metas(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<ChunkMeta>> {
        Ok(self
            .store
            .chunk_metas_for(&[series_id], t_start, t_end)
            .map_err(|err| format!("failed to read chunk index: {err}"))?
            .into_iter()
            .map(|chunk| chunk.meta)
            .collect())
    }

    /// Chunks in series order, as lists for each of `series_ids`
    /// positionally, duplicates included: the last use of an id takes its
    /// list, earlier ones a copy.
    fn chunks_by_position(series_ids: &[i64], chunks: Vec<StoredChunk>) -> Vec<Vec<ChunkMeta>> {
        let mut by_series: HashMap<i64, Vec<ChunkMeta>> = HashMap::new();
        for chunk in chunks {
            by_series
                .entry(chunk.series_id)
                .or_default()
                .push(chunk.meta);
        }
        let mut remaining: HashMap<i64, usize> = HashMap::new();
        for id in series_ids {
            *remaining.entry(*id).or_default() += 1;
        }
        series_ids
            .iter()
            .map(|id| {
                let left = remaining.get_mut(id).expect("counted above");
                *left -= 1;
                if *left == 0 {
                    by_series.remove(id).unwrap_or_default()
                } else {
                    by_series.get(id).cloned().unwrap_or_default()
                }
            })
            .collect()
    }

    /// [`Self::chunk_metas_batch`] for a read that goes on to decode every
    /// chunk it finds. The payload is in the row the metadata is read
    /// from, and both come from the one read: the payloads come back by
    /// row for [`Self::read_chunks_carried`]. Empty when there is nothing
    /// to carry: a selection too wide for the store to probe, or chunks
    /// holding more than `max_points` points, which the caller is about to
    /// refuse.
    fn chunk_metas_batch_carrying(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
        max_points: Option<u64>,
    ) -> EngineResult<(Vec<Vec<ChunkMeta>>, CarriedPayloads)> {
        let mut distinct: Vec<i64> = series_ids.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        if let Some(rows) = self
            .store
            .chunk_rows_for(&distinct, t_start, t_end, max_points)
            .map_err(|err| format!("failed to read chunk index: {err}"))?
        {
            let mut carried = CarriedPayloads::with_capacity(rows.len());
            let chunks = rows
                .into_iter()
                .map(|(chunk, payload)| {
                    if let ChunkLoc::Row { rowid } = chunk.meta.loc {
                        carried.insert(rowid, payload);
                    }
                    chunk
                })
                .collect();
            return Ok((Self::chunks_by_position(series_ids, chunks), carried));
        }
        Ok((
            self.chunk_metas_batch(series_ids, t_start, t_end)?,
            CarriedPayloads::new(),
        ))
    }

    /// The payloads at `locs`, in order: the carried ones if every one was
    /// carried, a store read otherwise.
    fn read_chunks_carried(
        &self,
        locs: &[ChunkLoc],
        carried: &CarriedPayloads,
    ) -> Result<Vec<ChunkBytes>, String> {
        if !carried.is_empty() {
            let payloads: Option<Vec<ChunkBytes>> = locs
                .iter()
                .map(|loc| match loc {
                    ChunkLoc::Row { rowid } => carried.get(rowid).cloned(),
                    ChunkLoc::File { .. } => None,
                })
                .collect();
            if let Some(payloads) = payloads {
                return Ok(payloads);
            }
        }
        self.store.read_chunks(locs)
    }

    /// [`Self::chunk_metas`] for each of `series_ids`, positionally
    /// (duplicate ids included).
    fn chunk_metas_batch(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<Vec<ChunkMeta>>> {
        let mut distinct: Vec<i64> = series_ids.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        let chunks = self
            .store
            .chunk_metas_for(&distinct, t_start, t_end)
            .map_err(|err| format!("failed to read chunk index: {err}"))?;
        Ok(Self::chunks_by_position(series_ids, chunks))
    }

    /// Per-series totals over raw chunks: `(min_ts, max_ts, points, chunks)`
    /// for each of `series_ids` that has any.
    fn chunk_stats(&self, series_ids: &[i64]) -> HashMap<i64, ChunkStats> {
        self.stored_chunk_stats(Some(series_ids))
    }

    /// [`Self::chunk_stats`] for every series that has a raw chunk.
    fn chunk_stats_all(&self) -> HashMap<i64, ChunkStats> {
        self.stored_chunk_stats(None)
    }

    /// Raw chunks in the store: how many, their points, and the oldest and
    /// newest timestamps they hold.
    fn chunk_totals(&self) -> ChunkTotals {
        let mut cached = self
            .chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(totals) = *cached {
            return totals;
        }
        // An unreadable store reports nothing rather than failing a
        // statistics read; it is not cached, so the next read retries.
        match self.store.chunk_totals() {
            Ok(totals) => {
                *cached = Some(totals);
                totals
            }
            Err(_) => (0, 0, None, None),
        }
    }

    /// The store's totals as the calling connection sees it: raw chunks,
    /// and rollup chunks. From what was published for the generation it
    /// sees, if that is the one; otherwise read from its snapshot, which
    /// is an aggregate over every chunk's index entry. A connection inside
    /// a transaction that has written sees a generation nothing was
    /// published for, and reads its own.
    fn snapshot_totals(&self) -> (ChunkTotals, (usize, usize)) {
        let seen = self.store.catalog_generation().ok().flatten();
        if let Some(seen) = seen {
            let published = *self
                .published_totals
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(totals) = published.filter(|totals| totals.generation == seen) {
                return (totals.raw, totals.rollups);
            }
        }
        // An unreadable store reports nothing rather than failing a
        // statistics read.
        let (Ok(raw), Ok(rollups)) = (self.store.chunk_totals(), self.store.rollup_totals()) else {
            return ((0, 0, None, None), (0, 0));
        };
        // Worth keeping if it is the committed store that was read: a
        // generation seen inside an open transaction may never be
        // committed, and be reached again later by other writes.
        if let Some(generation) = seen.filter(|seen| Some(*seen) == *self.catalog_gen_lock()) {
            *self
                .published_totals
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = Some(PublishedTotals {
                generation,
                raw,
                rollups,
            });
        }
        (raw, rollups)
    }

    /// The newest timestamp any raw chunk holds.
    fn chunk_high_water(&self) -> Option<i64> {
        self.chunk_totals().3
    }

    /// Ids of the series that have a raw chunk, ascending.
    fn chunk_series_ids(&self) -> Vec<i64> {
        self.store.chunk_series_ids().unwrap_or_default()
    }

    fn stored_chunk_stats(&self, series_ids: Option<&[i64]>) -> HashMap<i64, ChunkStats> {
        self.store
            .chunk_stats_for(series_ids)
            .unwrap_or_default()
            .into_iter()
            .map(|(id, min_ts, max_ts, points, chunks)| (id, (min_ts, max_ts, points, chunks)))
            .collect()
    }

    /// Raw chunks were added and removed, and what they held is known: move
    /// the totals instead of reading them again. The totals are an
    /// aggregate over every raw chunk row, and they are asked for by
    /// rollup settling and every statistics read, so reading them again
    /// after each flush costs a scan of the table per write.
    ///
    /// `added` is each new chunk's `(min_ts, max_ts, points)`. Removed
    /// chunks only move the count and the points: the callers that pass
    /// them (compaction) put the same points back in the same statement,
    /// so the oldest and newest timestamps stand. A removal that can move
    /// those goes through [`Self::chunks_changed`].
    fn chunks_moved(
        &self,
        added: impl Iterator<Item = (i64, i64, u64)>,
        removed_chunks: usize,
        removed_points: u64,
    ) {
        let mut cached = self
            .chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Not read yet: there is nothing to move, and the first reader
        // sees these rows in the store.
        let Some((count, points, oldest, newest)) = cached.as_mut() else {
            return;
        };
        for (min_ts, max_ts, chunk_points) in added {
            *count += 1;
            *points += chunk_points;
            *oldest = Some(oldest.map_or(min_ts, |ts| ts.min(min_ts)));
            *newest = Some(newest.map_or(max_ts, |ts| ts.max(max_ts)));
        }
        match (
            count.checked_sub(removed_chunks),
            points.checked_sub(removed_points),
        ) {
            (Some(left), Some(left_points)) if left > 0 => {
                *count = left;
                *points = left_points;
            }
            // Nothing left, or more removed than was counted: the store
            // says what is there.
            _ => *cached = None,
        }
    }

    /// A write may have changed the totals in a way that is not known here
    /// (a rollback, a retention delete, another process's append): read
    /// them again when next asked.
    fn chunks_changed(&self) {
        *self
            .chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = None;
        *self
            .rollup_chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = None;
    }

    // ── Rollup index reads (#144) ────────────────────────────────────
    //
    // As with raw chunks, the store's rollup rows are the index.

    /// Something may have given a settled rollup tier work again, and with
    /// it the rollup chunks may be about to change.
    fn rollup_unsettle(&self) {
        self.rollup_merge_due.store(true, Ordering::Relaxed);
        if self.rollup_settled_max.swap(i64::MIN, Ordering::Relaxed) != i64::MIN {
            self.rollup_settled
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clear();
        }
    }

    /// A cycle looked at every group of these tiers, to these coverage ends.
    fn rollup_settle(&self, tiers: &[(i64, i64)]) {
        if tiers.is_empty() {
            return;
        }
        let mut settled = self
            .rollup_settled
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for (resolution, produce_to) in tiers {
            settled.insert(*resolution, *produce_to);
        }
        let greatest = settled.values().copied().max().unwrap_or(i64::MIN);
        self.rollup_settled_max.store(greatest, Ordering::Relaxed);
    }

    /// How many rollup chunks there are, and how many hold one bucket.
    fn rollup_totals(&self) -> (usize, usize) {
        let mut cached = self
            .rollup_chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(totals) = *cached {
            return totals;
        }
        // An unreadable store reports nothing rather than failing a
        // statistics read; it is not cached, so the next read retries.
        match self.store.rollup_totals() {
            Ok(totals) => {
                *cached = Some(totals);
                totals
            }
            Err(_) => (0, 0),
        }
    }

    /// Rollup chunks were written and removed: move the totals. Each pair
    /// is (chunks, of which hold one bucket).
    fn rollups_moved(&self, added: (usize, usize), removed: (usize, usize)) {
        let mut cached = self
            .rollup_chunk_totals
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some((count, single)) = *cached else {
            return;
        };
        *cached = match (
            (count + added.0).checked_sub(removed.0),
            (single + added.1).checked_sub(removed.1),
        ) {
            (Some(count), Some(single)) => Some((count, single)),
            // More removed than was counted: the store says what is there.
            _ => None,
        };
    }

    /// The rollup chunks of each of `series_ids` at `resolution` whose
    /// coverage overlaps `[start, stop]`, oldest first, in the order of
    /// `series_ids`.
    fn rollup_metas_for(
        &self,
        resolution: i64,
        series_ids: &[i64],
        start: i64,
        stop: i64,
    ) -> EngineResult<Vec<Vec<ChunkMeta>>> {
        // The store wants distinct ids; a caller may repeat one.
        let mut distinct = series_ids.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        let mut by_series: HashMap<i64, Vec<ChunkMeta>> = HashMap::new();
        for chunk in self
            .store
            .rollup_metas_for(resolution, &distinct, start, stop)
            .map_err(|err| format!("rollup index read failed: {err}"))?
        {
            by_series
                .entry(chunk.series_id)
                .or_default()
                .push(chunk.meta);
        }
        Ok(series_ids
            .iter()
            .map(|series_id| by_series.get(series_id).cloned().unwrap_or_default())
            .collect())
    }

    /// The rolled frontier of each of `resolutions` (see the field), loading
    /// those not yet known from the store. Never called with an engine lock
    /// held: the load reads the store.
    fn rollup_frontiers(&self, resolutions: &[i64]) -> EngineResult<HashMap<i64, Option<i64>>> {
        let mut known = self
            .rollup_frontier
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let missing: Vec<i64> = resolutions
            .iter()
            .copied()
            .filter(|resolution| !known.contains_key(resolution))
            .collect();
        if missing.is_empty() {
            return Ok(known);
        }
        let mut loaded = Vec::with_capacity(missing.len());
        for resolution in missing {
            let end = self
                .store
                .rollup_coverage_end(resolution)
                .map_err(|err| format!("rollup frontier read failed: {err}"))?;
            loaded.push((resolution, end));
        }
        let mut frontier = self
            .rollup_frontier
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for (resolution, end) in loaded {
            // A rollup written meanwhile raised it past what was read.
            let entry = frontier.entry(resolution).or_insert(end);
            *entry = (*entry).max(end);
            known.insert(resolution, *entry);
        }
        Ok(known)
    }

    /// Rollup chunks were written: their tiers are rolled at least this far.
    fn raise_rollup_frontier(&self, chunks: &[EncodedRollupChunk]) {
        let mut frontier = self
            .rollup_frontier
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for chunk in chunks {
            // Only a tier already loaded is raised: one not yet loaded reads
            // the store, these rows included, when it is first needed.
            if let Some(end) = frontier.get_mut(&chunk.resolution) {
                *end = (*end).max(Some(chunk.max_ts));
            }
        }
    }

    /// Someone else may have rolled any tier further: read it again.
    fn forget_rollup_frontier(&self) {
        self.rollup_frontier
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }

    /// Record which of `chunks`, just stored, landed in buckets a rollup
    /// tier has already rolled. Rollups are never re-rolled, so for each
    /// such series and tier the stored aggregate no longer describes the
    /// raw samples; readers that consult the marks answer from raw there.
    ///
    /// Only new raw data comes here: a compaction's replacement chunks hold
    /// the points they replace and never do. Cheap on the write path: a
    /// chunk beginning after its tier's frontier cannot be late, and a
    /// flush of in-order data begins after it; the rest are checked against
    /// their own series' watermarks. The marks ride the host transaction
    /// with the chunks.
    fn note_late_raw(&self, chunks: &[EncodedChunk]) -> EngineResult<()> {
        if chunks.is_empty() {
            return Ok(());
        }
        let resolutions = self.rollup_resolutions();
        if resolutions.is_empty() {
            return Ok(());
        }
        let frontiers = self.rollup_frontiers(&resolutions)?;
        let mut marks = Vec::new();
        for resolution in resolutions {
            let Some(Some(frontier)) = frontiers.get(&resolution).copied() else {
                continue;
            };
            let candidates: Vec<&EncodedChunk> = chunks
                .iter()
                .filter(|chunk| chunk.min_ts <= frontier)
                .collect();
            if candidates.is_empty() {
                continue;
            }
            let mut ids: Vec<i64> = candidates.iter().map(|chunk| chunk.series_id).collect();
            ids.sort_unstable();
            ids.dedup();
            let watermarks = self.rollup_watermarks(resolution, &ids)?;
            for chunk in candidates {
                if let Some(&watermark) = watermarks.get(&chunk.series_id) {
                    if chunk.min_ts <= watermark {
                        marks.push(RollupLateMark {
                            series_id: chunk.series_id,
                            resolution,
                            min_ts: chunk.min_ts,
                            max_ts: chunk.max_ts.min(watermark),
                        });
                    }
                }
            }
        }
        if marks.is_empty() {
            return Ok(());
        }
        self.store
            .record_rollup_late(&marks)
            .map_err(|err| format!("late raw write record failed: {err}"))
    }

    /// What a reader needs to decide whether `resolution`'s stored rollups
    /// can answer `[start, stop]` for `series_ids`: per series that has a
    /// rollup chunk overlapping the window, how many buckets those chunks
    /// hold, the span they cover, and whether a late raw write overlapping
    /// the window has made them stale. Chunk metadata only; no payload is
    /// read. Series without overlapping rollup chunks are omitted.
    pub fn rollup_plan(
        &self,
        series_ids: &[i64],
        resolution: i64,
        start: i64,
        stop: i64,
    ) -> EngineResult<Vec<RollupPlanRow>> {
        if series_ids.is_empty() || start > stop || resolution <= 0 {
            return Ok(Vec::new());
        }
        let metas = self
            .store
            .rollup_metas_for(resolution, series_ids, start, stop)
            .map_err(|err| format!("rollup plan read failed: {err}"))?;
        let mut rows: Vec<RollupPlanRow> = Vec::new();
        for chunk in metas {
            match rows.last_mut() {
                Some(row) if row.series_id == chunk.series_id => {
                    row.buckets = row
                        .buckets
                        .saturating_add(u64::from(chunk.meta.point_count));
                    row.covered_from = row.covered_from.min(chunk.meta.min_ts);
                    row.covered_to = row.covered_to.max(chunk.meta.max_ts);
                }
                _ => rows.push(RollupPlanRow {
                    series_id: chunk.series_id,
                    buckets: u64::from(chunk.meta.point_count),
                    covered_from: chunk.meta.min_ts,
                    covered_to: chunk.meta.max_ts,
                    late: false,
                }),
            }
        }
        if rows.is_empty() {
            return Ok(rows);
        }
        let ids: Vec<i64> = rows.iter().map(|row| row.series_id).collect();
        // A rollup read returns every bucket that overlaps the window, so a
        // late sample anywhere in those whole buckets makes the answer stale,
        // not only one inside [start, stop].
        let width = i128::from(resolution);
        let clamp = |ts: i128| ts.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let bucket_from = clamp(i128::from(start).div_euclid(width) * width);
        let bucket_to = clamp(i128::from(stop).div_euclid(width) * width + width - 1);
        let late: HashSet<i64> = self
            .store
            .rollup_late_series(resolution, &ids, bucket_from, bucket_to)
            .map_err(|err| format!("late raw write read failed: {err}"))?
            .into_iter()
            .collect();
        for row in &mut rows {
            row.late = late.contains(&row.series_id);
        }
        Ok(rows)
    }

    /// The newest coverage end of each of `series_ids`' rollup chunks at
    /// `resolution`, for those that have any.
    fn rollup_watermarks(
        &self,
        resolution: i64,
        series_ids: &[i64],
    ) -> EngineResult<HashMap<i64, i64>> {
        Ok(self
            .store
            .rollup_watermarks(resolution, series_ids)
            .map_err(|err| format!("rollup watermark read failed: {err}"))?
            .into_iter()
            .collect())
    }

    // ── Series catalog reads (#132) ──────────────────────────────────
    //
    // The catalog is the store's series rows and its label index. These
    // return owned values: there is nothing in memory to borrow from.

    /// One series' name and labels.
    pub fn series_info(&self, id: i64) -> EngineResult<Option<SeriesInfo>> {
        Ok(self.series_infos(&[id])?.pop().map(|(_, info)| info))
    }

    /// Names and labels of `ids`, in `ids` order; absent ids are skipped.
    pub fn series_infos(&self, ids: &[i64]) -> EngineResult<Vec<(i64, SeriesInfo)>> {
        let mut found: HashMap<i64, SeriesInfo> = self
            .store
            .series_by_ids(ids)
            .map_err(|err| format!("failed to read series catalog: {err}"))?
            .into_iter()
            .map(|row| {
                (
                    row.id,
                    SeriesInfo {
                        metric_name: row.name,
                        labels: row.labels.into_iter().collect(),
                    },
                )
            })
            .collect();
        Ok(ids
            .iter()
            .filter_map(|id| found.remove(id).map(|info| (*id, info)))
            .collect())
    }

    /// The first of `ids` that names no live series, if any.
    pub fn first_missing_series(&self, ids: &[i64]) -> EngineResult<Option<i64>> {
        let live: HashSet<i64> = self
            .series_infos(ids)?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        Ok(ids.iter().copied().find(|id| !live.contains(id)))
    }

    /// Whether `id` names a live series.
    pub fn series_exists(&self, id: i64) -> EngineResult<bool> {
        Ok(self.series_info(id)?.is_some())
    }

    /// The label index's answer to a selection, remembered between
    /// changes to the catalog (see [`SelectionCache`]).
    fn find_series(
        &self,
        metric: &str,
        eq: &[(String, String)],
        any_of: &[(String, Vec<String>)],
    ) -> EngineResult<std::sync::Arc<[i64]>> {
        let cache = &self.identities.selections;
        let mut key = Vec::with_capacity(64);
        let mut text = |part: &str| {
            key.extend_from_slice(&(part.len() as u32).to_le_bytes());
            key.extend_from_slice(part.as_bytes());
        };
        text(metric);
        for (name, value) in eq {
            text(name);
            text(value);
        }
        for (name, values) in any_of {
            // No label name is empty: this sets a group off from the pairs.
            text("");
            text(name);
            for value in values {
                text(value);
            }
        }
        // Remembered answers are of the catalog as last committed. They are
        // this read's answers only if that is the catalog its connection
        // sees: not an older snapshot, not another process's later commit,
        // and not a transaction's own uncommitted series.
        let current = cache.capacity > 0
            && self
                .store
                .catalog_generation()
                .is_ok_and(|seen| seen.is_some() && seen == *self.catalog_gen_lock());
        if current {
            if let Some(ids) = cache.get(&key) {
                return Ok(ids);
            }
        }
        let epoch = cache.epoch();
        let ids = if any_of.is_empty() {
            self.store.find_series_ids(Some(metric), eq)
        } else {
            self.store.find_series_ids_any(Some(metric), eq, any_of)
        }
        .map_err(|err| format!("failed to select series: {err}"))?;
        // Kept if no series came or went while it was being worked out.
        if current {
            cache.admit(key, &ids, epoch);
        }
        Ok(ids.into())
    }

    /// The set of series changed: what was remembered of it is forgotten.
    fn series_changed(&self) {
        self.series_touched.store(true, Ordering::SeqCst);
        self.identities.selections.invalidate();
    }

    /// A transaction ended: forget again, if it changed the set of series.
    fn series_settled(&self) {
        if self.series_touched.swap(false, Ordering::SeqCst) {
            self.identities.selections.invalidate();
        }
    }

    /// Series of `metric` carrying every label in `eq`, ascending by id,
    /// with their labels.
    pub fn select_series(&self, metric: &str, eq: &Labels) -> EngineResult<Vec<(i64, Labels)>> {
        self.select_series_hinted(metric, eq, &[])
    }

    /// As [`Self::select_series`], with a hint: for each entry of `any_of`
    /// the series must carry that key with one of its values. The label
    /// index narrows its candidates by it; the caller still applies the
    /// matcher it came from to every row.
    pub fn select_series_hinted(
        &self,
        metric: &str,
        eq: &Labels,
        any_of: &[(String, Vec<String>)],
    ) -> EngineResult<Vec<(i64, Labels)>> {
        let pairs: Vec<(String, String)> = eq.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let ids = self.find_series(metric, &pairs, any_of)?;
        // Recheck what the rows say: a stale posting can only make a
        // selection miss a series, never return a wrong one.
        Ok(self
            .series_infos(&ids)?
            .into_iter()
            .filter(|(_, info)| {
                info.metric_name == metric && eq.iter().all(|(k, v)| info.labels.get(k) == Some(v))
            })
            .map(|(id, info)| (id, info.labels))
            .collect())
    }

    /// Ids of the series of `metric` carrying every label in `eq`.
    pub fn select_series_ids(&self, metric: &str, eq: &Labels) -> EngineResult<Vec<i64>> {
        // Ids only, so no rows to recheck: the postings are trusted, and
        // kept current by every catalog write.
        let pairs: Vec<(String, String)> = eq.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        Ok(self.find_series(metric, &pairs, &[])?.to_vec())
    }

    /// Visit every series, or every series of `metric`, until `visit`
    /// returns `ControlFlow::Break`. Bounded catalog reads use the break to
    /// stop at their work or byte budget.
    pub fn visit_series(
        &self,
        metric: Option<&str>,
        visit: &mut dyn FnMut(i64, &SeriesInfo) -> EngineResult<std::ops::ControlFlow<()>>,
    ) -> EngineResult<()> {
        const PAGE: usize = 4_000;
        let ids = match metric {
            Some(metric) => self
                .store
                .find_series_ids(Some(metric), &[])
                .map_err(|err| format!("failed to select series: {err}"))?,
            None => self
                .store
                .series_ids()
                .map_err(|err| format!("failed to list series: {err}"))?,
        };
        for page in ids.chunks(PAGE) {
            for (id, info) in self.series_infos(page)? {
                if metric.is_some_and(|metric| metric != info.metric_name) {
                    continue;
                }
                if visit(id, &info)?.is_break() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// How many series the catalog holds.
    pub fn series_count(&self) -> usize {
        self.store.series_total().unwrap_or(0)
    }

    /// Distinct metric names, sorted.
    pub fn metric_names(&self) -> EngineResult<Vec<String>> {
        self.store
            .metric_names()
            .map_err(|err| format!("failed to list metric names: {err}"))
    }

    /// Values `key` takes, across every series or within `metric`, sorted.
    pub fn label_values(&self, metric: Option<&str>, key: &str) -> EngineResult<Vec<String>> {
        self.store
            .label_values(metric, key)
            .map_err(|err| format!("failed to list label values: {err}"))
    }

    /// Values `key` may take within `metric`, possibly more: a hint for
    /// narrowing a regex matcher whose result is filtered again.
    pub fn label_value_hints(&self, metric: Option<&str>, key: &str) -> EngineResult<Vec<String>> {
        self.store
            .label_value_hints(metric, key)
            .map_err(|err| format!("failed to list label values: {err}"))
    }

    /// Label names, across every series or within `metric`, sorted.
    pub fn label_names(&self, metric: Option<&str>) -> EngineResult<Vec<String>> {
        self.store
            .label_names(metric)
            .map_err(|err| format!("failed to list label names: {err}"))
    }

    fn flush_queue_lock(&self) -> MutexGuard<'_, Vec<PartitionKey>> {
        self.flush_queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn compaction_plan_lock(&self) -> MutexGuard<'_, Option<MetricsCompactionPlan>> {
        self.compaction_plan
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn rollup_cycle_series_lock(&self) -> MutexGuard<'_, Vec<i64>> {
        self.rollup_cycle_series
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn txn_lock(&self) -> MutexGuard<'_, TxnJournal> {
        self.txn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn catalog_gen_lock(&self) -> MutexGuard<'_, Option<(i64, i64)>> {
        self.catalog_gen.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Acquire the journal iff a transaction is active. Every mutation
    /// site calls this before buffer/index/series locks, after taking
    /// any required transition guard; the atomic makes the no-txn fast
    /// path a single load.
    fn txn_guard(&self) -> Option<MutexGuard<'_, TxnJournal>> {
        if !self.txn_active.load(Ordering::SeqCst) {
            return None;
        }
        let journal = self.txn_lock();
        self.txn_active.load(Ordering::SeqCst).then_some(journal)
    }

    // ── Transaction journal API (PLAN.md R5; see TxnJournal docs) ────

    /// Start journaling. Called from the vtab's xBegin — which SQLite
    /// fires before the first write of EVERY transaction, including the
    /// implicit one wrapping each bare INSERT statement in autocommit
    /// mode, so this is on the per-statement path and must stay cheap:
    /// O(1) — buffer marks are recorded on first touch, not here.
    ///
    /// Nested begins are impossible from SQLite; savepoints add frames
    /// through txn_savepoint instead.
    pub fn txn_begin(&self) {
        let mut j = self.txn_lock();
        debug_assert!(
            !self.txn_active.load(Ordering::SeqCst),
            "txn_begin while a transaction journal is already active (nested xBegin?)"
        );
        while let Some(frame) = j.frames.pop() {
            Self::park_txn_frame(&mut j.spares, frame);
        }
        let frame = j.spares.pop().unwrap_or_default();
        j.frames.push(Self::reset_txn_frame(frame, None));
        self.txn_active.store(true, Ordering::SeqCst);
    }

    /// Commit: the host transaction made everything permanent — drop the
    /// journal.
    pub fn txn_commit(&self) {
        self.txn_commit_published(None);
    }

    /// Commit and publish the store generation the host captured during
    /// the transaction's xSync phase, so that this process's own commit is
    /// not later taken for someone else's write.
    ///
    /// `generation` must have been read from the same transaction after its
    /// final mutation and while it still excluded other writers. Passing
    /// `None` leaves the old token, and the next refresh drops what is
    /// remembered once more than it needed to. The token is installed
    /// before txn_active becomes false, so a racing refresher sees either
    /// the active journal or the published generation.
    pub fn txn_commit_published(&self, generation: Option<(i64, i64)>) {
        let mut j = self.txn_lock(); // serialize against in-flight recorders
        while let Some(frame) = j.frames.pop() {
            Self::park_txn_frame(&mut j.spares, frame);
        }
        if let Some(generation) = generation {
            *self.catalog_gen_lock() = Some(generation);
            // What the writer counted is now what is committed.
            let raw = *self
                .chunk_totals
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let rollups = *self
                .rollup_chunk_totals
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let (Some(raw), Some(rollups)) = (raw, rollups) {
                *self
                    .published_totals
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Some(PublishedTotals {
                    generation,
                    raw,
                    rollups,
                });
            }
        }
        self.txn_active.store(false, Ordering::SeqCst);
        self.series_settled();
    }

    /// Rollback: the host has undone the rows. Forget what was derived
    /// from them, put back what the journal kept, and drop what the
    /// transaction had written and not yet stored.
    pub fn txn_rollback(&self) {
        let _transition = self.transition_write();
        let mut j = self.txn_lock();
        if !self.txn_active.load(Ordering::SeqCst) {
            return; // xRollback without xBegin — nothing recorded
        }
        while let Some(mut frame) = j.frames.pop() {
            self.rollback_txn_frame(&mut frame);
            Self::park_txn_frame(&mut j.spares, frame);
        }
        self.clear_buffers();
        self.txn_active.store(false, Ordering::SeqCst);
        self.series_settled();
    }

    /// Start an undo frame for SQLite savepoint `id`.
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
        j.frames.push(Self::reset_txn_frame(frame, Some(id)));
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
            Self::park_txn_frame(&mut j.spares, child);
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
                Self::park_txn_frame(&mut j.spares, frame);
            }
            let outer = j.spares.pop().unwrap_or_default();
            j.frames.push(Self::reset_txn_frame(outer, None));
            let frame = j.spares.pop().unwrap_or_default();
            j.frames.push(Self::reset_txn_frame(frame, Some(id)));
            self.clear_buffers();
            return;
        };
        while j.frames.len() > pos {
            let mut frame = j.frames.pop().expect("frame length checked");
            self.rollback_txn_frame(&mut frame);
            Self::park_txn_frame(&mut j.spares, frame);
        }
        let frame = j.spares.pop().unwrap_or_default();
        j.frames.push(Self::reset_txn_frame(frame, Some(id)));
        // What is buffered was written after the savepoint (the host
        // flushes when it opens one), and goes with it.
        self.clear_buffers();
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

    fn park_txn_frame(spares: &mut Vec<TxnFrame>, frame: TxnFrame) {
        spares.push(frame);
    }

    fn reset_txn_frame(mut frame: TxnFrame, savepoint: Option<i32>) -> TxnFrame {
        frame.savepoint = savepoint;
        frame.series_changed = false;
        frame.rollup_tiers_before = None;
        frame.retention_before = None;
        frame.flush_interval_before = None;
        frame
    }

    /// Drop every buffered point. Buffers hold what the open transaction
    /// has written and not yet stored, so this is what a rollback does to
    /// them; the rows the transaction did store are the host's to undo.
    fn clear_buffers(&self) {
        self.partitions.clear();
        self.partitions.shrink_to_fit();
        self.flush_queue_lock().clear();
        self.buffer_memory.store(0, Ordering::Relaxed);
    }

    /// Whether any point is buffered: written in the open transaction and
    /// not yet stored.
    pub fn has_buffered_points(&self) -> bool {
        self.buffer_memory.load(Ordering::Relaxed) != 0
    }

    fn rollback_txn_frame(&self, frame: &mut TxnFrame) {
        self.chunks_changed();
        // Rollup chunks a settled tier counted on may be going with it.
        self.rollup_unsettle();
        // Whatever was planned was planned from rows that may be going:
        // plan again from what is left. Row ids are reused, so a plan kept
        // across a rollback can name a row that is by then another chunk.
        *self.compaction_plan_lock() = None;
        *self.rollup_merge_plan_lock() = RollupMergePlan::default();
        self.rollup_cycle_series_lock().clear();
        self.rollup_cycle_high_water
            .store(i64::MIN, Ordering::Relaxed);
        self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
        self.retention_floor.store(i64::MIN, Ordering::Relaxed);

        if let Some(tiers) = frame.rollup_tiers_before.take() {
            *self
                .rollup_tiers
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = tiers;
        }
        if let Some(retention) = frame.retention_before.take() {
            self.set_retention(Some(retention));
        }
        if let Some(ms) = frame.flush_interval_before.take() {
            self.flush_interval_ms.store(ms, Ordering::Relaxed);
        }

        // SQLite's rollback restored the catalog rows and the label index;
        // only the cache may hold ids that no longer exist.
        if std::mem::take(&mut frame.series_changed) {
            self.identities.clear();
        }
    }

    fn merge_txn_frame(parent: &mut TxnFrame, child: &mut TxnFrame) {
        if parent.rollup_tiers_before.is_none() {
            parent.rollup_tiers_before = child.rollup_tiers_before.take();
        }
        if parent.retention_before.is_none() {
            parent.retention_before = child.retention_before.take();
        }
        if parent.flush_interval_before.is_none() {
            parent.flush_interval_before = child.flush_interval_before.take();
        }
        parent.series_changed |= std::mem::take(&mut child.series_changed);
    }

    /// Raise `raw_ts_upper_bound` to `ts`. A load first: the bound moves
    /// once per newer timestamp, not once per point.
    #[inline]
    fn raise_raw_ts_upper_bound(&self, ts: i64) {
        if ts > self.raw_ts_upper_bound.load(Ordering::Relaxed) {
            self.raw_ts_upper_bound.fetch_max(ts, Ordering::Relaxed);
        }
    }

    /// Chunks were written: account for them. The rows the store just
    /// wrote are the index entries, so there is nothing to insert.
    fn index_insert_new(&self, items: Vec<(PartitionKey, ChunkMeta)>) {
        if items.is_empty() {
            return;
        }
        // A sample no newer than what a rollup tier is settled to gives
        // that tier work again. Samples normally arrive newer than that.
        let settled_to = self.rollup_settled_max.load(Ordering::Relaxed);
        if settled_to != i64::MIN && items.iter().any(|(_, meta)| meta.min_ts <= settled_to) {
            self.rollup_unsettle();
        }
        for (_, meta) in &items {
            self.raise_raw_ts_upper_bound(meta.max_ts);
            self.next_chunk_seq();
        }
        // A sweep under way has read some series already: the ones given a
        // chunk it could act on are looked at again before it ends. Chunks
        // normally arrive newer than a sweep's cutoff, and are the next
        // sweep's.
        if let Some(plan) = self.compaction_plan_lock().as_mut() {
            if plan.active() {
                plan.touched.extend(
                    items
                        .iter()
                        .filter(|(_, meta)| meta.max_ts < plan.cutoff_ts)
                        .map(|(key, _)| key.series_id),
                );
            }
        }
        self.chunks_moved(
            items
                .iter()
                .map(|(_, meta)| (meta.min_ts, meta.max_ts, u64::from(meta.point_count))),
            0,
            0,
        );
    }

    /// An engine over the in-memory store kept under `name` (see
    /// [`crate::store::MemStore::named`]): for tests and tools that want an engine and no
    /// database. Opening the same name again reads what was written to it.
    pub fn in_memory(
        name: impl AsRef<std::path::Path>,
        flush_threshold: usize,
        min_flush_size: usize,
        compression_level: usize,
        memory_budget: usize,
        defer_compression: bool,
    ) -> EngineResult<Self> {
        Self::with_store(
            Box::new(crate::store::MemStore::named(name.as_ref())),
            flush_threshold,
            min_flush_size,
            compression_level,
            memory_budget,
            defer_compression,
        )
    }

    /// Construct over a store. Nothing is loaded from it: opening costs a
    /// few index probes whatever the table holds, unless this is the
    /// first open by this version, which builds the indexes.
    pub fn with_store(
        store: Box<dyn ChunkStore>,
        flush_threshold: usize,
        min_flush_size: usize,
        compression_level: usize,
        memory_budget: usize,
        defer_compression: bool,
    ) -> EngineResult<Self> {
        // Read before anything else is: a commit landing after this and
        // before the engine exists is then seen as a change by the first
        // refresh, where read later it would be taken for already seen.
        let primed_gen = store
            .catalog_generation()
            .map_err(|err| format!("failed to prime catalog generation: {err}"))?;

        // The store's indexes are the only index there is: the label index
        // over the series catalog, and the indexes over raw and rollup
        // chunk rows. A table from before they existed, or one an older
        // version left without them, gets them on the first open that can
        // write. A connection that cannot write cannot read such a table
        // until one that can has opened it.
        let labels_current = |store: &dyn ChunkStore| store.label_index_current().unwrap_or(false);
        let indexed = (labels_current(store.as_ref())
            || (store.ensure_label_index().is_ok() && labels_current(store.as_ref())))
            && {
                let _ = store.ensure_chunk_index(true);
                store.has_chunk_index()
            };
        if !indexed {
            return Err(
                "this table's indexes have not been built by this version yet: open it once with a connection that can write"
                    .to_string(),
            );
        }
        let budget = store
            .series_index_budget()
            .map_err(|err| format!("failed to read index_cache: {err}"))?
            .unwrap_or(u64::MAX);

        // The catalog must name the series of every chunk. One that does
        // not is a table whose series still live in the registry blob of
        // the first versions: bring those rows over, or refuse to open,
        // and never adopt chunks whose series cannot be named.
        let cataloged = |store: &dyn ChunkStore| {
            store
                .chunk_series_cataloged()
                .map_err(|err| format!("failed to check chunk series: {err}"))
        };
        let series_total = store
            .series_total()
            .map_err(|err| format!("failed to count series catalog: {err}"))?;
        if series_total == 0 || !cataloged(store.as_ref())? {
            if let Some(bytes) = store
                .load_registry()
                .map_err(|err| format!("failed to load legacy series registry: {err}"))?
            {
                let legacy_rows = legacy_registry_rows(&bytes)
                    .map_err(|err| format!("legacy series registry is corrupt: {err}"))?;
                if !legacy_rows.is_empty() {
                    store.migrate_series(&legacy_rows).map_err(|err| {
                        format!("failed to migrate legacy series registry: {err}")
                    })?;
                    store
                        .ensure_label_index()
                        .map_err(|err| format!("failed to index the series catalog: {err}"))?;
                    let ids: Vec<i64> = legacy_rows.iter().map(|row| row.id).collect();
                    let migrated = store.series_by_ids(&ids).map_err(|err| {
                        format!("failed to reload migrated series catalog: {err}")
                    })?;
                    let migrated: HashMap<i64, &StoredSeries> =
                        migrated.iter().map(|row| (row.id, row)).collect();
                    for row in &legacy_rows {
                        if !migrated.get(&row.id).is_some_and(|found| {
                            found.name == row.name && found.labels == row.labels
                        }) {
                            return Err(format!(
                                "legacy series {} did not migrate with its original id",
                                row.id
                            ));
                        }
                    }
                }
            }
            if !cataloged(store.as_ref())? {
                return Err(
                    "the series catalog does not identify every persisted chunk and no legacy registry is available"
                        .to_string(),
                );
            }
        }
        let engine = Engine {
            store,
            transition: Mutex::new(()),
            flush_threshold,
            min_flush_size,
            compression_level,
            memory_budget,
            defer_compression,
            partitions: DashMap::new(),
            released_writes: DashMap::new(),
            started_at: Instant::now(),
            flush_interval_ms: AtomicU64::new(0),
            self_compaction_more: AtomicBool::new(false),
            self_maintenance_errors: AtomicU64::new(0),
            self_compacted_at_ms: AtomicU64::new(0),
            chunk_seq: AtomicU64::new(0),
            flush_queue: Mutex::new(Vec::new()),
            buffer_memory: AtomicUsize::new(0),
            cold_flush_running: AtomicBool::new(false),
            compaction_running: AtomicBool::new(false),
            compaction_plan: Mutex::new(None),
            compaction_plans: AtomicU64::new(0),
            rollup_cycle_series: Mutex::new(Vec::new()),
            rollup_cycle_high_water: AtomicI64::new(i64::MIN),
            compaction_raw_steps: AtomicU64::new(0),
            compaction_raw_chunks: AtomicU64::new(0),
            compaction_raw_points: AtomicU64::new(0),
            compaction_raw_input_bytes: AtomicU64::new(0),
            compaction_raw_output_bytes: AtomicU64::new(0),
            compaction_raw_total_ns: AtomicU64::new(0),
            compaction_merge_steps: AtomicU64::new(0),
            compaction_merge_chunks: AtomicU64::new(0),
            compaction_merge_points: AtomicU64::new(0),
            compaction_merge_input_bytes: AtomicU64::new(0),
            compaction_merge_output_bytes: AtomicU64::new(0),
            compaction_merge_total_ns: AtomicU64::new(0),
            retention_series_removed: AtomicU64::new(0),
            rollup_merge_chunks_removed: AtomicU64::new(0),
            rollup_merge_chunks_written: AtomicU64::new(0),
            identities: ResolveCache::new(budget),
            series_touched: AtomicBool::new(false),
            chunk_totals: Mutex::new(None),
            rollup_chunk_totals: Mutex::new(None),
            published_totals: Mutex::new(None),
            rollup_settled: Mutex::new(HashMap::new()),
            rollup_settled_max: AtomicI64::new(i64::MIN),
            rollup_tier_started: Mutex::new(None),
            prometheus_ingest_batches: AtomicU64::new(0),
            prometheus_ingest_points: AtomicU64::new(0),
            prometheus_ingest_errors: AtomicU64::new(0),
            prometheus_ingest_total_ns: AtomicU64::new(0),
            raw_batch_query_count: AtomicU64::new(0),
            raw_batch_query_total_ns: AtomicU64::new(0),
            raw_batch_query_series_considered: AtomicU64::new(0),
            raw_batch_query_candidate_chunks: AtomicU64::new(0),
            raw_batch_query_payload_bytes_read: AtomicU64::new(0),
            raw_batch_query_decoded_points: AtomicU64::new(0),
            raw_batch_query_buffered_points_considered: AtomicU64::new(0),
            raw_batch_query_returned_points: AtomicU64::new(0),
            window_batch_query_count: AtomicU64::new(0),
            window_batch_query_total_ns: AtomicU64::new(0),
            window_batch_query_series_considered: AtomicU64::new(0),
            window_batch_query_candidate_chunks: AtomicU64::new(0),
            window_batch_query_payload_bytes_read: AtomicU64::new(0),
            window_batch_query_decoded_points: AtomicU64::new(0),
            window_batch_query_buffered_points_considered: AtomicU64::new(0),
            window_batch_query_returned_points: AtomicU64::new(0),
            txn_active: AtomicBool::new(false),
            txn: Mutex::new(TxnJournal::default()),
            catalog_gen: Mutex::new(primed_gen),
            rollup_tiers: Mutex::new(Vec::new()),
            rollup_maintenance_cursor: AtomicUsize::new(0),
            rollup_cycle_done_sweep: AtomicU64::new(0),
            rollup_merge_plan: Mutex::new(RollupMergePlan::default()),
            rollup_merge_due: AtomicBool::new(true),
            rollup_frontier: Mutex::new(HashMap::new()),
            retention_native: AtomicI64::new(0),
            retention_floor: AtomicI64::new(i64::MIN),
            raw_ts_upper_bound: AtomicI64::new(i64::MIN),
        };
        // Nothing is loaded, and nothing is read: the newest timestamp is
        // an aggregate over every raw chunk row, and opening a table should
        // not cost a scan of it. The retention guard that reads
        // `raw_ts_upper_bound` only trusts it once a retention pass has set
        // its floor, and that pass reads the high water first
        // (`raw_high_water`), which raises the bound.
        Ok(engine)
    }

    // ── Series resolution ────────────────────────────────────────────

    /// The cache, then the store, whose single-series path is safe under
    /// the journal lock (single-row statements only). A created id is
    /// journaled so a rollback clears the cache that may hold it.
    fn resolve_series(&self, metric_name: &str, labels: &Labels) -> EngineResult<i64> {
        let cache = &self.identities;
        let key = identity_key_of(metric_name, labels);
        if let Some(id) = cache.get(key) {
            return Ok(id);
        }
        let mut journal = self.txn_guard();
        let label_pairs: Vec<(String, String)> = labels
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let resolved = self
            .store
            .resolve_series(metric_name, &label_pairs)
            .map_err(|err| format!("failed to resolve series {metric_name:?}: {err}"))?;
        if resolved.created {
            if let Some(journal) = journal.as_deref_mut() {
                journal.series_changed = true;
            }
            self.series_changed();
        }
        cache.admit(key, resolved.id);
        Ok(resolved.id)
    }

    /// Batch resolution for Tier 2 ingest: cache hits, then ONE bulk store
    /// call for the distinct misses instead of a statement pair per
    /// series, then journal and admit. Semantics per entry are those of
    /// `resolve_series`.
    ///
    /// LOCK HAZARD: the bulk store call runs multi-row SQL, and multi-row
    /// DML makes SQLite open a statement journal, which fires xSavepoint
    /// on every vtab in the transaction — re-entrantly, into THIS engine's
    /// txn_savepoint, which takes the journal mutex. So no engine lock may
    /// be held across the store call.
    pub fn resolve_series_batch(&self, entries: &[(String, Labels)]) -> EngineResult<Vec<i64>> {
        let cache = &self.identities;
        let mut out = vec![0i64; entries.len()];
        let mut first_slot: HashMap<u128, usize> = HashMap::new();
        let mut unique: Vec<(usize, u128)> = Vec::new();
        let mut pending: Vec<(usize, usize)> = Vec::new();
        for (idx, (metric_name, labels)) in entries.iter().enumerate() {
            let key = identity_key_of(metric_name, labels);
            if let Some(id) = cache.get(key) {
                out[idx] = id;
                continue;
            }
            let slot = *first_slot.entry(key).or_insert_with(|| {
                unique.push((idx, key));
                unique.len() - 1
            });
            pending.push((idx, slot));
        }
        if unique.is_empty() {
            return Ok(out);
        }
        let requests: Vec<(&str, Vec<(String, String)>)> = unique
            .iter()
            .map(|&(idx, _)| {
                let (name, labels) = &entries[idx];
                (
                    name.as_str(),
                    labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                )
            })
            .collect();
        // NO engine locks held here.
        let resolved = self
            .store
            .resolve_series_bulk(&requests)
            .map_err(|err| format!("failed to bulk-resolve series: {err}"))?;
        if resolved.len() != unique.len() {
            return Err(format!(
                "bulk series resolution returned {} of {} entries",
                resolved.len(),
                unique.len()
            ));
        }
        {
            let mut journal = self.txn_guard();
            for (res, &(_, key)) in resolved.iter().zip(&unique) {
                if res.created {
                    if let Some(journal) = journal.as_deref_mut() {
                        journal.series_changed = true;
                    }
                }
                cache.admit(key, res.id);
            }
        }
        if resolved.iter().any(|res| res.created) {
            self.series_changed();
        }
        for (idx, slot) in pending {
            out[idx] = resolved[slot].id;
        }
        Ok(out)
    }

    // ── Write path ───────────────────────────────────────────────────

    #[inline]
    pub fn write_point(&self, series_id: i64, ts: i64, val: f64) {
        self.write_point_at(series_id, ts, val, Instant::now());
    }

    /// write_point with the wall-clock stamp hoisted out so batch ingest
    /// reads the clock once per statement instead of once per point.
    /// last_write feeds an IDLE-SECONDS heuristic, so statement
    /// granularity is far more precision than it needs. Measured effect
    /// is small (~2% of Tier 2 — the commpage clock read pipelines well;
    /// a sampling profiler wildly over-attributes it), but it is free.
    #[inline]
    fn write_point_at(&self, series_id: i64, ts: i64, val: f64, now: Instant) {
        let key = PartitionKey { series_id };
        let should_queue_flush;
        let mem_delta: isize;

        {
            let mut entry = self
                .partitions
                .entry(key)
                .or_insert_with(PartitionBuffer::new);
            let buf = entry.value_mut();
            let old_cap = buf.memory_bytes();
            self.raise_raw_ts_upper_bound(ts);
            buf.timestamps.push(ts);
            buf.values.push(val);
            buf.last_write = self.seconds_since_start(now);
            let new_cap = buf.memory_bytes();
            mem_delta = (new_cap as isize) - (old_cap as isize);
            should_queue_flush =
                buf.timestamps.len() >= self.flush_threshold && !buf.queued_for_flush;
            if should_queue_flush {
                buf.queued_for_flush = true;
            }
        }

        if mem_delta > 0 {
            self.buffer_memory
                .fetch_add(mem_delta as usize, Ordering::Relaxed);
        } else if mem_delta < 0 {
            self.buffer_memory
                .fetch_sub((-mem_delta) as usize, Ordering::Relaxed);
        }

        if should_queue_flush {
            self.flush_queue_lock().push(key);
        }
    }

    /// Resolve a series by name and labels: a cache lookup in the steady
    /// state, the store otherwise.
    #[inline]
    pub fn resolve_cached(
        &self,
        metric: &str,
        labels: &HashMap<String, String>,
    ) -> EngineResult<i64> {
        let labels_bt: Labels = labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        self.resolve_series(metric, &labels_bt)
    }

    /// Write a batch of labeled entries. Resolves series internally.
    /// Uses persistent hash cache — steady-state scraping is pure cache hits.
    pub fn write_batch_labeled(
        &self,
        entries: Vec<(String, HashMap<String, String>, i64, f64)>,
    ) -> EngineResult<()> {
        let now = Instant::now();
        for (metric, labels_hm, ts, val) in entries {
            let series_id = self.resolve_cached(&metric, &labels_hm)?;
            self.write_point_at(series_id, ts, val, now);
        }
        Ok(())
    }

    /// Bulk append of pre-grouped points: `series_ids[d]` owns
    /// `timestamps[starts[d]..starts[d + 1]]` and the same range of
    /// `values`. One partition lookup, one reserve+extend, and one memory
    /// update per series instead of per point — batch blobs name ~1k
    /// series per 100k points, so this is ~100x fewer map ops than
    /// point-at-a-time writes. Threshold queueing keeps the exact
    /// `write_point_at` semantics (queued once per series).
    pub fn write_batch_partitioned(
        &self,
        series_ids: &[i64],
        starts: &[usize],
        timestamps: &[i64],
        values: &[f64],
    ) -> EngineResult<()> {
        if starts.len() != series_ids.len() + 1 {
            return Err(format!(
                "partitioned batch: {} starts for {} series",
                starts.len(),
                series_ids.len()
            ));
        }
        if timestamps.len() != values.len()
            || starts.last() != Some(&timestamps.len())
            || starts.first() != Some(&0)
        {
            return Err("partitioned batch: starts do not cover the columns".into());
        }
        let now = Instant::now();
        for (d, series_id) in series_ids.iter().enumerate() {
            let (a, b) = (starts[d], starts[d + 1]);
            if a == b {
                continue;
            }
            let key = PartitionKey {
                series_id: *series_id,
            };
            let mut entry = self
                .partitions
                .entry(key)
                .or_insert_with(PartitionBuffer::new);
            let buf = entry.value_mut();
            let old_cap = buf.memory_bytes();
            if let Some(&newest) = timestamps[a..b].iter().max() {
                self.raise_raw_ts_upper_bound(newest);
            }
            buf.timestamps.extend_from_slice(&timestamps[a..b]);
            buf.values.extend_from_slice(&values[a..b]);
            buf.last_write = self.seconds_since_start(now);
            let new_cap = buf.memory_bytes();
            let mem_delta = (new_cap as isize) - (old_cap as isize);
            let should_queue_flush =
                buf.timestamps.len() >= self.flush_threshold && !buf.queued_for_flush;
            if should_queue_flush {
                buf.queued_for_flush = true;
            }
            drop(entry);
            if mem_delta > 0 {
                self.buffer_memory
                    .fetch_add(mem_delta as usize, Ordering::Relaxed);
            } else if mem_delta < 0 {
                self.buffer_memory
                    .fetch_sub((-mem_delta) as usize, Ordering::Relaxed);
            }
            if should_queue_flush {
                self.flush_queue_lock().push(key);
            }
        }
        Ok(())
    }

    /// Binary batch: [series_id: i64, ts: i64, val: f64] = 24 bytes per entry.
    /// Use after pre-resolving series IDs.
    pub fn write_batch_raw(&self, data: &[u8]) -> EngineResult<()> {
        const ENTRY_SIZE: usize = 24;
        if !data.len().is_multiple_of(ENTRY_SIZE) {
            return Err(format!(
                "raw batch length {} is not a multiple of {}",
                data.len(),
                ENTRY_SIZE
            ));
        }
        let count = data.len() / ENTRY_SIZE;
        let now = Instant::now();
        for i in 0..count {
            let o = i * ENTRY_SIZE;
            let series_id = i64::from_ne_bytes(data[o..o + 8].try_into().unwrap());
            let ts = i64::from_ne_bytes(data[o + 8..o + 16].try_into().unwrap());
            let val = f64::from_ne_bytes(data[o + 16..o + 24].try_into().unwrap());
            self.write_point_at(series_id, ts, val, now);
        }
        Ok(())
    }

    /// Fused ingest: Prometheus text → resolve → buffer in one pass.
    /// No BEAM terms are built per sample; on the steady-state cache-hit
    /// path no allocations happen per sample either. `default_ts` (epoch
    /// seconds) is used for samples without a timestamp; millisecond
    /// timestamps are normalized to seconds, matching the scraper.
    /// Returns (samples_written, parse_errors).
    pub fn ingest_prometheus(&self, body: &[u8], default_ts: i64) -> EngineResult<(usize, usize)> {
        let started = Instant::now();
        let mut sorted: Vec<(&str, &str)> = Vec::with_capacity(16);
        let mut failure: EngineResult<()> = Ok(());
        let now = Instant::now();

        let (count, errors) =
            crate::prom_text::parse_prom_body_visit(body, |name, labels, value, ts| {
                if failure.is_err() {
                    return;
                }

                let ts = if ts == 0 {
                    default_ts
                } else if ts > 1_000_000_000_000 {
                    ts / 1000
                } else {
                    ts
                };

                match self.resolve_entry(name, labels, &mut sorted) {
                    Ok(series_id) => self.write_point_at(series_id, ts, value, now),
                    Err(e) => failure = Err(e),
                }
            });

        self.prometheus_ingest_batches
            .fetch_add(1, Ordering::Relaxed);
        self.prometheus_ingest_points
            .fetch_add(count as u64, Ordering::Relaxed);
        self.prometheus_ingest_errors
            .fetch_add(errors as u64, Ordering::Relaxed);
        self.prometheus_ingest_total_ns.fetch_add(
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        failure?;
        Ok((count, errors))
    }

    /// Resolve one parsed sample to a series_id. Cache hits touch only
    /// borrowed data; UTF-8 validation (not conversion) keeps hashing
    /// identical to the String-based path so both share resolve_cache.
    fn resolve_entry<'a>(
        &self,
        name: &'a [u8],
        labels: &[(&'a [u8], &'a [u8])],
        sorted: &mut Vec<(&'a str, &'a str)>,
    ) -> EngineResult<i64> {
        if name.contains(&b'\\')
            || labels
                .iter()
                .any(|(key, value)| key.contains(&b'\\') || value.contains(&b'\\'))
        {
            return self.resolve_escaped(name, labels);
        }
        let Some(metric) = std::str::from_utf8(name).ok() else {
            return self.resolve_lossy(name, labels);
        };

        sorted.clear();
        for &(k, v) in labels {
            match (std::str::from_utf8(k), std::str::from_utf8(v)) {
                (Ok(k), Ok(v)) => sorted.push((k, v)),
                _ => return self.resolve_lossy(name, labels),
            }
        }

        // Sort by key (stable) and keep the LAST occurrence of duplicate
        // keys, matching HashMap/BTreeMap insert semantics downstream.
        sorted.sort_by_key(|&(k, _)| k);
        let mut w = 0;
        for i in 0..sorted.len() {
            if i + 1 < sorted.len() && sorted[i + 1].0 == sorted[i].0 {
                continue;
            }
            sorted[w] = sorted[i];
            w += 1;
        }
        sorted.truncate(w);

        // Allocation-free on a hit.
        if let Some(id) = self.identities.get(identity_key(metric, sorted)) {
            return Ok(id);
        }
        let labels_bt: Labels = sorted
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect();
        self.resolve_series(metric, &labels_bt)
    }

    /// Prometheus exposition escapes newline, quote, and backslash bytes in
    /// quoted metric names, label names, and label values. Keep the
    /// allocation-free borrowed fast path for overwhelmingly common
    /// unescaped identities, and materialize only samples that contain an
    /// escape.
    fn resolve_escaped(&self, name: &[u8], labels: &[(&[u8], &[u8])]) -> EngineResult<i64> {
        let metric_storage = name
            .contains(&b'\\')
            .then(|| crate::prom_text::unescape_prom_label_value(name));
        let metric = String::from_utf8_lossy(metric_storage.as_deref().unwrap_or(name));
        let labels: HashMap<String, String> = labels
            .iter()
            .map(|&(raw_key, raw_value)| {
                let key_storage = raw_key
                    .contains(&b'\\')
                    .then(|| crate::prom_text::unescape_prom_label_value(raw_key));
                let value_storage = raw_value
                    .contains(&b'\\')
                    .then(|| crate::prom_text::unescape_prom_label_value(raw_value));
                (
                    String::from_utf8_lossy(key_storage.as_deref().unwrap_or(raw_key)).into_owned(),
                    String::from_utf8_lossy(value_storage.as_deref().unwrap_or(raw_value))
                        .into_owned(),
                )
            })
            .collect();
        self.resolve_cached(&metric, &labels)
    }

    /// Rare fallback for invalid UTF-8 in names/labels: resolve with lossy
    /// conversion.
    fn resolve_lossy(&self, name: &[u8], labels: &[(&[u8], &[u8])]) -> EngineResult<i64> {
        let metric = String::from_utf8_lossy(name);
        let labels_bt: Labels = labels
            .iter()
            .map(|&(k, v)| {
                (
                    String::from_utf8_lossy(k).into_owned(),
                    String::from_utf8_lossy(v).into_owned(),
                )
            })
            .collect();
        self.resolve_series(&metric, &labels_bt)
    }

    // ── Flush ────────────────────────────────────────────────────────

    pub fn flush_pending(&self) -> EngineResult<usize> {
        let count = self.flush_pending_inner()?;
        if count > 0 {
            self.apply_retention()?;
        }
        Ok(count)
    }

    fn flush_pending_inner(&self) -> EngineResult<usize> {
        let _transition = self.transition_write();
        let keys: Vec<PartitionKey> = {
            let mut queue = self.flush_queue_lock();
            std::mem::take(&mut *queue)
        };
        // The virtual-table ingest paths call this after every statement so
        // the advertised threshold is self-driving for direct SQLite users.
        // Keep the overwhelmingly common below-threshold path free of store
        // writes.
        if keys.is_empty() {
            return Ok(0);
        }
        let mut count = 0;
        // Drain every eligible partition first, then persist once: one
        // store round-trip (one borrow, one stats adjust, one generation
        // bump) and one index insert instead of one per partition. Spans
        // and logs flushes already persist this way; host-transaction
        // atomicity is unchanged (rollback still covers every row).
        let mut batch = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some((timestamps, values)) =
                self.drain_partition_if(&key, |buf| buf.timestamps.len() >= self.min_flush_size)
            {
                batch.extend(self.compress_partition(&key, &timestamps, &values)?);
                count += 1;
            } else {
                self.clear_flush_queued(&key);
            }
        }
        if !batch.is_empty() {
            let indexed = self.put_chunk_batch(&batch)?;
            self.index_insert_new(indexed);
        }
        Ok(count)
    }

    #[allow(dead_code)]
    fn flush_partition_individual(&self, key: &PartitionKey) -> EngineResult<()> {
        let _transition = self.transition_write();
        if let Some((timestamps, values)) =
            self.drain_partition_if(key, |buf| !buf.timestamps.is_empty())
        {
            for cp in self.compress_partition(key, &timestamps, &values)? {
                let meta = self.put_single_chunk(&cp)?;
                self.index_insert_new(vec![(*key, meta)]);
            }
        }
        Ok(())
    }

    /// Backend cache maintenance (fs: drop expired file-cache entries —
    /// the read path only evicts entries it happens to touch after
    /// expiry, so a file read once and never again would stay resident
    /// forever without this periodic sweep).
    pub fn sweep_file_cache(&self) {
        self.store.sweep_cache();
    }

    pub fn flush_cold(&self, max_idle_secs: u64) -> EngineResult<(usize, usize, usize)> {
        if self
            .cold_flush_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Ok((0, 0, 0));
        }

        let _guard = ColdFlushGuard {
            flag: &self.cold_flush_running,
        };

        // Piggyback on the periodic cold-flush timer to bound cache memory.
        self.sweep_file_cache();

        // In raw-first mode, the same timer drives compaction of raw and
        // undersized chunks into large pco chunks. Recent chunks are
        // excluded: dashboards query recent windows, and small chunks
        // keep those narrow reads cheap (no whole-chunk decompression).
        if self.defer_compression {
            let cutoff = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
                - COMPACT_MIN_AGE_SECS;
            self.compact_partitions(cutoff)?;
        }

        let _transition = self.transition_write();
        let now = Instant::now();
        let cold_keys: Vec<PartitionKey> = self
            .partitions
            .iter()
            .filter(|e| self.idle_secs(e.value(), now) >= max_idle_secs)
            .map(|e| *e.key())
            .collect();

        let mut compressed: Vec<EncodedChunk> = Vec::new();
        let mut evicted = 0;

        for key in &cold_keys {
            if let Some((timestamps, values)) = self.drain_partition_if(key, |buf| {
                self.idle_secs(buf, now) >= max_idle_secs && !buf.timestamps.is_empty()
            }) {
                compressed.extend(self.compress_partition(key, &timestamps, &values)?);
                evicted += 1;
            }
        }

        if compressed.is_empty() {
            return Ok((0, evicted, 0));
        }

        let flushed = compressed.len();
        let mut files_written = 0;
        for batch in compressed.chunks(1000) {
            let metas = self.put_chunk_batch(batch)?;
            self.index_insert_new(metas);
            files_written += 1;
        }

        Ok((flushed, evicted, files_written))
    }

    /// Milliseconds since the engine started, never 0.
    fn millis_since_start(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.started_at).as_millis())
            .unwrap_or(u64::MAX - 1)
            + 1
    }

    /// Configure how often the table compacts for itself (`None`: never,
    /// the host does). Idempotent; called at every connect with the
    /// table's `flush_interval` setting, which once also said how long a
    /// committed point might wait in memory. Points are stored when their
    /// transaction commits now, so what is left of it is the pace of the
    /// table's own maintenance.
    /// [`Self::set_flush_interval`] inside the host's transaction: a
    /// rollback (outer or to a savepoint) puts the previous interval back,
    /// as it puts back the `_meta` row that records it (#166).
    pub fn set_flush_interval_transactional(&self, interval: Option<Duration>) {
        let mut journal = self.txn_guard();
        if let Some(journal) = journal.as_deref_mut() {
            let before = self.flush_interval_ms.load(Ordering::Relaxed);
            journal.flush_interval_before.get_or_insert(before);
        }
        self.set_flush_interval(interval);
    }

    pub fn set_flush_interval(&self, interval: Option<Duration>) {
        let ms = interval.map_or(0, |interval| {
            u64::try_from(interval.as_millis())
                .unwrap_or(u64::MAX)
                .max(1)
        });
        self.flush_interval_ms.store(ms, Ordering::Relaxed);
    }

    /// Whether the table should take a compaction step for itself now:
    /// one it began has work left, or it maintains itself and has not
    /// begun one for its interval. A table has no clock of its own: this
    /// is asked as a transaction commits. A host that maintains the table
    /// (`flush_interval` off) is never compacted behind its back.
    pub fn self_compaction_due(&self) -> bool {
        if self.self_compaction_more.load(Ordering::Relaxed) {
            return true;
        }
        let every = self.flush_interval_ms.load(Ordering::Relaxed);
        if every == 0 {
            return false;
        }
        let now = self.millis_since_start(Instant::now());
        let last = self.self_compacted_at_ms.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < every {
            return false;
        }
        self.self_compacted_at_ms.store(now, Ordering::Relaxed);
        true
    }

    /// Record whether a compaction step the table took for itself left
    /// work for the next.
    pub fn self_compaction_stepped(&self, more: bool) {
        self.self_compaction_more.store(more, Ordering::Relaxed);
    }

    /// Record a self-maintenance step that failed. The table does not try
    /// again until its next interval: a step that keeps failing (an
    /// unreadable chunk) must not be retried, and fail, at every commit.
    pub fn self_compaction_failed(&self) {
        self.self_compaction_more.store(false, Ordering::Relaxed);
        let now = self.millis_since_start(Instant::now()).max(1);
        self.self_compacted_at_ms.store(now, Ordering::Relaxed);
        self.self_maintenance_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn flush_by_memory(&self) -> EngineResult<usize> {
        if self.buffer_memory.load(Ordering::Relaxed) <= self.memory_budget {
            return Ok(0);
        }
        let _transition = self.transition_write();
        let current = self.buffer_memory.load(Ordering::Relaxed);
        if current <= self.memory_budget {
            return Ok(0);
        }

        let mut sizes: Vec<(PartitionKey, usize)> = self
            .partitions
            .iter()
            .map(|e| (*e.key(), e.value().timestamps.len()))
            .collect();
        sizes.sort_by_key(|entry| std::cmp::Reverse(entry.1));

        let mut freed = 0usize;
        let overage = current - self.memory_budget;
        let mut compressed: Vec<EncodedChunk> = Vec::new();

        for (key, _) in sizes {
            if freed >= overage {
                break;
            }
            if let Some((timestamps, values)) =
                self.drain_partition_if(&key, |buf| !buf.timestamps.is_empty())
            {
                freed += partition_vec_memory(&timestamps, &values);
                compressed.extend(self.compress_partition(&key, &timestamps, &values)?);
            }
        }

        let count = compressed.len();
        if !compressed.is_empty() {
            for batch in compressed.chunks(BATCH_CHUNK_SIZE) {
                let metas = self.put_chunk_batch(batch)?;
                self.index_insert_new(metas);
            }
        }
        Ok(count)
    }

    pub fn flush_all(&self) -> EngineResult<()> {
        self.flush_all_inner()?;
        self.apply_retention()?;
        Ok(())
    }

    fn flush_all_inner(&self) -> EngineResult<()> {
        let _transition = self.transition_write();
        // buffer_memory counts every buffered point (by length, at every
        // append, drain, truncate, and restore), so zero means every buffer
        // is empty: a timed flush between scrapes need not walk a partition
        // per series to find that out (#125).
        if self.buffer_memory.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let keys: Vec<(PartitionKey, usize)> = self
            .partitions
            .iter()
            .filter(|e| !e.value().timestamps.is_empty())
            .map(|e| (*e.key(), e.value().timestamps.len()))
            .collect();
        // Persist in series order. Rows land in insertion order, and a
        // compaction step takes its raw groups in series order, so a step
        // then deletes neighbouring rows from a few pages instead of one
        // row from each of hundreds — at 550k series per flush that was
        // most of the bytes a sweep wrote (#124).
        let mut keys = keys;
        keys.sort_unstable_by_key(|(key, _)| key.series_id);
        let rows = self.store.chunks_are_rows();

        let mut small_compressed: Vec<EncodedChunk> = Vec::new();
        let mut new_individual: Vec<(PartitionKey, ChunkMeta)> = Vec::new();

        for (key, len) in keys {
            if let Some((timestamps, values)) =
                self.drain_partition_if(&key, |buf| !buf.timestamps.is_empty())
            {
                for cp in self.compress_partition(&key, &timestamps, &values)? {
                    // A store whose chunks are rows gains nothing from a
                    // call per partition, and pays a stats update and
                    // generation bump for each: batch them all.
                    if !rows && len >= self.min_flush_size {
                        new_individual.push((key, self.put_single_chunk(&cp)?));
                    } else {
                        small_compressed.push(cp);
                    }
                }
            }
        }

        let mut all_metas = new_individual;
        for batch in small_compressed.chunks(BATCH_CHUNK_SIZE) {
            all_metas.extend(self.put_chunk_batch(batch)?);
        }
        self.index_insert_new(all_metas);
        // Every buffer has drained and been released; the map that held
        // them would otherwise keep the capacity of its fullest moment
        // (about 190 bytes a series written). Refilling it costs nothing
        // measurable against a cycle's ingest.
        if self.partitions.is_empty() {
            self.partitions.shrink_to_fit();
        }
        Ok(())
    }

    pub fn shutdown(&self) -> EngineResult<()> {
        self.flush_all()
    }

    // ── Compression ──────────────────────────────────────────────────

    fn compress_partition(
        &self,
        key: &PartitionKey,
        timestamps: &[i64],
        values: &[f64],
    ) -> EngineResult<Vec<EncodedChunk>> {
        let encoding = if self.defer_compression {
            ENC_RAW
        } else {
            ENC_PCO_V2
        };
        if timestamps.len() <= timeless_codec::MAX_BLOCK_ENTRIES {
            return Ok(vec![self.encode_partition(
                key,
                timestamps,
                values,
                encoding,
                self.compression_level,
            )?]);
        }
        // A chunk the read path accepts holds at most MAX_BLOCK_ENTRIES
        // points; one partition larger than that was written whole and
        // could never be read back (#180). Sort and dedupe first, then
        // split, so the pieces do not overlap.
        let mut points: Vec<(i64, f64)> = timestamps
            .iter()
            .copied()
            .zip(values.iter().copied())
            .collect();
        Self::sort_and_dedupe_last_write(&mut points);
        points
            .chunks(timeless_codec::MAX_BLOCK_ENTRIES)
            .map(|slice| {
                let (ts, vals): (Vec<i64>, Vec<f64>) = slice.iter().copied().unzip();
                self.encode_partition(key, &ts, &vals, encoding, self.compression_level)
            })
            .collect()
    }

    /// Fold values into (min, max, sum) with explicit NaN semantics:
    /// min/max ignore NaN (IEEE minNum behavior, matching the
    /// `f64::min`/`f64::max` folds in the rollup kernel), while sum
    /// propagates it (IEEE addition, matching PromQL). A chunk holding
    /// `[1.0, NaN]` therefore reports `min = 1.0, sum = NaN` — pinned
    /// by unit tests, relied upon by `ChunkMeta` consumers. An empty
    /// slice yields `(NaN, NaN, 0.0)`; callers that forbid empty
    /// partitions validate beforehand.
    fn fold_min_max_sum(values: &[f64]) -> (f64, f64, f64) {
        let (mut min_val, mut max_val, mut sum_val) = (f64::NAN, f64::NAN, 0.0f64);
        for &v in values {
            if min_val.is_nan() || v < min_val {
                min_val = v;
            }
            if max_val.is_nan() || v > max_val {
                max_val = v;
            }
            sum_val += v;
        }
        (min_val, max_val, sum_val)
    }

    fn encode_partition(
        &self,
        key: &PartitionKey,
        timestamps: &[i64],
        values: &[f64],
        encoding: u8,
        level: usize,
    ) -> EngineResult<EncodedChunk> {
        if timestamps.is_empty() || timestamps.len() != values.len() {
            return Err(format!(
                "invalid partition payload for series {}: {} timestamps, {} values",
                key.series_id,
                timestamps.len(),
                values.len()
            ));
        }

        // The common case is already in engine order and pays no allocation;
        // an out-of-order or duplicated payload borrows its own vecs.
        let needs_sort_or_dedupe = timestamps.windows(2).any(|w| w[0] >= w[1]);
        let owned = if needs_sort_or_dedupe {
            let mut points: Vec<(i64, f64)> = timestamps
                .iter()
                .copied()
                .zip(values.iter().copied())
                .collect();
            Self::sort_and_dedupe_last_write(&mut points);
            if points.is_empty() {
                return Err(format!(
                    "encode partition: series {} holds no points",
                    key.series_id
                ));
            }
            Some(points.into_iter().unzip::<_, _, Vec<i64>, Vec<f64>>())
        } else {
            None
        };
        let (ts_slice, val_slice): (&[i64], &[f64]) = match &owned {
            Some((ts, vals)) => (&ts[..], &vals[..]),
            None => (timestamps, values),
        };
        self.encode_sorted_slices(key, ts_slice, val_slice, encoding, level)
    }

    fn encode_sorted_slices(
        &self,
        key: &PartitionKey,
        ts_slice: &[i64],
        val_slice: &[f64],
        encoding: u8,
        level: usize,
    ) -> EngineResult<EncodedChunk> {
        if ts_slice.is_empty() {
            return Err(format!(
                "encode partition: series {} holds no points",
                key.series_id
            ));
        }
        let (ts_compressed, val_compressed) = if encoding == ENC_RAW {
            let mut ts_raw = Vec::with_capacity(ts_slice.len() * 8);
            for ts in ts_slice {
                ts_raw.extend_from_slice(&ts.to_be_bytes());
            }
            let mut val_raw = Vec::with_capacity(val_slice.len() * 8);
            for v in val_slice {
                val_raw.extend_from_slice(&v.to_be_bytes());
            }
            (ts_raw, val_raw)
        } else if encoding == ENC_PCO_V2 {
            (
                crate::chunk_codec::encode_timestamps(ts_slice, level).map_err(|err| {
                    format!(
                        "failed to compress timestamps for series {}: {err}",
                        key.series_id
                    )
                })?,
                crate::chunk_codec::encode_values(val_slice, level).map_err(|err| {
                    format!(
                        "failed to compress values for series {}: {err}",
                        key.series_id
                    )
                })?,
            )
        } else {
            let config = pco::ChunkConfig::default().with_compression_level(level);
            let ts_compressed =
                pco::standalone::simple_compress(ts_slice, &config).map_err(|err| {
                    format!(
                        "failed to compress timestamps for series {}: {err}",
                        key.series_id
                    )
                })?;
            let val_compressed =
                pco::standalone::simple_compress(val_slice, &config).map_err(|err| {
                    format!(
                        "failed to compress values for series {}: {err}",
                        key.series_id
                    )
                })?;
            (ts_compressed, val_compressed)
        };
        let min_ts = ts_slice[0];
        let max_ts = ts_slice[ts_slice.len() - 1];
        let max_ts_index = ts_slice.partition_point(|ts| *ts < max_ts);
        let max_ts_val = val_slice[max_ts_index];
        let point_count = u32::try_from(ts_slice.len()).map_err(|_| {
            format!(
                "encode partition: {} points exceeds u32::MAX",
                ts_slice.len()
            )
        })?;
        let (min_val, max_val, sum_val) = Self::fold_min_max_sum(val_slice);
        Ok(EncodedChunk {
            series_id: key.series_id,
            min_ts,
            max_ts,
            max_ts_val,
            point_count,
            min_val,
            max_val,
            sum_val,
            encoding,
            ts_bytes: ts_compressed,
            val_bytes: val_compressed,
        })
    }

    // ── Chunk persistence (through the store seam) ───────────────────

    /// Persist one chunk through the store and build its index metadata.
    fn put_single_chunk(&self, cp: &EncodedChunk) -> EngineResult<ChunkMeta> {
        let locs = self.store.put_chunks(std::slice::from_ref(cp))?;
        self.note_late_raw(std::slice::from_ref(cp))?;
        let loc = locs
            .into_iter()
            .next()
            .ok_or_else(|| "store returned no location for chunk".to_string())?;
        Ok(cp.meta(loc))
    }

    /// Persist a batch through the store (the backend may pack it into
    /// one file); returns (key, meta) pairs for the index, same order.
    fn put_chunk_batch(
        &self,
        batch: &[EncodedChunk],
    ) -> EngineResult<Vec<(PartitionKey, ChunkMeta)>> {
        let locs = self.store.put_chunks(batch)?;
        if locs.len() != batch.len() {
            return Err(format!(
                "store returned {} locations for {} chunks",
                locs.len(),
                batch.len()
            ));
        }
        self.note_late_raw(batch)?;
        Ok(batch
            .iter()
            .zip(locs)
            .map(|(cp, loc)| {
                (
                    PartitionKey {
                        series_id: cp.series_id,
                    },
                    cp.meta(loc),
                )
            })
            .collect())
    }

    // ── Compaction ───────────────────────────────────────────────────

    /// Drain every currently actionable raw-compression and size-tiered merge
    /// group. Each internal step is point- and byte-bounded so even this
    /// convenience API does not construct one store-sized decode buffer.
    pub fn compact_partitions(&self, cutoff_ts: i64) -> EngineResult<(usize, usize)> {
        let mut series = 0usize;
        let mut chunks = 0usize;
        loop {
            let outcome = self.compact_partitions_inner(
                cutoff_ts,
                MetricsCompactionBudget::for_series(usize::MAX),
            )?;
            series = series.saturating_add(outcome.series_compacted);
            chunks = chunks.saturating_add(outcome.chunks_replaced);
            if !outcome.more {
                break;
            }
        }
        self.apply_retention()?;
        Ok((series, chunks))
    }

    /// Compact at most `max_series` eligible series in one transaction, also
    /// capped by [`METRICS_COMPACTION_STEP_INPUT_POINTS`] and
    /// [`METRICS_COMPACTION_STEP_INPUT_BYTES`].
    /// Unlike [`Self::compact_partitions`], this deliberately leaves retention
    /// to its separately scheduled bounded path. Repeated calls drain the raw
    /// and merge backlog while giving the SQLite host a commit boundary
    /// between steps.
    ///
    /// Raw chunks are compressed only with raw peers. Existing compressed
    /// chunks merge only when their output is at least half the target size
    /// and at least twice the largest input. This size-tiered rule prevents a
    /// newly arrived raw chunk from rewriting one ever-growing compressed
    /// tail on every maintenance call.
    /// Returns `(series_compacted, chunks_replaced, more_may_remain)`.
    pub fn compact_partitions_bounded(
        &self,
        cutoff_ts: i64,
        max_series: usize,
    ) -> EngineResult<(usize, usize, bool)> {
        if max_series == 0 {
            return Err("bounded compaction requires a positive series budget".into());
        }
        self.compact_partitions_budgeted(cutoff_ts, MetricsCompactionBudget::for_series(max_series))
    }

    /// Detailed bounded entry point used by hosts that make the point and
    /// encoded-byte ceilings part of their maintenance policy.
    pub fn compact_partitions_budgeted(
        &self,
        cutoff_ts: i64,
        budget: MetricsCompactionBudget,
    ) -> EngineResult<(usize, usize, bool)> {
        if budget.max_series == 0 || budget.max_input_points == 0 || budget.max_input_bytes == 0 {
            return Err("bounded compaction budgets must all be positive".into());
        }
        let outcome = self.compact_partitions_inner(cutoff_ts, budget)?;
        Ok((
            outcome.series_compacted,
            outcome.chunks_replaced,
            outcome.more,
        ))
    }

    fn compact_partitions_inner(
        &self,
        cutoff_ts: i64,
        budget: MetricsCompactionBudget,
    ) -> EngineResult<MetricsCompactionOutcome> {
        const COMPACTION_LEVEL: usize = 12;

        // Single-flight: the cold-flush timer and the explicit NIF may
        // both call in; one compaction at a time.
        if self
            .compaction_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Ok(MetricsCompactionOutcome::default());
        }
        let _guard = ColdFlushGuard {
            flag: &self.compaction_running,
        };
        let step_started = Instant::now();
        let raw_min_chunks = budget.raw_min_chunks.max(1);
        let _transition = self.transition_write();

        // The sweep's plan: for the cutoff the caller keeps passing, read
        // from the index a stretch of series at a time and stepped through
        // from the front. Planning never reads payloads and never mixes raw
        // conversion with compressed merging in one group.
        let mut plan_guard = self.compaction_plan_lock();
        let seq = self.chunk_seq.load(Ordering::Relaxed);
        let kept = matches!(
            plan_guard.as_ref(),
            Some(plan) if plan.cutoff_ts == cutoff_ts
                && plan.raw_min_chunks == raw_min_chunks
                && (plan.active() || plan.drained_at_seq == Some(seq))
        );
        if !kept {
            self.compaction_plans.fetch_add(1, Ordering::Relaxed);
            self.forget_idle_released_writes(step_started);
            *plan_guard = Some(MetricsCompactionPlan::new(cutoff_ts, raw_min_chunks));
        }
        let plan = plan_guard.as_mut().expect("a plan was kept or made");
        self.refill_metrics_plan(plan, budget.max_series);
        if plan.groups.is_empty() {
            // Nothing to do in what this step read; there may be more to
            // read.
            return Ok(MetricsCompactionOutcome {
                more: self.metrics_sweep_continues(plan),
                ..MetricsCompactionOutcome::default()
            });
        }

        // Take complete groups until any budget is exhausted. One first
        // oversized group is admitted as a progress exception for legacy
        // chunks written before these limits existed. A group planned
        // earlier in the sweep whose chunks retention has since taken is
        // passed over.
        let mut selected = Vec::new();
        let mut selected_series = HashSet::new();
        let mut selected_points = 0usize;
        let mut selected_bytes = 0u64;
        while let Some(group) = plan.groups.front() {
            let points = group.sources.iter().fold(0usize, |total, (_, meta)| {
                total.saturating_add(meta.point_count as usize)
            });
            let bytes = group.sources.iter().fold(0u64, |total, (_, meta)| {
                total.saturating_add(meta.payload_bytes)
            });
            let new_series = !selected_series.contains(&group.key);
            let exceeds_series = new_series && selected_series.len() >= budget.max_series;
            let exceeds_points = selected_points.saturating_add(points) > budget.max_input_points;
            let exceeds_bytes = selected_bytes.saturating_add(bytes) > budget.max_input_bytes;
            if !selected.is_empty() && (exceeds_series || exceeds_points || exceeds_bytes) {
                break;
            }
            // Whether its chunks are still there is asked once for the
            // whole step, below.
            let mut group = plan.groups.pop_front().expect("the front group is there");
            // Every planner path must decode duplicate timestamps in the
            // index's order, even if it grouped sources by another rule.
            // Stable deduplication below keeps the last source's value.
            group.sources.sort_by_key(|(key, _)| *key);
            selected_points = selected_points.saturating_add(points);
            selected_bytes = selected_bytes.saturating_add(bytes);
            selected_series.insert(group.key);
            selected.push(group);
        }
        drop(plan_guard);
        if !selected.is_empty() {
            // Nearly always every source is still there, and one statement
            // says so; only when something has gone is each group asked
            // after on its own.
            let chunks: Vec<ChunkIdentity> =
                selected.iter().flat_map(Self::group_identities).collect();
            if !self.store.chunks_present(&chunks).unwrap_or(false) {
                selected.retain(|group| self.sources_present(group));
            }
            // A merged chunk is written after every chunk it replaces, so it
            // wins every duplicate timestamp it holds. If a chunk outside
            // the group overlaps it and was written after one of its
            // sources, merging would put that source's older value back
            // over the newer write (#204). Leave such a group as it is.
            selected.retain(|group| !self.newer_write_overlaps(group));
        }

        // Phase 1: re-encode every replacement chunk in memory — nothing
        // is persisted or visible to queries yet. `add` holds the chunks
        // in plan order; each plan records how many are its own.
        let mut plans: Vec<(MetricsCompactionGroup, usize)> = Vec::new();
        let mut add: Vec<EncodedChunk> = Vec::new();
        let mut outcome = MetricsCompactionOutcome::default();

        // Every source of the step in one store read: one statement for the
        // step instead of one per chunk. The step's input bytes are already
        // bounded by its budget.
        let source_locs: Vec<ChunkLoc> = selected
            .iter()
            .flat_map(|group| group.sources.iter().map(|(_, meta)| meta.loc.clone()))
            .collect();
        let mut source_payloads = self.store.read_chunks(&source_locs)?.into_iter();
        if source_payloads.len() != source_locs.len() {
            return Err(format!(
                "compaction read returned {} payloads for {} chunks",
                source_payloads.len(),
                source_locs.len()
            ));
        }

        let mut selected = selected.into_iter();
        while let Some(group) = selected.next() {
            if budget
                .max_duration
                .is_some_and(|limit| !plans.is_empty() && step_started.elapsed() >= limit)
            {
                // Out of time: what this step has not begun goes back to the
                // front of the plan, in order, for the next step.
                let mut plan_guard = self.compaction_plan_lock();
                if let Some(plan) = plan_guard.as_mut() {
                    let rest: Vec<_> = std::iter::once(group).chain(selected).collect();
                    for group in rest.into_iter().rev() {
                        plan.groups.push_front(group);
                    }
                }
                outcome.more = true;
                break;
            }
            let phase_started = Instant::now();
            let expected_points = group.sources.iter().fold(0usize, |total, (_, meta)| {
                total.saturating_add(meta.point_count as usize)
            });
            let mut points: Vec<(i64, f64)> = Vec::with_capacity(expected_points);
            let mut scratch = DecodeScratch::default();
            let mut input_bytes = 0u64;
            let mut sources = Vec::with_capacity(group.sources.len());
            for (_, meta) in &group.sources {
                let bytes = source_payloads
                    .next()
                    .expect("one payload per source, counted above");
                input_bytes = input_bytes
                    .saturating_add(bytes.ts().len() as u64)
                    .saturating_add(bytes.val().len() as u64);
                sources.push((meta, bytes));
            }
            Self::decode_in_write_order(
                sources.iter().map(|(meta, bytes)| (*meta, bytes)),
                i64::MIN,
                i64::MAX,
                &mut scratch,
                &mut points,
            )?;
            if points.is_empty() {
                continue;
            }
            Self::sort_and_dedupe_last_write(&mut points);

            let mut new_count = 0;
            let mut output_bytes = 0u64;
            for slice in points.chunks(METRICS_COMPACTION_TARGET_POINTS) {
                let (ts, vals): (Vec<i64>, Vec<f64>) = slice.iter().copied().unzip();
                let encoded =
                    self.encode_partition(&group.key, &ts, &vals, ENC_PCO_V2, COMPACTION_LEVEL)?;
                output_bytes = output_bytes.saturating_add(encoded.payload_bytes());
                add.push(encoded);
                new_count += 1;
            }
            let elapsed = elapsed_ns(phase_started);
            match group.kind {
                MetricsCompactionKind::RawCompression => {
                    outcome.raw_steps += 1;
                    outcome.raw_chunks += group.sources.len() as u64;
                    outcome.raw_points += points.len() as u64;
                    outcome.raw_input_bytes = outcome.raw_input_bytes.saturating_add(input_bytes);
                    outcome.raw_output_bytes =
                        outcome.raw_output_bytes.saturating_add(output_bytes);
                    outcome.raw_total_ns = outcome.raw_total_ns.saturating_add(elapsed);
                }
                MetricsCompactionKind::CompressedMerge => {
                    outcome.merge_steps += 1;
                    outcome.merge_chunks += group.sources.len() as u64;
                    outcome.merge_points += points.len() as u64;
                    outcome.merge_input_bytes =
                        outcome.merge_input_bytes.saturating_add(input_bytes);
                    outcome.merge_output_bytes =
                        outcome.merge_output_bytes.saturating_add(output_bytes);
                    outcome.merge_total_ns = outcome.merge_total_ns.saturating_add(elapsed);
                }
            }
            plans.push((group, new_count));
        }

        if plans.is_empty() {
            if let Some(plan) = self.compaction_plan_lock().as_mut() {
                outcome.more |= self.metrics_sweep_continues(plan);
            }
            return Ok(outcome);
        }

        // A row holds one chunk, so every replaced row is deletable.
        let deletable: Vec<ChunkLoc> = {
            let mut seen: HashSet<ChunkLoc> = HashSet::new();
            plans
                .iter()
                .flat_map(|(group, _)| group.sources.iter().map(|(_, meta)| meta.loc.unit()))
                .filter(|unit| seen.insert(unit.clone()))
                .collect()
        };

        // Phase 2: the store swaps the rows in the host's transaction,
        // which undoes them if it rolls back; there is nothing of them
        // here to journal. Each new chunk advances the sequence, as a
        // flush's does.
        self.store.replace_chunks(&add, &deletable, &mut |locs| {
            for _ in locs {
                self.next_chunk_seq();
            }
        })?;
        {
            // A compacted group's chunks are replaced by chunks holding the
            // same points, so only the count and the points move.
            let (removed_chunks, removed_points) = plans
                .iter()
                .flat_map(|(group, _)| group.sources.iter())
                .fold((0usize, 0u64), |(chunks, points), (_, meta)| {
                    (chunks + 1, points + u64::from(meta.point_count))
                });
            if removed_chunks == deletable.len() {
                self.chunks_moved(
                    add.iter()
                        .map(|chunk| (chunk.min_ts, chunk.max_ts, u64::from(chunk.point_count))),
                    removed_chunks,
                    removed_points,
                );
            } else {
                self.chunks_changed();
            }
        }

        outcome.series_compacted = plans
            .iter()
            .map(|(group, _)| group.key)
            .collect::<HashSet<_>>()
            .len();
        outcome.chunks_replaced = plans.iter().map(|(group, _)| group.sources.len()).sum();
        // Every size-tier boundary is a real transaction boundary: only
        // after replacements are committed can their output unlock a larger
        // tier. So the series this step compacted are looked at again by
        // the sweep's next pass, in a later step, and not merged further in
        // this one.
        if let Some(plan) = self.compaction_plan_lock().as_mut() {
            plan.touched
                .extend(plans.iter().map(|(group, _)| group.key.series_id));
            outcome.more |= self.metrics_sweep_continues(plan);
        }
        self.record_metrics_compaction(&outcome);
        Ok(outcome)
    }

    /// Top a sweep's plan up from the index: stretches of series are read
    /// until the plan holds a step's worth of groups, the pass has nothing
    /// left to read, or this step has read its share.
    fn refill_metrics_plan(&self, plan: &mut MetricsCompactionPlan, max_series: usize) {
        let want = max_series.min(METRICS_PLAN_REFILL_GROUPS);
        let now = Instant::now();
        let mut stretches = 0;
        while plan.groups.len() < want
            && stretches < PLAN_STRETCHES_PER_STEP
            && !matches!(plan.pending, PlanPending::Done)
        {
            self.plan_metrics_stretch(plan, now);
            stretches += 1;
        }
    }

    /// Whether a sweep has more to do after a step. A step that worked off
    /// the plan's last group reads on here, so that the next step finds
    /// its work waiting and the sweep's last step says it was the last:
    /// through what is left of the pass, and then through the series the
    /// pass compacted, until groups are found, nothing is left to read, or
    /// this step has read its share.
    fn metrics_sweep_continues(&self, plan: &mut MetricsCompactionPlan) -> bool {
        let now = Instant::now();
        let mut stretches = 0;
        loop {
            if !plan.groups.is_empty() {
                return true;
            }
            if matches!(plan.pending, PlanPending::Done) {
                if plan.touched.is_empty() {
                    plan.drained_at_seq = Some(self.chunk_seq.load(Ordering::Relaxed));
                    return false;
                }
                let mut series = std::mem::take(&mut plan.touched);
                series.sort_unstable();
                series.dedup();
                plan.pending = PlanPending::Series(series, 0);
            }
            if stretches == PLAN_STRETCHES_PER_STEP {
                return true;
            }
            self.plan_metrics_stretch(plan, now);
            stretches += 1;
        }
    }

    /// Whether a series was written in the last hour. A series that has
    /// ended, as a process's does, was not: its few small chunks are worth
    /// putting together once, however few they are.
    fn series_written_lately(&self, key: &PartitionKey, now: Instant) -> bool {
        if let Some(entry) = self.partitions.get(key) {
            return self.idle_secs(entry.value(), now) < COMPACT_MIN_AGE_SECS as u64;
        }
        self.released_writes
            .get(&key.series_id)
            .is_some_and(|written| {
                self.seconds_since_start(now).saturating_sub(*written) < COMPACT_MIN_AGE_SECS as u32
            })
    }

    fn idle_secs(&self, buffer: &PartitionBuffer, now: Instant) -> u64 {
        u64::from(
            self.seconds_since_start(now)
                .saturating_sub(buffer.last_write),
        )
    }

    fn seconds_since_start(&self, now: Instant) -> u32 {
        u32::try_from(now.saturating_duration_since(self.started_at).as_secs()).unwrap_or(u32::MAX)
    }

    /// Forget released series not written in the last hour: the policy
    /// answers "no" for them either way.
    fn forget_idle_released_writes(&self, now: Instant) {
        let now = self.seconds_since_start(now);
        self.released_writes
            .retain(|_, written| now.saturating_sub(*written) < COMPACT_MIN_AGE_SECS as u32);
    }

    /// Whether every chunk a planned group was made of is still there.
    /// Chunks are immutable, so one that is there is as it was planned.
    /// Whether a chunk outside `group`, written after its oldest source,
    /// overlaps the group's time span. An unreadable index answers yes:
    /// the group is then left for a later step.
    fn newer_write_overlaps(&self, group: &MetricsCompactionGroup) -> bool {
        let Some(min_ts) = group.sources.iter().map(|(_, meta)| meta.min_ts).min() else {
            return false;
        };
        let max_ts = group
            .sources
            .iter()
            .map(|(_, meta)| meta.max_ts)
            .max()
            .unwrap_or(min_ts);
        let oldest = group
            .sources
            .iter()
            .map(|(_, meta)| meta.write_sequence())
            .min()
            .unwrap_or(i64::MIN);
        let sources: HashSet<i64> = group
            .sources
            .iter()
            .map(|(_, meta)| meta.write_sequence())
            .collect();
        match self.chunk_metas(group.key.series_id, min_ts, max_ts) {
            Ok(metas) => metas.iter().any(|meta| {
                let sequence = meta.write_sequence();
                !sources.contains(&sequence)
                    && sequence > oldest
                    && meta.min_ts <= max_ts
                    && meta.max_ts >= min_ts
            }),
            Err(_) => true,
        }
    }

    fn sources_present(&self, group: &MetricsCompactionGroup) -> bool {
        let chunks: Vec<ChunkIdentity> = Self::group_identities(group).collect();
        self.store.chunks_present(&chunks).unwrap_or(false)
    }

    /// The identities of a planned group's source chunks.
    fn group_identities(
        group: &MetricsCompactionGroup,
    ) -> impl Iterator<Item = ChunkIdentity> + '_ {
        group.sources.iter().map(|(_, meta)| ChunkIdentity {
            loc: meta.loc.clone(),
            series_id: group.key.series_id,
            resolution: 0,
            min_ts: meta.min_ts,
            point_count: meta.point_count,
        })
    }

    /// Read the next stretch of a pass and add the groups found in it to
    /// the plan. The index is ordered by series, so a stretch is planned a
    /// series at a time and only the chunks that make a group are kept.
    fn plan_metrics_stretch(&self, plan: &mut MetricsCompactionPlan, now: Instant) {
        let target = METRICS_COMPACTION_TARGET_POINTS as u32;
        let candidates = |span: SeriesSpan<'_>| {
            self.store
                .compaction_candidates(plan.cutoff_ts, ENC_RAW, target, span)
        };
        let read = match std::mem::replace(&mut plan.pending, PlanPending::Done) {
            PlanPending::Done => return,
            PlanPending::From(from) => match self.store.next_chunk_series(from) {
                Ok(Some(first)) => {
                    let last = first.saturating_add(PLAN_STRETCH_SERIES - 1);
                    let read = candidates(SeriesSpan::Between(first, last));
                    if last < i64::MAX {
                        plan.pending = PlanPending::From(last + 1);
                    }
                    read
                }
                // No series from there up. An unreadable index plans
                // nothing more this sweep; the next tries again.
                Ok(None) | Err(_) => return,
            },
            PlanPending::Series(series, at) => {
                let end = at
                    .saturating_add(PLAN_STRETCH_SERIES as usize)
                    .min(series.len());
                let read = candidates(SeriesSpan::Of(&series[at..end]));
                if end < series.len() {
                    plan.pending = PlanPending::Series(series, end);
                }
                read
            }
        };
        let Ok(chunks) = read else {
            plan.pending = PlanPending::Done;
            return;
        };
        // The store returns the eligible chunks in the index's order; a
        // chunk's row id stands in for its insertion sequence.
        let candidates: Vec<(ChunkKey, ChunkMeta)> = chunks
            .into_iter()
            .map(|chunk| {
                let sequence = match chunk.meta.loc {
                    ChunkLoc::Row { rowid } => rowid as u64,
                    ChunkLoc::File { .. } => 0,
                };
                (
                    (
                        PartitionKey {
                            series_id: chunk.series_id,
                        },
                        chunk.meta.min_ts,
                        sequence,
                    ),
                    chunk.meta,
                )
            })
            .collect();
        let mut groups = Vec::new();
        self.plan_metrics_groups(
            candidates.iter().map(|(key, meta)| (key, meta)),
            plan.cutoff_ts,
            plan.raw_min_chunks,
            now,
            &mut groups,
        );
        // Within a stretch, first compression before optional merges, and
        // within each, series order, oldest first within a series. Flushes
        // persist in series order, so series-major steps delete
        // neighbouring rows; oldest-first across series interleaved series
        // whose merge ladders had drifted apart (as sparse reporters' do)
        // and touched a page per row (#121).
        groups.sort_by_key(|group| {
            (
                group.kind,
                group.key,
                group
                    .sources
                    .iter()
                    .map(|(_, meta)| meta.min_ts)
                    .min()
                    .unwrap_or(i64::MAX),
            )
        });
        plan.groups.extend(groups);
    }

    /// Group eligible chunks a series at a time, from entries in the
    /// index's order (series, then `min_ts`, then insertion).
    fn plan_metrics_groups<'a>(
        &self,
        entries: impl Iterator<Item = (&'a ChunkKey, &'a ChunkMeta)>,
        cutoff_ts: i64,
        raw_min_chunks: usize,
        now: Instant,
        groups: &mut Vec<MetricsCompactionGroup>,
    ) {
        let mut series: Vec<MetricsCandidate<'a>> = Vec::new();
        let mut current: Option<PartitionKey> = None;
        for (chunk_key, meta) in entries {
            // Anything but a compressed chunk of exactly the target: smaller
            // ones may merge, and a larger one (written under an earlier,
            // larger target) is cut down to it (#145).
            let eligible = meta.max_ts < cutoff_ts
                && (meta.encoding == ENC_RAW
                    || meta.point_count != METRICS_COMPACTION_TARGET_POINTS as u32);
            if !eligible {
                continue;
            }
            if current != Some(chunk_key.0) {
                if let Some(key) = current {
                    let lately = self.series_written_lately(&key, now);
                    Self::plan_metrics_series(key, &series, lately, raw_min_chunks, groups);
                }
                series.clear();
                current = Some(chunk_key.0);
            }
            series.push((chunk_key, meta));
        }
        if let Some(key) = current {
            let lately = self.series_written_lately(&key, now);
            Self::plan_metrics_series(key, &series, lately, raw_min_chunks, groups);
        }
    }

    /// One series' groups, from its eligible chunks in index order.
    fn plan_metrics_series(
        key: PartitionKey,
        chunks: &[MetricsCandidate<'_>],
        written_lately: bool,
        raw_min_chunks: usize,
        groups: &mut Vec<MetricsCompactionGroup>,
    ) {
        let (mut raw, compressed): (Vec<_>, Vec<_>) = chunks
            .iter()
            .copied()
            .partition(|(_, meta)| meta.encoding == ENC_RAW);

        let at_least = if written_lately {
            METRICS_MERGE_MIN_CHUNKS
        } else {
            2
        };

        // Raw conversion is oldest-first, once a series has enough raw
        // chunks or points to be worth it, or has stopped being written.
        // Pack only raw peers up to the normal output target; an oversized
        // source gets its own progress group and is split during encoding.
        let raw_points = raw.iter().fold(0usize, |total, (_, meta)| {
            total.saturating_add(meta.point_count as usize)
        });
        if written_lately
            && raw.len() < raw_min_chunks
            && raw_points < METRICS_RAW_COMPRESS_MIN_POINTS
        {
            raw.clear();
        }
        raw.sort_by_key(|(chunk_key, _)| **chunk_key);
        let mut current: Vec<MetricsCandidate<'_>> = Vec::new();
        let mut current_points = 0usize;
        for source in raw {
            let points = source.1.point_count as usize;
            if !current.is_empty()
                && current_points.saturating_add(points) > METRICS_COMPACTION_TARGET_POINTS
            {
                groups.push(MetricsCompactionGroup {
                    key,
                    sources: owned_sources(&current),
                    kind: MetricsCompactionKind::RawCompression,
                });
                current.clear();
                current_points = 0;
            }
            current_points = current_points.saturating_add(points);
            current.push(source);
        }
        if !current.is_empty() {
            groups.push(MetricsCompactionGroup {
                key,
                sources: owned_sources(&current),
                kind: MetricsCompactionKind::RawCompression,
            });
        }

        // A compressed chunk over the target is rewritten on its own: the
        // encoder cuts it at the target, and the full pieces are then left
        // alone. Only its tail, if any, is small enough to merge later.
        let (oversized, compressed): (Vec<_>, Vec<_>) = compressed
            .into_iter()
            .partition(|(_, meta)| meta.point_count as usize > METRICS_COMPACTION_TARGET_POINTS);
        for source in oversized {
            groups.push(MetricsCompactionGroup {
                key,
                sources: owned_sources(&[source]),
                kind: MetricsCompactionKind::CompressedMerge,
            });
        }

        Self::plan_metrics_compressed_groups(key, compressed, groups, at_least);
    }

    /// Size-tier non-overlapping chunks, starting with the smallest peers.
    /// Overlapping chunks stay in index order so an output cannot move a
    /// newer duplicate timestamp ahead of an unmerged older chunk.
    /// A run is merged when it has `at_least` members
    /// ([`METRICS_MERGE_MIN_CHUNKS`] for a series still being written, two
    /// for one that has ended) or holds at least half the target; the result
    /// is cut at the target, with a quarter's grace so two half-full peers
    /// converge.
    fn plan_metrics_compressed_groups(
        key: PartitionKey,
        mut chunks: Vec<MetricsCandidate<'_>>,
        groups: &mut Vec<MetricsCompactionGroup>,
        at_least: usize,
    ) {
        chunks.sort_by_key(|(chunk_key, _)| **chunk_key);
        let overlaps = chunks
            .windows(2)
            .any(|pair| pair[0].1.max_ts >= pair[1].1.min_ts);
        if !overlaps {
            chunks.sort_by_key(|(_, meta)| (meta.point_count, meta.min_ts, meta.max_ts));
        }
        let merge_limit = METRICS_COMPACTION_TARGET_POINTS
            .saturating_add(METRICS_COMPACTION_TARGET_POINTS.div_ceil(4));
        let mut current = Vec::new();
        let mut current_points = 0usize;
        for source in chunks {
            let points = source.1.point_count as usize;
            if !current.is_empty()
                && (points > current_points || current_points.saturating_add(points) > merge_limit)
            {
                Self::push_metrics_compressed_group(
                    key,
                    std::mem::take(&mut current),
                    groups,
                    at_least,
                );
                current_points = 0;
            }
            current_points = current_points.saturating_add(points);
            current.push(source);
        }
        Self::push_metrics_compressed_group(key, current, groups, at_least);
    }

    fn push_metrics_compressed_group(
        key: PartitionKey,
        sources: Vec<MetricsCandidate<'_>>,
        groups: &mut Vec<MetricsCompactionGroup>,
        at_least: usize,
    ) {
        if sources.len() < 2 {
            return;
        }
        let points = sources.iter().fold(0usize, |total, (_, meta)| {
            total.saturating_add(meta.point_count as usize)
        });
        let largest = sources
            .iter()
            .map(|(_, meta)| meta.point_count as usize)
            .max()
            .unwrap_or(0);
        let minimum_fill = METRICS_COMPACTION_TARGET_POINTS.div_ceil(2);
        if points < largest.saturating_mul(2) {
            return;
        }
        if sources.len() < at_least && points < minimum_fill {
            return;
        }
        groups.push(MetricsCompactionGroup {
            key,
            sources: owned_sources(&sources),
            kind: MetricsCompactionKind::CompressedMerge,
        });
    }

    fn record_metrics_compaction(&self, outcome: &MetricsCompactionOutcome) {
        for (counter, value) in [
            (&self.compaction_raw_steps, outcome.raw_steps),
            (&self.compaction_raw_chunks, outcome.raw_chunks),
            (&self.compaction_raw_points, outcome.raw_points),
            (&self.compaction_raw_input_bytes, outcome.raw_input_bytes),
            (&self.compaction_raw_output_bytes, outcome.raw_output_bytes),
            (&self.compaction_raw_total_ns, outcome.raw_total_ns),
            (&self.compaction_merge_steps, outcome.merge_steps),
            (&self.compaction_merge_chunks, outcome.merge_chunks),
            (&self.compaction_merge_points, outcome.merge_points),
            (
                &self.compaction_merge_input_bytes,
                outcome.merge_input_bytes,
            ),
            (
                &self.compaction_merge_output_bytes,
                outcome.merge_output_bytes,
            ),
            (&self.compaction_merge_total_ns, outcome.merge_total_ns),
        ] {
            counter.fetch_add(value, Ordering::Relaxed);
        }
    }

    fn drain_partition_if<F>(
        &self,
        key: &PartitionKey,
        should_drain: F,
    ) -> Option<(Vec<i64>, Vec<f64>)>
    where
        F: FnOnce(&PartitionBuffer) -> bool,
    {
        // The caller holds the transition guard. Every point in a buffer
        // was written by the open transaction, so the chunk it becomes is
        // that transaction's to keep or lose: there is nothing to journal.
        let mut entry = self.partitions.get_mut(key)?;
        if !should_drain(&entry) {
            return None;
        }

        let freed = entry.memory_bytes();
        let timestamps = std::mem::take(&mut entry.timestamps).into_vec();
        let values = std::mem::take(&mut entry.values).into_vec();
        entry.queued_for_flush = false;
        entry.last_write = self.seconds_since_start(Instant::now());
        drop(entry);
        // The emptied buffer is released. A write that raced in keeps it
        // (the check is made under the map's lock).
        self.released_writes
            .insert(key.series_id, self.seconds_since_start(Instant::now()));
        self.partitions.remove_if(key, |_, buffer| {
            buffer.timestamps.is_empty() && !buffer.queued_for_flush
        });

        if freed > 0 {
            self.buffer_memory.fetch_sub(freed, Ordering::Relaxed);
        }

        Some((timestamps, values))
    }

    fn clear_flush_queued(&self, key: &PartitionKey) {
        if let Some(mut entry) = self.partitions.get_mut(key) {
            entry.queued_for_flush = false;
        }
    }

    /// Sort a series' points into engine order and drop every timestamp
    /// except the one the last write kept. Stable, so write order between
    /// equal timestamps is preserved and the later write survives. Used for
    /// the merge paths and the encode path so every consumer sees the same
    /// stable, deduplicated stream.
    /// Join one series' decoded chunks in write order, so the stable sort
    /// in [`Self::sort_and_dedupe_last_write`] keeps the newest write of a
    /// duplicated timestamp. Chunk position — `(min_ts, rowid)` — is not
    /// write order: a newer chunk that starts earlier lost (#204).
    fn join_in_write_order(points: &mut Vec<(i64, f64)>, mut decoded: Vec<(i64, Vec<(i64, f64)>)>) {
        decoded.sort_by_key(|(sequence, _)| *sequence);
        for (_, chunk) in decoded {
            points.extend(chunk);
        }
    }

    pub(crate) fn sort_and_dedupe_last_write(points: &mut Vec<(i64, f64)>) {
        // Already strictly increasing (one chunk, or chunks in time order):
        // nothing to sort and no duplicate to drop.
        if points.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return;
        }
        points.sort_by_key(|&(ts, _)| ts);
        let mut out = 1usize;
        for index in 1..points.len() {
            if points[index].0 == points[out - 1].0 {
                points[out - 1] = points[index];
                continue;
            }
            points[out] = points[index];
            out += 1;
        }
        points.truncate(out);
    }

    // ── Queries ──────────────────────────────────────────────────────

    /// Query by metric name + label filter. Returns data for all matching series.
    pub fn query_range_labeled(
        &self,
        metric_name: &str,
        label_filter: &Labels,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<(Labels, Vec<(i64, f64)>)>> {
        let candidates: Vec<(i64, Labels)> = self.select_series(metric_name, label_filter)?;

        candidates
            .into_par_iter()
            .map(|(sid, labels)| {
                let points = self.query_range_by_id_inner(sid, t_start, t_end)?;
                Ok(if points.is_empty() {
                    None
                } else {
                    Some((labels, points))
                })
            })
            .filter_map(
                |result: EngineResult<Option<(Labels, Vec<(i64, f64)>)>>| match result {
                    Ok(Some(value)) => Some(Ok(value)),
                    Ok(None) => None,
                    Err(err) => Some(Err(err)),
                },
            )
            .collect()
    }

    /// Query a single series by ID. Repeated reads of a shared chunk
    /// file within one query hit the store's read cache.
    pub fn query_range_by_id(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<(i64, f64)>> {
        self.query_range_by_id_inner(series_id, t_start, t_end)
    }

    /// Return any stable prefix of one series for an unordered SQL LIMIT.
    /// At most one chunk is decoded beyond the requested prefix.
    pub fn query_range_prefix_by_id(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
        max_points: usize,
    ) -> EngineResult<Vec<(i64, f64)>> {
        if max_points == 0 {
            return Ok(Vec::new());
        }
        let pk = PartitionKey { series_id };
        let matching: Vec<ChunkMeta> = self.chunk_metas(pk.series_id, t_start, t_end)?;
        // Chunks come in (min_ts, insertion) order. When one overlaps an
        // earlier one, a later write may replace a point already passed, so
        // the prefix is taken from the full last-write-wins answer; the
        // stream below once returned both values of an overwritten
        // timestamp (#164).
        let mut seen_max = None;
        let overlapping = matching.iter().any(|meta| {
            let overlaps = seen_max.is_some_and(|max_ts| meta.min_ts <= max_ts);
            seen_max = Some(seen_max.map_or(meta.max_ts, |max_ts: i64| max_ts.max(meta.max_ts)));
            overlaps
        });
        if overlapping {
            let mut points = self.query_range_by_id_inner(series_id, t_start, t_end)?;
            points.truncate(max_points);
            return Ok(points);
        }
        let mut out = Vec::new();
        for meta in &matching {
            let mut points = self.read_chunk_data(meta, t_start, t_end)?;
            Self::sort_and_dedupe_last_write(&mut points);
            for point in points {
                out.push(point);
                if out.len() == max_points {
                    return Ok(out);
                }
            }
        }
        Ok(out)
    }

    /// Query an ordered batch of series without Rayon. This is the
    /// callback-safe packed-raw primitive: one transition guard and one store
    /// batch read replace a separate chunk lookup for every series. Results
    /// retain input series-id order, including empty vectors, and preserve the
    /// exact stable timestamp ordering of `query_range_by_id`.
    pub fn query_range_batch_by_id(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        self.query_range_batch_by_id_inner(series_ids, t_start, t_end, None)
    }

    /// The bounded form of [`Self::query_range_batch_by_id`]. `max_work_points`
    /// caps the conservative number of stored chunk points plus buffered
    /// points that the query may inspect. The inclusive limit is checked
    /// before persisted payloads are read, so callers can bound decode and
    /// result-allocation work without relying on a post-query row limit.
    pub fn query_range_batch_by_id_limited(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
        max_work_points: u64,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        self.query_range_batch_by_id_inner(series_ids, t_start, t_end, Some(max_work_points))
    }

    fn query_range_batch_by_id_inner(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
        max_work_points: Option<u64>,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        let started = Instant::now();
        if t_start > t_end {
            self.record_raw_batch_query(started, series_ids.len(), 0, 0, 0, 0, 0);
            return Ok(series_ids.iter().map(|&sid| (sid, Vec::new())).collect());
        }

        let (matching, carried) =
            self.chunk_metas_batch_carrying(series_ids, t_start, t_end, max_work_points)?;
        let locs: Vec<ChunkLoc> = matching
            .iter()
            .flat_map(|chunks| chunks.iter().map(|meta| meta.loc.clone()))
            .collect();
        let decoded_points = matching
            .iter()
            .flat_map(|chunks| chunks.iter())
            .map(|meta| u64::from(meta.point_count))
            .sum::<u64>();
        let preflight_work_points = decoded_points;
        if let Some(limit) = max_work_points.filter(|limit| preflight_work_points > *limit) {
            self.record_raw_batch_query(
                started,
                series_ids.len(),
                locs.len(),
                0,
                decoded_points,
                0,
                0,
            );
            return Err(format!(
                "raw batch work point limit {limit} exceeded (candidate points: {preflight_work_points})"
            ));
        }
        let chunk_bytes = self.read_chunks_carried(&locs, &carried)?;
        if chunk_bytes.len() != locs.len() {
            return Err(format!(
                "batch chunk read returned {} payloads for {} locations",
                chunk_bytes.len(),
                locs.len()
            ));
        }

        let payload_bytes = chunk_bytes
            .iter()
            .map(|bytes| bytes.ts().len().saturating_add(bytes.val().len()))
            .sum::<usize>();
        let candidate_chunks = locs.len();
        let mut payloads = chunk_bytes.into_iter();
        let mut result = Vec::with_capacity(series_ids.len());
        let buffered_points_considered = 0_u64;
        let mut returned_points = 0_u64;
        let mut scratch = DecodeScratch::default();
        for (&series_id, chunks) in series_ids.iter().zip(matching) {
            // Pre-size from the chunk point counts: one allocation per
            // series instead of geometric regrowth across chunks.
            let mut points = Vec::with_capacity(
                chunks
                    .iter()
                    .map(|meta| meta.point_count as usize)
                    .sum::<usize>(),
            );
            let mut sources = Vec::with_capacity(chunks.len());
            for meta in chunks {
                let bytes = payloads
                    .next()
                    .ok_or_else(|| "batch chunk payload order underflow".to_string())?;
                sources.push((meta, bytes));
            }
            Self::decode_in_write_order(
                sources.iter().map(|(meta, bytes)| (meta, bytes)),
                t_start,
                t_end,
                &mut scratch,
                &mut points,
            )?;

            Self::sort_and_dedupe_last_write(&mut points);
            returned_points = returned_points.saturating_add(points.len() as u64);
            result.push((series_id, points));
        }
        debug_assert!(payloads.next().is_none());
        self.record_raw_batch_query(
            started,
            series_ids.len(),
            candidate_chunks,
            payload_bytes,
            decoded_points,
            buffered_points_considered,
            returned_points,
        );
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_raw_batch_query(
        &self,
        started: Instant,
        series_considered: usize,
        candidate_chunks: usize,
        payload_bytes: usize,
        decoded_points: u64,
        buffered_points_considered: u64,
        returned_points: u64,
    ) {
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.raw_batch_query_count.fetch_add(1, Ordering::Relaxed);
        self.raw_batch_query_total_ns
            .fetch_add(elapsed, Ordering::Relaxed);
        self.raw_batch_query_series_considered.fetch_add(
            u64::try_from(series_considered).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.raw_batch_query_candidate_chunks.fetch_add(
            u64::try_from(candidate_chunks).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.raw_batch_query_payload_bytes_read.fetch_add(
            u64::try_from(payload_bytes).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.raw_batch_query_decoded_points
            .fetch_add(decoded_points, Ordering::Relaxed);
        self.raw_batch_query_buffered_points_considered
            .fetch_add(buffered_points_considered, Ordering::Relaxed);
        self.raw_batch_query_returned_points
            .fetch_add(returned_points, Ordering::Relaxed);
    }

    fn query_range_by_id_inner(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Vec<(i64, f64)>> {
        let pk = PartitionKey { series_id };

        let (mut matching, carried) =
            self.chunk_metas_batch_carrying(&[pk.series_id], t_start, t_end, None)?;
        let matching: Vec<ChunkMeta> = matching.pop().unwrap_or_default();

        // One batched store read for all chunks: N+1 single-row reads
        // (each its own connection borrow + statement prepare) become a
        // single IN query. Order follows `matching`, so decode order —
        // and the stable sort below — is unchanged.
        let locs: Vec<ChunkLoc> = matching.iter().map(|meta| meta.loc.clone()).collect();
        let chunk_bytes = self.read_chunks_carried(&locs, &carried)?;
        if chunk_bytes.len() != locs.len() {
            return Err(format!(
                "chunk read returned {} payloads for {} locations",
                chunk_bytes.len(),
                locs.len()
            ));
        }
        let mut results = Vec::new();
        Self::decode_in_write_order(
            matching.iter().zip(chunk_bytes.iter()),
            t_start,
            t_end,
            &mut DecodeScratch::default(),
            &mut results,
        )?;

        Self::sort_and_dedupe_last_write(&mut results);
        Ok(results)
    }

    /// Return the newest point in an inclusive range without materializing the
    /// series history.
    ///
    /// This is the callback-safe primitive used by SQLite extensions. Candidate
    /// chunks are visited by descending possible timestamp and the walk stops
    /// once an older chunk cannot change the result. Duplicate timestamps keep
    /// the last write: `query_range_by_id`'s stable engine order
    /// (chunk-index order, then in-chunk order, then buffered insertion order)
    /// with later writes winning.
    pub fn query_latest_by_id(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Option<(i64, f64)>> {
        if t_start > t_end {
            return Ok(None);
        }
        self.query_latest_by_id_inner(series_id, t_start, t_end)
    }

    /// Return the newest point for an ordered batch of durable series IDs.
    ///
    /// This is the callback-safe packed-latest primitive: one transition guard,
    /// one index snapshot, and one ordered store batch read replace a separate
    /// query transition and shadow-table statement per series. Results retain
    /// input ID order, including repeated and missing IDs.
    pub fn query_latest_batch_by_id(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<LatestSeriesBatch> {
        self.query_latest_batch_by_id_inner(series_ids, t_start, t_end, None)
    }

    /// Bound latest lookup before reading payloads: metadata costs one point
    /// per candidate chunk, decoded chunks cost their point count, and buffered
    /// samples cost one each. Historical payloads with newest-value metadata
    /// keep their fast path.
    pub fn query_latest_batch_by_id_limited(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
        max_work_points: u64,
    ) -> EngineResult<LatestSeriesBatch> {
        self.query_latest_batch_by_id_inner(series_ids, t_start, t_end, Some(max_work_points))
    }

    fn query_latest_batch_by_id_inner(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
        max_work_points: Option<u64>,
    ) -> EngineResult<LatestSeriesBatch> {
        if t_start > t_end {
            return Ok(series_ids.iter().map(|&sid| (sid, None)).collect());
        }

        let matching: Vec<Vec<(i64, ChunkMeta)>> = self
            .chunk_metas_batch(series_ids, t_start, t_end)?
            .into_iter()
            .map(|metas| {
                // Rank by write order: an equal-timestamp tie goes to the
                // newest write (#204).
                let mut chunks: Vec<_> = metas
                    .into_iter()
                    .map(|meta| (meta.write_sequence(), meta))
                    .collect();
                chunks.sort_by(|(rank_a, a), (rank_b, b)| {
                    b.max_ts
                        .min(t_end)
                        .cmp(&a.max_ts.min(t_end))
                        .then_with(|| rank_a.cmp(rank_b))
                });
                chunks
            })
            .collect();

        // Metadata answers an unbounded latest lookup without bytes. Collect
        // only chunks whose maximum lies beyond the upper bound or whose
        // persisted newest-value metadata is absent (legacy databases).
        let mut locs = Vec::new();
        let work: Vec<Vec<(i64, ChunkMeta, Option<usize>)>> = matching
            .into_iter()
            .map(|chunks| {
                chunks
                    .into_iter()
                    .map(|(rank, meta)| {
                        let decode_index = if meta.max_ts <= t_end && meta.max_ts_val.is_some() {
                            None
                        } else {
                            let index = locs.len();
                            locs.push(meta.loc.clone());
                            Some(index)
                        };
                        (rank, meta, decode_index)
                    })
                    .collect()
            })
            .collect();
        if let Some(limit) = max_work_points {
            let chunk_work = work
                .iter()
                .flatten()
                .fold(0_u64, |total, (_, meta, decode)| {
                    total.saturating_add(if decode.is_some() {
                        u64::from(meta.point_count)
                    } else {
                        1
                    })
                });
            let work_points = chunk_work;
            if work_points > limit {
                return Err(format!("latest batch work point limit {limit} exceeded (candidate work: {work_points})"));
            }
        }
        let payloads = self.store.read_chunks(&locs)?;
        if payloads.len() != locs.len() {
            return Err(format!(
                "batch chunk read returned {} payloads for {} locations",
                payloads.len(),
                locs.len()
            ));
        }

        let mut result = Vec::with_capacity(series_ids.len());
        for (&series_id, chunks) in series_ids.iter().zip(work) {
            // Buffered points follow persisted chunks in stable raw order.
            let mut best: Option<(i64, f64, i64)> = None;

            for (rank, meta, decode_index) in chunks {
                let possible_ts = meta.max_ts.min(t_end);
                if best
                    .as_ref()
                    .is_some_and(|(best_timestamp, _, _)| possible_ts < *best_timestamp)
                {
                    break;
                }

                let chunk_best = match decode_index {
                    None => meta.max_ts_val.map(|value| (meta.max_ts, value)),
                    Some(index) => {
                        let points =
                            Self::decode_chunk_data(&meta, &payloads[index], t_start, t_end)?;
                        let mut decoded_best: Option<(i64, f64)> = None;
                        for (timestamp, value) in points {
                            if decoded_best
                                .as_ref()
                                .is_none_or(|(best_timestamp, _)| timestamp >= *best_timestamp)
                            {
                                decoded_best = Some((timestamp, value));
                            }
                        }
                        decoded_best
                    }
                };

                let Some((timestamp, value)) = chunk_best else {
                    continue;
                };
                let replace = match best {
                    None => true,
                    Some((best_timestamp, _, best_rank)) => {
                        timestamp > best_timestamp
                            || (timestamp == best_timestamp && rank > best_rank)
                    }
                };
                if replace {
                    best = Some((timestamp, value, rank));
                }
            }
            result.push((
                series_id,
                best.map(|(timestamp, value, _)| (timestamp, value)),
            ));
        }
        Ok(result)
    }

    fn query_latest_by_id_inner(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Option<(i64, f64)>> {
        let pk = PartitionKey { series_id };

        // Rank each chunk by write order, as query_range_by_id joins them:
        // we may read chunks newest-first, but this rank resolves an
        // equal-timestamp tie to the newest write (#204).
        let mut chunks: Vec<(i64, ChunkMeta)> = self
            .chunk_metas(pk.series_id, t_start, t_end)?
            .into_iter()
            .map(|meta| (meta.write_sequence(), meta))
            .collect();

        // Highest possible in-range timestamp first. The stable secondary rank
        // is not required for correctness, but makes the read order deterministic.
        chunks.sort_by(|(rank_a, a), (rank_b, b)| {
            b.max_ts
                .min(t_end)
                .cmp(&a.max_ts.min(t_end))
                .then_with(|| rank_a.cmp(rank_b))
        });

        // (timestamp, value, source rank).
        let mut best: Option<(i64, f64, i64)> = None;

        for (rank, meta) in chunks {
            let possible_ts = meta.max_ts.min(t_end);
            if best
                .as_ref()
                .is_some_and(|(best_ts, _, _)| possible_ts < *best_ts)
            {
                break;
            }

            let chunk_best = if meta.max_ts <= t_end {
                meta.max_ts_val.map(|value| (meta.max_ts, value))
            } else {
                None
            };
            let chunk_best = match chunk_best {
                Some(point) => Some(point),
                None => {
                    let points = self.read_chunk_data(&meta, t_start, t_end)?;
                    let mut decoded_best: Option<(i64, f64)> = None;
                    for (ts, value) in points {
                        // Equal timestamps keep the later point: the stable
                        // range sort keeps write order, and the last write
                        // wins.
                        if decoded_best
                            .as_ref()
                            .is_none_or(|(best_ts, _)| ts >= *best_ts)
                        {
                            decoded_best = Some((ts, value));
                        }
                    }
                    decoded_best
                }
            };

            let Some((ts, value)) = chunk_best else {
                continue;
            };
            let replace = match best {
                None => true,
                Some((best_ts, _, best_rank)) => {
                    ts > best_ts || (ts == best_ts && rank > best_rank)
                }
            };
            if replace {
                best = Some((ts, value, rank));
            }
        }

        Ok(best.map(|(ts, value, _)| (ts, value)))
    }

    /// Aggregate query by metric + labels. Returns per-series aggregates.
    pub fn query_aggregate_labeled(
        &self,
        metric_name: &str,
        label_filter: &Labels,
        t_start: i64,
        t_end: i64,
        agg: AggFn,
    ) -> EngineResult<Vec<(Labels, f64)>> {
        let candidates: Vec<(i64, Labels)> = self.select_series(metric_name, label_filter)?;

        candidates
            .into_par_iter()
            .map(|(sid, labels)| {
                let summary = self.query_aggregate_summary_by_id_inner(sid, t_start, t_end)?;
                Ok(summary.map(|summary| (labels, summary.value(agg))))
            })
            .filter_map(|result: EngineResult<Option<(Labels, f64)>>| match result {
                Ok(Some(value)) => Some(Ok(value)),
                Ok(None) => None,
                Err(err) => Some(Err(err)),
            })
            .collect()
    }

    /// Compute the chunk-aware scalar summary for one series without Rayon.
    ///
    /// This is the callback-safe primitive used by SQLite extensions. Fully
    /// covered chunks use their persisted count/sum/min/max metadata; only
    /// boundary chunks are decoded. The public wrapper holds the transition
    /// read guard for the complete operation.
    pub fn query_aggregate_summary_by_id(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Option<AggregateSummary>> {
        self.query_aggregate_summary_by_id_inner(series_id, t_start, t_end)
    }

    /// Compute chunk-aware scalar summaries for an ordered batch of durable
    /// series IDs without Rayon.
    ///
    /// Fully covered chunks retain the metadata fast path. Boundary and legacy
    /// NaN-metadata chunks are fetched through one ordered store batch. Results
    /// retain input ID order, including repeated and missing IDs.
    pub fn query_aggregate_summary_batch_by_id(
        &self,
        series_ids: &[i64],
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<AggregateSummaryBatch> {
        let matching: Vec<Vec<ChunkMeta>> = self.chunk_metas_batch(series_ids, t_start, t_end)?;

        let mut locs = Vec::new();
        let work: Vec<Vec<(ChunkMeta, Option<usize>)>> = matching
            .into_iter()
            .map(|chunks| {
                // Metadata counts are exact only when no two chunks can
                // share a timestamp; overlapping chunks must be decoded
                // and the points deduped (last write wins).
                let overlapping = chunks
                    .windows(2)
                    .any(|pair| pair[1].min_ts <= pair[0].max_ts);
                chunks
                    .into_iter()
                    .map(|meta| {
                        let covered = !overlapping
                            && meta.min_ts >= t_start
                            && meta.max_ts <= t_end
                            && !meta.min_val.is_nan()
                            && !meta.max_val.is_nan();
                        let decode_index = if covered {
                            None
                        } else {
                            let index = locs.len();
                            locs.push(meta.loc.clone());
                            Some(index)
                        };
                        (meta, decode_index)
                    })
                    .collect()
            })
            .collect();
        let payloads = self.store.read_chunks(&locs)?;
        if payloads.len() != locs.len() {
            return Err(format!(
                "batch chunk read returned {} payloads for {} locations",
                payloads.len(),
                locs.len()
            ));
        }

        let mut result = Vec::with_capacity(series_ids.len());
        for (&series_id, chunks) in series_ids.iter().zip(work) {
            let overlapping = chunks
                .windows(2)
                .any(|pair| pair[1].0.min_ts <= pair[0].0.max_ts);
            let mut total_count: u64 = 0;
            let mut total_sum: f64 = 0.0;
            let mut global_min: Option<f64> = None;
            let mut global_max: Option<f64> = None;

            if overlapping {
                // Decode and dedupe every chunk, so the summary counts each
                // timestamp once — the last write for it survives.
                let mut points: Vec<(i64, f64)> = Vec::new();
                let mut decoded = Vec::with_capacity(chunks.len());
                for (meta, decode_index) in &chunks {
                    let index = decode_index.expect("overlapping series decode every chunk");
                    decoded.push((
                        meta.write_sequence(),
                        Self::decode_chunk_data(meta, &payloads[index], t_start, t_end)?,
                    ));
                }
                Self::join_in_write_order(&mut points, decoded);
                Self::sort_and_dedupe_last_write(&mut points);
                for (_, value) in points {
                    total_count += 1;
                    total_sum += value;
                    global_min = Some(match global_min {
                        Some(current) => current.min(value),
                        None => value,
                    });
                    global_max = Some(match global_max {
                        Some(current) => current.max(value),
                        None => value,
                    });
                }
            } else {
                for (meta, decode_index) in chunks {
                    if let Some(index) = decode_index {
                        let points =
                            Self::decode_chunk_data(&meta, &payloads[index], t_start, t_end)?;
                        for (_, value) in points {
                            total_count += 1;
                            total_sum += value;
                            global_min = Some(match global_min {
                                Some(current) => current.min(value),
                                None => value,
                            });
                            global_max = Some(match global_max {
                                Some(current) => current.max(value),
                                None => value,
                            });
                        }
                    } else {
                        total_count += meta.point_count as u64;
                        total_sum += meta.sum_val;
                        global_min = Some(match global_min {
                            Some(current) => current.min(meta.min_val),
                            None => meta.min_val,
                        });
                        global_max = Some(match global_max {
                            Some(current) => current.max(meta.max_val),
                            None => meta.max_val,
                        });
                    }
                }
            }

            let summary = (total_count != 0).then(|| AggregateSummary {
                count: total_count,
                sum: total_sum,
                min: global_min.expect("non-empty aggregate has a minimum"),
                max: global_max.expect("non-empty aggregate has a maximum"),
            });
            result.push((series_id, summary));
        }
        Ok(result)
    }

    fn query_aggregate_summary_by_id_inner(
        &self,
        series_id: i64,
        t_start: i64,
        t_end: i64,
    ) -> EngineResult<Option<AggregateSummary>> {
        let pk = PartitionKey { series_id };

        let mut total_count: u64 = 0;
        let mut total_sum: f64 = 0.0;
        let mut global_min: Option<f64> = None;
        let mut global_max: Option<f64> = None;

        let chunks: Vec<ChunkMeta> = self.chunk_metas(pk.series_id, t_start, t_end)?;
        // Overlapping chunks can share a timestamp; their metadata cannot be
        // summed without counting the duplicate twice. Decode, dedupe, then
        // aggregate — the last write for each timestamp survives.
        let overlapping = chunks
            .windows(2)
            .any(|pair| pair[1].min_ts <= pair[0].max_ts);

        if overlapping {
            let mut points: Vec<(i64, f64)> = Vec::new();
            let mut decoded = Vec::with_capacity(chunks.len());
            for meta in &chunks {
                decoded.push((
                    meta.write_sequence(),
                    self.read_chunk_data(meta, t_start, t_end)?,
                ));
            }
            Self::join_in_write_order(&mut points, decoded);
            Self::sort_and_dedupe_last_write(&mut points);
            for (_, val) in points {
                total_count += 1;
                total_sum += val;
                global_min = Some(match global_min {
                    Some(m) => m.min(val),
                    None => val,
                });
                global_max = Some(match global_max {
                    Some(m) => m.max(val),
                    None => val,
                });
            }
        } else {
            for meta in &chunks {
                if meta.min_ts >= t_start
                    && meta.max_ts <= t_end
                    && !meta.min_val.is_nan()
                    && !meta.max_val.is_nan()
                {
                    total_count += meta.point_count as u64;
                    total_sum += meta.sum_val;
                    global_min = Some(match global_min {
                        Some(m) => m.min(meta.min_val),
                        None => meta.min_val,
                    });
                    global_max = Some(match global_max {
                        Some(m) => m.max(meta.max_val),
                        None => meta.max_val,
                    });
                } else {
                    // Boundary chunks must be decoded for bounds. Full chunks
                    // with NaN min/max are decoded as well: current writers store
                    // numeric extrema when any exist, but older chunks could have
                    // inherited a leading NaN in their metadata.
                    let points = self.read_chunk_data(meta, t_start, t_end)?;
                    for &(_, val) in &points {
                        total_count += 1;
                        total_sum += val;
                        global_min = Some(match global_min {
                            Some(m) => m.min(val),
                            None => val,
                        });
                        global_max = Some(match global_max {
                            Some(m) => m.max(val),
                            None => val,
                        });
                    }
                }
            }
        }

        if total_count == 0 {
            return Ok(None);
        }
        Ok(Some(AggregateSummary {
            count: total_count,
            sum: total_sum,
            min: global_min.unwrap(),
            max: global_max.unwrap(),
        }))
    }

    // ── Q2 reduction kernels (PLAN.md "Query interface tiers") ───────
    //
    // Semantics-free data reduction ONLY: a fixed arithmetic grid, a
    // half-open (t - width, t] window, and mechanical folds. No lookback
    // defaults, no staleness, no rate/reset math, no __name__ policy —
    // everything a VM referee has ever corrected stays above the waist.
    //
    // Bit-exactness contract (what the property tests pin down):
    //   - samples are consumed in the engine's sorted order
    //     (query_range_by_id order; ties keep engine order, last wins),
    //   - Sum/Avg use compensated folds in ascending timestamp order,
    //   - Min uses an ordered comparison seeded by the first sample: an
    //     incoming NaN is ignored, a leading NaN is replaced by the first
    //     ordered value, and equal signed zeros retain the first sample.
    //   - Max mirrors Min's ordered comparison and first-sample stability.
    // A naive evaluator over the same raw samples must agree on every
    // bit, which is what makes these kernels safe to push down.

    /// Largest number of grid points one kernel call may produce per
    /// series. Purely a resource guard against `step` typos (e.g. step=1
    /// over an epoch-wide range); well above any dashboard's resolution.
    pub const MAX_GRID_POINTS: i64 = 1_000_000;

    fn grid_len(start: i64, stop: i64, step: i64) -> EngineResult<i64> {
        if step <= 0 {
            return Err(format!("grid step must be positive, got {step}"));
        }
        if stop < start {
            return Ok(0);
        }
        let count = ((stop as i128 - start as i128) / step as i128) + 1;
        if count > Self::MAX_GRID_POINTS as i128 {
            return Err(format!(
                "grid of {count} points exceeds the {} point cap (start {start}, stop {stop}, step {step})",
                Self::MAX_GRID_POINTS
            ));
        }
        Ok(count as i64)
    }

    /// The grid-last walk over one series' ts-sorted samples. O(n + m).
    fn grid_last_walk(
        samples: &[(i64, f64)],
        start: i64,
        stop: i64,
        step: i64,
        lookback: i64,
    ) -> Vec<(i64, f64)> {
        let n = samples.len();
        let mut points = Vec::new();
        let mut k = 0usize; // one past the last sample with ts <= t
        let mut t = start;
        loop {
            while k < n && samples[k].0 <= t {
                k += 1;
            }
            if k > 0 {
                let (ts, val) = samples[k - 1];
                if (ts as i128) > (t as i128) - (lookback as i128) {
                    points.push((t, val));
                }
            }
            match t.checked_add(step) {
                Some(next) if next <= stop => t = next,
                _ => break,
            }
        }
        points
    }

    /// One F7 window operation over one window slice (engine ts order).
    /// Returns None for "no row" (empty after NaN exclusion/trimming).
    /// Definitions pinned in FEATURE_PLAN F7; property tests quote them.
    fn window_op_value(win: &[(i64, f64)], window: i64, op: WindowOp) -> Option<f64> {
        debug_assert!(!win.is_empty());
        match op {
            WindowOp::Agg(agg) => Some(match agg {
                AggFn::Count => win.len() as f64,
                AggFn::Sum => Self::compensated_window_sum(win),
                AggFn::Avg => Self::compensated_window_average(win),
                AggFn::Min => win[1..].iter().fold(win[0].1, |acc, &(_, value)| {
                    if acc > value || acc.is_nan() {
                        value
                    } else {
                        acc
                    }
                }),
                AggFn::Max => win[1..].iter().fold(win[0].1, |acc, &(_, value)| {
                    if acc < value || acc.is_nan() {
                        value
                    } else {
                        acc
                    }
                }),
            }),
            WindowOp::Delta => Some(win[win.len() - 1].1 - win[0].1),
            WindowOp::Increase => Some(Self::increase_of(win)),
            WindowOp::Rate => Some(Self::increase_of(win) / window as f64),
            WindowOp::Percentile(q) => {
                let sorted = Self::sorted_finite_or_nanless(win);
                if sorted.is_empty() {
                    return None;
                }
                let n = sorted.len();
                // q·n first: (q / 100)·n rounds some exact ranks past an integer
                // (p7 of 100 values gave rank 8, #174).
                let rank = ((q * n as f64) / 100.0).ceil() as usize;
                Some(sorted[rank.clamp(1, n) - 1])
            }
            WindowOp::TrimmedMean(q) => {
                let sorted = Self::sorted_finite_or_nanless(win);
                let n = sorted.len();
                let k = ((n as f64 * q) / 100.0).floor() as usize;
                if n == 0 || 2 * k >= n {
                    return None;
                }
                let kept = &sorted[k..n - k];
                Some(kept.iter().fold(0.0f64, |acc, &v| acc + v) / kept.len() as f64)
            }
        }
    }

    /// Cancellation-safe average with the direct-sum/overflow fallback used
    /// by Prometheus. This remains a general float window reduction: language
    /// parsing and response semantics stay above the storage boundary.
    fn compensated_window_average(win: &[(i64, f64)]) -> f64 {
        debug_assert!(!win.is_empty());
        let mut sum = win[0].1;
        let mut compensation = 0.0;
        let mut mean = sum;
        let mut count = 1.0;
        let mut incremental_mean = false;
        for &(_, value) in &win[1..] {
            count += 1.0;
            if !incremental_mean {
                let (next_sum, next_compensation) = compensated_add(value, sum, compensation);
                if !next_sum.is_infinite() {
                    sum = next_sum;
                    compensation = next_compensation;
                    continue;
                }
                incremental_mean = true;
                mean = sum / (count - 1.0);
                compensation /= count - 1.0;
            }
            let previous_weight = (count - 1.0) / count;
            (mean, compensation) = compensated_add(
                value / count,
                previous_weight * mean,
                previous_weight * compensation,
            );
        }
        if incremental_mean {
            mean + compensation
        } else {
            sum / count + compensation / count
        }
    }

    /// Cancellation-safe sum with Prometheus's compensated add semantics.
    /// Infinite overflow stays infinite; mixed infinities and NaN propagate.
    fn compensated_window_sum(win: &[(i64, f64)]) -> f64 {
        debug_assert!(!win.is_empty());
        let mut sum = win[0].1;
        let mut compensation = 0.0;
        for &(_, value) in &win[1..] {
            (sum, compensation) = compensated_add(value, sum, compensation);
        }
        sum + compensation
    }

    /// The pinned increase rule: reset-adjusted sum of steps, first
    /// sample contributes nothing. NOT PromQL (no extrapolation).
    fn increase_of(win: &[(i64, f64)]) -> f64 {
        let mut acc = 0.0f64;
        for pair in win.windows(2) {
            let (prev, cur) = (pair[0].1, pair[1].1);
            acc += if cur >= prev { cur - prev } else { cur };
        }
        acc
    }

    /// NaN-excluded values sorted by total_cmp (the pNN / tavg:N base).
    fn sorted_finite_or_nanless(win: &[(i64, f64)]) -> Vec<f64> {
        let mut vals: Vec<f64> = win
            .iter()
            .map(|&(_, v)| v)
            .filter(|v| !v.is_nan())
            .collect();
        vals.sort_unstable_by(f64::total_cmp);
        vals
    }

    /// The samples [`Self::window_op_walk`] folds over every window: the
    /// same two-pointer walk, counting instead of folding.
    fn window_walk_work(
        samples: &[(i64, f64)],
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
    ) -> u64 {
        let n = samples.len();
        let mut work = 0_u64;
        let mut lo = 0usize;
        let mut hi = 0usize;
        let mut t = start;
        loop {
            while hi < n && samples[hi].0 <= t {
                hi += 1;
            }
            while lo < n && (samples[lo].0 as i128) <= (t as i128) - (window as i128) {
                lo += 1;
            }
            work = work.saturating_add(hi.saturating_sub(lo) as u64);
            match t.checked_add(step) {
                Some(next) if next <= stop => t = next,
                _ => break,
            }
        }
        work
    }

    /// The window-operation walk over one series' ts-sorted samples.
    /// Prometheus stale markers are skipped.
    /// Folds each (t - window, t] window fresh, left-to-right — that IS
    /// the bit-exactness contract, so no prefix-sum tricks.
    fn window_op_walk(
        samples: &[(i64, f64)],
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        op: WindowOp,
    ) -> Vec<(i64, f64)> {
        // The Prometheus stale marker (`StaleNaN` in text ingest) says a
        // series ended; it is not a sample, so no window reduction counts
        // or folds it. Every other NaN, and every other payload, is a value
        // as before. Counting it made the kernel path disagree with the raw
        // path for the same query (#173).
        let filtered;
        let samples = if samples
            .iter()
            .any(|(_, value)| value.to_bits() == STALE_MARKER_BITS)
        {
            filtered = samples
                .iter()
                .copied()
                .filter(|(_, value)| value.to_bits() != STALE_MARKER_BITS)
                .collect::<Vec<_>>();
            filtered.as_slice()
        } else {
            samples
        };
        let n = samples.len();
        let mut points = Vec::new();
        let mut lo = 0usize; // first sample with ts > t - window
        let mut hi = 0usize; // one past the last sample with ts <= t
        let mut t = start;
        loop {
            while hi < n && samples[hi].0 <= t {
                hi += 1;
            }
            while lo < n && (samples[lo].0 as i128) <= (t as i128) - (window as i128) {
                lo += 1;
            }
            if lo < hi {
                if let Some(value) = Self::window_op_value(&samples[lo..hi], window, op) {
                    points.push((t, value));
                }
            }
            match t.checked_add(step) {
                Some(next) if next <= stop => t = next,
                _ => break,
            }
        }
        points
    }

    fn validate_grid_last(start: i64, stop: i64, step: i64, lookback: i64) -> EngineResult<i64> {
        if lookback < 0 {
            return Err(format!("lookback must be >= 0, got {lookback}"));
        }
        Self::grid_len(start, stop, step)
    }

    fn validate_window(start: i64, stop: i64, step: i64, window: i64) -> EngineResult<i64> {
        if window <= 0 {
            return Err(format!("window must be positive, got {window}"));
        }
        Self::grid_len(start, stop, step)
    }

    /// Q2(a), single series, rayon-free — safe from vtab callbacks (the
    /// same reason collect_metric loops query_range_by_id: worker
    /// threads have no bound host connection).
    pub fn query_grid_last_by_id(
        &self,
        series_id: i64,
        start: i64,
        stop: i64,
        step: i64,
        lookback: i64,
    ) -> EngineResult<Vec<(i64, f64)>> {
        if Self::validate_grid_last(start, stop, step, lookback)? == 0 {
            return Ok(Vec::new());
        }
        let samples =
            self.query_range_by_id_inner(series_id, start.saturating_sub(lookback), stop)?;
        Ok(Self::grid_last_walk(&samples, start, stop, step, lookback))
    }

    /// P4: grid-last for an ordered batch of series — one validation,
    /// one batched range read (single store read_chunks round-trip),
    /// then the same grid_last_walk per series. Results retain input
    /// order, absent series yield empty vectors — identical semantics
    /// to calling query_grid_last_by_id per id.
    pub fn query_grid_last_batch_by_id(
        &self,
        series_ids: &[i64],
        start: i64,
        stop: i64,
        step: i64,
        lookback: i64,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        if Self::validate_grid_last(start, stop, step, lookback)? == 0 {
            return Ok(series_ids.iter().map(|&sid| (sid, Vec::new())).collect());
        }
        let samples =
            self.query_range_batch_by_id(series_ids, start.saturating_sub(lookback), stop)?;
        Ok(samples
            .into_iter()
            .map(|(sid, s)| (sid, Self::grid_last_walk(&s, start, stop, step, lookback)))
            .collect())
    }

    /// F7: the full window vocabulary, single series, rayon-free.
    /// Validation: same grid rules as the classic aggs; op parameters
    /// are validated by the caller (the vtab's parser) AND defensively
    /// here (a q outside its documented range is an error, not a
    /// clamp).
    pub fn query_window_op_by_id(
        &self,
        series_id: i64,
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        op: WindowOp,
    ) -> EngineResult<Vec<(i64, f64)>> {
        match op {
            WindowOp::Percentile(q) if !(q > 0.0 && q <= 100.0) => {
                return Err(format!("percentile must be in (0, 100], got {q}"));
            }
            WindowOp::TrimmedMean(q) if !(0.0..50.0).contains(&q) => {
                return Err(format!("trim fraction must be in [0, 50), got {q}"));
            }
            _ => {}
        }
        if Self::validate_window(start, stop, step, window)? == 0 {
            return Ok(Vec::new());
        }
        let samples =
            self.query_range_by_id_inner(series_id, start.saturating_sub(window), stop)?;
        Ok(Self::window_op_walk(
            &samples, start, stop, step, window, op,
        ))
    }

    /// Evaluate one window operation for an ordered batch of series without
    /// Rayon. This is the callback-safe host/SQLite primitive: validation and
    /// the transition read guard are paid once, while results retain the input
    /// series-id order (including empty vectors).
    pub fn query_window_op_batch_by_id(
        &self,
        series_ids: &[i64],
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        op: WindowOp,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        self.query_window_op_batch_by_id_inner(series_ids, start, stop, step, window, op, None)
    }

    /// Bounded form of [`Self::query_window_op_batch_by_id`]. Both the
    /// conservative input points inspected and the maximum grid points that
    /// could be materialized are independently capped by the inclusive
    /// `max_work_points` value before chunk payloads are read.
    #[allow(clippy::too_many_arguments)]
    pub fn query_window_op_batch_by_id_limited(
        &self,
        series_ids: &[i64],
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        op: WindowOp,
        max_work_points: u64,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        self.query_window_op_batch_by_id_inner(
            series_ids,
            start,
            stop,
            step,
            window,
            op,
            Some(max_work_points),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn query_window_op_batch_by_id_inner(
        &self,
        series_ids: &[i64],
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        op: WindowOp,
        max_work_points: Option<u64>,
    ) -> EngineResult<Vec<(i64, Vec<(i64, f64)>)>> {
        let started = Instant::now();
        match op {
            WindowOp::Percentile(q) if !(q > 0.0 && q <= 100.0) => {
                return Err(format!("percentile must be in (0, 100], got {q}"));
            }
            WindowOp::TrimmedMean(q) if !(0.0..50.0).contains(&q) => {
                return Err(format!("trim fraction must be in [0, 50), got {q}"));
            }
            _ => {}
        }
        let grid_points = Self::validate_window(start, stop, step, window)?;
        if grid_points == 0 {
            self.record_window_batch_query(started, series_ids.len(), 0, 0, 0, 0, 0);
            return Ok(series_ids.iter().map(|&sid| (sid, Vec::new())).collect());
        }
        let possible_output_points = (series_ids.len() as u64).saturating_mul(grid_points as u64);
        if let Some(limit) = max_work_points.filter(|limit| possible_output_points > *limit) {
            self.record_window_batch_query(started, series_ids.len(), 0, 0, 0, 0, 0);
            return Err(format!(
                "window batch work point limit {limit} exceeded (possible output points: {possible_output_points})"
            ));
        }

        let range_start = start.saturating_sub(window);
        let (matching, carried) =
            self.chunk_metas_batch_carrying(series_ids, range_start, stop, max_work_points)?;
        let locs: Vec<ChunkLoc> = matching
            .iter()
            .flat_map(|chunks| chunks.iter().map(|meta| meta.loc.clone()))
            .collect();
        let decoded_points = matching
            .iter()
            .flat_map(|chunks| chunks.iter())
            .map(|meta| u64::from(meta.point_count))
            .sum::<u64>();
        let preflight_work_points = decoded_points;
        if let Some(limit) = max_work_points.filter(|limit| preflight_work_points > *limit) {
            self.record_window_batch_query(
                started,
                series_ids.len(),
                locs.len(),
                0,
                decoded_points,
                0,
                0,
            );
            return Err(format!(
                "window batch work point limit {limit} exceeded (candidate input points: {preflight_work_points})"
            ));
        }
        let chunk_bytes = self.read_chunks_carried(&locs, &carried)?;
        if chunk_bytes.len() != locs.len() {
            return Err(format!(
                "batch chunk read returned {} payloads for {} locations",
                chunk_bytes.len(),
                locs.len()
            ));
        }

        let payload_bytes = chunk_bytes
            .iter()
            .map(|bytes| bytes.ts().len().saturating_add(bytes.val().len()))
            .sum::<usize>();
        let candidate_chunks = locs.len();
        let mut payloads = chunk_bytes.into_iter();
        let mut result = Vec::with_capacity(series_ids.len());
        let buffered_points_considered = 0_u64;
        let mut returned_points = 0_u64;
        let mut series_samples = Vec::with_capacity(series_ids.len());
        let mut fold_work = 0_u64;
        let mut scratch = DecodeScratch::default();
        for chunks in matching {
            let mut samples = Vec::new();
            let mut sources = Vec::with_capacity(chunks.len());
            for meta in chunks {
                let bytes = payloads
                    .next()
                    .ok_or_else(|| "batch chunk payload order underflow".to_string())?;
                sources.push((meta, bytes));
            }
            Self::decode_in_write_order(
                sources.iter().map(|(meta, bytes)| (meta, bytes)),
                range_start,
                stop,
                &mut scratch,
                &mut samples,
            )?;
            Self::sort_and_dedupe_last_write(&mut samples);
            fold_work = fold_work
                .saturating_add(Self::window_walk_work(&samples, start, stop, step, window));
            series_samples.push(samples);
        }
        // Each window is folded afresh, so the CPU is the samples of every
        // window, not the samples read: a wide window on a fine step folds
        // each sample many times. Charge that before folding (#183).
        if let Some(limit) = max_work_points.filter(|limit| fold_work > *limit) {
            self.record_window_batch_query(
                started,
                series_ids.len(),
                candidate_chunks,
                payload_bytes,
                decoded_points,
                0,
                0,
            );
            return Err(format!(
                "window batch work point limit {limit} exceeded (window fold points: {fold_work})"
            ));
        }
        for (&sid, samples) in series_ids.iter().zip(series_samples) {
            let points = Self::window_op_walk(&samples, start, stop, step, window, op);
            returned_points = returned_points.saturating_add(points.len() as u64);
            result.push((sid, points));
        }
        debug_assert!(payloads.next().is_none());
        self.record_window_batch_query(
            started,
            series_ids.len(),
            candidate_chunks,
            payload_bytes,
            decoded_points,
            buffered_points_considered,
            returned_points,
        );
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_window_batch_query(
        &self,
        started: Instant,
        series_considered: usize,
        candidate_chunks: usize,
        payload_bytes: usize,
        decoded_points: u64,
        buffered_points_considered: u64,
        returned_points: u64,
    ) {
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.window_batch_query_count
            .fetch_add(1, Ordering::Relaxed);
        self.window_batch_query_total_ns
            .fetch_add(elapsed, Ordering::Relaxed);
        self.window_batch_query_series_considered.fetch_add(
            u64::try_from(series_considered).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.window_batch_query_candidate_chunks.fetch_add(
            u64::try_from(candidate_chunks).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.window_batch_query_payload_bytes_read.fetch_add(
            u64::try_from(payload_bytes).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.window_batch_query_decoded_points
            .fetch_add(decoded_points, Ordering::Relaxed);
        self.window_batch_query_buffered_points_considered
            .fetch_add(buffered_points_considered, Ordering::Relaxed);
        self.window_batch_query_returned_points
            .fetch_add(returned_points, Ordering::Relaxed);
    }

    /// Q2(b), single series, rayon-free — safe from vtab callbacks.
    pub fn query_window_agg_by_id(
        &self,
        series_id: i64,
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        agg: AggFn,
    ) -> EngineResult<Vec<(i64, f64)>> {
        if Self::validate_window(start, stop, step, window)? == 0 {
            return Ok(Vec::new());
        }
        let samples =
            self.query_range_by_id_inner(series_id, start.saturating_sub(window), stop)?;
        Ok(Self::window_op_walk(
            &samples,
            start,
            stop,
            step,
            window,
            WindowOp::Agg(agg),
        ))
    }

    /// Q2(a): last sample per grid point, all matching series, parallel.
    /// For each t in start, start+step, ..= stop returns the newest
    /// sample with ts in (t - lookback, t]; grid points with no sample
    /// produce no row. Embedded callers only — NOT vtab-callback-safe
    /// (rayon; see query_grid_last_by_id).
    pub fn query_grid_last(
        &self,
        metric_name: &str,
        label_filter: &Labels,
        start: i64,
        stop: i64,
        step: i64,
        lookback: i64,
    ) -> EngineResult<Vec<(Labels, Vec<(i64, f64)>)>> {
        if Self::validate_grid_last(start, stop, step, lookback)? == 0 {
            return Ok(Vec::new());
        }
        let candidates: Vec<(i64, Labels)> = self.select_series(metric_name, label_filter)?;

        candidates
            .into_par_iter()
            .map(|(sid, labels)| {
                let samples =
                    self.query_range_by_id_inner(sid, start.saturating_sub(lookback), stop)?;
                let points = Self::grid_last_walk(&samples, start, stop, step, lookback);
                Ok(if points.is_empty() {
                    None
                } else {
                    Some((labels, points))
                })
            })
            .filter_map(
                |result: EngineResult<Option<(Labels, Vec<(i64, f64)>)>>| match result {
                    Ok(Some(value)) => Some(Ok(value)),
                    Ok(None) => None,
                    Err(err) => Some(Err(err)),
                },
            )
            .collect()
    }

    /// Q2(b): sliding-window aggregate per grid point, all matching
    /// series, parallel. Embedded callers only — NOT vtab-callback-safe
    /// (rayon; see query_window_agg_by_id).
    pub fn query_window_agg(
        &self,
        metric_name: &str,
        label_filter: &Labels,
        start: i64,
        stop: i64,
        step: i64,
        window: i64,
        agg: AggFn,
    ) -> EngineResult<Vec<(Labels, Vec<(i64, f64)>)>> {
        if Self::validate_window(start, stop, step, window)? == 0 {
            return Ok(Vec::new());
        }
        let candidates: Vec<(i64, Labels)> = self.select_series(metric_name, label_filter)?;

        candidates
            .into_par_iter()
            .map(|(sid, labels)| {
                let samples =
                    self.query_range_by_id_inner(sid, start.saturating_sub(window), stop)?;
                let points =
                    Self::window_op_walk(&samples, start, stop, step, window, WindowOp::Agg(agg));
                Ok(if points.is_empty() {
                    None
                } else {
                    Some((labels, points))
                })
            })
            .filter_map(
                |result: EngineResult<Option<(Labels, Vec<(i64, f64)>)>>| match result {
                    Ok(Some(value)) => Some(Ok(value)),
                    Ok(None) => None,
                    Err(err) => Some(Err(err)),
                },
            )
            .collect()
    }

    // ── F3 rollup ladder (FEATURE_PLAN.md) ───────────────────────────

    fn rollup_index_parts(
        chunk: StoredRollupChunk,
    ) -> EngineResult<(RollupGroupKey, RollupIndexEntry)> {
        let rowid = match &chunk.meta.loc {
            ChunkLoc::Row { rowid } => *rowid,
            _ => {
                return Err(format!(
                    "rollup chunk for series {} has non-row storage location",
                    chunk.series_id
                ));
            }
        };
        Ok((
            RollupGroupKey {
                series_id: chunk.series_id,
                resolution: chunk.resolution,
            },
            RollupIndexEntry {
                min_ts: chunk.meta.min_ts,
                rowid,
                point_count: chunk.meta.point_count,
            },
        ))
    }

    /// Configure the ladder (idempotent per connect, like set_retention).
    pub fn set_rollups(&self, tiers: Vec<RollupTier>) {
        let mut current = self.rollup_tiers.lock().unwrap_or_else(|e| e.into_inner());
        if *current != tiers {
            *current = tiers;
            self.rollup_unsettle();
            self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
            // A new window is applied at the next boundary, not once the
            // high-water mark has moved a slice of the old one.
            self.retention_floor.store(i64::MIN, Ordering::Relaxed);
        }
    }

    /// Change the persisted ladder from a vtab command while recording the
    /// previous process-local value for transaction/savepoint rollback.
    pub fn set_rollups_transactional(&self, tiers: Vec<RollupTier>) {
        let mut journal = self.txn_guard();
        let mut current = self
            .rollup_tiers
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if *current == tiers {
            return;
        }
        if let Some(journal) = journal.as_deref_mut() {
            journal
                .rollup_tiers_before
                .get_or_insert_with(|| current.clone());
        }
        *current = tiers;
        self.rollup_unsettle();
        self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
        self.retention_floor.store(i64::MIN, Ordering::Relaxed);
    }

    pub fn rollup_tiers(&self) -> Vec<RollupTier> {
        self.rollup_tiers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Distinct resolutions of the stored rollup chunks, including tiers no
    /// longer declared by an active ladder. Used by the repair path, which
    /// must sweep every stored tier rather than only current ones.
    pub fn rollup_resolutions(&self) -> Vec<i64> {
        self.store.rollup_resolutions().unwrap_or_default()
    }

    /// The newest stored raw timestamp — the data-time reference for
    /// retention and rollup settling. Buffered points are not counted:
    /// they are an open transaction's, stored before it commits and
    /// before it runs any maintenance.
    fn raw_high_water(&self) -> Option<i64> {
        let mut high_water = i64::MIN;
        if let Some(newest) = self.chunk_high_water() {
            // Nothing primes the bound at open.
            self.raise_raw_ts_upper_bound(newest);
            high_water = high_water.max(newest);
        }
        (high_water != i64::MIN).then_some(high_water)
    }

    /// Produce rollup chunks for every tier: per series, buckets from
    /// the per-(series, tier) watermark up to the SETTLE margin (one
    /// full bucket width below the raw high-water mark). Append-only and
    /// idempotent by construction — the watermark is the max coverage
    /// end already persisted, so re-running produces nothing new.
    /// DOCUMENTED v1 LIMIT: samples arriving later than the settle
    /// margin are never re-rolled (they stay queryable in raw until raw
    /// retention).
    ///
    /// Returns (chunks written, buckets written). Store writes happen
    /// with NO engine locks held (invariant 1); index recording is
    /// journaled for rollback.
    pub fn rollup(&self) -> EngineResult<(usize, usize)> {
        let (chunks, buckets, more) = self.rollup_inner(None)?;
        debug_assert!(!more);
        self.merge_rollups()?;
        Ok((chunks, buckets))
    }

    /// Merge a group's small rollup chunks into large ones.
    ///
    /// A rollup pass writes one chunk per series and tier, of the buckets
    /// settled since the last pass: hourly passes over a 5-minute tier
    /// leave a series with twelve buckets a chunk, and after a month with
    /// 720 chunks, each a row and a compressed frame of its own. Measured
    /// on such a store, a 5-minute bucket cost 13 bytes and an hourly one
    /// 44, where the buckets themselves are worth about one.
    ///
    /// Size-tiered, so that a bucket is rewritten about log(n) times over
    /// its life and not at every pass: a run of neighbouring chunks is
    /// merged when there are at least `ROLLUP_MERGE_MIN_CHUNKS` of them
    /// and together they hold at least twice what the largest holds, and
    /// the result is cut at `ROLLUP_MERGE_TARGET_BUCKETS`. New chunks
    /// are written and put in the index before the old rows are deleted,
    /// all in the caller's transaction and journaled, as compaction is.
    ///
    /// Returns (chunks removed, chunks written).
    pub fn merge_rollups(&self) -> EngineResult<(usize, usize)> {
        let plans = self.plan_rollup_merges();
        self.apply_rollup_merges(plans)
    }

    /// Every rollup merge there is to do.
    fn plan_rollup_merges(&self) -> Vec<RollupMergeGroup> {
        // An unreadable index plans nothing; the next sweep tries again,
        // as with an unreadable raw index.
        self.plan_rollup_merge_stretch(i64::MIN, i64::MAX)
            .unwrap_or_default()
    }

    /// The rollup merges there are to do for the series with ids in
    /// `[from, upto]`, in series order, so that a merge step's deletes and
    /// inserts share pages.
    fn plan_rollup_merge_stretch(
        &self,
        from: i64,
        upto: i64,
    ) -> EngineResult<Vec<RollupMergeGroup>> {
        // A series with no raw chunk left has nothing more to roll up:
        // its pieces are put together once, however few they are.
        let with_raw: HashSet<i64> = self
            .store
            .chunk_series_ids_between(from, upto)?
            .into_iter()
            .collect();
        let mut plans = Vec::new();
        let plan_group = |group: RollupGroupKey,
                          entries: &[RollupIndexEntry],
                          plans: &mut Vec<RollupMergeGroup>| {
            if with_raw.contains(&group.series_id) {
                Self::plan_live_rollup_group(group, entries, plans);
            } else {
                Self::plan_ended_rollup_group(group, entries, plans);
            }
        };
        // The store hands the chunks over a group at a time, so only one
        // group's entries are held while it is planned.
        let mut current: Option<RollupGroupKey> = None;
        let mut entries: Vec<RollupIndexEntry> = Vec::new();
        self.store.visit_rollup_groups(from, upto, &mut |chunk| {
            let (group, entry) = Self::rollup_index_parts(chunk)?;
            if current != Some(group) {
                if let Some(previous) = current {
                    plan_group(previous, &entries, &mut plans);
                }
                entries.clear();
                current = Some(group);
            }
            entries.push(entry);
            Ok(())
        })?;
        if let Some(previous) = current {
            plan_group(previous, &entries, &mut plans);
        }
        plans.sort_by_key(|(group, _)| (group.series_id, group.resolution));
        Ok(plans)
    }

    /// One step of a sweep's rollup merges: read stretches of series until
    /// there is a step's worth of groups to merge or this step has read
    /// its share, and merge at most `max_groups` of them. Returns
    /// (chunks written, whether there is more).
    fn rollup_merge_step(&self, max_groups: usize) -> EngineResult<(usize, bool)> {
        let step: Vec<RollupMergeGroup> = {
            let mut plan = self.rollup_merge_plan_lock();
            let mut stretches = 0;
            while plan.groups.len() < max_groups && stretches < PLAN_STRETCHES_PER_STEP {
                let Some(from) = plan.from else {
                    break;
                };
                stretches += 1;
                // No series from there up, or an unreadable index: the
                // pass ends, and the next sweep's begins again.
                plan.from = None;
                let Ok(Some(first)) = self.store.next_rollup_series(from) else {
                    break;
                };
                let last = first.saturating_add(PLAN_STRETCH_SERIES - 1);
                let Ok(groups) = self.plan_rollup_merge_stretch(first, last) else {
                    self.rollup_merge_due.store(true, Ordering::Relaxed);
                    break;
                };
                plan.groups.extend(groups);
                if last < i64::MAX {
                    plan.from = Some(last + 1);
                }
            }
            let take = max_groups.min(plan.groups.len());
            plan.groups.drain(..take).collect()
        };
        let written = if step.is_empty() {
            0
        } else {
            self.apply_rollup_merges(step)?.1
        };
        let plan = self.rollup_merge_plan_lock();
        Ok((written, !plan.groups.is_empty() || plan.from.is_some()))
    }

    /// Runs to merge for a group still being rolled up, size-tiered over
    /// neighbours. Chunks are in time order and only neighbours may merge,
    /// so runs are built from the newest chunk backwards: an older chunk
    /// joins while it is no larger than what the run already holds and the
    /// run stays within the target, and otherwise ends it. A run is merged
    /// at [`ROLLUP_MERGE_MIN_CHUNKS`] members, if it is at least twice its
    /// largest. New one-bucket chunks therefore merge among themselves, and
    /// what they make merges with its neighbour when it has grown to match:
    /// a group holds O(log buckets) chunks and a bucket is rewritten about
    /// log times.
    ///
    /// One run in time order, as this once was, let a large old chunk head
    /// the run and hold every newer chunk until together they were twice
    /// its size: 64 one-bucket chunks behind a 64-bucket one, per series,
    /// which at 700k series was 9.2M of 9.8M hourly chunks (#137).
    fn plan_live_rollup_group(
        group: RollupGroupKey,
        entries: &[RollupIndexEntry],
        plans: &mut Vec<RollupMergeGroup>,
    ) {
        let mut run: Vec<RollupIndexEntry> = Vec::new();
        let mut total = 0usize;
        let close = |run: &mut Vec<RollupIndexEntry>, plans: &mut Vec<RollupMergeGroup>| {
            let largest = run
                .iter()
                .map(|entry| entry.point_count as usize)
                .max()
                .unwrap_or(0);
            let total: usize = run.iter().map(|entry| entry.point_count as usize).sum();
            if run.len() >= ROLLUP_MERGE_MIN_CHUNKS && total >= largest.saturating_mul(2) {
                // Collected newest first; a merge reads them oldest first.
                run.reverse();
                plans.push((group, std::mem::take(run)));
            } else {
                run.clear();
            }
        };
        for entry in entries.iter().rev() {
            let count = entry.point_count as usize;
            if count >= ROLLUP_MERGE_TARGET_BUCKETS {
                // Full already: a boundary, not a member.
                close(&mut run, plans);
                total = 0;
                continue;
            }
            if !run.is_empty() && (count > total || total + count > ROLLUP_MERGE_TARGET_BUCKETS) {
                close(&mut run, plans);
                total = 0;
            }
            run.push(*entry);
            total += count;
        }
        close(&mut run, plans);
    }

    /// Runs to merge for a group whose series has no raw chunk left: its
    /// neighbouring chunks are put together up to the target, whatever
    /// their sizes, since nothing more will arrive to merge them with.
    fn plan_ended_rollup_group(
        group: RollupGroupKey,
        entries: &[RollupIndexEntry],
        plans: &mut Vec<RollupMergeGroup>,
    ) {
        let mut run: Vec<RollupIndexEntry> = Vec::new();
        let mut buckets = 0usize;
        let close = |run: &mut Vec<RollupIndexEntry>, plans: &mut Vec<RollupMergeGroup>| {
            if run.len() >= 2 {
                plans.push((group, std::mem::take(run)));
            } else {
                run.clear();
            }
        };
        for entry in entries {
            let count = entry.point_count as usize;
            if count >= ROLLUP_MERGE_TARGET_BUCKETS {
                close(&mut run, plans);
                buckets = 0;
                continue;
            }
            if !run.is_empty() && buckets + count > ROLLUP_MERGE_TARGET_BUCKETS {
                close(&mut run, plans);
                buckets = 0;
            }
            run.push(*entry);
            buckets += count;
        }
        close(&mut run, plans);
    }

    /// Put together the planned runs. A run any of whose chunks has gone
    /// since it was planned (retention, an earlier merge) is passed over.
    fn apply_rollup_merges(&self, plans: Vec<RollupMergeGroup>) -> EngineResult<(usize, usize)> {
        // Nearly always every source is still there, and one question
        // settles it; only when something has gone is each run asked after
        // on its own.
        let present = |plans: &[RollupMergeGroup]| -> EngineResult<bool> {
            let chunks: Vec<ChunkIdentity> = plans
                .iter()
                .flat_map(|(group, entries)| {
                    entries.iter().map(|entry| ChunkIdentity {
                        loc: entry.loc(),
                        series_id: group.series_id,
                        resolution: group.resolution,
                        min_ts: entry.min_ts,
                        point_count: entry.point_count,
                    })
                })
                .collect();
            self.store
                .chunks_present(&chunks)
                .map_err(|err| format!("rollup merge presence check failed: {err}"))
        };
        let plans: Vec<RollupMergeGroup> = if present(&plans)? {
            plans
        } else {
            let mut still = Vec::with_capacity(plans.len());
            for plan in plans {
                if present(std::slice::from_ref(&plan))? {
                    still.push(plan);
                }
            }
            still
        };
        if plans.is_empty() {
            return Ok((0, 0));
        }

        // Phase 1: read and re-encode, with no engine locks held. Every
        // source in one store read, rather than a statement per group.
        let locs: Vec<ChunkLoc> = plans
            .iter()
            .flat_map(|(_, entries)| entries.iter().map(|entry| entry.loc()))
            .collect();
        let mut payloads = self.store.read_chunks(&locs)?.into_iter();
        if payloads.len() != locs.len() {
            return Err(format!(
                "rollup merge read returned {} payloads for {} chunks",
                payloads.len(),
                locs.len()
            ));
        }
        let mut batch: Vec<EncodedRollupChunk> = Vec::new();
        let mut merged: Vec<(Vec<RollupIndexEntry>, usize)> = Vec::new();
        for (group, entries) in plans {
            let mut buckets = Vec::new();
            for _ in &entries {
                let payload = payloads
                    .next()
                    .expect("one payload per source, counted above");
                buckets.extend(decode_rollup_payload(payload.ts())?);
            }
            // Passes append in coverage order and never overlap; a group
            // that says otherwise is left as it is rather than rewritten.
            if buckets
                .windows(2)
                .any(|pair| pair[1].bucket_ts <= pair[0].bucket_ts)
            {
                continue;
            }
            let mut written = 0;
            for slice in buckets.chunks(ROLLUP_MERGE_TARGET_BUCKETS) {
                batch.push(EncodedRollupChunk {
                    series_id: group.series_id,
                    resolution: group.resolution,
                    min_ts: slice[0].bucket_ts,
                    max_ts: slice[slice.len() - 1].bucket_ts + group.resolution - 1,
                    bucket_count: u32::try_from(slice.len())
                        .map_err(|_| "rollup merge: bucket count exceeds u32::MAX".to_string())?,
                    payload: encode_rollup_payload(slice)?,
                });
                written += 1;
            }
            merged.push((entries, written));
        }
        if batch.is_empty() {
            return Ok((0, 0));
        }
        let locs = self
            .store
            .put_rollup_chunks(&batch)
            .map_err(|err| format!("rollup merge write failed: {err}"))?;
        if locs.len() != batch.len() {
            return Err(format!(
                "rollup store wrote {} of {} merged chunks",
                locs.len(),
                batch.len()
            ));
        }

        // Phase 2: the old rows go. The rows are the index, and the host
        // transaction undoes both halves together: there is nothing to
        // swap or journal. A reader on another connection sees neither
        // half until the transaction commits, and then both.
        let mut old_locs: Vec<ChunkLoc> = Vec::new();
        let mut removed_single = 0;
        for (entries, _) in &merged {
            for entry in entries {
                removed_single += usize::from(entry.point_count == 1);
                old_locs.push(entry.loc());
            }
        }
        let errors = self.store.delete_chunks(&old_locs);
        if !errors.is_empty() {
            self.chunks_changed();
            return Err(format!("rollup merge delete failed: {}", errors.join("; ")));
        }
        let added_single = batch.iter().filter(|chunk| chunk.bucket_count == 1).count();
        self.rollups_moved(
            (batch.len(), added_single),
            (old_locs.len(), removed_single),
        );
        self.rollup_merge_chunks_removed
            .fetch_add(old_locs.len() as u64, Ordering::Relaxed);
        self.rollup_merge_chunks_written
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        Ok((old_locs.len(), batch.len()))
    }

    /// Visit at most `max_groups` `(tier, series)` groups in one transaction.
    /// Repeated calls resume from a process-local cursor until a complete
    /// idempotent cycle has been visited. This bounds scheduled writer-gate
    /// ownership even when a database has millions of existing rollup chunks.
    /// Returns `(chunks_written, buckets_written, more_groups_in_cycle)`.
    pub fn rollup_bounded(&self, max_groups: usize) -> EngineResult<(usize, usize, bool)> {
        if max_groups == 0 {
            return Err("bounded rollup requires a positive group budget".into());
        }
        let out = self.rollup_inner(Some(max_groups))?;
        if !out.2 {
            // A cycle is complete: what it and the cycles before it wrote
            // in pieces is put together.
            self.merge_rollups()?;
        }
        Ok(out)
    }

    /// `rollup_bounded` for one step of maintenance sweep `sweep`: at most
    /// one complete rollup cycle per sweep. A sweep keeps stepping while
    /// compaction has work; without this, every step after the rollup
    /// cycle wrapped began a new cycle over unchanged data, so a sweep of
    /// a few hundred steps ran tens of cycles (#123). `sweep` identifies
    /// the sweep (the host's sweep counter); 0 is reserved for "none".
    pub fn rollup_bounded_for_sweep(
        &self,
        max_groups: usize,
        sweep: u64,
    ) -> EngineResult<(usize, usize, bool)> {
        if sweep == 0 {
            return Err("rollup sweep identifier must be positive".into());
        }
        if max_groups == 0 {
            return Err("bounded rollup requires a positive group budget".into());
        }
        if self.rollup_cycle_done_sweep.load(Ordering::Relaxed) == sweep {
            // The cycle is done; what remains of this sweep's rollup work is
            // its merges, a bounded batch per step. They were one
            // transaction over every group, which at 550k series rewrote
            // ~2M hourly chunks in one step every four hours.
            let (written, more) = self.rollup_merge_step(max_groups)?;
            return Ok((written, 0, more));
        }
        let (chunks, buckets, more) = self.rollup_inner(Some(max_groups))?;
        if more {
            return Ok((chunks, buckets, true));
        }
        self.rollup_cycle_done_sweep.store(sweep, Ordering::Relaxed);
        // Merges are planned by the steps that follow, and only if a rollup
        // chunk may have changed since they were last planned for every
        // series, or the last sweep left its merges unfinished.
        let mut plan = self.rollup_merge_plan_lock();
        let unfinished = !plan.groups.is_empty() || plan.from.is_some();
        if self.rollup_merge_due.swap(false, Ordering::Relaxed) || unfinished {
            plan.groups.clear();
            plan.from = Some(i64::MIN);
        }
        Ok((chunks, buckets, plan.from.is_some()))
    }

    fn rollup_merge_plan_lock(&self) -> MutexGuard<'_, RollupMergePlan> {
        self.rollup_merge_plan
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// The coverage end a tier of resolution `r` is rolled up to when the
    /// newest raw sample is at `high_water`: its last bucket with a full
    /// bucket of settle behind it.
    fn rollup_produce_to(high_water: i64, r: i64) -> Option<i64> {
        let limit = high_water.checked_sub(r)?;
        let last_bucket = limit.checked_sub(r - 1)?.div_euclid(r) * r;
        Some(last_bucket + r - 1)
    }

    fn rollup_inner(&self, max_groups: Option<usize>) -> EngineResult<(usize, usize, bool)> {
        let tiers = self.rollup_tiers();
        if tiers.is_empty() {
            self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
            return Ok((0, 0, false));
        }
        // A bounded cycle reads its series and the newest sample from the
        // index once, at its start: a step is then its budget, not two walks
        // of every chunk there is. A series or a sample that arrives
        // meanwhile is the next cycle's; a series that retention removes
        // meanwhile has nothing to read.
        let cycle_under_way = max_groups.is_some()
            && self.rollup_maintenance_cursor.load(Ordering::Relaxed) > 0
            && !self.rollup_cycle_series_lock().is_empty()
            && self.rollup_cycle_high_water.load(Ordering::Relaxed) != i64::MIN;
        let (high_water, series_ids): (i64, Vec<i64>) = if cycle_under_way {
            (
                self.rollup_cycle_high_water.load(Ordering::Relaxed),
                self.rollup_cycle_series_lock().clone(),
            )
        } else {
            let Some(high_water) = self.raw_high_water() else {
                self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
                return Ok((0, 0, false));
            };
            // Every tier settled to the coverage end it would be rolled up
            // to now: the cycle would pass over each of them, so it does
            // not begin, and the series are not read from the index for
            // it.
            let all_settled = {
                let settled = self
                    .rollup_settled
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                tiers.iter().all(|tier| {
                    Self::rollup_produce_to(high_water, tier.resolution)
                        .is_some_and(|to| settled.get(&tier.resolution) == Some(&to))
                })
            };
            if all_settled {
                self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
                return Ok((0, 0, false));
            }
            let ids = self.series_in_index();
            *self.rollup_cycle_series_lock() = ids.clone();
            self.rollup_cycle_high_water
                .store(high_water, Ordering::Relaxed);
            (high_water, ids)
        };

        if series_ids.is_empty() {
            self.rollup_maintenance_cursor.store(0, Ordering::Relaxed);
            return Ok((0, 0, false));
        }
        let group_count = tiers
            .len()
            .checked_mul(series_ids.len())
            .ok_or_else(|| "rollup maintenance group count exceeds usize::MAX".to_string())?;
        // A step writes at most its budget of chunks, and looks at up to
        // ROLLUP_STEP_SCAN_FACTOR times as many groups to find them.
        let (group_start, scan_end, write_limit) = match max_groups {
            None => (0, group_count, usize::MAX),
            Some(limit) => {
                let start = self
                    .rollup_maintenance_cursor
                    .load(Ordering::Relaxed)
                    .min(group_count);
                let end = start
                    .saturating_add(limit.saturating_mul(ROLLUP_STEP_SCAN_FACTOR))
                    .min(group_count);
                (start, end, limit)
            }
        };

        let mut batch: Vec<EncodedRollupChunk> = Vec::new();
        let mut group_end = group_start;
        // Watermarks are read a stretch of groups at a time: a step looks
        // at tens of thousands of groups, nearly all with nothing due, and
        // the store answers a stretch in one statement.
        let mut watermarks: HashMap<i64, i64> = HashMap::new();
        let mut watermarks_end = group_start;
        // The series of the stretch that have a raw chunk to roll up:
        // asking that of the index for the whole stretch
        // replaces a read of each series' chunks, nearly all of which find
        // nothing (a statement a group, and tens of thousands a step).
        let mut due: Option<HashSet<i64>> = None;
        // The coverage end a tier is rolled up to: its last bucket with a
        // full bucket of settle behind it.
        let produce_to_for = |r: i64| Self::rollup_produce_to(high_water, r);
        let mut scan_end = scan_end;
        let mut settled_now: Vec<(i64, i64)> = Vec::new();
        let settled_before: HashMap<i64, i64> = self
            .rollup_settled
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut group_ordinal = group_start;
        while group_ordinal < scan_end {
            if batch.len() >= write_limit {
                break;
            }
            let tier = &tiers[group_ordinal / series_ids.len()];
            let tier_end = (group_ordinal / series_ids.len() + 1) * series_ids.len();
            if group_ordinal % series_ids.len() == 0 {
                // Entering a tier. One that an earlier cycle settled to the
                // coverage end it would be rolled up to now has nothing to
                // do: pass over it, at no cost to this step's scan.
                let settled = produce_to_for(tier.resolution)
                    .is_some_and(|to| settled_before.get(&tier.resolution) == Some(&to));
                if settled {
                    scan_end = scan_end.saturating_add(series_ids.len()).min(group_count);
                    group_ordinal = tier_end;
                    group_end = tier_end;
                    continue;
                }
                *self
                    .rollup_tier_started
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) =
                    Some((tier.resolution, high_water));
            }
            group_end = group_ordinal + 1;
            let sid = series_ids[group_ordinal % series_ids.len()];
            'group: {
                if group_ordinal >= watermarks_end {
                    // To the end of the stretch, of the scan, or of this tier,
                    // whichever comes first.
                    watermarks_end = group_ordinal
                        .saturating_add(ROLLUP_WATERMARK_STRETCH)
                        .min(scan_end)
                        .min(tier_end);
                    let first = group_ordinal % series_ids.len();
                    let stretch = &series_ids[first..first + (watermarks_end - group_ordinal)];
                    watermarks = self.rollup_watermarks(tier.resolution, stretch)?;
                    due = match produce_to_for(tier.resolution) {
                        Some(produce_to) => {
                            let covered: Vec<(i64, Option<i64>)> = stretch
                                .iter()
                                .map(|sid| (*sid, watermarks.get(sid).copied()))
                                .collect();
                            Some(
                                self.store
                                    .series_with_raw_between(&covered, produce_to)
                                    .map_err(|err| format!("rollup candidate read failed: {err}"))?
                                    .into_iter()
                                    .collect(),
                            )
                        }
                        None => None,
                    };
                }
                let r = tier.resolution;
                // The oldest bucket the tier's retention keeps, measured
                // as apply_retention measures it (never from past a day
                // ahead of the wall clock), less one bucket of slack.
                let tier_floor = (tier.retention > 0)
                    .then(|| {
                        Self::retention_high_water(high_water)
                            .saturating_sub(tier.retention)
                            .saturating_sub(r)
                            .div_euclid(r)
                            .checked_mul(r)
                    })
                    .flatten();
                // Eligible buckets: B + R - 1 <= high_water - R (one full
                // bucket of settle). produce_to is that last coverage end.
                let Some(produce_to) = produce_to_for(r) else {
                    break 'group;
                };
                // Nothing stored to roll up: the read below would find no
                // sample.
                if due.as_ref().is_some_and(|due| !due.contains(&sid)) {
                    break 'group;
                }
                let watermark = watermarks.get(&sid).copied();
                let start = match watermark {
                    Some(w) if w >= produce_to => break 'group,
                    Some(w) => w.saturating_add(1),
                    None => i64::MIN,
                };
                // Nothing the tier's retention would delete at once: an
                // idle series whose rollups expired lost its watermark and
                // was rolled up, and deleted, again every cycle (#185).
                let start = match tier_floor {
                    Some(floor) if floor > start => floor,
                    _ => start,
                };
                if start > produce_to {
                    break 'group;
                }
                let mut samples = self.query_range_by_id(sid, start, produce_to)?;
                // A sample whose bucket start is below i64::MIN has no
                // bucket at this resolution; it stays raw. Failing on it
                // stopped rollups for every series (#179).
                samples.retain(|(ts, _)| ts.div_euclid(r).checked_mul(r).is_some());
                if samples.is_empty() {
                    break 'group;
                }
                let buckets = rollup_buckets(&samples, r)?;
                let payload = encode_rollup_payload(&buckets)?;
                // encode_rollup_payload already rejected counts over
                // u32::MAX, so this cannot wrap.
                let bucket_count = u32::try_from(buckets.len()).map_err(|_| {
                    format!("rollup chunk: {} buckets exceeds u32::MAX", buckets.len())
                })?;
                batch.push(EncodedRollupChunk {
                    series_id: sid,
                    resolution: r,
                    min_ts: buckets[0].bucket_ts,
                    max_ts: buckets[buckets.len() - 1].bucket_ts + r - 1,
                    bucket_count,
                    payload,
                });
            }
            // The last group of a tier, in the cycle that began the tier:
            // every group of it has been looked at as of this high water.
            if group_end == tier_end {
                let began = *self
                    .rollup_tier_started
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if began == Some((tier.resolution, high_water)) {
                    if let Some(produce_to) = produce_to_for(tier.resolution) {
                        settled_now.push((tier.resolution, produce_to));
                    }
                }
            }
            group_ordinal += 1;
        }
        let more = max_groups.is_some() && group_end < group_count;
        if batch.is_empty() {
            self.rollup_settle(&settled_now);
            self.rollup_maintenance_cursor
                .store(if more { group_end } else { 0 }, Ordering::Relaxed);
            return Ok((0, 0, more));
        }

        // NO engine locks here: multi-row store DML can re-enter the
        // vtab's savepoint hooks (invariant 1).
        let locs = self
            .store
            .put_rollup_chunks(&batch)
            .map_err(|err| format!("rollup chunk write failed: {err}"))?;
        if locs.len() != batch.len() {
            return Err(format!(
                "rollup store wrote {} of {} chunks",
                locs.len(),
                batch.len()
            ));
        }
        self.raise_rollup_frontier(&batch);

        let buckets_total: usize = batch.iter().map(|c| c.bucket_count as usize).sum();
        // New pieces to put together.
        self.rollup_merge_due.store(true, Ordering::Relaxed);
        // The rows just written are the index entries.
        let single = batch.iter().filter(|chunk| chunk.bucket_count == 1).count();
        self.rollups_moved((batch.len(), single), (0, 0));
        self.rollup_settle(&settled_now);
        self.rollup_maintenance_cursor
            .store(if more { group_end } else { 0 }, Ordering::Relaxed);
        Ok((batch.len(), buckets_total, more))
    }

    /// Every series with a chunk in the raw tier, in order.
    fn series_in_index(&self) -> Vec<i64> {
        self.chunk_series_ids()
    }

    /// Read rolled buckets for one series/tier overlapping [start, stop].
    /// Sequential and rayon-free — vtab-callback safe. Only SETTLED
    /// (rolled) buckets are returned; the raw tail is raw's job.
    pub fn query_rollup_by_id(
        &self,
        series_id: i64,
        resolution: i64,
        start: i64,
        stop: i64,
    ) -> EngineResult<Vec<RollupBucket>> {
        if resolution <= 0 {
            return Err(format!("resolution must be positive, got {resolution}"));
        }
        let metas: Vec<ChunkMeta> = self
            .rollup_metas_for(resolution, &[series_id], start, stop)?
            .pop()
            .unwrap_or_default();
        let mut out = Vec::new();
        for meta in metas {
            let bytes = self
                .store
                .read_chunk(&meta.loc)
                .map_err(|err| format!("rollup chunk read failed: {err}"))?;
            let payload = &bytes.data[bytes.ts_range.clone()];
            let buckets = decode_rollup_payload(payload)?;
            out.extend(buckets.into_iter().filter(|b| {
                b.bucket_ts <= stop && b.bucket_ts.saturating_add(resolution - 1) >= start
            }));
        }
        Ok(out)
    }

    /// Read one explicit rollup tier for an ordered series batch. This is the
    /// callback-safe packed-TVF primitive: one transition guard and one store
    /// batch read replace a separate SQLite chunk lookup per series. Results
    /// retain the input series-id order, including empty vectors.
    pub fn query_rollup_batch_by_id(
        &self,
        series_ids: &[i64],
        resolution: i64,
        start: i64,
        stop: i64,
    ) -> EngineResult<Vec<(i64, Vec<RollupBucket>)>> {
        if resolution <= 0 {
            return Err(format!("resolution must be positive, got {resolution}"));
        }

        let matching: Vec<Vec<ChunkMeta>> =
            self.rollup_metas_for(resolution, series_ids, start, stop)?;
        let locs: Vec<ChunkLoc> = matching
            .iter()
            .flat_map(|chunks| chunks.iter().map(|meta| meta.loc.clone()))
            .collect();
        let chunk_bytes = self
            .store
            .read_chunks(&locs)
            .map_err(|err| format!("rollup chunk read failed: {err}"))?;
        if chunk_bytes.len() != locs.len() {
            return Err(format!(
                "batch rollup read returned {} payloads for {} locations",
                chunk_bytes.len(),
                locs.len()
            ));
        }

        let mut payloads = chunk_bytes.into_iter();
        let mut result = Vec::with_capacity(series_ids.len());
        for (&series_id, chunks) in series_ids.iter().zip(matching) {
            let mut buckets = Vec::new();
            for _meta in chunks {
                let bytes = payloads
                    .next()
                    .ok_or_else(|| "batch rollup payload order underflow".to_string())?;
                let payload = &bytes.data[bytes.ts_range.clone()];
                buckets.extend(
                    decode_rollup_payload(payload)?
                        .into_iter()
                        .filter(|bucket| {
                            bucket.bucket_ts <= stop
                                && bucket.bucket_ts.saturating_add(resolution - 1) >= start
                        }),
                );
            }
            result.push((series_id, buckets));
        }
        debug_assert!(payloads.next().is_none());
        Ok(result)
    }

    /// Per-tier retention: drop rollup chunks whose coverage ended before
    /// `cutoff`, a bounded batch of them, in the caller's transaction.
    fn delete_rollups_before(&self, resolution: i64, cutoff: i64) -> (usize, bool, Vec<String>) {
        let _transition = self.transition_write();
        self.delete_rollup_rows(
            Some(resolution),
            Some(cutoff),
            None,
            ROLLUP_RETENTION_DELETE_BATCH,
        )
    }

    /// One bounded batch of rollup rows deleted: the store finds the
    /// victims, and the host transaction undoes the delete if it rolls
    /// back. Returns (deleted, more_may_remain, errors). The caller holds
    /// the transition lock.
    fn delete_rollup_rows(
        &self,
        resolution: Option<i64>,
        before: Option<i64>,
        after: Option<i64>,
        max_chunks: usize,
    ) -> (usize, bool, Vec<String>) {
        let mut victims =
            match self
                .store
                .rollup_victims(resolution, before, after, max_chunks.saturating_add(1))
            {
                Ok(victims) => victims,
                Err(error) => return (0, false, vec![error]),
            };
        let more = victims.len() > max_chunks;
        victims.truncate(max_chunks);
        if victims.is_empty() {
            return (0, false, Vec::new());
        }
        let locs: Vec<ChunkLoc> = victims.iter().map(|(loc, _)| loc.clone()).collect();
        let errors = self.store.delete_chunks(&locs);
        if !errors.is_empty() {
            self.chunks_changed();
            return (0, more, errors);
        }
        let single = victims.iter().filter(|(_, buckets)| *buckets == 1).count();
        self.rollups_moved((0, 0), (victims.len(), single));
        // A series whose rollups have gone is rolled up again from what
        // raw samples it still has.
        self.rollup_unsettle();
        (victims.len(), more, Vec::new())
    }

    /// Repair inverse of [`Self::delete_rollups_before`]: drop rollup chunks
    /// for `resolution` whose coverage *begins* after `after_ts`, in one
    /// bounded batch. Returns (deleted, more_may_remain, errors).
    fn delete_rollups_after(&self, resolution: i64, after_ts: i64) -> (usize, bool, Vec<String>) {
        let _transition = self.transition_write();
        self.delete_rollup_rows(
            Some(resolution),
            None,
            Some(after_ts),
            ROLLUP_RETENTION_DELETE_BATCH,
        )
    }

    /// Delete one bounded batch of persisted rollup rows across every tier.
    /// Callers must disable the ladder first or maintenance could recreate the
    /// rows. Returns (deleted, more_may_remain, errors).
    pub fn clear_rollups_batch(&self) -> (usize, bool, Vec<String>) {
        self.clear_rollups_bounded(ROLLUP_CLEAR_DELETE_BATCH)
    }

    /// Delete at most `max_chunks` persisted rollup rows. This smaller public
    /// primitive lets a host align cleanup with its own maintenance transaction
    /// budget instead of using the larger operator-oriented default batch.
    pub fn clear_rollups_bounded(&self, max_chunks: usize) -> (usize, bool, Vec<String>) {
        let _transition = self.transition_write();
        if max_chunks == 0 {
            return (0, self.rollup_totals().0 > 0, Vec::new());
        }
        let (deleted, more, mut errors) = self.delete_rollup_rows(None, None, None, max_chunks);
        // Every rollup is gone: the next pass rolls up all the raw samples
        // there are, late or not.
        if !more && errors.is_empty() {
            if let Err(error) = self.store.drop_rollup_late(None) {
                errors.push(format!("late-write marks: {error}"));
            }
        }
        (deleted, more, errors)
    }

    // ── Chunk reading ────────────────────────────────────────────────

    /// Read one chunk through the store and decode the points in
    /// [t_start, t_end]. The store handles file formats and caching;
    /// the engine handles payload decoding (pco vs raw).
    fn read_chunk_data(
        &self,
        meta: &ChunkMeta,
        t_start: i64,
        t_end: i64,
    ) -> Result<Vec<(i64, f64)>, String> {
        let bytes = self.store.read_chunk(&meta.loc)?;
        Self::decode_chunk_data(meta, &bytes, t_start, t_end)
    }

    fn decode_chunk_data(
        meta: &ChunkMeta,
        bytes: &ChunkBytes,
        t_start: i64,
        t_end: i64,
    ) -> Result<Vec<(i64, f64)>, String> {
        let mut out = Vec::new();
        Self::decode_chunk_into(
            meta,
            bytes,
            t_start,
            t_end,
            &mut DecodeScratch::default(),
            &mut out,
        )?;
        Ok(out)
    }

    /// Decode one chunk's points within `[t_start, t_end]`, appending them to
    /// `out`. `scratch` holds the decoded columns between calls, so a caller
    /// decoding many chunks allocates them once.
    fn decode_chunk_into(
        meta: &ChunkMeta,
        bytes: &ChunkBytes,
        t_start: i64,
        t_end: i64,
        scratch: &mut DecodeScratch,
        out: &mut Vec<(i64, f64)>,
    ) -> Result<(), String> {
        let (ts_data, val_data) = (bytes.ts(), bytes.val());
        let DecodeScratch {
            ts: timestamps,
            val: values,
            ints,
        } = scratch;
        if meta.encoding == ENC_PCO_V2 {
            let n = meta.point_count as usize;
            if n > timeless_codec::MAX_BLOCK_ENTRIES {
                return Err(format!(
                    "chunk claims {} points in {:?} (limit {})",
                    meta.point_count,
                    meta.loc,
                    timeless_codec::MAX_BLOCK_ENTRIES
                ));
            }
            crate::chunk_codec::decode_timestamps(ts_data, n, timestamps)
                .map_err(|err| format!("chunk timestamps in {:?}: {err}", meta.loc))?;
            crate::chunk_codec::decode_values(val_data, n, ints, values)
                .map_err(|err| format!("chunk values in {:?}: {err}", meta.loc))?;
        } else if meta.encoding == ENC_RAW {
            if ts_data.len() % 8 != 0 || val_data.len() % 8 != 0 {
                return Err(format!("raw payload misaligned in {:?}", meta.loc));
            }
            timestamps.clear();
            timestamps.extend(
                ts_data
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|b| i64::from_be_bytes(*b)),
            );
            values.clear();
            values.extend(
                val_data
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|b| f64::from_be_bytes(*b)),
            );
        } else {
            // Bounded by the index's point count (checked below): a
            // corrupt payload cannot drive the allocation, and a payload
            // holding anything but exactly point_count values fails the
            // length checks that follow.
            let n = meta.point_count as usize;
            if meta.point_count as usize > timeless_codec::MAX_BLOCK_ENTRIES {
                return Err(format!(
                    "chunk claims {} points in {:?} (limit {})",
                    meta.point_count,
                    meta.loc,
                    timeless_codec::MAX_BLOCK_ENTRIES
                ));
            }
            timeless_codec::pco_decompress_capped_into(ts_data, n, "chunk timestamps", timestamps)?;
            timeless_codec::pco_decompress_capped_into(val_data, n, "chunk values", values)?;
        }
        if timestamps.len() != values.len() {
            return Err(format!(
                "timestamp/value length mismatch in {:?}: {} vs {}",
                meta.loc,
                timestamps.len(),
                values.len()
            ));
        }
        if timestamps.len() != meta.point_count as usize {
            return Err(format!(
                "chunk holds {} points but index claims {} in {:?}",
                timestamps.len(),
                meta.point_count,
                meta.loc
            ));
        }
        out.reserve(timestamps.len());
        out.extend(
            timestamps
                .iter()
                .zip(values.iter())
                .filter(|(ts, _)| **ts >= t_start && **ts <= t_end)
                .map(|(ts, value)| (*ts, *value)),
        );
        Ok(())
    }

    /// Decode a series' chunks into `out` in write order: the order
    /// [`Self::sort_and_dedupe_last_write`] needs so the last write for a
    /// timestamp wins. Same result as decoding each chunk and calling
    /// [`Self::join_in_write_order`], without a vector per chunk.
    fn decode_in_write_order<'a>(
        chunks: impl IntoIterator<Item = (&'a ChunkMeta, &'a ChunkBytes)>,
        t_start: i64,
        t_end: i64,
        scratch: &mut DecodeScratch,
        out: &mut Vec<(i64, f64)>,
    ) -> Result<(), String> {
        let mut chunks: Vec<(&ChunkMeta, &ChunkBytes)> = chunks.into_iter().collect();
        chunks.sort_by_key(|(meta, _)| meta.write_sequence());
        for (meta, bytes) in chunks {
            Self::decode_chunk_into(meta, bytes, t_start, t_end, scratch, out)?;
        }
        Ok(())
    }

    // ── Retention ────────────────────────────────────────────────────

    /// F2: configure the automatic retention window (NATIVE ts units;
    /// None disables). Idempotent — called at every connect with the
    /// persisted table setting.
    /// [`Self::set_retention`] inside the host's transaction: a rollback
    /// (outer or to a savepoint) puts the previous window back, as it puts
    /// back the `_meta` row that records it. Without this, a rolled-back
    /// `retention:` command was still enforced later in the transaction
    /// and deleted data (#166).
    pub fn set_retention_transactional(&self, native: Option<i64>) {
        let mut journal = self.txn_guard();
        if let Some(journal) = journal.as_deref_mut() {
            let before = self.retention_native.load(Ordering::Relaxed);
            journal.retention_before.get_or_insert(before);
        }
        self.set_retention(native);
    }

    pub fn set_retention(&self, native: Option<i64>) {
        let native = native.unwrap_or(0).max(0);
        if self.retention_native.swap(native, Ordering::Relaxed) != native {
            self.retention_floor.store(i64::MIN, Ordering::Relaxed);
        }
    }

    /// Apply the configured retention window, if any. Cutoff is DATA
    /// time: (max queryable ts) - retention — deterministic, replay-safe,
    /// and inert for pure backfills (invariant 5 in FEATURE_PLAN.md).
    /// The high-water mark is derived on demand from the chunk index +
    /// buffers, so the write hot path pays nothing.
    ///
    /// Called by the maintenance wrappers AFTER their transition guard
    /// is released (delete_before takes it again); must never run under
    /// an engine lock. Manual `prune:<ts>` is unaffected.
    /// The high water retention is measured from: the newest stored
    /// timestamp, but never further ahead than a day past the wall clock.
    fn retention_high_water(high_water: i64) -> i64 {
        /// How far past the wall clock a stored timestamp may move the
        /// retention high water.
        const RETENTION_FUTURE_SLACK_SECS: i64 = 86_400;
        high_water.min(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(i64::MAX, |now| {
                    i64::try_from(now.as_secs()).unwrap_or(i64::MAX)
                })
                .saturating_add(RETENTION_FUTURE_SLACK_SECS),
        )
    }

    pub fn apply_retention(&self) -> EngineResult<usize> {
        let retention = self.retention_native.load(Ordering::Relaxed);
        let tiers: Vec<RollupTier> = self
            .rollup_tiers()
            .into_iter()
            .filter(|t| t.retention > 0)
            .collect();
        if retention == 0 && tiers.is_empty() {
            return Ok(0);
        }
        // One advance guard for raw + all tiers, tracking the high-water
        // mark itself; the slice is 1/16 of the SMALLEST active window.
        let window_min = std::iter::once(retention)
            .filter(|&r| r > 0)
            .chain(tiers.iter().map(|t| t.retention))
            .min()
            .expect("at least one active window");
        let slice = (window_min / 16).max(1);
        let floor = self.retention_floor.load(Ordering::Relaxed);
        // The guard on an upper bound first: if even that has not advanced
        // a slice, neither has the high water, and the walk that computes
        // it — every chunk and buffer, on every 10 s flush — is skipped.
        if floor != i64::MIN
            && self.raw_ts_upper_bound.load(Ordering::Relaxed) < floor.saturating_add(slice)
        {
            return Ok(0);
        }
        let Some(high_water) = self.raw_high_water() else {
            return Ok(0); // empty table
        };
        // Retention is measured from the newest stored timestamp, but never
        // from further ahead than a day past the wall clock: one sample in
        // the wrong unit (milliseconds in this seconds table) would put the
        // high water decades ahead and every cutoff past all real data.
        // Such a sample then outlives retention, as before; `prune-after`
        // is its repair.
        let high_water = Self::retention_high_water(high_water);
        if floor != i64::MIN && high_water < floor.saturating_add(slice) {
            return Ok(0); // hasn't advanced meaningfully since last time
        }
        let mut pruned = 0usize;
        let mut retention_complete = true;
        if retention > 0 {
            let cutoff = high_water.saturating_sub(retention);
            // In batches, as rollup retention is: enabling retention over
            // a backlog deleted every expired chunk in one transaction
            // (#185). What is left goes in the next pass.
            let (chunks, more, errors) =
                self.delete_before_bounded(cutoff, Some(RAW_RETENTION_DELETE_BATCH));
            if !errors.is_empty() {
                return Err(format!("retention prune failed: {}", errors.join("; ")));
            }
            pruned += chunks;
            retention_complete &= !more;
        }
        for tier in &tiers {
            let cutoff = high_water.saturating_sub(tier.retention);
            let (chunks, more, errors) = self.delete_rollups_before(tier.resolution, cutoff);
            if !errors.is_empty() {
                return Err(format!(
                    "rollup tier {} retention prune failed: {}",
                    tier.resolution,
                    errors.join("; ")
                ));
            }
            pruned += chunks;
            retention_complete &= !more;
        }
        if pruned > 0 {
            // What the pruned chunks were the last of is gone with them.
            self.remove_series_without_data()?;
        }
        if retention_complete {
            self.retention_floor.store(high_water, Ordering::Relaxed);
        }
        Ok(pruned)
    }

    /// Remove every series that has no chunk, no rollup chunk, and no
    /// buffered point: retention has taken the last of it, and a series
    /// that is kept after its data costs its catalog row and its label
    /// postings for as long as the store lives. Series created in the
    /// current transaction are left alone if they have points waiting.
    ///
    /// The rows go in the caller's transaction, whose rollback puts them
    /// back. Returns how many were removed.
    pub fn remove_series_without_data(&self) -> EngineResult<usize> {
        let _transition = self.transition_write();
        let mut live: HashSet<i64> = HashSet::new();
        live.extend(self.chunk_series_ids());
        // A series whose rollups cannot be listed is not one to remove:
        // fail rather than take it for one with none.
        live.extend(
            self.store
                .rollup_series_ids()
                .map_err(|err| format!("failed to list rollup series: {err}"))?,
        );
        live.extend(
            self.partitions
                .iter()
                .filter(|entry| !entry.value().timestamps.is_empty())
                .map(|entry| entry.key().series_id),
        );
        let doomed: Vec<i64> = self
            .store
            .series_ids()
            .map_err(|err| format!("failed to list series: {err}"))?
            .into_iter()
            .filter(|id| !live.contains(id))
            .collect();
        if doomed.is_empty() {
            return Ok(0);
        }
        for id in &doomed {
            // An emptied buffer is the last thing left of it.
            self.partitions.remove(&PartitionKey { series_id: *id });
            self.released_writes.remove(id);
        }
        // A rollback restores the rows itself; the journal only notes
        // that the cache may then be wrong (see rollback_txn_frame).
        if let Some(journal) = self.txn_guard().as_deref_mut() {
            journal.series_changed = true;
        }
        self.identities.clear();
        self.series_changed();
        // No engine locks here: store DML can re-enter the vtab's
        // savepoint hooks (invariant 1), as with every other store write.
        self.store
            .delete_series(&doomed)
            .map_err(|err| format!("series removal failed: {err}"))?;
        self.retention_series_removed
            .fetch_add(doomed.len() as u64, Ordering::Relaxed);
        Ok(doomed.len())
    }

    /// Drop whole raw chunks that end before `before_ts`, in the caller's
    /// transaction. Returns (chunks, rows, errors); a chunk is a row.
    pub fn delete_before(&self, before_ts: i64) -> (usize, usize, Vec<String>) {
        let (chunks, _, errors) = self.delete_before_bounded(before_ts, None);
        (chunks, chunks, errors)
    }

    /// [`Self::delete_before`] of at most `max_chunks` chunks. Returns
    /// (chunks deleted, whether more are due, errors).
    fn delete_before_bounded(
        &self,
        before_ts: i64,
        max_chunks: Option<usize>,
    ) -> (usize, bool, Vec<String>) {
        let _transition = self.transition_write();
        let mut locs = match self.store.chunk_locs_outside(Some(before_ts), None) {
            Ok(locs) => locs,
            Err(error) => return (0, false, vec![error]),
        };
        let more = max_chunks.is_some_and(|max| locs.len() > max);
        if let Some(max) = max_chunks {
            locs.truncate(max);
        }
        let mut errors = self.store.delete_chunks(&locs);
        if !locs.is_empty() {
            // A series may have lost its last raw chunk: its rollup pieces
            // are then put together whatever their sizes.
            self.rollup_merge_due.store(true, Ordering::Relaxed);
        }
        // A late write's samples before the cutoff are gone: what the
        // rollup holds of that span is all there is to read. (A mark whose
        // raw samples are still stored is kept, so a partial batch is safe.)
        if errors.is_empty() {
            if let Err(error) = self.store.drop_rollup_late(Some(before_ts)) {
                errors.push(format!("late-write marks: {error}"));
            }
        }
        self.chunks_changed();
        (locs.len(), more, errors)
    }

    /// Repair inverse of [`Self::delete_before`]: drop whole raw chunks whose
    /// coverage *begins* after `after_ts`. Block-granular: a chunk straddling
    /// the cutoff is retained.
    pub fn delete_after(&self, after_ts: i64) -> (usize, usize, Vec<String>) {
        let _transition = self.transition_write();
        let locs = match self.store.chunk_locs_outside(None, Some(after_ts)) {
            Ok(locs) => locs,
            Err(error) => return (0, 0, vec![error]),
        };
        let errors = self.store.delete_chunks(&locs);
        if !locs.is_empty() {
            self.rollup_merge_due.store(true, Ordering::Relaxed);
        }
        self.chunks_changed();
        (locs.len(), locs.len(), errors)
    }

    /// Delete what matches a scope from a window: the raw and rollup chunks
    /// of the matched series whose coverage overlaps `[start, stop]` — a
    /// chunk straddling either edge is deleted whole, so the window is
    /// widened to whole chunks — and every series left with nothing to
    /// show. The rows go in the caller's transaction, whose rollback puts
    /// them back. Counts report what was deleted, never what the window
    /// held, so a caller can widen its expectations to the chunk boundary.
    pub fn delete_by_scope(
        &self,
        series_ids: &[i64],
        start: i64,
        stop: i64,
    ) -> EngineResult<DeleteScopeOutcome> {
        let mut outcome = DeleteScopeOutcome::default();
        if series_ids.is_empty() || start > stop {
            return Ok(outcome);
        }
        {
            let _transition = self.transition_write();

            let raw_metas = self.chunk_metas_batch(series_ids, start, stop)?;
            let raw_locs: Vec<ChunkLoc> = raw_metas
                .into_iter()
                .flatten()
                .map(|meta| meta.loc.clone())
                .collect();
            if !raw_locs.is_empty() {
                let errors = self.store.delete_chunks(&raw_locs);
                if !errors.is_empty() {
                    return Err(format!(
                        "scoped raw chunk delete failed: {}",
                        errors.join("; ")
                    ));
                }
                outcome.raw_chunks = raw_locs.len();
                // A series may have lost its last raw chunk: its rollup pieces
                // are then put together whatever their sizes.
                self.rollup_merge_due.store(true, Ordering::Relaxed);
            }

            for resolution in self.rollup_resolutions() {
                let metas = self
                    .store
                    .rollup_metas_for(resolution, series_ids, start, stop)
                    .map_err(|error| format!("scoped rollup lookup failed: {error}"))?;
                if metas.is_empty() {
                    continue;
                }
                let locs: Vec<ChunkLoc> =
                    metas.iter().map(|chunk| chunk.meta.loc.clone()).collect();
                let single_bucket = metas
                    .iter()
                    .filter(|chunk| chunk.meta.point_count == 1)
                    .count();
                let errors = self.store.delete_chunks(&locs);
                if !errors.is_empty() {
                    return Err(format!(
                        "scoped rollup chunk delete failed: {}",
                        errors.join("; ")
                    ));
                }
                outcome.rollup_chunks += locs.len();
                self.rollups_moved((0, 0), (locs.len(), single_bucket));
                self.rollup_unsettle();
            }
        }

        self.chunks_changed();
        // The catalog cleanup takes its own transition — a scoped delete
        // holds it only for the chunk work, never across a call that does.
        outcome.series_removed = self.remove_series_without_data()?;
        Ok(outcome)
    }

    /// Operator repair for chunks stored under a mistaken timestamp unit (a
    /// collector emitting milliseconds into a seconds store lands samples
    /// tens of thousands of years out). Such chunks never match a query and,
    /// being newer than every retention cutoff, are never removed by
    /// retention. Drops raw and rollup chunks whose coverage begins after
    /// `after_ts`. Rollup deletion is batch-bounded; call again while `more`
    /// is true. Returns (deleted, more_may_remain, errors).
    pub fn prune_after(&self, after_ts: i64) -> (usize, bool, Vec<String>) {
        let (mut deleted, _units, raw_errors) = self.delete_after(after_ts);
        if !raw_errors.is_empty() {
            return (deleted, true, raw_errors);
        }
        let mut more = false;
        for resolution in self.rollup_resolutions() {
            let (rollup_deleted, rollup_more, rollup_errors) =
                self.delete_rollups_after(resolution, after_ts);
            if !rollup_errors.is_empty() {
                return (deleted + rollup_deleted, true, rollup_errors);
            }
            deleted += rollup_deleted;
            more |= rollup_more;
        }
        (deleted, more, Vec::new())
    }

    // ── Other writers ────────────────────────────────────────────────

    /// The store's generation as the calling connection sees it. SQLite
    /// hosts call this from xSync, while the connection still sees its own
    /// final transactional state and excludes other writers, and hand it
    /// to [`Self::txn_commit_published`].
    pub fn capture_catalog_generation(&self) -> EngineResult<Option<(i64, i64)>> {
        self.store
            .catalog_generation()
            .map_err(|err| format!("failed to capture catalog generation: {err}"))
    }

    /// Notice that someone else wrote to the store: another process, or an
    /// older version of this one. Nothing of the store is kept here to
    /// reload; what is kept is what was worked out from it, and that is
    /// dropped: remembered series identities and selections, the totals,
    /// and which rollup tiers had nothing left to do. Callers bind the
    /// host SQLite connection first. A no-op inside a write transaction,
    /// which excludes other writers, and when the store's generation is
    /// the one last seen.
    pub fn refresh_authoritative_state(&self) -> EngineResult<()> {
        if self.txn_active.load(Ordering::SeqCst) {
            return Ok(());
        }
        let observed = self
            .store
            .catalog_generation()
            .map_err(|err| format!("failed to read catalog generation: {err}"))?;
        let known = *self.catalog_gen_lock();
        if observed.is_some() && observed == known {
            return Ok(());
        }
        // A connection still reading a snapshot from before the last
        // commit sees an older generation. Nobody else wrote; it reads its
        // snapshot, and what is remembered of the newer store stays.
        if let (Some(observed), Some(known)) = (observed, known) {
            if (observed.1, observed.0) < (known.1, known.0) {
                return Ok(());
            }
        }
        let _transition = self.transition_write();
        let _journal = self.txn_lock();
        if self.txn_active.load(Ordering::SeqCst) {
            return Ok(());
        }
        // An older version writes series without their label postings.
        if !self.store.label_index_current().unwrap_or(false) {
            self.store
                .ensure_label_index()
                .map_err(|err| format!("failed to refresh label index: {err}"))?;
        }
        // It may have removed series, and an id been used again.
        self.identities.clear();
        self.chunks_changed();
        // What it wrote may be work for any tier, and may have rolled
        // any tier further than this process knows.
        self.rollup_unsettle();
        self.forget_rollup_frontier();
        *self.catalog_gen_lock() = observed;
        Ok(())
    }

    /// F1 catalog: one row per known series with chunk-index aggregates —
    /// NO chunk decompression, so it stays cheap at any table size. It
    /// describes stored points; a transaction's own points are stored
    /// before the transaction reads, so `buffered` is always 0.
    pub fn series_overview(&self) -> Vec<SeriesOverview> {
        let chunk_agg = self.chunk_stats_all();

        let mut out: Vec<SeriesOverview> = Vec::new();
        let _ = self.visit_series(None, &mut |series_id, info| {
            let (name, labels) = (&info.metric_name, &info.labels);
            out.push({
                let chunks = chunk_agg.get(&series_id);
                SeriesOverview {
                    series_id,
                    name: name.clone(),
                    labels: labels.clone(),
                    min_ts: chunks.map(|c| c.0),
                    max_ts: chunks.map(|c| c.1),
                    disk_points: chunks.map_or(0, |c| c.2),
                    chunks: chunks.map_or(0, |c| c.3),
                    buffered: 0,
                }
            });
            Ok(std::ops::ControlFlow::Continue(()))
        });
        out.sort_by(|a, b| (&a.name, a.series_id).cmp(&(&b.name, b.series_id)));
        out
    }

    /// Catalog rows for one metric and an indexed equality subset.
    ///
    /// Unlike `series_overview`, this walks chunk-index ranges only for
    /// candidate series. SQL discovery TVFs apply regex/negative
    /// matchers to these rows before crossing the host boundary, so a
    /// selective catalog query does not pay O(all chunks) first.
    pub fn series_overview_matching(
        &self,
        metric_name: &str,
        label_filter: &Labels,
    ) -> Vec<SeriesOverview> {
        let series_ids = self
            .select_series_ids(metric_name, label_filter)
            .unwrap_or_default();
        self.series_overview_by_ids_inner(&series_ids)
    }

    /// Catalog rows for an already selected series-id set. This lets an SQL
    /// host apply regex/negative matchers to catalog labels before it asks
    /// the engine to aggregate chunk metadata.
    pub fn series_overview_by_ids(&self, series_ids: &[i64]) -> Vec<SeriesOverview> {
        self.series_overview_by_ids_inner(series_ids)
    }

    /// One catalog row, built on demand. A streaming cursor calls this per row
    /// so a full-catalog read never holds every series' cloned labels in
    /// memory at once. It reads index entries only, never chunk bytes.
    pub fn series_overview_by_id(&self, series_id: i64) -> Option<SeriesOverview> {
        let SeriesInfo {
            metric_name: name,
            labels,
        } = self.series_info(series_id).ok().flatten()?;

        let stats = self.chunk_stats(&[series_id]).remove(&series_id);
        Some(SeriesOverview {
            series_id,
            name,
            labels,
            min_ts: stats.map(|stats| stats.0),
            max_ts: stats.map(|stats| stats.1),
            disk_points: stats.map_or(0, |stats| stats.2),
            chunks: stats.map_or(0, |stats| stats.3),
            buffered: 0,
        })
    }

    fn series_overview_by_ids_inner(&self, series_ids: &[i64]) -> Vec<SeriesOverview> {
        self.series_overview_of(self.series_infos(series_ids).unwrap_or_default())
    }

    /// Catalog rows for series whose names and labels the caller already
    /// holds, so a selection that read them once does not read them again.
    pub fn series_overview_for(&self, infos: Vec<(i64, SeriesInfo)>) -> Vec<SeriesOverview> {
        self.series_overview_of(infos)
    }

    fn series_overview_of(&self, infos: Vec<(i64, SeriesInfo)>) -> Vec<SeriesOverview> {
        let candidates: Vec<(i64, String, Labels)> = infos
            .into_iter()
            .map(|(id, info)| (id, info.metric_name, info.labels))
            .collect();

        let ids: Vec<i64> = candidates.iter().map(|(id, _, _)| *id).collect();
        let chunk_agg = self.chunk_stats(&ids);

        let mut out = Vec::with_capacity(candidates.len());
        for (series_id, name, labels) in candidates {
            let chunks = chunk_agg.get(&series_id);
            out.push(SeriesOverview {
                series_id,
                name,
                labels,
                min_ts: chunks.map(|chunk| chunk.0),
                max_ts: chunks.map(|chunk| chunk.1),
                disk_points: chunks.map_or(0, |chunk| chunk.2),
                chunks: chunks.map_or(0, |chunk| chunk.3),
                buffered: 0,
            });
        }
        out.sort_by(|a, b| (&a.name, a.series_id).cmp(&(&b.name, b.series_id)));
        out
    }

    /// The engine's figures, with the points the open transaction has
    /// written and not yet stored counted in.
    pub fn info(&self) -> EngineInfo {
        self.info_with(true)
    }

    /// [`Self::info`] of what is stored, as the calling connection sees
    /// it. Buffered points are another connection's open transaction, or
    /// the caller's own, which it stores before it reads.
    /// One of the engine's in-memory work counters by its stats key, or
    /// `None` for any other key. Reading one needs none of the catalog
    /// totals behind [`Self::info_stored`], which rescan the catalog after
    /// every write (#172).
    pub fn work_counter(&self, key: &str) -> Option<(&'static str, u64)> {
        let (key, counter) = match key {
            "compaction_raw_steps" => ("compaction_raw_steps", &self.compaction_raw_steps),
            "compaction_raw_chunks" => ("compaction_raw_chunks", &self.compaction_raw_chunks),
            "compaction_raw_points" => ("compaction_raw_points", &self.compaction_raw_points),
            "compaction_raw_input_bytes" => (
                "compaction_raw_input_bytes",
                &self.compaction_raw_input_bytes,
            ),
            "compaction_raw_output_bytes" => (
                "compaction_raw_output_bytes",
                &self.compaction_raw_output_bytes,
            ),
            "compaction_raw_total_ns" => ("compaction_raw_total_ns", &self.compaction_raw_total_ns),
            "compaction_merge_steps" => ("compaction_merge_steps", &self.compaction_merge_steps),
            "compaction_merge_chunks" => ("compaction_merge_chunks", &self.compaction_merge_chunks),
            "compaction_merge_points" => ("compaction_merge_points", &self.compaction_merge_points),
            "compaction_merge_input_bytes" => (
                "compaction_merge_input_bytes",
                &self.compaction_merge_input_bytes,
            ),
            "compaction_merge_output_bytes" => (
                "compaction_merge_output_bytes",
                &self.compaction_merge_output_bytes,
            ),
            "compaction_merge_total_ns" => {
                ("compaction_merge_total_ns", &self.compaction_merge_total_ns)
            }
            "prometheus_ingest_batches" => {
                ("prometheus_ingest_batches", &self.prometheus_ingest_batches)
            }
            "prometheus_ingest_points" => {
                ("prometheus_ingest_points", &self.prometheus_ingest_points)
            }
            "prometheus_ingest_errors" => {
                ("prometheus_ingest_errors", &self.prometheus_ingest_errors)
            }
            "prometheus_ingest_total_ns" => (
                "prometheus_ingest_total_ns",
                &self.prometheus_ingest_total_ns,
            ),
            "self_maintenance_errors" => ("self_maintenance_errors", &self.self_maintenance_errors),
            _ => return None,
        };
        Some((key, counter.load(Ordering::Relaxed)))
    }

    pub fn info_stored(&self) -> EngineInfo {
        self.info_with(false)
    }

    fn info_with(&self, buffers: bool) -> EngineInfo {
        let series_count = self.series_count();
        let (
            (chunk_count, total_disk_points, mut oldest_ts, mut newest_ts),
            (rollup_chunk_count, rollup_single_bucket_chunks),
        ) = self.snapshot_totals();
        let partition_count = self.partitions.len();
        let buffered_points: usize = if buffers {
            self.partitions
                .iter()
                .map(|e| e.value().timestamps.len())
                .sum()
        } else {
            0
        };
        let buffer_memory = self.buffer_memory.load(Ordering::Relaxed);

        for entry in self.partitions.iter().filter(|_| buffers) {
            let buf = entry.value();
            if let Some(min_ts) = buf.timestamps.iter().min() {
                oldest_ts = match oldest_ts {
                    Some(existing) => Some(existing.min(*min_ts)),
                    None => Some(*min_ts),
                };
            }
            if let Some(max_ts) = buf.timestamps.iter().max() {
                newest_ts = match newest_ts {
                    Some(existing) => Some(existing.max(*max_ts)),
                    None => Some(*max_ts),
                };
            }
        }

        let (total_bytes, file_count) = self.store.storage_stats();
        let total_points = total_disk_points + buffered_points as u64;
        let bytes_per_point = if total_disk_points > 0 {
            total_bytes as f64 / total_disk_points as f64
        } else {
            0.0
        };

        EngineInfo {
            chunk_count,
            rollup_chunk_count,
            rollup_single_bucket_chunks,
            partition_count,
            series_count,
            disk_points: total_disk_points,
            buffered_points,
            total_points,
            total_bytes,
            bytes_per_point,
            buffer_memory,
            file_count,
            oldest_ts,
            newest_ts,
            compaction_raw_steps: self.compaction_raw_steps.load(Ordering::Relaxed),
            compaction_raw_chunks: self.compaction_raw_chunks.load(Ordering::Relaxed),
            compaction_raw_points: self.compaction_raw_points.load(Ordering::Relaxed),
            compaction_raw_input_bytes: self.compaction_raw_input_bytes.load(Ordering::Relaxed),
            compaction_raw_output_bytes: self.compaction_raw_output_bytes.load(Ordering::Relaxed),
            compaction_raw_total_ns: self.compaction_raw_total_ns.load(Ordering::Relaxed),
            compaction_merge_steps: self.compaction_merge_steps.load(Ordering::Relaxed),
            compaction_merge_chunks: self.compaction_merge_chunks.load(Ordering::Relaxed),
            compaction_merge_points: self.compaction_merge_points.load(Ordering::Relaxed),
            compaction_merge_input_bytes: self.compaction_merge_input_bytes.load(Ordering::Relaxed),
            compaction_merge_output_bytes: self
                .compaction_merge_output_bytes
                .load(Ordering::Relaxed),
            compaction_merge_total_ns: self.compaction_merge_total_ns.load(Ordering::Relaxed),
            compaction_plans: self.compaction_plans.load(Ordering::Relaxed),
            series_on_disk: true,
            chunks_on_disk: true,
            released_series: self.released_writes.len() as u64,
            flush_interval_secs: self.flush_interval_ms.load(Ordering::Relaxed) / 1000,
            series_resolve_cache_entries: self.identities.len() as u64,
            selection_cache_entries: self.identities.selections.map.len() as u64,
            compaction_planned_groups: self
                .compaction_plan_lock()
                .as_ref()
                .map_or(0, |plan| plan.groups.len() as u64),
            retention_series_removed: self.retention_series_removed.load(Ordering::Relaxed),
            rollup_merge_chunks_removed: self.rollup_merge_chunks_removed.load(Ordering::Relaxed),
            rollup_merge_chunks_written: self.rollup_merge_chunks_written.load(Ordering::Relaxed),
            prometheus_ingest_batches: self.prometheus_ingest_batches.load(Ordering::Relaxed),
            prometheus_ingest_points: self.prometheus_ingest_points.load(Ordering::Relaxed),
            prometheus_ingest_errors: self.prometheus_ingest_errors.load(Ordering::Relaxed),
            self_maintenance_errors: self.self_maintenance_errors.load(Ordering::Relaxed),
            prometheus_ingest_total_ns: self.prometheus_ingest_total_ns.load(Ordering::Relaxed),
            raw_batch_query_count: self.raw_batch_query_count.load(Ordering::Relaxed),
            raw_batch_query_total_ns: self.raw_batch_query_total_ns.load(Ordering::Relaxed),
            raw_batch_query_series_considered: self
                .raw_batch_query_series_considered
                .load(Ordering::Relaxed),
            raw_batch_query_candidate_chunks: self
                .raw_batch_query_candidate_chunks
                .load(Ordering::Relaxed),
            raw_batch_query_payload_bytes_read: self
                .raw_batch_query_payload_bytes_read
                .load(Ordering::Relaxed),
            raw_batch_query_decoded_points: self
                .raw_batch_query_decoded_points
                .load(Ordering::Relaxed),
            raw_batch_query_buffered_points_considered: self
                .raw_batch_query_buffered_points_considered
                .load(Ordering::Relaxed),
            raw_batch_query_returned_points: self
                .raw_batch_query_returned_points
                .load(Ordering::Relaxed),
            window_batch_query_count: self.window_batch_query_count.load(Ordering::Relaxed),
            window_batch_query_total_ns: self.window_batch_query_total_ns.load(Ordering::Relaxed),
            window_batch_query_series_considered: self
                .window_batch_query_series_considered
                .load(Ordering::Relaxed),
            window_batch_query_candidate_chunks: self
                .window_batch_query_candidate_chunks
                .load(Ordering::Relaxed),
            window_batch_query_payload_bytes_read: self
                .window_batch_query_payload_bytes_read
                .load(Ordering::Relaxed),
            window_batch_query_decoded_points: self
                .window_batch_query_decoded_points
                .load(Ordering::Relaxed),
            window_batch_query_buffered_points_considered: self
                .window_batch_query_buffered_points_considered
                .load(Ordering::Relaxed),
            window_batch_query_returned_points: self
                .window_batch_query_returned_points
                .load(Ordering::Relaxed),
        }
    }
}

/// What a scoped delete removed. The window is widened to whole chunks,
/// so counts report what was deleted, not what the requested window held.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DeleteScopeOutcome {
    /// Raw chunks whose coverage overlaps the window were deleted.
    pub raw_chunks: usize,
    /// Rollup chunks whose coverage overlaps the window were deleted.
    pub rollup_chunks: usize,
    /// Series left with no chunk, no rollup chunk, and no buffered point.
    pub series_removed: usize,
}

/// One catalog row from Engine::series_overview.
#[derive(Clone, Debug)]
pub struct SeriesOverview {
    pub series_id: i64,
    pub name: String,
    pub labels: Labels,
    /// Include buffered points — the queryable range, not the durable one.
    pub min_ts: Option<i64>,
    pub max_ts: Option<i64>,
    pub disk_points: u64,
    pub chunks: usize,
    pub buffered: usize,
}

/// One series' answer from [`Engine::rollup_plan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollupPlanRow {
    pub series_id: i64,
    /// Buckets held by the series' rollup chunks overlapping the window.
    pub buckets: u64,
    /// The span those chunks cover: within it, a bucket without a stored
    /// aggregate held no sample when it was rolled up.
    pub covered_from: i64,
    pub covered_to: i64,
    /// A late raw write overlapping the window made the rollup stale.
    pub late: bool,
}

pub struct EngineInfo {
    pub chunk_count: usize,
    pub rollup_chunk_count: usize,
    /// Rollup chunks holding exactly one bucket.
    pub rollup_single_bucket_chunks: usize,
    pub partition_count: usize,
    pub series_count: usize,
    pub disk_points: u64,
    pub buffered_points: usize,
    pub total_points: u64,
    pub total_bytes: u64,
    pub bytes_per_point: f64,
    pub buffer_memory: usize,
    pub file_count: usize,
    pub oldest_ts: Option<i64>,
    pub newest_ts: Option<i64>,
    pub compaction_raw_steps: u64,
    pub compaction_raw_chunks: u64,
    pub compaction_raw_points: u64,
    pub compaction_raw_input_bytes: u64,
    pub compaction_raw_output_bytes: u64,
    pub compaction_raw_total_ns: u64,
    pub compaction_merge_steps: u64,
    pub compaction_merge_chunks: u64,
    pub compaction_merge_points: u64,
    pub compaction_merge_input_bytes: u64,
    pub compaction_merge_output_bytes: u64,
    pub compaction_merge_total_ns: u64,
    /// Times a sweep was planned from the index.
    pub compaction_plans: u64,
    /// Groups the current plan still holds.
    pub compaction_planned_groups: u64,
    /// Always true: the series catalog and the chunk index are read from
    /// the store. Kept for hosts that read them from when a table could
    /// hold either in memory.
    pub series_on_disk: bool,
    pub chunks_on_disk: bool,
    /// Series whose write buffer has been released and whose last write is
    /// remembered for the compaction policy. `partition_count` is the
    /// buffers still held.
    pub released_series: u64,
    /// Seconds between the bounded maintenance steps the table takes for
    /// itself at commit; 0 when the host maintains it.
    pub flush_interval_secs: u64,
    pub series_resolve_cache_entries: u64,
    /// Selections whose answers are remembered.
    pub selection_cache_entries: u64,
    pub retention_series_removed: u64,
    pub rollup_merge_chunks_removed: u64,
    pub rollup_merge_chunks_written: u64,
    pub prometheus_ingest_batches: u64,
    pub prometheus_ingest_points: u64,
    pub prometheus_ingest_errors: u64,
    pub prometheus_ingest_total_ns: u64,
    /// Self-maintenance steps that failed; the commits that ran them did
    /// not fail (#178).
    pub self_maintenance_errors: u64,
    pub raw_batch_query_count: u64,
    pub raw_batch_query_total_ns: u64,
    pub raw_batch_query_series_considered: u64,
    pub raw_batch_query_candidate_chunks: u64,
    pub raw_batch_query_payload_bytes_read: u64,
    pub raw_batch_query_decoded_points: u64,
    pub raw_batch_query_buffered_points_considered: u64,
    pub raw_batch_query_returned_points: u64,
    pub window_batch_query_count: u64,
    pub window_batch_query_total_ns: u64,
    pub window_batch_query_series_considered: u64,
    pub window_batch_query_candidate_chunks: u64,
    pub window_batch_query_payload_bytes_read: u64,
    pub window_batch_query_decoded_points: u64,
    pub window_batch_query_buffered_points_considered: u64,
    pub window_batch_query_returned_points: u64,
}

fn compensated_add(increment: f64, sum: f64, compensation: f64) -> (f64, f64) {
    let total = sum + increment;
    let compensation = if total.is_infinite() {
        0.0
    } else if sum.abs() >= increment.abs() {
        compensation + ((sum - total) + increment)
    } else {
        compensation + ((increment - total) + sum)
    };
    (total, compensation)
}

/// F7 window operations (FEATURE_PLAN.md "The SQL query tier") — the
/// full timeless_window vocabulary. Definitions are pinned VERBATIM in
/// FEATURE_PLAN F7's semantic-line section; the property tests quote
/// them. Everything here is a mechanical, parameter-explicit fold —
/// notably NOT PromQL: no extrapolation, no lookback beyond the
/// window, no staleness inference.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum WindowOp {
    /// The original five folds (NaN-poisoning semantics unchanged).
    Agg(AggFn),
    /// last − first (engine-order ties, same rule as grid-last).
    Delta,
    /// Σ over consecutive pairs of (`v[i] − v[i−1]`) if `v[i] ≥ v[i−1]`,
    /// else `v[i]` — the stable reset-adjustment rule. The window's
    /// first sample contributes nothing.
    Increase,
    /// increase ÷ window, per NATIVE ts unit.
    Rate,
    /// Exact NEAREST-RANK percentile, q in (0, 100]: exclude NaNs,
    /// sort by f64::total_cmp, take index ceil(q/100 × n) − 1.
    /// Empty after NaN exclusion → no row.
    Percentile(f64),
    /// Trimmed mean, q in [0, 50): after the NaN-excluded sort, drop
    /// floor(n × q/100) from EACH tail, average the rest
    /// left-to-right. Empty after trimming → no row.
    TrimmedMean(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggFn {
    Avg,
    Sum,
    Min,
    Max,
    Count,
}

/// Chunk-aware statistics for one non-empty series range.
///
/// `sum` follows the engine's persisted-chunk accumulation order: points are
/// folded left-to-right within a chunk, then chunk sums and buffered points are
/// folded in index/insertion order. Callers that compare against a completely
/// flat point scan should use an explicit floating-point tolerance for
/// `sum`/`avg`; count is integer-exact and min/max preserve the engine rules.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AggregateSummary {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
}

impl AggregateSummary {
    pub fn count(self) -> u64 {
        self.count
    }

    pub fn value(self, agg: AggFn) -> f64 {
        match agg {
            AggFn::Avg => self.sum / self.count as f64,
            AggFn::Sum => self.sum,
            AggFn::Min => self.min,
            AggFn::Max => self.max,
            AggFn::Count => self.count as f64,
        }
    }
}

// ---------------------------------------------------------------------------
// Regression tests (issue #41): chunk payloads are untrusted input.
// A point count that disagrees with the payload — or a corrupt pco
// stream — must be a clean error, never an over-allocation or a
// silently short read.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod buffered_tests {
    use super::Buffered;

    #[test]
    fn one_point_is_held_in_place_and_more_behave_as_a_vector() {
        // No larger than the vector it replaces.
        assert!(std::mem::size_of::<Buffered<i64>>() <= std::mem::size_of::<Vec<i64>>());

        let mut column = Buffered::<i64>::default();
        assert!(column.is_empty());
        column.push(7);
        assert!(matches!(column, Buffered::One(7)));
        assert_eq!(&*column, &[7]);
        column.push(8);
        column.extend_from_slice(&[9, 10]);
        assert_eq!(&*column, &[7, 8, 9, 10]);

        let mut column = Buffered::<i64>::default();
        column.extend_from_slice(&[]);
        assert!(matches!(column, Buffered::Empty));
        column.extend_from_slice(&[1]);
        assert!(matches!(column, Buffered::One(1)));
        column.extend_from_slice(&[2, 3]);
        assert_eq!(column.into_vec(), vec![1, 2, 3]);
        assert_eq!(Buffered::One(4).into_vec(), vec![4]);
        assert_eq!(Buffered::<i64>::Empty.into_vec(), Vec::<i64>::new());
    }
}

#[cfg(test)]
mod decode_tests {
    use super::*;
    use std::sync::Arc;

    fn pco_chunk_meta(point_count: u32, n: usize) -> (ChunkMeta, ChunkBytes) {
        let ts: Vec<i64> = (0..n as i64).map(|i| 1_000 + i).collect();
        let vs: Vec<f64> = (0..n).map(|i| i as f64 * 0.5).collect();
        let config = pco::ChunkConfig::default();
        let ts_bytes = pco::standalone::simple_compress(&ts, &config).unwrap();
        let val_bytes = pco::standalone::simple_compress(&vs, &config).unwrap();
        let data = [ts_bytes.clone(), val_bytes.clone()].concat();
        let meta = ChunkMeta {
            min_ts: 1_000,
            max_ts: 1_000 + n as i64,
            max_ts_val: None,
            point_count,
            payload_bytes: data.len() as u64,
            min_val: 0.0,
            max_val: 0.0,
            sum_val: 0.0,
            loc: ChunkLoc::Row { rowid: 1 },
            encoding: crate::store::ENC_PCO,
        };
        let bytes = ChunkBytes {
            data: Arc::new(data.clone()),
            ts_range: 0..ts_bytes.len(),
            val_range: ts_bytes.len()..data.len(),
        };
        (meta, bytes)
    }

    #[test]
    fn chunk_point_count_mismatch_is_an_error() {
        let (meta, bytes) = pco_chunk_meta(3, 3);
        let pts = Engine::decode_chunk_data(&meta, &bytes, i64::MIN, i64::MAX).unwrap();
        assert_eq!(pts.len(), 3);
        // Index claims 5, payload holds 3: fail loudly, not short-read.
        // (The bounded pco stage fires first here; a same-sized corrupt
        // payload would fail the explicit count check instead.)
        let (mut meta5, _) = pco_chunk_meta(5, 3);
        meta5.loc = ChunkLoc::Row { rowid: 1 };
        let err = Engine::decode_chunk_data(&meta5, &bytes, i64::MIN, i64::MAX)
            .expect_err("count mismatch must fail");
        assert!(err.contains("expected 5"), "unexpected error: {err}");

        // Same mismatch on the RAW path, where no bounded pco stage
        // runs: the explicit count check fires instead.
        let mut ts_raw = Vec::new();
        let mut val_raw = Vec::new();
        for i in 0..3i64 {
            ts_raw.extend_from_slice(&(1_000 + i).to_be_bytes());
            val_raw.extend_from_slice(&((i as f64) * 0.5).to_be_bytes());
        }
        let data = [ts_raw.clone(), val_raw.clone()].concat();
        let raw_meta = ChunkMeta {
            point_count: 5,
            encoding: crate::store::ENC_RAW,
            ..meta5
        };
        let raw_bytes = ChunkBytes {
            data: Arc::new(data.clone()),
            ts_range: 0..ts_raw.len(),
            val_range: ts_raw.len()..data.len(),
        };
        let err = Engine::decode_chunk_data(&raw_meta, &raw_bytes, i64::MIN, i64::MAX)
            .expect_err("raw count mismatch must fail");
        assert!(err.contains("claims 5"), "unexpected error: {err}");
    }

    #[test]
    fn fold_min_max_sum_pins_nan_semantics() {
        // Contract (issue #42): min/max ignore NaN (IEEE minNum, same
        // as the rollup kernel's f64::min/f64::max folds), sum
        // propagates it (IEEE addition, same as PromQL). Bit-compared:
        // NaN != NaN would lie with assert_eq.
        let (min, max, sum) = Engine::fold_min_max_sum(&[1.0, f64::NAN]);
        assert_eq!((min, max), (1.0, 1.0));
        assert!(sum.is_nan());
        let (min, max, sum) = Engine::fold_min_max_sum(&[f64::NAN, 2.0, f64::NAN]);
        assert_eq!((min, max), (2.0, 2.0));
        assert!(sum.is_nan());
        let (min, max, sum) = Engine::fold_min_max_sum(&[f64::NAN]);
        assert!(min.is_nan() && max.is_nan() && sum.is_nan());
        let (min, max, sum) = Engine::fold_min_max_sum(&[]);
        assert!(min.is_nan() && max.is_nan());
        assert_eq!(sum, 0.0);
        let (min, max, sum) = Engine::fold_min_max_sum(&[3.0, -1.5, 7.25]);
        assert_eq!((min, max, sum), (-1.5, 7.25, 8.75));
    }

    #[test]
    fn corrupt_chunk_payload_is_an_error() {
        let (meta, _) = pco_chunk_meta(3, 3);
        let bytes = ChunkBytes {
            data: Arc::new(vec![0u8; 32]),
            ts_range: 0..16,
            val_range: 16..32,
        };
        assert!(
            Engine::decode_chunk_data(&meta, &bytes, i64::MIN, i64::MAX).is_err(),
            "corrupt pco payload must fail"
        );
    }
}

#[cfg(test)]
mod compaction_order_tests {
    use super::*;

    #[test]
    fn compressed_groups_keep_neighbouring_chunks_in_index_order() {
        let series = PartitionKey { series_id: 1 };
        let specs = [
            (10, 11, 2),
            (12, 17, 6),
            (17, 17, 1),
            (18, 22, 5),
            (23, 23, 1),
        ];
        let chunks: Vec<(ChunkKey, ChunkMeta)> = specs
            .into_iter()
            .enumerate()
            .map(|(i, (min_ts, max_ts, point_count))| {
                let rowid = i as i64 + 1;
                (
                    (series, min_ts, rowid as u64),
                    ChunkMeta {
                        min_ts,
                        max_ts,
                        max_ts_val: None,
                        point_count,
                        payload_bytes: 0,
                        min_val: 0.0,
                        max_val: 0.0,
                        sum_val: 0.0,
                        loc: ChunkLoc::Row { rowid },
                        encoding: crate::store::ENC_PCO,
                    },
                )
            })
            .collect();
        let mut groups = Vec::new();
        Engine::plan_metrics_compressed_groups(
            series,
            chunks.iter().map(|(key, meta)| (key, meta)).collect(),
            &mut groups,
            2,
        );
        assert!(!groups.is_empty());
        let keys: Vec<_> = groups
            .iter()
            .flat_map(|group| group.sources.iter().map(|(key, _)| *key))
            .collect();
        assert!(
            keys.windows(2).all(|pair| pair[0] < pair[1]),
            "compaction must preserve duplicate-timestamp precedence: {keys:?}"
        );
    }
}
