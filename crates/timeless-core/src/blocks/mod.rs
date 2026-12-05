//! Generic block engine for log-shaped telemetry (PLAN.md "Phase 2 —
//! logs store", Session 5). Fresh Rust implementation of the design
//! proven by timeless_logs (Elixir): entries accumulate in an in-memory
//! buffer, flush as RAW blocks, and a later 'optimize' pass compacts
//! them into zstd-compressed columnar blocks and merges small blocks
//! (bigger dictionary window = better ratio). An inverted TERM index —
//! `level:<name>` plus a selective allowlist of metadata keys — lets
//! queries skip blocks without decompressing them. Blocks are
//! LEVEL-PARTITIONED: flush writes one level-pure block per level
//! present and optimize never merges across levels, so a single
//! `level:` term identifies exactly the blocks worth reading (see
//! engine::IndexEntry for the full story and the bench numbers).
//!
//! Deliberate differences from the Elixir donor:
//!   - No GenServers / background processes: flush, optimize and prune
//!     are explicit calls, driven by the vtab command idiom.
//!   - No snapshot/disk_log index durability machinery: the BlockStore
//!     backend rides SQLite transactions, which replace all of it.
//!   - Timestamps are OPAQUE i64s — the engine never assumes a unit
//!     (logs use ms, traces will use ns; PLAN.md says the shared block
//!     code must not assume). Every ts_* config knob is "in ts units".
//!
//! Session 6 reuse note: everything here except `LogEntry` itself is
//! payload-agnostic in design; traces will reuse the block/term/merge
//! skeleton with a span payload and a trace-id side index.

pub mod codec;
pub mod engine;
pub mod mem;
/// CLP-style template compression for the codec-8 message column
/// (CLP_PLAN.md) — the codec-5 `encode_pairs_column` precedent applied
/// to message text.
pub mod template;

#[cfg(test)]
mod tests;

pub use codec::{
    decode_block, encode_block, is_raw_codec, LogProjection, CODEC_COLUMNAR, CODEC_COLUMNAR_V2,
    CODEC_RAW, CODEC_RICH_COLUMNAR, CODEC_RICH_RAW, CODEC_RICH_TEMPLATE, CODEC_ZSTD,
};
pub use engine::{
    BlockEngine, BlockEngineConfig, BlockEngineProfileSnapshot, LogQuery, LogQueryExecutionReport,
    LogQueryOrder, LogQueryStream,
};
pub use mem::MemBlockStore;

/// Log severity levels, matching the timeless_logs on-disk convention:
/// 0=debug 1=info 2=warning 3=error. Stored as one byte per entry.
pub const LEVEL_NAMES: [&str; 4] = ["debug", "info", "warning", "error"];

/// Map a level name to its byte. Strict on purpose: a typo'd level
/// silently mapped to "info" would be a data corruption, so anything
/// outside the four known names is an error.
pub fn level_from_name(name: &str) -> Result<u8, String> {
    match name {
        "debug" => Ok(0),
        "info" | "notice" => Ok(1),
        "warning" | "warn" => Ok(2),
        "error" | "critical" | "alert" | "emergency" => Ok(3),
        other => Err(format!(
            "unknown log level {other:?}; expected one of: debug, info, notice, warning, \
             warn, error, critical, alert, emergency"
        )),
    }
}

/// Canonical product spelling for every accepted severity. The four-byte
/// `level` bucket remains the partition/pruning key; this string preserves the
/// richer Logger vocabulary for exact query and migration fidelity.
pub fn canonical_severity(name: &str) -> Result<&'static str, String> {
    match name {
        "debug" => Ok("debug"),
        "info" => Ok("info"),
        "notice" => Ok("notice"),
        "warning" | "warn" => Ok("warning"),
        "error" => Ok("error"),
        "critical" => Ok("critical"),
        "alert" => Ok("alert"),
        "emergency" => Ok("emergency"),
        other => Err(format!(
            "unknown log level {other:?}; expected one of: debug, info, notice, warning, \
             warn, error, critical, alert, emergency"
        )),
    }
}

/// Byte back to name. Only call with a validated level (decode rejects
/// out-of-range bytes, push rejects out-of-range entries).
pub fn level_name(level: u8) -> &'static str {
    LEVEL_NAMES[level as usize]
}

/// One log entry — the unit the buffer holds and blocks store.
///
/// `metadata` is a flat list of (key, value) string pairs, kept SORTED
/// by key (push() enforces this). Sorted pairs give us: canonical JSON
/// output for free, binary-searchable equality filters, and identical
/// bytes for identical metadata (compression likes that too).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub ts: i64,
    /// 0=debug 1=info 2=warning 3=error (see LEVEL_NAMES).
    pub level: u8,
    /// Exact product severity. `None` is the legacy v0/block default and maps
    /// to `level_name(level)`.
    pub severity: Option<String>,
    pub message: String,
    pub metadata: Vec<(String, String)>,
    /// Canonical typed JSON object for rich logs. `None` means a legacy flat
    /// string-pair object reconstructed from `metadata` at the SQL boundary.
    pub metadata_json: Option<String>,
}

impl LogEntry {
    /// Value for `key`, if present (metadata is sorted → binary search).
    pub fn meta_value(&self, key: &str) -> Option<&str> {
        self.metadata
            .binary_search_by(|(k, _)| k.as_str().cmp(key))
            .ok()
            .map(|i| self.metadata[i].1.as_str())
    }

    pub fn severity_name(&self) -> &str {
        self.severity
            .as_deref()
            .unwrap_or_else(|| level_name(self.level))
    }

    pub fn is_rich(&self) -> bool {
        self.severity.is_some() || self.metadata_json.is_some()
    }

    /// Logical raw bytes of this entry as the public surface returns it:
    /// 8 (ts) + 1 (level) + message bytes + metadata JSON bytes
    /// (`metadata_json` verbatim for rich entries, the canonical flat
    /// `{"k":"v",...}` reconstruction the SQL boundary emits otherwise).
    /// This is the demogen ground-truth definition (tools/demogen
    /// drive.rs) and the raw side of every honest compression ratio.
    pub fn raw_ingest_bytes(&self) -> u64 {
        let metadata_bytes = match &self.metadata_json {
            Some(json) => json.len() as u64,
            None => flat_json_bytes(&self.metadata),
        };
        8 + 1 + self.message.len() as u64 + metadata_bytes
    }
}

/// Byte length of the canonical flat JSON object the SQL boundary
/// reconstructs from sorted string pairs (minimal escaping, same rules as
/// the extension's pairs_to_json) — computed without building the string.
fn flat_json_bytes(pairs: &[(String, String)]) -> u64 {
    let mut total = 2u64; // braces
    total += pairs.len().saturating_sub(1) as u64; // commas between pairs
    for (k, v) in pairs {
        // "key":"value" — four quotes and a colon around the escaped text.
        total += 5 + json_escaped_bytes(k) + json_escaped_bytes(v);
    }
    total
}

fn json_escaped_bytes(s: &str) -> u64 {
    s.chars()
        .map(|c| match c {
            '"' | '\\' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6, // \u00XX
            c => c.len_utf8() as u64,
        })
        .sum()
}

/// Where a persisted block lives. An opaque i64 id chosen by the store:
/// the SQLite backend uses the `_blocks` rowid (explicit INTEGER PRIMARY
/// KEY — bare rowids can be renumbered by VACUUM), MemBlockStore uses a
/// counter. Mirrors ChunkLoc::Row from the metrics store seam, without
/// the File variant nobody needs here (see mem.rs on why there is no fs
/// backend).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BlockLoc {
    pub id: i64,
}

/// Everything the engine's in-memory index needs about one persisted
/// block — same fields the store keeps in its metadata columns, so
/// scan() can rebuild this at recovery without touching block payloads.
#[derive(Clone, Copy, Debug)]
pub struct BlockMeta {
    pub ts_min: i64,
    pub ts_max: i64,
    pub entry_count: u32,
    /// Legacy and rich raw/columnar codecs coexist. Unknown codecs are
    /// rejected before payload decode, so an older extension cannot silently
    /// reinterpret a rich block.
    pub codec: u8,
    /// Decoded size of the block's entries (`LogEntry::raw_ingest_bytes`,
    /// `SpanEntry::raw_ingest_bytes`), which optimize() bounds merges by
    /// (#312). 0 = unknown: a block written before the shadow column
    /// existed, planned by its entry count alone.
    pub raw_bytes: u64,
}

/// True while a compressed block is still a merge source: below the merge
/// target in entries and, when its size is known, in decoded bytes.
/// `target_bytes` 0 disables the byte bound. The shadow stores count
/// optimize-source totals with this same test (#312).
pub fn below_merge_target(meta: &BlockMeta, target_entries: usize, target_bytes: u64) -> bool {
    (meta.entry_count as usize) < target_entries
        && (target_bytes == 0 || meta.raw_bytes < target_bytes)
}

/// optimize()'s merge target in both dimensions (#312). A block or group's
/// weight is its size relative to the target in whichever dimension is
/// fuller, on the common scale `entries * target_bytes` vs
/// `bytes * target_entries`; with every size unknown (0) the rules reduce
/// to the historical entry-count ones.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MergeTarget {
    pub entries: usize,
    /// 0 disables the byte bound.
    pub bytes: u64,
}

impl MergeTarget {
    pub fn admits(self, meta: &BlockMeta) -> bool {
        below_merge_target(meta, self.entries, self.bytes)
    }

    pub fn weight(self, entries: u64, bytes: u64) -> u128 {
        let by_entries = u128::from(entries) * u128::from(self.bytes.max(1));
        let by_bytes = if self.bytes == 0 {
            0
        } else {
            u128::from(bytes) * self.entries as u128
        };
        by_entries.max(by_bytes)
    }

    pub fn meta_weight(self, meta: &BlockMeta) -> u128 {
        self.weight(u64::from(meta.entry_count), meta.raw_bytes)
    }

    /// A raw-compression group stays within the target itself.
    pub fn holds_raw(self, entries: usize, bytes: u64) -> bool {
        entries <= self.entries && (self.bytes == 0 || bytes <= self.bytes)
    }

    /// A compressed merge may overshoot the target by a quarter, so two
    /// half-full tiers whose sum lands just above it still combine.
    pub fn holds_merge(self, entries: usize, bytes: u64) -> bool {
        entries <= self.entries.saturating_add(self.entries.div_ceil(4))
            && (self.bytes == 0 || bytes <= self.bytes.saturating_add(self.bytes.div_ceil(4)))
    }

    /// The amplification guard: a merged block must be at least half the
    /// target and at least double its largest source.
    pub fn filled<'a>(self, sources: impl IntoIterator<Item = &'a BlockMeta>) -> bool {
        let (mut entries, mut bytes, mut largest) = (0u64, 0u64, 0u128);
        for meta in sources {
            entries = entries.saturating_add(u64::from(meta.entry_count));
            bytes = bytes.saturating_add(meta.raw_bytes);
            largest = largest.max(self.meta_weight(meta));
        }
        let weight = self.weight(entries, bytes);
        weight.saturating_mul(2) >= self.weight(self.entries as u64, 0)
            && weight >= largest.saturating_mul(2)
    }
}

/// Persisted accounting maintained by SQL-backed block stores. Keeping these
/// totals beside the rows makes routine health/statistics reads independent of
/// posting-list and payload table size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockStorageStats {
    pub disk_entries: u64,
    pub bytes_on_disk: u64,
    pub raw_bytes: u64,
    pub optimize_source_entries: u64,
    pub optimize_source_bytes: u64,
    pub term_rows: u64,
}

/// A fully-encoded block ready to persist: payload bytes + the metadata
/// the store must record + the terms that index it. What flush() and
/// optimize() hand to the store.
pub struct EncodedBlock {
    pub meta: BlockMeta,
    pub data: Vec<u8>,
    /// Deduplicated, sorted terms ("level:error", "service:api", ...).
    pub terms: Vec<String>,
}

/// Storage backend seam for blocks, mirroring the ChunkStore shape (see
/// store/mod.rs). The engine owns encoding/decoding and the in-memory
/// block index; the store owns bytes-at-rest AND the term posting lists
/// — term storage lives store-side so a SQL backend can answer
/// query_terms() with an INTERSECT instead of shipping posting lists
/// into Rust.
///
/// Transaction contract (identical to ChunkStore): methods must NOT
/// open transactions. In the extension they run re-entrantly inside
/// vtab callbacks and ride the host's enclosing transaction — that IS
/// the atomicity (and the reason replace/delete can drop term rows "in
/// the same operation" without any manifest machinery).
pub trait BlockStore: Send + Sync {
    /// Whether block locations returned during a query remain readable from
    /// the same logical read snapshot after a concurrent writer replaces or
    /// deletes their current rows.
    ///
    /// The conservative default is false: the engine owns candidate payload
    /// bytes before releasing its transition guard. SQLite-backed virtual
    /// tables override this because the host SELECT pins its database
    /// snapshot; they can release the guard and stream old row versions one
    /// block at a time without retaining every payload in Rust memory.
    fn query_snapshot_keeps_locations_readable(&self) -> bool {
        false
    }

    /// Cooperative query-cancellation checkpoint.
    ///
    /// In-memory stores have nothing to observe, so the default succeeds. A
    /// SQLite-backed store overrides this with a tiny statement on the host
    /// connection. That statement observes `sqlite3_interrupt()` and progress
    /// handlers even while the virtual table is decoding blocks in Rust.
    fn check_cancelled(&self) -> Result<(), String> {
        Ok(())
    }

    /// Constant-time persisted accounting when the backend supports it.
    /// In-memory/test stores may retain the zero-valued default.
    fn storage_stats(&self) -> Result<BlockStorageStats, String> {
        Ok(BlockStorageStats::default())
    }

    /// Persist one block and its terms. Same-operation term insert:
    /// a block is never visible without its posting-list rows.
    fn put_block(&self, block: &EncodedBlock) -> Result<BlockLoc, String>;

    /// Persist a BATCH of blocks in one store call. Added for the
    /// level-partitioned flush (see BlockEngine::flush): a flush now
    /// emits up to four blocks (one per level present), and calling
    /// put_block four times from the engine would mean four lock/
    /// connection round-trips in the SQLite backend. The default just
    /// loops put_block — correct for any store; ShadowBlockStore
    /// overrides it to reuse one connection + prepared statement for
    /// the whole batch. Locs come back in input order.
    fn put_blocks(&self, blocks: &[EncodedBlock]) -> Result<Vec<BlockLoc>, String> {
        blocks.iter().map(|b| self.put_block(b)).collect()
    }

    /// Atomic swap for compaction: persist `add`, remove `remove` (and
    /// the removed blocks' term rows — posting lists never dangle, the
    /// PLAN.md pruning rule). `on_committed` fires after the adds are
    /// readable and before the removes, so the engine can swap its
    /// index with no window where a query could hit a removed block.
    fn replace_blocks(
        &self,
        add: &[EncodedBlock],
        remove: &[BlockLoc],
        on_committed: &mut dyn FnMut(&[BlockLoc]),
    ) -> Result<Vec<BlockLoc>, String>;

    /// Read one block's stored payload bytes.
    fn read_block(&self, loc: &BlockLoc) -> Result<Vec<u8>, String>;

    /// Remove blocks AND their term rows in the same operation.
    /// Per-block error strings; a missing block is reported, not fatal.
    fn delete_blocks(&self, locs: &[BlockLoc]) -> Vec<String>;

    /// Recovery: enumerate every persisted block's metadata (never the
    /// payloads) so the engine can rebuild its index on connect.
    fn scan(&self) -> Result<Vec<(BlockMeta, BlockLoc)>, String>;

    /// Posting-list intersection + time-range overlap: return every
    /// block that carries ALL of `terms` and overlaps [ts_min, ts_max].
    /// Empty `terms` = every block in range (a pure time scan).
    ///
    /// Returns (loc, meta) pairs — the store already has the metadata
    /// columns in hand when it answers this (both backends read the
    /// blocks row/entry to do the ts-overlap test), so shipping the
    /// meta costs nothing and saves the caller a second lookup. The
    /// engine uses this at recovery to classify blocks by their
    /// `level:` terms without re-reading anything it already indexed
    /// (Session 5 friction fix).
    fn query_terms(
        &self,
        terms: &[String],
        ts_min: i64,
        ts_max: i64,
    ) -> Result<Vec<(BlockLoc, BlockMeta)>, String>;

    /// Replace one block's term rows in place, leaving its payload alone.
    ///
    /// Postings are written at insert time from the index_keys allowlist, so a
    /// block carries postings only for the keys that were indexed when it was
    /// written. Widening index_keys therefore makes pruning on a newly indexed
    /// key skip every older block — the entries are still there, but the query
    /// never looks at them. reindex() rewrites those postings so the allowlist
    /// change is retroactive.
    ///
    /// Stores that cannot rewrite terms independently of payloads may leave
    /// this unimplemented; reindex() then reports that it is unsupported
    /// rather than silently leaving a store half-indexed.
    fn replace_terms(&self, _loc: &BlockLoc, _terms: &[String]) -> Result<(), String> {
        Err("this block store cannot replace terms in place".into())
    }

    /// Delete every posting whose term starts with `prefix`, returning how
    /// many rows went. Used to shed the F6 trigram index (`tg:` postings)
    /// from stores that never opted in — or opted back out. The default
    /// no-op keeps read-only stores honest: nothing to purge, nothing done.
    fn purge_term_prefix(&self, _prefix: &str) -> Result<u64, String> {
        Ok(0)
    }

    /// Small key/value config persistence (index_keys, schema version).
    fn save_meta(&self, key: &str, value: &[u8]) -> Result<(), String>;
    fn load_meta(&self, key: &str) -> Result<Option<Vec<u8>>, String>;

    /// A counter every block or posting change advances, shared by every
    /// engine on the same storage. An engine plans flush, optimize, prune
    /// and reindex from an in-memory index; when this has moved since its
    /// own last write, another process (or attachment) changed the blocks
    /// and the engine reloads the index before planning (#216). `None`, the
    /// default, means the store is private to one engine.
    fn generation(&self) -> Result<Option<i64>, String> {
        Ok(None)
    }

    /// True when this store's writes, and so its generation, roll back
    /// with a host transaction (the SQLite shadow stores). After a
    /// rollback the engine then forgets the generation it recorded, which
    /// another writer could reach again with a different change (#263).
    fn rolls_back_with_host(&self) -> bool {
        false
    }
}

/// The furthest ahead a retention high water may sit: a day past the wall
/// clock, in a store's native units (`per_second` ticks a second). One row
/// in the wrong unit (microseconds in a millisecond table) or from a bad
/// clock would otherwise move every retention cutoff past all real data
/// (#212); such a row now outlives retention instead, with the block it
/// was flushed in. A `per_second` of 0 (unknown units) leaves the high
/// water uncapped.
pub(crate) fn retention_high_water_cap(per_second: i64) -> i64 {
    const FUTURE_SLACK_SECS: i64 = 86_400;
    if per_second <= 0 {
        return i64::MAX;
    }
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(i64::MAX, |now| {
            i64::try_from(now.as_secs()).unwrap_or(i64::MAX)
        });
    now_secs
        .saturating_add(FUTURE_SLACK_SECS)
        .saturating_mul(per_second)
}
