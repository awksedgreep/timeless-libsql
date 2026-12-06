//! SpanBlockEngine unit tests (Session 6 acceptance list):
//!   - span codec round-trip exactness (negative ts, missing parents,
//!     unicode attributes) + validation edges
//!   - STATUS-partitioned flush: status-pure blocks, single status: term
//!   - trace query reads ONLY blocks containing the trace (read-count
//!     proof — the hero pushdown, measured not assumed)
//!   - optimize merges within a status partition, never across
//!   - recovery re-derives partitions from the status: posting lists
//!   - prune drops blocks AND their trace-index rows (never-dangle)
//!
//! One instrumented wrapper store serves every test (the logs test file
//! grew four near-identical wrappers; learning applied).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use super::codec::{
    decode_span_block, decode_span_block_projected, encode_span_block,
    encode_span_block_generation3, CODEC_COLUMNAR, CODEC_COLUMNAR_V2, CODEC_RAW, CODEC_ZSTD,
};
use super::engine::{SpanBlockEngine, SpanEngineConfig, SpanQuery, SpanQueryOrder};
use super::mem::MemSpanStore;
use super::{
    kind_from_name, status_from_name, BlockLoc, BlockMeta, EncodedSpanBlock, SpanBlockStore,
    SpanColumnMask, SpanEntry,
};
use crate::blocks::codec::encode_pairs_column;
use timeless_codec::{encode_fixed_bytes, encode_i64, encode_str, encode_u8, zstd_compress};

/// Deterministic 16-byte trace id from a small seed (t repeated).
fn tid(t: u8) -> [u8; 16] {
    [t; 16]
}

fn sid(s: u8) -> [u8; 8] {
    [s; 8]
}

fn attrs_json(attrs: &[(&str, &str)]) -> String {
    let value = attrs
        .iter()
        .copied()
        .collect::<std::collections::BTreeMap<_, _>>();
    serde_json::to_string(&value).unwrap()
}

fn span(
    trace: u8,
    span_n: u8,
    parent: Option<u8>,
    name: &str,
    service: &str,
    kind: u8,
    status: u8,
    start_ts: i64,
    attrs: &[(&str, &str)],
) -> SpanEntry {
    SpanEntry {
        trace_id: tid(trace),
        span_id: sid(span_n),
        parent_span_id: parent.map(sid),
        name: name.to_owned(),
        service: service.to_owned(),
        kind,
        status,
        status_description: "".into(),
        start_ts,
        duration_ns: 1_000 + start_ts % 997,
        attributes: attrs_json(attrs).into(),
        events: "[]".into(),
        resource: "{}".into(),
        instrumentation_scope: "{}".into(),
        links: "[]".into(),
        trace_state: "".into(),
        trace_flags: 0,
        dropped_attributes_count: 0,
        dropped_events_count: 0,
        dropped_links_count: 0,
        resource_schema_url: "".into(),
        scope_schema_url: "".into(),
        resource_dropped_attributes_count: 0,
        scope_dropped_attributes_count: 0,
    }
}

fn full_range_query() -> SpanQuery {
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

const LOCK_ORDER_TIMEOUT: Duration = Duration::from_secs(2);

struct PausingFlushStore {
    inner: MemSpanStore,
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
}

impl SpanBlockStore for PausingFlushStore {
    fn put_blocks(&self, blocks: &[EncodedSpanBlock]) -> Result<Vec<BlockLoc>, String> {
        self.entered.wait();
        self.release.wait();
        self.inner.put_blocks(blocks)
    }

    fn replace_blocks(
        &self,
        add: &[EncodedSpanBlock],
        remove: &[BlockLoc],
        on_committed: &mut dyn FnMut(&[BlockLoc]),
    ) -> Result<Vec<BlockLoc>, String> {
        self.inner.replace_blocks(add, remove, on_committed)
    }

    fn read_block(&self, loc: &BlockLoc) -> Result<Vec<u8>, String> {
        self.inner.read_block(loc)
    }

    fn delete_blocks(&self, locs: &[BlockLoc]) -> Vec<String> {
        self.inner.delete_blocks(locs)
    }

    fn scan(&self) -> Result<Vec<(BlockMeta, BlockLoc)>, String> {
        self.inner.scan()
    }

    fn query_terms(
        &self,
        terms: &[String],
        ts_min: i64,
        ts_max: i64,
    ) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        self.inner.query_terms(terms, ts_min, ts_max)
    }

    fn query_trace(&self, trace_id: &[u8; 16]) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        self.inner.query_trace(trace_id)
    }

    fn save_meta(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.inner.save_meta(key, value)
    }

    fn load_meta(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.load_meta(key)
    }
}

#[test]
fn stats_concurrent_with_flush_does_not_invert_index_and_buffer() {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let engine = Arc::new(
        SpanBlockEngine::new(
            Box::new(PausingFlushStore {
                inner: MemSpanStore::new(),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
            SpanEngineConfig::default(),
        )
        .unwrap(),
    );
    engine
        .push(span(1, 1, None, "buffered", "api", 1, 1, 1, &[]))
        .unwrap();

    let (flush_done_tx, flush_done_rx) = mpsc::channel();
    let flush_engine = Arc::clone(&engine);
    let flush_thread = thread::spawn(move || {
        let _ = flush_done_tx.send(flush_engine.flush());
    });
    entered.wait();

    let (index_read_tx, index_read_rx) = mpsc::channel();
    let (stats_done_tx, stats_done_rx) = mpsc::channel();
    let stats_engine = Arc::clone(&engine);
    let stats_thread = thread::spawn(move || {
        let stats = stats_engine.stats_after_index(|| {
            let _ = index_read_tx.send(());
        });
        let _ = stats_done_tx.send(stats);
    });
    index_read_rx
        .recv_timeout(LOCK_ORDER_TIMEOUT)
        .expect("stats never reached its post-index observation point");

    release.wait();
    assert_eq!(
        flush_done_rx
            .recv_timeout(LOCK_ORDER_TIMEOUT)
            .expect("flush deadlocked waiting for the stats index guard")
            .unwrap(),
        1
    );
    stats_done_rx
        .recv_timeout(LOCK_ORDER_TIMEOUT)
        .expect("stats deadlocked waiting for the flush buffer guard");
    flush_thread.join().unwrap();
    stats_thread.join().unwrap();
}

// ---------------------------------------------------------------------------
// Instrumented store: wraps a shared MemSpanStore, counts payload reads
// and records the term sets of everything persisted. One wrapper for
// every test that needs shared state, read counts, or term capture.
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct SpyStore {
    inner: Arc<MemSpanStore>,
    reads: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
    /// Term sets from put_blocks (flush) and replace_blocks (optimize).
    put_terms: Arc<Mutex<Vec<Vec<String>>>>,
    replace_terms: Arc<Mutex<Vec<Vec<String>>>>,
}

impl SpyStore {
    fn new() -> Self {
        SpyStore {
            inner: Arc::new(MemSpanStore::new()),
            reads: Arc::new(AtomicUsize::new(0)),
            cancelled: Arc::new(AtomicBool::new(false)),
            put_terms: Arc::new(Mutex::new(Vec::new())),
            replace_terms: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl SpanBlockStore for SpyStore {
    fn put_blocks(&self, blocks: &[EncodedSpanBlock]) -> Result<Vec<BlockLoc>, String> {
        let mut rec = self.put_terms.lock().unwrap();
        for b in blocks {
            rec.push(b.terms.clone());
        }
        drop(rec);
        self.inner.put_blocks(blocks)
    }
    fn replace_blocks(
        &self,
        add: &[EncodedSpanBlock],
        remove: &[BlockLoc],
        on_committed: &mut dyn FnMut(&[BlockLoc]),
    ) -> Result<Vec<BlockLoc>, String> {
        let mut rec = self.replace_terms.lock().unwrap();
        for b in add {
            rec.push(b.terms.clone());
        }
        drop(rec);
        self.inner.replace_blocks(add, remove, on_committed)
    }
    fn read_block(&self, loc: &BlockLoc) -> Result<Vec<u8>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_block(loc)
    }
    fn delete_blocks(&self, locs: &[BlockLoc]) -> Vec<String> {
        self.inner.delete_blocks(locs)
    }
    fn scan(&self) -> Result<Vec<(BlockMeta, BlockLoc)>, String> {
        self.inner.scan()
    }
    fn query_terms(
        &self,
        terms: &[String],
        ts_min: i64,
        ts_max: i64,
    ) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        self.inner.query_terms(terms, ts_min, ts_max)
    }
    fn query_trace(&self, trace_id: &[u8; 16]) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        self.inner.query_trace(trace_id)
    }
    fn check_cancelled(&self) -> Result<(), String> {
        if self.cancelled.load(Ordering::SeqCst) {
            Err("interrupted".into())
        } else {
            Ok(())
        }
    }
    fn save_meta(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.inner.save_meta(key, value)
    }
    fn load_meta(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.load_meta(key)
    }
    fn generation(&self) -> Result<Option<i64>, String> {
        self.inner.generation()
    }
}

fn status_terms_of(terms: &[String]) -> Vec<&String> {
    terms.iter().filter(|t| t.starts_with("status:")).collect()
}

// ---------------------------------------------------------------------------
// Codec
// ---------------------------------------------------------------------------

#[test]
fn span_codec_round_trips_all_codecs() {
    // Deliberately hostile: NEGATIVE start_ts (pre-epoch ns — legal,
    // the engine never assumes an epoch), a root span with no parent,
    // unicode attribute values, empty strings, negative-delta ordering
    // (entries NOT sorted by ts).
    let entries = vec![
        SpanEntry {
            trace_id: [0xAB; 16],
            span_id: [0x01; 8],
            parent_span_id: None,
            name: "GET /checkout".into(),
            service: "api".into(),
            kind: 1,
            status: 2,
            status_description: "payment declined 🚀".into(),
            start_ts: 1_700_000_000_000_000_123,
            duration_ns: 52_000_000,
            attributes: r#"{"http.method":"GET","nested":{"ok":true},"note":"空 🚀 ünïcode","retries":2}"#.into(),
            events: r#"[{"attributes":{"escaped":"a\"b","retry":false},"name":"exception","timestamp":1700000000000000124}]"#.into(),
            resource: r#"{"host":{"arch":"arm64"},"service.name":"api"}"#.into(),
            instrumentation_scope: r#"{"name":"checkout-lib","version":"1.2.3"}"#.into(),
            links: r#"[{"attributes":{"reason":"retry"},"dropped_attributes_count":2,"flags":257,"span_id":"1111111111111111","trace_id":"22222222222222222222222222222222","trace_state":"vendor=value"}]"#.into(),
            trace_state: "rojo=00f067aa0ba902b7".into(),
            trace_flags: u32::MAX,
            dropped_attributes_count: 3,
            dropped_events_count: 4,
            dropped_links_count: 5,
            resource_schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
            scope_schema_url: "https://example.test/scope/2".into(),
            resource_dropped_attributes_count: 6,
            scope_dropped_attributes_count: 7,
        },
        SpanEntry {
            trace_id: [0x00; 16],
            span_id: [0xFF; 8],
            parent_span_id: Some([0x01; 8]),
            name: "".into(), // empty name survives
            service: "db".into(),
            kind: 2,
            status: 0,
            status_description: "".into(),
            start_ts: -42, // negative + out-of-order → negative delta path
            duration_ns: 0,
            attributes: "{}".into(),
            events: "[]".into(),
            resource: "{}".into(),
            instrumentation_scope: "{}".into(),
            links: "[]".into(),
            trace_state: "".into(),
            trace_flags: 0,
            dropped_attributes_count: 0,
            dropped_events_count: 0,
            dropped_links_count: 0,
            resource_schema_url: "".into(),
            scope_schema_url: "".into(),
            resource_dropped_attributes_count: 0,
            scope_dropped_attributes_count: 0,
        },
        SpanEntry {
            trace_id: [0xAB; 16],
            span_id: [0x02; 8],
            parent_span_id: Some([0x01; 8]),
            name: "db.query".into(),
            service: "db".into(),
            kind: 3,
            status: 1,
            status_description: "".into(),
            start_ts: 1_700_000_000_000_000_999,
            duration_ns: i64::MAX, // extreme duration must survive
            attributes: r#"{"k":""}"#.into(),
            events: "[]".into(),
            resource: r#"{"service.name":"db"}"#.into(),
            instrumentation_scope: "{}".into(),
            links: "[]".into(),
            trace_state: "".into(),
            trace_flags: 0,
            dropped_attributes_count: 0,
            dropped_events_count: 0,
            dropped_links_count: 0,
            resource_schema_url: "".into(),
            scope_schema_url: "".into(),
            resource_dropped_attributes_count: 0,
            scope_dropped_attributes_count: 0,
        },
    ];
    // CODEC_ZSTD and CODEC_COLUMNAR stay in this loop FOREVER even
    // though optimize() no longer writes them: the legacy encoder
    // paths are retained, and this round-trip is the proof that
    // existing codec-2/4 span blocks remain decodable.
    for codec in [CODEC_RAW, CODEC_ZSTD, CODEC_COLUMNAR, CODEC_COLUMNAR_V2] {
        let (bytes, meta) = encode_span_block(&entries, codec, 7).unwrap();
        assert_eq!(meta.ts_min, -42);
        assert_eq!(meta.ts_max, 1_700_000_000_000_000_999);
        assert_eq!(meta.entry_count, 3);
        assert_eq!(meta.codec, codec);
        let back = decode_span_block(&bytes).unwrap();
        assert_eq!(back, entries, "codec {codec} round-trip");

        // Generation 2 is the exact first fourteen columns of generation 3.
        // Pin old databases with every codec and deterministic defaults for
        // each additive rich-span-v2 field.
        // Generation 3 (presence-byte parents) stays readable, and is the
        // base the generation-2 prefix is cut from.
        let (generation_three, _) = encode_span_block_generation3(&entries, codec, 7).unwrap();
        assert_eq!(generation_three[0], 3);
        assert_eq!(
            decode_span_block(&generation_three).unwrap(),
            entries,
            "codec {codec} generation-3 round-trip"
        );
        assert_eq!(bytes[0], 4, "new blocks are generation 4");
        let legacy = generation_two_prefix(&generation_three);
        let decoded = decode_span_block(&legacy).unwrap();
        for (actual, expected) in decoded.iter().zip(&entries) {
            assert_eq!(actual.trace_id, expected.trace_id);
            assert_eq!(actual.span_id, expected.span_id);
            assert_eq!(actual.parent_span_id, expected.parent_span_id);
            assert_eq!(actual.name, expected.name);
            assert_eq!(actual.service, expected.service);
            assert_eq!(actual.kind, expected.kind);
            assert_eq!(actual.status, expected.status);
            assert_eq!(actual.status_description, expected.status_description);
            assert_eq!(actual.start_ts, expected.start_ts);
            assert_eq!(actual.duration_ns, expected.duration_ns);
            assert_eq!(actual.attributes, expected.attributes);
            assert_eq!(actual.events, expected.events);
            assert_eq!(actual.resource, expected.resource);
            assert_eq!(actual.instrumentation_scope, expected.instrumentation_scope);
            assert_eq!(actual.links, "[]");
            assert!(actual.trace_state.is_empty());
            assert_eq!(actual.trace_flags, 0);
            assert_eq!(actual.dropped_attributes_count, 0);
            assert_eq!(actual.dropped_events_count, 0);
            assert_eq!(actual.dropped_links_count, 0);
            assert!(actual.resource_schema_url.is_empty());
            assert!(actual.scope_schema_url.is_empty());
            assert_eq!(actual.resource_dropped_attributes_count, 0);
            assert_eq!(actual.scope_dropped_attributes_count, 0);
        }
    }
}

fn generation_two_prefix(generation_three: &[u8]) -> Vec<u8> {
    const COMMON: usize = 22;
    const V2_COLUMNS: usize = 14;
    const V3_COLUMNS: usize = 24;
    let mut lengths = [0_usize; V3_COLUMNS];
    for (index, length) in lengths.iter_mut().enumerate() {
        let offset = COMMON + index * 4;
        *length =
            u32::from_le_bytes(generation_three[offset..offset + 4].try_into().unwrap()) as usize;
    }
    let mut out =
        Vec::with_capacity(COMMON + V2_COLUMNS * 4 + lengths[..V2_COLUMNS].iter().sum::<usize>());
    out.extend_from_slice(&generation_three[..COMMON]);
    out[0] = 2;
    for length in &lengths[..V2_COLUMNS] {
        out.extend_from_slice(&(*length as u32).to_le_bytes());
    }
    let mut payload = COMMON + V3_COLUMNS * 4;
    for (index, length) in lengths.iter().enumerate() {
        if index < V2_COLUMNS {
            out.extend_from_slice(&generation_three[payload..payload + length]);
        }
        payload += length;
    }
    assert_eq!(payload, generation_three.len());
    out
}

// ---------------------------------------------------------------------------
// Generation-1 compatibility. This test-local writer freezes the old
// ten-column bytes; production writes generation 2 only.
// ---------------------------------------------------------------------------

fn encode_generation_1(
    entries: &[SpanEntry],
    pairs: &[Vec<(String, String)>],
    codec: u8,
) -> Vec<u8> {
    let n = entries.len();
    let mut trace = Vec::new();
    let mut spans = Vec::new();
    let mut parents = Vec::new();
    let mut names = Vec::new();
    let mut services = Vec::new();
    let mut kinds = Vec::new();
    let mut statuses = Vec::new();
    let mut starts = Vec::new();
    let mut durations = Vec::new();
    let mut attrs = Vec::new();
    let mut previous = 0i64;
    for (entry, entry_pairs) in entries.iter().zip(pairs) {
        trace.extend_from_slice(&entry.trace_id);
        spans.extend_from_slice(&entry.span_id);
        match entry.parent_span_id {
            Some(parent) => {
                parents.push(1);
                parents.extend_from_slice(&parent);
            }
            None => parents.push(0),
        }
        for (value, out) in [(&entry.name, &mut names), (&entry.service, &mut services)] {
            out.extend_from_slice(&(value.len() as u16).to_le_bytes());
            out.extend_from_slice(value.as_bytes());
        }
        kinds.push(entry.kind);
        statuses.push(entry.status);
        let ts = if codec == CODEC_RAW {
            entry.start_ts
        } else {
            entry.start_ts.wrapping_sub(previous)
        };
        previous = entry.start_ts;
        starts.extend_from_slice(&ts.to_le_bytes());
        durations.extend_from_slice(&entry.duration_ns.to_le_bytes());
        attrs.extend_from_slice(&(entry_pairs.len() as u16).to_le_bytes());
        for (key, value) in entry_pairs {
            attrs.extend_from_slice(&(key.len() as u16).to_le_bytes());
            attrs.extend_from_slice(key.as_bytes());
            attrs.extend_from_slice(&(value.len() as u32).to_le_bytes());
            attrs.extend_from_slice(value.as_bytes());
        }
    }
    let columns = if codec == CODEC_COLUMNAR || codec == CODEC_COLUMNAR_V2 {
        let ts: Vec<i64> = entries.iter().map(|entry| entry.start_ts).collect();
        let dur: Vec<i64> = entries.iter().map(|entry| entry.duration_ns).collect();
        let pair_refs: Vec<&[(String, String)]> = pairs.iter().map(Vec::as_slice).collect();
        vec![
            encode_fixed_bytes(&trace, 16, 7)
                .unwrap()
                .to_bytes()
                .unwrap(),
            encode_fixed_bytes(&spans, 8, 7)
                .unwrap()
                .to_bytes()
                .unwrap(),
            zstd_compress(&parents, 7).unwrap(),
            encode_str(entries.iter().map(|entry| entry.name.as_str()), n, 7)
                .unwrap()
                .to_bytes()
                .unwrap(),
            encode_str(entries.iter().map(|entry| entry.service.as_str()), n, 7)
                .unwrap()
                .to_bytes()
                .unwrap(),
            encode_u8(&kinds, 7).unwrap().to_bytes().unwrap(),
            encode_u8(&statuses, 7).unwrap().to_bytes().unwrap(),
            encode_i64(&ts, 7).unwrap().to_bytes().unwrap(),
            encode_i64(&dur, 7).unwrap().to_bytes().unwrap(),
            if codec == CODEC_COLUMNAR_V2 {
                encode_pairs_column(&pair_refs, &attrs, 7).unwrap()
            } else {
                zstd_compress(&attrs, 7).unwrap()
            },
        ]
    } else {
        let raw = vec![
            trace, spans, parents, names, services, kinds, statuses, starts, durations, attrs,
        ];
        if codec == CODEC_ZSTD {
            raw.iter()
                .map(|column| zstd_compress(column, 7).unwrap())
                .collect()
        } else {
            raw
        }
    };
    let mut out = vec![1, codec];
    out.extend_from_slice(&(n as u32).to_le_bytes());
    out.extend_from_slice(
        &entries
            .iter()
            .map(|entry| entry.start_ts)
            .min()
            .unwrap()
            .to_le_bytes(),
    );
    out.extend_from_slice(
        &entries
            .iter()
            .map(|entry| entry.start_ts)
            .max()
            .unwrap()
            .to_le_bytes(),
    );
    for column in &columns {
        out.extend_from_slice(&(column.len() as u32).to_le_bytes());
    }
    for column in columns {
        out.extend_from_slice(&column);
    }
    out
}

#[test]
fn generation_1_blocks_of_every_codec_remain_readable_with_defaults() {
    let entries = vec![
        span(1, 1, None, "a", "api", 1, 2, -7, &[("alpha", "1")]),
        span(2, 2, Some(1), "ベータ", "db", 2, 1, 42, &[("note", "値🔥")]),
    ];
    let pairs = vec![
        vec![("alpha".into(), "1".into())],
        vec![("note".into(), "値🔥".into())],
    ];
    for codec in [CODEC_RAW, CODEC_ZSTD, CODEC_COLUMNAR, CODEC_COLUMNAR_V2] {
        let decoded = decode_span_block(&encode_generation_1(&entries, &pairs, codec)).unwrap();
        assert_eq!(decoded, entries, "generation 1 codec {codec}");
        assert!(decoded
            .iter()
            .all(|entry| entry.status_description.is_empty()));
        assert!(decoded.iter().all(|entry| entry.events == "[]"));
        assert!(decoded.iter().all(|entry| entry.resource == "{}"));
        assert!(decoded
            .iter()
            .all(|entry| entry.instrumentation_scope == "{}"));
    }
}

#[test]
fn projected_columnar_decode_filters_before_rich_materialization() {
    let entries = vec![
        span(1, 1, None, "keep", "api", 1, 2, 10, &[("row", "one")]),
        span(1, 2, Some(1), "drop", "api", 2, 0, 20, &[("row", "two")]),
        span(2, 3, None, "drop", "db", 3, 1, 30, &[("row", "three")]),
    ];
    let (bytes, _) = encode_span_block(&entries, CODEC_COLUMNAR_V2, 7).unwrap();
    let predicate_mask = SpanColumnMask::TRACE_ID.union(SpanColumnMask::NAME);
    let (projected, profile) =
        decode_span_block_projected(&bytes, predicate_mask, SpanColumnMask::ATTRIBUTES, |row| {
            Ok(row.trace_id == &tid(1) && row.name == "keep")
        })
        .unwrap();
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].trace_id, tid(1));
    assert_eq!(projected[0].name, "keep");
    assert_eq!(projected[0].attributes, entries[0].attributes);
    assert_eq!(profile.examined_spans, 3);
    assert_eq!(profile.columns, 3);
    assert_eq!(profile.materialized_rich_values, 1);

    let (miss, miss_profile) =
        decode_span_block_projected(&bytes, predicate_mask, SpanColumnMask::ALL, |row| {
            Ok(row.trace_id == &tid(1) && row.name == "missing")
        })
        .unwrap();
    assert!(miss.is_empty());
    assert_eq!(miss_profile.columns, 2);
    assert_eq!(miss_profile.materialized_rich_values, 0);

    let (count_rows, count_profile) = decode_span_block_projected(
        &bytes,
        SpanColumnMask::default(),
        SpanColumnMask::default(),
        |_| Ok(true),
    )
    .unwrap();
    assert_eq!(count_rows.len(), entries.len());
    assert_eq!(count_profile.columns, 0);
    assert_eq!(count_profile.materialized_values, 0);
}

#[test]
fn span_codec_rejects_garbage() {
    let entries = vec![span(1, 1, None, "op", "svc", 1, 1, 100, &[("a", "b")])];
    let (bytes, _) = encode_span_block(&entries, CODEC_ZSTD, 7).unwrap();
    // Truncation anywhere must be an error, never a panic.
    for cut in [0, 1, 30, 61, bytes.len() - 1] {
        assert!(decode_span_block(&bytes[..cut]).is_err(), "cut at {cut}");
    }
    // Bad kind / status at encode time.
    assert!(encode_span_block(
        &[span(1, 1, None, "op", "svc", 5, 1, 100, &[])],
        CODEC_RAW,
        7
    )
    .is_err());
    assert!(encode_span_block(
        &[span(1, 1, None, "op", "svc", 1, 3, 100, &[])],
        CODEC_RAW,
        7
    )
    .is_err());
    // Empty blocks are refused.
    assert!(encode_span_block(&[], CODEC_RAW, 7).is_err());
}

#[test]
fn optimize_writes_codec_5_blocks_that_decode_exactly() {
    // The traces twin of the logs test with the same name: after
    // optimize, every persisted block must carry codec byte 5
    // (CODEC_COLUMNAR_V2) — in the store metadata AND in the payload
    // itself — and decode back to exactly the pushed spans.
    let shared = Arc::new(MemSpanStore::new());
    let store = SpyStore {
        inner: Arc::clone(&shared),
        reads: Arc::new(AtomicUsize::new(0)),
        cancelled: Arc::new(AtomicBool::new(false)),
        put_terms: Arc::new(Mutex::new(Vec::new())),
        replace_terms: Arc::new(Mutex::new(Vec::new())),
    };
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();

    let mut expect = Vec::new();
    for i in 0..200u8 {
        let e = span(
            i % 7,
            i,
            (i % 5 != 0).then_some(i / 2),
            ["GET /x", "db.query", "cache.get"][i as usize % 3],
            ["api", "db", "cache"][i as usize % 3],
            i % 5,
            i % 3,
            10_000 + i as i64,
            &[("http.method", "GET")],
        );
        expect.push(e.clone());
        engine.push(e).unwrap();
    }
    engine.flush().unwrap();
    engine.optimize().unwrap();

    let mut decoded = Vec::new();
    let scanned = shared.scan().unwrap();
    assert!(!scanned.is_empty());
    for (meta, loc) in scanned {
        assert_eq!(meta.codec, CODEC_COLUMNAR_V2, "store meta codec byte");
        let bytes = shared.read_block(&loc).unwrap();
        assert_eq!(bytes[1], CODEC_COLUMNAR_V2, "payload codec byte");
        decoded.extend(decode_span_block(&bytes).unwrap());
    }
    decoded.sort_by_key(|e| (e.start_ts, e.span_id));
    expect.sort_by_key(|e| (e.start_ts, e.span_id));
    assert_eq!(decoded, expect, "codec-5 optimize output round-trips");
}

#[test]
fn kind_and_status_names_are_strict() {
    assert_eq!(kind_from_name("internal").unwrap(), 0);
    assert_eq!(kind_from_name("server").unwrap(), 1);
    assert_eq!(kind_from_name("client").unwrap(), 2);
    assert_eq!(kind_from_name("producer").unwrap(), 3);
    assert_eq!(kind_from_name("consumer").unwrap(), 4);
    assert!(kind_from_name("SERVER").is_err()); // no case folding
    assert!(kind_from_name("span").is_err());
    assert_eq!(status_from_name("unset").unwrap(), 0);
    assert_eq!(status_from_name("ok").unwrap(), 1);
    assert_eq!(status_from_name("error").unwrap(), 2);
    assert!(status_from_name("OK").is_err());
    assert!(status_from_name("failed").is_err());
}

// ---------------------------------------------------------------------------
// Status-partitioned flush + round-trip exactness
// ---------------------------------------------------------------------------

#[test]
fn flush_keeps_traces_with_errors_apart_from_clean_traces() {
    let store = SpyStore::new();
    let put_terms = Arc::clone(&store.put_terms);
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();

    // Five traces with every status interleaved; traces 1 and 3 carry an
    // error span, the other three only unset and ok spans.
    let mut expect = Vec::new();
    for i in 0..30i64 {
        let trace = (i % 5) as u8;
        let status = if (trace == 1 || trace == 3) && i >= 25 {
            2
        } else {
            (i % 2) as u8
        };
        let e = span(
            trace,
            i as u8,
            if i < 5 { None } else { Some((i - 5) as u8) },
            "op",
            "api",
            (i % 5) as u8,
            status,
            1_000 + i,
            &[("http.method", "GET")],
        );
        expect.push(e.clone());
        engine.push(e).unwrap();
    }
    // Queryable BEFORE flush (buffer path)...
    assert_eq!(engine.query(&full_range_query()).unwrap(), expect);
    assert_eq!(engine.flush().unwrap(), 30);
    // ...one block of clean traces and one of traces with errors: only the
    // second carries status:error, and each holds whole traces.
    assert_eq!(engine.stats().0, 2, "one raw block per trace partition");
    let recorded = put_terms.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    let with_error: Vec<bool> = recorded
        .iter()
        .map(|terms| terms.iter().any(|t| t == "status:error"))
        .collect();
    assert_eq!(with_error, vec![false, true]);
    for terms in recorded.iter() {
        assert!(terms.iter().any(|t| t == "service:api"));
        assert!(terms.iter().any(|t| t == "name:op"));
    }
    drop(recorded);
    // The partitioned layout is invisible to queries: exact round-trip.
    assert_eq!(engine.query(&full_range_query()).unwrap(), expect);

    // ...and identical after optimize, which keeps the partitions apart.
    let (removed, written) = engine.optimize().unwrap();
    assert_eq!((removed, written), (2, 2));
    assert_eq!(engine.query(&full_range_query()).unwrap(), expect);

    // Filtered queries are exact.
    let q = SpanQuery {
        status: Some(2),
        service: Some("api".into()),
        ..full_range_query()
    };
    let got = engine.query(&q).unwrap();
    let want: Vec<SpanEntry> = expect.iter().filter(|e| e.status == 2).cloned().collect();
    assert!(!want.is_empty());
    assert_eq!(got, want);
}

// ---------------------------------------------------------------------------
// Trace index: the read-count proof
// ---------------------------------------------------------------------------

#[test]
fn trace_query_reads_only_blocks_containing_the_trace() {
    let store = SpyStore::new();
    let reads = Arc::clone(&store.reads);
    let cancelled = Arc::clone(&store.cancelled);
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();

    // Three flushes → three (ok-pure) blocks, each holding different
    // traces; trace 7 lives ONLY in the middle block.
    for (base, traces) in [(1_000i64, [1u8, 2]), (2_000, [7, 8]), (3_000, [3, 4])] {
        for (j, t) in traces.iter().enumerate() {
            for s in 0..5u8 {
                engine
                    .push(span(
                        *t,
                        s,
                        (s > 0).then(|| s - 1),
                        "op",
                        "api",
                        1,
                        1,
                        base + (j as i64) * 10 + s as i64,
                        &[],
                    ))
                    .unwrap();
            }
        }
        engine.flush().unwrap();
    }
    assert_eq!(engine.stats().0, 3);

    reads.store(0, Ordering::SeqCst);
    let q = SpanQuery {
        trace_id: Some(tid(7)),
        ..full_range_query()
    };
    let got = engine.query(&q).unwrap();
    assert_eq!(got.len(), 5);
    assert!(got.iter().all(|e| e.trace_id == tid(7)));
    // THE assertion: only the one block containing trace 7 was read;
    // the trace index skipped the other two without touching payloads.
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    let profile = engine.query_profile();
    assert_eq!(profile.query_count, 1);
    assert_eq!(profile.query_cancelled, 0);
    assert_eq!(profile.query_candidate_blocks, 1);
    assert_eq!(profile.query_payload_blocks_read, 1);
    assert!(profile.query_payload_bytes_read > 0);
    assert_eq!(profile.query_decoded_spans, 10);
    assert_eq!(profile.query_buffered_spans_examined, 0);
    assert_eq!(profile.query_matched_spans, 5);
    assert_eq!(profile.query_returned_spans, 5);
    assert!(profile.query_total_ns > 0);

    // Unknown trace: zero reads, zero rows (index miss, no scan).
    reads.store(0, Ordering::SeqCst);
    let q = SpanQuery {
        trace_id: Some(tid(99)),
        ..full_range_query()
    };
    assert_eq!(engine.query(&q).unwrap().len(), 0);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    let profile = engine.query_profile();
    assert_eq!(profile.query_count, 2);
    assert_eq!(profile.query_candidate_blocks, 1);

    // Buffered spans of a trace surface too (queryable-before-flush).
    engine
        .push(span(7, 200, Some(0), "late", "api", 1, 1, 9_000, &[]))
        .unwrap();
    let q = SpanQuery {
        trace_id: Some(tid(7)),
        ..full_range_query()
    };
    assert_eq!(engine.query(&q).unwrap().len(), 6);
    let profile = engine.query_profile();
    assert_eq!(profile.query_count, 3);
    assert_eq!(profile.query_candidate_blocks, 2);
    assert_eq!(profile.query_payload_blocks_read, 2);
    assert_eq!(profile.query_decoded_spans, 20);
    assert_eq!(profile.query_buffered_spans_examined, 1);
    assert_eq!(profile.query_matched_spans, 11);
    assert_eq!(profile.query_returned_spans, 11);

    cancelled.store(true, Ordering::SeqCst);
    assert_eq!(
        engine.query(&full_range_query()).unwrap_err(),
        "span query cancelled"
    );
    assert_eq!(engine.query_profile().query_cancelled, 1);
}

#[test]
fn trace_bucket_percentile_finalization_observes_cancellation_after_buffer_scan() {
    let store = SpyStore::new();
    let cancelled = Arc::clone(&store.cancelled);
    let engine = SpanBlockEngine::new(
        Box::new(store),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            auto_optimize_budget_entries: 32_768,
            flush_threshold: 10_000,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();
    for index in 0..4096_u16 {
        let mut entry = span(
            (index % 251) as u8,
            (index % 251) as u8,
            None,
            "selection",
            "api",
            1,
            1,
            index as i64,
            &[],
        );
        entry.duration_ns = i64::from(index.wrapping_mul(4051));
        engine.push(entry).unwrap();
    }
    assert_eq!(engine.stats(), (0, 0, 4096));

    let error = engine
        .bucket_stats_after_snapshot(&full_range_query(), i64::MAX, None, || {
            cancelled.store(true, Ordering::SeqCst);
        })
        .unwrap_err();
    assert_eq!(error, "span query cancelled");
    assert_eq!(engine.query_profile().query_cancelled, 1);
}

#[test]
fn bounded_trace_query_is_exact_and_skips_older_blocks() {
    let engine = SpanBlockEngine::new(
        Box::new(MemSpanStore::new()),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            auto_optimize_budget_entries: 32_768,
            flush_threshold: 1000,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();
    let mut all = Vec::new();
    for block in 0..3_u8 {
        for row in 0..5_u8 {
            let entry = span(
                block + 1,
                block * 10 + row,
                None,
                "op",
                "api",
                1,
                1,
                100 * i64::from(block) + i64::from(row),
                &[],
            );
            engine.push(entry.clone()).unwrap();
            all.push(entry);
        }
        engine.flush().unwrap();
    }
    all.sort_by_key(|span| std::cmp::Reverse((span.start_ts, span.span_id)));
    let got = engine
        .query_bounded(&full_range_query(), SpanQueryOrder::Desc, 3)
        .unwrap();
    assert_eq!(got, all[..3]);
    let profile = engine.query_profile();
    assert_eq!(profile.query_bounded_count, 1);
    assert_eq!(profile.query_bounded_requested_spans, 3);
    assert_eq!(profile.query_bounded_max_spans, 3);
    // MemSpanStore is conservative: it owns all three payloads at the
    // snapshot boundary, but the bounded materializer decodes only one.
    assert_eq!(profile.query_payload_blocks_read, 3);
    assert_eq!(profile.query_decoded_spans, 5);
    assert_eq!(profile.query_blocks_skipped_by_bound, 2);
    assert_eq!(profile.query_returned_spans, 3);
}

#[test]
fn duration_pushdown_filters_before_the_bounded_prefix() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    let mut short = span(1, 1, None, "op", "api", 1, 1, 10, &[]);
    short.duration_ns = 10;
    let mut long = span(2, 2, None, "op", "api", 1, 1, 20, &[]);
    long.duration_ns = 1_000;
    engine.push(short).unwrap();
    engine.push(long.clone()).unwrap();
    engine.flush().unwrap();
    let got = engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            100,
            i64::MAX,
            SpanQueryOrder::Desc,
            Some(1),
            || {},
        )
        .unwrap();
    assert_eq!(got, vec![long]);
    assert_eq!(engine.query_profile().query_matched_spans, 1);
}

#[test]
fn duration_bounds_prune_known_blocks_and_legacy_blocks_decode_until_rewritten() {
    let store = MemSpanStore::new();
    let mut legacy = span(1, 1, None, "legacy", "api", 1, 1, 1, &[]);
    legacy.duration_ns = 50;
    let (data, meta) = encode_span_block(std::slice::from_ref(&legacy), CODEC_RAW, 7).unwrap();
    store
        .put_blocks(&[EncodedSpanBlock {
            meta,
            data,
            terms: vec!["status:ok".into()],
            trace_ids: vec![legacy.trace_id],
            attribute_blooms: Vec::new(),
        }])
        .unwrap();

    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    for (number, duration) in [(2_u8, 10_i64), (3, 100), (4, 1_000)] {
        let mut entry = span(
            number,
            number,
            None,
            "known",
            "api",
            1,
            1,
            i64::from(number),
            &[],
        );
        entry.duration_ns = duration;
        engine.push(entry).unwrap();
        engine.flush().unwrap();
    }

    let before = engine.query_profile();
    let miss = engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            3_000,
            4_000,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap();
    let after = engine.query_profile();
    assert!(miss.is_empty());
    assert_eq!(
        after.query_candidate_blocks - before.query_candidate_blocks,
        1
    );
    assert_eq!(after.query_decoded_spans - before.query_decoded_spans, 1);

    let inclusive = engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            100,
            1_000,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap();
    assert_eq!(
        inclusive
            .iter()
            .map(|entry| entry.duration_ns)
            .collect::<Vec<_>>(),
        vec![100, 1_000]
    );

    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            2,
            1,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(after.query_candidate_blocks, before.query_candidate_blocks);
    assert_eq!(after.query_decoded_spans, before.query_decoded_spans);

    // Ordinary optimize decodes the legacy block for its normal rewrite and
    // publishes duration extrema on the replacement. No special migration or
    // eager legacy rewrite is required.
    assert_eq!(engine.optimize().unwrap(), (4, 1));
    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            3_000,
            4_000,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(after.query_candidate_blocks, before.query_candidate_blocks);
    assert_eq!(after.query_decoded_spans, before.query_decoded_spans);
}

#[test]
fn optimize_backfills_full_legacy_blocks_without_rewriting_payloads() {
    let store = MemSpanStore::new();
    let mut entries = Vec::new();
    for number in 1_u8..=4 {
        let mut entry = span(
            number,
            number,
            None,
            "legacy",
            "api",
            1,
            1,
            i64::from(number),
            &[],
        );
        entry.duration_ns = i64::from(number) * 10;
        entries.push(entry);
    }
    let (data, meta) = encode_span_block(&entries, CODEC_COLUMNAR_V2, 7).unwrap();
    store
        .put_blocks(&[EncodedSpanBlock {
            meta,
            data,
            terms: vec!["status:ok".into()],
            trace_ids: entries.iter().map(|entry| entry.trace_id).collect(),
            attribute_blooms: Vec::new(),
        }])
        .unwrap();
    let engine = SpanBlockEngine::new(
        Box::new(store),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            auto_optimize_budget_entries: 32_768,
            merge_target_entries: 4,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();

    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            100,
            200,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(
        after.query_candidate_blocks - before.query_candidate_blocks,
        1
    );
    assert_eq!(after.query_decoded_spans - before.query_decoded_spans, 4);

    assert_eq!(engine.optimize().unwrap(), (0, 0));
    let profile = engine.optimize_profile();
    assert_eq!(profile.optimize_blocks_removed, 0);
    assert_eq!(profile.optimize_blocks_written, 0);
    assert_eq!(profile.optimize_duration_backfill_blocks, 1);
    assert_eq!(profile.optimize_duration_backfill_entries, 4);
    assert!(profile.optimize_duration_backfill_input_bytes > 0);
    assert!(profile.optimize_duration_backfill_total_ns > 0);

    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            100,
            200,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(after.query_candidate_blocks, before.query_candidate_blocks);
    assert_eq!(after.query_decoded_spans, before.query_decoded_spans);
}

#[test]
fn duration_backfill_obeys_the_optimize_entry_budget() {
    let store = MemSpanStore::new();
    let mut blocks = Vec::new();
    for block in 0_u8..2 {
        let mut entries = Vec::new();
        for row in 0_u8..4 {
            let number = block * 4 + row + 1;
            let mut entry = span(
                number,
                number,
                None,
                "legacy",
                "api",
                1,
                1,
                i64::from(number),
                &[],
            );
            entry.duration_ns = i64::from(number) * 10;
            entries.push(entry);
        }
        let (data, meta) = encode_span_block(&entries, CODEC_COLUMNAR_V2, 7).unwrap();
        blocks.push(EncodedSpanBlock {
            meta,
            data,
            terms: vec!["status:ok".into()],
            trace_ids: entries.iter().map(|entry| entry.trace_id).collect(),
            attribute_blooms: Vec::new(),
        });
    }
    store.put_blocks(&blocks).unwrap();
    let engine = SpanBlockEngine::new(
        Box::new(store),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            auto_optimize_budget_entries: 32_768,
            merge_target_entries: 4,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();

    assert_eq!(engine.optimize_budgeted(4).unwrap(), (0, 0));
    let first = engine.optimize_profile();
    assert_eq!(first.optimize_duration_backfill_blocks, 1);
    assert_eq!(first.optimize_duration_backfill_entries, 4);
    assert_eq!(first.optimize_budget_limited_count, 1);

    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            1_000,
            2_000,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(
        after.query_candidate_blocks - before.query_candidate_blocks,
        1
    );
    assert_eq!(after.query_decoded_spans - before.query_decoded_spans, 4);

    assert_eq!(engine.optimize_budgeted(4).unwrap(), (0, 0));
    let second = engine.optimize_profile();
    assert_eq!(second.optimize_duration_backfill_blocks, 2);
    assert_eq!(second.optimize_duration_backfill_entries, 8);
    let before = engine.query_profile();
    assert!(engine
        .query_ordered_with_duration_after_snapshot(
            &full_range_query(),
            1_000,
            2_000,
            SpanQueryOrder::Asc,
            None,
            || {},
        )
        .unwrap()
        .is_empty());
    let after = engine.query_profile();
    assert_eq!(after.query_candidate_blocks, before.query_candidate_blocks);
    assert_eq!(after.query_decoded_spans, before.query_decoded_spans);
}

#[test]
fn native_discovery_includes_buffer_and_falls_back_for_legacy_operation_terms() {
    let store = MemSpanStore::new();
    let legacy = span(1, 1, None, "legacy-op", "legacy-svc", 1, 1, 10, &[]);
    let (data, meta) = encode_span_block(std::slice::from_ref(&legacy), CODEC_RAW, 7).unwrap();
    store
        .put_blocks(&[EncodedSpanBlock {
            meta,
            data,
            terms: vec![
                "kind:server".into(),
                "name:legacy-op".into(),
                "service:legacy-svc".into(),
                "status:ok".into(),
            ],
            trace_ids: vec![legacy.trace_id],
            attribute_blooms: Vec::new(),
        }])
        .unwrap();
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(
            2,
            2,
            None,
            "buffered-op",
            "buffered-svc",
            1,
            1,
            20,
            &[],
        ))
        .unwrap();
    assert_eq!(
        engine.discover_services().unwrap(),
        vec!["buffered-svc", "legacy-svc"]
    );
    assert_eq!(
        engine.discover_operations("legacy-svc").unwrap(),
        vec!["legacy-op"]
    );
    assert_eq!(
        engine.discover_operations("buffered-svc").unwrap(),
        vec!["buffered-op"]
    );
}

// ---------------------------------------------------------------------------
// Optimize: merge within status partitions only, trace rows follow
// ---------------------------------------------------------------------------

#[test]
fn optimize_merges_within_status_partition_only() {
    let store = SpyStore::new();
    let inner = Arc::clone(&store.inner);
    let replace_terms = Arc::clone(&store.replace_terms);
    let engine =
        SpanBlockEngine::new(Box::new(store.clone()), SpanEngineConfig::default()).unwrap();

    // Three flushes, each with ok AND error spans → six pure raw
    // blocks whose time ranges overlap EXACTLY across partitions — a
    // status-blind merge would combine them.
    for (f, base) in [(0u8, 1_000i64), (1, 2_000), (2, 3_000)] {
        for i in 0..10i64 {
            engine
                .push(span(f * 2, i as u8, None, "op", "api", 1, 1, base + i, &[]))
                .unwrap();
            engine
                .push(span(
                    f * 2 + 1,
                    i as u8,
                    None,
                    "op",
                    "api",
                    1,
                    2,
                    base + i,
                    &[],
                ))
                .unwrap();
        }
        engine.flush().unwrap();
    }
    assert_eq!(
        engine.stats().0,
        6,
        "3 flushes x 2 statuses = 6 pure blocks"
    );

    // Partitioned optimize: 3 ok → 1, 3 error → 1, never across.
    let (removed, written) = engine.optimize().unwrap();
    assert_eq!((removed, written), (6, 2));
    for terms in replace_terms.lock().unwrap().iter() {
        assert_eq!(
            status_terms_of(terms).len(),
            1,
            "merged block crossed status partitions: {terms:?}"
        );
    }
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 60);

    // The trace index followed the swap: exactly one (trace, block)
    // row per trace (each trace now lives in exactly one merged
    // block), and every trace still resolves.
    assert_eq!(inner.trace_index_rows(), 6);
    for t in 0..6u8 {
        let q = SpanQuery {
            trace_id: Some(tid(t)),
            ..full_range_query()
        };
        assert_eq!(engine.query(&q).unwrap().len(), 10, "trace {t} lost spans");
    }
    drop(engine);

    // Recovery proof: a fresh engine re-derives partitions from the
    // status: posting lists. Misclassifying the two pure blocks as
    // mixed would put them in one bucket and a second optimize would
    // merge them (2,1); correct derivation leaves both alone (0,0).
    let engine2 = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    assert_eq!(
        engine2.optimize().unwrap(),
        (0, 0),
        "recovered partitions must keep ok/error blocks apart"
    );
}

#[test]
fn merge_respects_ts_span_cap() {
    // Cap of 100 ts units; three small raw blocks at ts ~0, ~50,
    // ~1000. Blocks 1+2 fit one 100-unit span; block 3 must not join.
    let cfg = SpanEngineConfig {
        auto_optimize_interval_flushes: 0,
        auto_optimize_budget_entries: 32_768,
        merge_max_ts_span: 100,
        merge_target_entries: 1_000_000,
        ..SpanEngineConfig::default()
    };
    let engine = SpanBlockEngine::new(Box::new(MemSpanStore::new()), cfg).unwrap();
    for base in [0i64, 50, 1_000] {
        for i in 0..10 {
            engine
                .push(span(1, i as u8, None, "op", "api", 1, 1, base + i, &[]))
                .unwrap();
        }
        engine.flush().unwrap();
    }
    let (removed, written) = engine.optimize().unwrap();
    assert_eq!(removed, 3);
    assert_eq!(written, 2, "cap must split the merge into two blocks");
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 30);
}

#[test]
fn size_tiered_optimize_bounds_repeated_span_tail_rewrites() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    let spans_per_arrival = 256i64;
    let arrivals = 40i64;

    for cycle in 0..arrivals {
        for row in 0..spans_per_arrival {
            let ts = cycle * spans_per_arrival + row;
            engine
                .push(span(
                    (cycle % 251) as u8,
                    (row % 251) as u8,
                    None,
                    "tail rewrite span",
                    "api",
                    1,
                    1,
                    ts,
                    &[],
                ))
                .unwrap();
        }
        engine.flush().unwrap();
        engine.optimize().unwrap();
    }

    let profile = engine.optimize_profile();
    assert_eq!(profile.optimize_raw_blocks, arrivals as u64);
    assert_eq!(profile.optimize_raw_entries, 10_240);
    assert_eq!(profile.optimize_merge_groups, 2);
    assert_eq!(profile.optimize_merge_entries, 4_096 + 8_192);
    assert_eq!(
        profile.optimize_raw_entries + profile.optimize_merge_entries,
        22_528,
        "2.2x total rewrite work replaces the former growing-tail amplification"
    );
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 10_240);

    let backlog = engine.optimize_backlog();
    assert_eq!(backlog.raw_blocks, 0);
    assert_eq!(backlog.merge_ready_groups, 0);
    assert_eq!(backlog.merge_deferred_blocks, 8);
    assert_eq!(backlog.merge_deferred_entries, 2_048);
    assert_eq!(engine.optimize().unwrap(), (0, 0));
}

/// Merges stop at the byte target as well as the entry target (#312):
/// 320 spans of about 1 KiB would merge into one block by entry count;
/// with a 32 KiB byte target every block stays within the 40 KiB ceiling,
/// and optimize converges instead of rewriting byte-full blocks.
#[test]
fn optimize_bounds_merges_by_decoded_bytes() {
    const TARGET: u64 = 32 * 1024;
    let engine = SpanBlockEngine::new(
        Box::new(MemSpanStore::new()),
        SpanEngineConfig {
            merge_target_bytes: TARGET,
            auto_optimize_interval_flushes: 0,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();
    let payload = "x".repeat(1_000);
    let mut ts = 0i64;
    for cycle in 0..40u8 {
        for row in 0..8u8 {
            engine
                .push(span(
                    cycle,
                    row,
                    None,
                    "heavy span",
                    "api",
                    1,
                    1,
                    ts,
                    &[("payload", &payload)],
                ))
                .unwrap();
            ts += 1;
        }
        engine.flush().unwrap();
        engine.optimize().unwrap();
    }
    for _ in 0..8 {
        engine.optimize().unwrap();
    }

    assert!(engine.optimize_profile().optimize_merge_groups > 0);
    let metas = engine.block_metas();
    let total: u64 = metas.iter().map(|meta| meta.raw_bytes).sum();
    assert!(total > 300 * 1_000, "{total}");
    assert!(metas.len() >= 8, "{} blocks", metas.len());
    for meta in &metas {
        assert!(meta.raw_bytes > 0);
        assert!(meta.raw_bytes <= TARGET + TARGET / 4, "{meta:?}");
    }
    assert_eq!(engine.optimize_backlog().merge_ready_groups, 0);
    assert_eq!(engine.optimize().unwrap(), (0, 0));
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 320);

    // Without the byte bound the same spans merge by entry count alone.
    let unbounded = SpanBlockEngine::new(
        Box::new(MemSpanStore::new()),
        SpanEngineConfig {
            merge_target_bytes: 0,
            auto_optimize_interval_flushes: 0,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();
    for row in 0..320i64 {
        unbounded
            .push(span(
                (row / 8) as u8,
                (row % 8) as u8,
                None,
                "heavy span",
                "api",
                1,
                1,
                row,
                &[("payload", &payload)],
            ))
            .unwrap();
        if row % 8 == 7 {
            unbounded.flush().unwrap();
        }
    }
    for _ in 0..8 {
        unbounded.optimize().unwrap();
    }
    assert!(unbounded
        .block_metas()
        .iter()
        .any(|meta| meta.raw_bytes > TARGET + TARGET / 4));
}

#[test]
fn size_tiered_span_optimize_consolidates_just_over_half_tiers() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    for cycle in 0..30i64 {
        for row in 0..307i64 {
            engine
                .push(span(
                    (cycle % 251) as u8,
                    (row % 251) as u8,
                    None,
                    "uneven tier span",
                    "api",
                    1,
                    1,
                    cycle * 307 + row,
                    &[],
                ))
                .unwrap();
        }
        engine.flush().unwrap();
        engine.optimize().unwrap();
    }

    let profile = engine.optimize_profile();
    assert_eq!(profile.optimize_merge_groups, 2);
    assert_eq!(profile.optimize_merge_entries, 4_298 + 8_596);
    assert_eq!(engine.stats().0, 3);
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 9_210);
    assert_eq!(engine.optimize_backlog().merge_ready_entries, 0);
}

#[test]
fn budgeted_span_optimize_bounds_calls_and_drains_oldest_raw_groups() {
    let engine = SpanBlockEngine::new(
        Box::new(MemSpanStore::new()),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            auto_optimize_budget_entries: 32_768,
            merge_max_ts_span: 0,
            ..SpanEngineConfig::default()
        },
    )
    .unwrap();
    for cycle in 0..4i64 {
        for row in 0..256i64 {
            engine
                .push(span(
                    cycle as u8,
                    (row % 251) as u8,
                    None,
                    "budgeted span",
                    "api",
                    1,
                    1,
                    cycle,
                    &[],
                ))
                .unwrap();
        }
        engine.flush().unwrap();
    }
    assert_eq!(engine.optimize_backlog().raw_entries, 1_024);

    assert_eq!(engine.optimize_budgeted(512).unwrap(), (2, 2));
    assert_eq!(engine.optimize_backlog().raw_entries, 512);
    let profile = engine.optimize_profile();
    assert_eq!(profile.optimize_budgeted_count, 1);
    assert_eq!(profile.optimize_budget_entries, 512);
    assert_eq!(profile.optimize_budget_limited_count, 1);
    assert_eq!(profile.optimize_raw_entries, 512);

    assert_eq!(engine.optimize_budgeted(512).unwrap(), (2, 2));
    assert_eq!(engine.optimize_backlog().raw_entries, 0);
    assert_eq!(engine.query(&full_range_query()).unwrap().len(), 1_024);
    assert!(engine
        .optimize_budgeted(0)
        .unwrap_err()
        .contains("positive"));
}

// ---------------------------------------------------------------------------
// Recovery + prune
// ---------------------------------------------------------------------------

#[test]
fn recovery_rebuilds_index_and_trace_lookups() {
    let store = SpyStore::new();
    let engine =
        SpanBlockEngine::new(Box::new(store.clone()), SpanEngineConfig::default()).unwrap();
    for i in 0..20i64 {
        engine
            .push(span(
                (i % 4) as u8,
                i as u8,
                None,
                "op",
                "api",
                1,
                if i % 4 == 3 { 2 } else { 1 },
                1_000 + i,
                &[("http.status", "200")],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    engine.optimize().unwrap();
    let want = engine.query(&full_range_query()).unwrap();
    drop(engine);

    // "Reopen": fresh engine over the same store sees everything, and
    // the trace + term paths work from recovered state alone.
    let engine2 = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    assert_eq!(engine2.query(&full_range_query()).unwrap(), want);
    assert_eq!(
        engine2.stats().0,
        2,
        "ok + error partitions, one block each"
    );
    let q = SpanQuery {
        trace_id: Some(tid(3)),
        ..full_range_query()
    };
    let got = engine2.query(&q).unwrap();
    assert_eq!(got.len(), 5);
    assert!(got.iter().all(|e| e.status == 2));
}

#[test]
fn prune_deletes_blocks_buffer_and_trace_rows() {
    let store = SpyStore::new();
    let inner = Arc::clone(&store.inner);
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    for i in 0..10 {
        engine
            .push(span(
                1,
                i as u8,
                None,
                "old",
                "api",
                1,
                1,
                1_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    for i in 0..10 {
        engine
            .push(span(
                2,
                i as u8,
                None,
                "new",
                "api",
                1,
                1,
                9_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    engine
        .push(span(3, 0, None, "old-buffered", "api", 1, 1, 500, &[]))
        .unwrap();
    engine
        .push(span(4, 0, None, "new-buffered", "api", 1, 1, 9_500, &[]))
        .unwrap();
    assert_eq!(inner.trace_index_rows(), 2);

    assert_eq!(engine.prune(5_000).unwrap(), 1); // one whole block gone
    let got = engine.query(&full_range_query()).unwrap();
    assert_eq!(got.len(), 11);
    assert!(got.iter().all(|e| e.start_ts >= 5_000));
    // Never-dangle: trace 1's index row died WITH its block.
    assert_eq!(inner.trace_index_rows(), 1);
    let q = SpanQuery {
        trace_id: Some(tid(1)),
        ..full_range_query()
    };
    assert_eq!(engine.query(&q).unwrap().len(), 0);
}

#[test]
fn push_validates_and_canonicalizes_attributes() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    assert!(engine
        .push(span(1, 1, None, "op", "s", 5, 1, 1, &[]))
        .is_err());
    assert!(engine
        .push(span(1, 1, None, "op", "s", 1, 3, 1, &[]))
        .is_err());

    // The test helper canonicalizes unsorted duplicate string pairs;
    // typed/nested validation belongs to the SQLite public boundary.
    engine
        .push(span(
            1,
            1,
            None,
            "op",
            "s",
            1,
            1,
            1,
            &[("z", "1"), ("a", "2"), ("z", "3")],
        ))
        .unwrap();
    let got = engine.query(&full_range_query()).unwrap();
    assert_eq!(got[0].attributes, r#"{"a":"2","z":"3"}"#);
}

// ---------------------------------------------------------------------------
// Transaction journal (PLAN.md R5) — the spans mirror of the blocks
// journal tests; same scope note: MemSpanStore is not transactional, so
// these verify the engine-memory half; tests/cli.sh and the oracle
// assert the store-side half over real SQLite.
// ---------------------------------------------------------------------------

#[test]
fn txn_rollback_discards_buffered_spans() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "pre", "s", 0, 0, 10, &[]))
        .unwrap();

    engine.txn_begin();
    engine
        .push(span(1, 2, None, "txn", "s", 0, 2, 20, &[]))
        .unwrap();
    assert_eq!(engine.buffered_count(), 2);
    engine.txn_rollback();

    assert_eq!(engine.buffered_count(), 1);
    let got = engine.query(&full_range_query()).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "pre");
}

#[test]
fn span_counts_use_metadata_and_include_the_live_buffer_once() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "one", "s", 0, 0, 10, &[]))
        .unwrap();
    engine
        .push(span(2, 2, None, "two", "s", 0, 0, 20, &[]))
        .unwrap();
    assert_eq!(engine.span_counts(), (0, 2));
    engine.flush().unwrap();
    assert_eq!(engine.span_counts(), (2, 0));
}

#[test]
fn txn_rollback_restores_pretxn_spans_drained_by_intra_txn_flush() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "pre-1", "s", 0, 1, 10, &[]))
        .unwrap();
    engine
        .push(span(2, 2, None, "pre-2", "s", 0, 2, 20, &[]))
        .unwrap();

    engine.txn_begin();
    engine
        .push(span(3, 3, None, "txn-1", "s", 0, 0, 30, &[]))
        .unwrap();
    engine.flush().unwrap(); // drains all 3 into status-pure blocks
    assert_eq!(engine.buffered_count(), 0);
    engine.txn_rollback();

    // Index emptied, pre-txn spans back in the buffer. (No query
    // assertion: MemSpanStore is not transactional, so the phantom
    // blocks are still store-visible here; cli.sh proves the query
    // side over real SQLite.)
    assert_eq!(engine.stats().0, 0);
    assert_eq!(engine.buffered_count(), 2);
    // A committed flush afterwards persists exactly the restored spans.
    engine.flush().unwrap();
    assert_eq!(engine.stats().0, 2); // ok-pure + error-pure
}

#[test]
fn txn_rollback_undoes_optimize_index_swap() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "a", "s", 0, 1, 10, &[]))
        .unwrap();
    engine.flush().unwrap();
    engine
        .push(span(1, 2, None, "b", "s", 0, 1, 20, &[]))
        .unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.stats(), (2, 2, 0));

    // optimize inside a txn, rolled back → raw entries restored
    // verbatim (metas, locs, partition tags — IndexEntry journaled
    // wholesale). No store reads after rollback: the mem store is not
    // transactional so the restored locs dangle HERE; over real SQLite
    // the rows come back with the host rollback (cli.sh asserts it).
    engine.txn_begin();
    assert_eq!(engine.optimize().unwrap(), (2, 1));
    engine.txn_rollback();
    assert_eq!(engine.stats(), (2, 2, 0));
}

#[test]
fn txn_rollback_undoes_prune_removals_and_buffer_retain() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "a", "s", 0, 1, 10, &[]))
        .unwrap();
    engine.flush().unwrap();
    engine
        .push(span(2, 3, None, "buf", "s", 0, 0, 5, &[]))
        .unwrap();
    assert_eq!(engine.stats(), (1, 1, 1));

    engine.txn_begin();
    assert_eq!(engine.prune(1_000).unwrap(), 1);
    assert_eq!(engine.stats(), (0, 0, 0));
    engine.txn_rollback();
    assert_eq!(engine.stats(), (1, 1, 1));
}

#[test]
fn txn_add_then_remove_in_one_txn_cancels() {
    // flush + optimize inside ONE rolled-back transaction: blocks born
    // in the txn are consumed by its own optimize; rollback must not
    // resurrect them.
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine.txn_begin();
    engine
        .push(span(3, 4, None, "t1", "s", 0, 1, 30, &[]))
        .unwrap();
    engine.flush().unwrap();
    engine
        .push(span(3, 5, None, "t2", "s", 0, 1, 40, &[]))
        .unwrap();
    engine.flush().unwrap();
    engine.optimize().unwrap();
    assert_eq!(engine.stats().0, 1);
    engine.txn_rollback();
    assert_eq!(engine.stats(), (0, 0, 0));
}

#[test]
fn savepoint_rollback_is_repeatable_and_unwinds_nested_frames() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine.txn_begin();
    engine
        .push(span(1, 1, None, "outer", "s", 0, 0, 1, &[]))
        .unwrap();
    engine.txn_savepoint(0);
    engine
        .push(span(1, 2, None, "inner-1", "s", 0, 0, 2, &[]))
        .unwrap();
    engine.txn_savepoint(1);
    engine
        .push(span(1, 3, None, "inner-2", "s", 0, 0, 3, &[]))
        .unwrap();

    engine.txn_rollback_to(0);
    assert_eq!(engine.buffered_count(), 1);
    engine
        .push(span(1, 4, None, "inner-again", "s", 0, 0, 4, &[]))
        .unwrap();
    engine.txn_rollback_to(0);
    engine.txn_release(0);
    engine.txn_commit();

    let got = engine.query(&full_range_query()).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "outer");
}

/// SQLite reports only the savepoints opened after the table joins a
/// transaction. Rolling back to or releasing an older one (#207) must act on
/// everything journaled since the join, not be ignored.
#[test]
fn savepoints_older_than_the_join_roll_back_and_release() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    // Savepoint 0 was opened before the table joined; 1 after.
    engine.txn_begin();
    engine
        .push(span(1, 1, None, "joined", "s", 0, 0, 1, &[]))
        .unwrap();
    engine.txn_savepoint(1);
    engine
        .push(span(1, 2, None, "nested", "s", 0, 0, 2, &[]))
        .unwrap();
    engine.txn_rollback_to(0);
    assert_eq!(engine.buffered_count(), 0);
    // Rolled back to, savepoint 0 is open again and may be released.
    engine
        .push(span(1, 3, None, "kept", "s", 0, 0, 3, &[]))
        .unwrap();
    engine.txn_release(0);
    engine.txn_commit();
    let got = engine.query(&full_range_query()).unwrap();
    assert_eq!(
        got.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["kept"]
    );

    // A released pre-join savepoint leaves no frame for a later rollback.
    engine.txn_begin();
    engine
        .push(span(1, 4, None, "released", "s", 0, 0, 4, &[]))
        .unwrap();
    engine.txn_savepoint(1);
    engine.txn_release(0);
    engine.txn_savepoint(0);
    engine
        .push(span(1, 5, None, "dropped", "s", 0, 0, 5, &[]))
        .unwrap();
    engine.txn_rollback_to(0);
    engine.txn_commit();
    let mut names: Vec<String> = engine
        .query(&full_range_query())
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    names.sort();
    assert_eq!(names, ["kept", "released"]);
}

#[test]
fn released_flush_frame_still_rolls_back_with_outer_transaction() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    engine
        .push(span(1, 1, None, "pre", "s", 0, 0, 1, &[]))
        .unwrap();
    engine.txn_begin();
    engine
        .push(span(1, 2, None, "outer", "s", 0, 0, 2, &[]))
        .unwrap();
    engine.txn_savepoint(0);
    engine.flush().unwrap();
    engine.txn_release(0);
    engine.txn_rollback();

    assert_eq!(engine.stats(), (0, 0, 1));
}

// ---------------------------------------------------------------------------
// Auto-optimize — the spans twin of the blocks tests: flush-only hosts
// must still end up with compressed blocks.
// ---------------------------------------------------------------------------

fn auto_config(interval: usize, budget: usize) -> SpanEngineConfig {
    SpanEngineConfig {
        auto_optimize_interval_flushes: interval,
        auto_optimize_budget_entries: budget,
        ..SpanEngineConfig::default()
    }
}

#[test]
fn auto_optimize_compresses_after_interval_flushes_without_manual_call() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), auto_config(3, 32_768)).unwrap();
    for i in 0..200u8 {
        engine
            .push(span(
                i % 7,
                i,
                None,
                "op",
                "api",
                1,
                i % 3,
                1_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    let (_, raw_after_first, _) = engine.stats();
    assert!(raw_after_first > 0, "first flush leaves raw blocks");

    engine.flush().unwrap();
    engine.flush().unwrap();

    let (blocks, raw_blocks, _) = engine.stats();
    assert!(blocks > 0);
    assert_eq!(
        raw_blocks, 0,
        "interval-th flush call must compress the raw backlog by itself"
    );
}

#[test]
fn auto_optimize_triggers_immediately_when_raw_backlog_reaches_budget() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), auto_config(1_000, 100)).unwrap();
    for i in 0..150u8 {
        engine
            .push(span(
                i % 7,
                i,
                None,
                "op",
                "api",
                1,
                0,
                1_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    let (_, raw_blocks, _) = engine.stats();
    assert_eq!(
        raw_blocks, 0,
        "a raw backlog at the budget compresses on the same flush, not interval-later"
    );
}

#[test]
fn auto_optimize_zero_interval_disables() {
    let engine = SpanBlockEngine::new(Box::new(MemSpanStore::new()), auto_config(0, 100)).unwrap();
    for i in 0..200u8 {
        engine
            .push(span(
                i % 7,
                i,
                None,
                "op",
                "api",
                1,
                0,
                1_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    for _ in 0..40 {
        engine.flush().unwrap();
    }
    let (blocks, raw_blocks, _) = engine.stats();
    assert_eq!(
        raw_blocks, blocks,
        "disabled auto-optimize never compresses"
    );
    assert!(raw_blocks > 0);
}

#[test]
fn compression_totals_persist_across_reopen_and_credit_merges() {
    let shared = Arc::new(MemSpanStore::new());
    let spy = |s: &Arc<MemSpanStore>| SpyStore {
        inner: Arc::clone(s),
        reads: Arc::new(AtomicUsize::new(0)),
        cancelled: Arc::new(AtomicBool::new(false)),
        put_terms: Arc::new(Mutex::new(Vec::new())),
        replace_terms: Arc::new(Mutex::new(Vec::new())),
    };
    let engine = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();
    for i in 0..100u8 {
        engine
            .push(span(
                i % 7,
                i,
                None,
                "op",
                "api",
                1,
                0,
                1_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    engine.optimize().unwrap();
    let (in1, out1) = engine.load_compression_totals().unwrap();
    assert!(
        in1 > 0 && out1 > 0,
        "optimize records raw->compressed bytes"
    );

    engine.optimize().unwrap();
    assert_eq!(engine.load_compression_totals().unwrap(), (in1, out1));

    for i in 0..100u8 {
        engine
            .push(span(
                i % 7,
                i,
                None,
                "op",
                "api",
                1,
                0,
                5_000 + i as i64,
                &[],
            ))
            .unwrap();
    }
    engine.flush().unwrap();
    engine.optimize().unwrap();
    engine.optimize().unwrap();
    let (in3, out3) = engine.load_compression_totals().unwrap();
    assert!(in3 > in1, "input side accumulates raw bytes only");

    drop(engine);
    let reopened = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();
    assert_eq!(reopened.load_compression_totals().unwrap(), (in3, out3));
}

#[test]
fn ingest_raw_bytes_total_counts_flushed_spans_exactly_and_persists() {
    let shared = Arc::new(MemSpanStore::new());
    let spy = |s: &Arc<MemSpanStore>| SpyStore {
        inner: Arc::clone(s),
        reads: Arc::new(AtomicUsize::new(0)),
        cancelled: Arc::new(AtomicBool::new(false)),
        put_terms: Arc::new(Mutex::new(Vec::new())),
        replace_terms: Arc::new(Mutex::new(Vec::new())),
    };
    let engine = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();

    // Buffered spans are not durable yet: nothing accrues before flush.
    engine
        .push(span(1, 1, None, "op", "api", 1, 0, 1_000, &[]))
        .unwrap();
    engine
        .push(span(1, 2, Some(1), "op2", "db", 2, 2, 1_001, &[("k", "v")]))
        .unwrap();
    assert_eq!(engine.load_ingest_raw_total().unwrap(), 0);

    // Flush → 50 fixed + name + service + attributes + status message +
    // events + resource + scope bytes per span (the span() helper fills
    // "" / "[]" / "{}" / "{}" for the last four):
    //   span 1: 50 + "op" (2) + "api" (3) + {} (2) + 0 + 2 + 2 + 2 = 63
    //   span 2: 50 + "op2" (3) + "db" (2) + {"k":"v"} (9) + 0 + 2 + 2 + 2 = 70
    engine.flush().unwrap();
    let expected = 63 + 70;
    assert_eq!(engine.load_ingest_raw_total().unwrap(), expected);

    // First-pass compression, then the merge tier: neither re-persists
    // logical spans, so the lifetime total never moves.
    engine.optimize().unwrap();
    engine.optimize().unwrap();
    assert_eq!(engine.load_ingest_raw_total().unwrap(), expected);

    // Prune everything: blocks vanish, the lifetime total stays.
    engine.prune(i64::MAX).unwrap();
    assert_eq!(engine.load_ingest_raw_total().unwrap(), expected);

    // Durable: a fresh engine over the same store reads it back.
    drop(engine);
    let reopened = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();
    assert_eq!(reopened.load_ingest_raw_total().unwrap(), expected);
}

#[test]
fn corrupt_span_header_count_and_range_fail_decode() {
    // Regression tests (issue #41): same contract as the logs blocks —
    // over-wide counts fail at the ceiling, lying ranges fail against
    // the payload. Header layout matches the logs container.
    let entries = vec![
        span(1, 1, None, "op", "svc", 1, 1, 1_000, &[]),
        span(1, 2, Some(1), "op", "svc", 1, 1, 2_000, &[("k", "v")]),
    ];
    for codec in [CODEC_RAW, CODEC_ZSTD, CODEC_COLUMNAR, CODEC_COLUMNAR_V2] {
        let (bytes, _) = encode_span_block(&entries, codec, 7).unwrap();
        assert_eq!(decode_span_block(&bytes).unwrap().len(), 2);
        let mut bad = bytes.clone();
        bad[2..6].copy_from_slice(&u32::MAX.to_le_bytes());
        let err = decode_span_block(&bad).expect_err("over-wide count must fail");
        assert!(
            err.contains("exceeds limit"),
            "codec {codec}: unexpected error: {err}"
        );
        let mut bad = bytes.clone();
        bad[6..14].copy_from_slice(&0i64.to_le_bytes());
        let err = decode_span_block(&bad).expect_err("lying range must fail");
        assert!(
            err.contains("disagrees"),
            "codec {codec}: unexpected error: {err}"
        );
    }
}

/// One span far in the future must not move the retention cutoff past
/// every real span (#212): with nanosecond units known, the high water is
/// held to a day past the wall clock.
#[test]
fn retention_ignores_a_far_future_span() {
    let engine = SpanBlockEngine::new(
        Box::new(MemSpanStore::new()),
        SpanEngineConfig {
            auto_optimize_interval_flushes: 0,
            flush_threshold: 100_000,
            native_per_second: 1_000_000_000,
            ..Default::default()
        },
    )
    .unwrap();
    let now_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let day_ns = 86_400 * 1_000_000_000_i64;
    engine.set_retention(Some(7 * day_ns));
    // An expired span still goes once a recent one moves the cutoff.
    engine
        .push(span(
            1,
            3,
            None,
            "expired",
            "s",
            0,
            0,
            now_ns - 14 * day_ns,
            &[],
        ))
        .unwrap();
    engine.flush().unwrap();
    engine
        .push(span(
            1,
            1,
            None,
            "recent",
            "s",
            0,
            0,
            now_ns - 3_600_000_000_000,
            &[],
        ))
        .unwrap();
    engine.flush().unwrap();
    engine
        .push(span(1, 2, None, "stray", "s", 0, 0, i64::MAX / 2, &[]))
        .unwrap();
    engine.flush().unwrap();
    let mut names: Vec<String> = engine
        .query(&full_range_query())
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    names.sort();
    assert_eq!(names, ["recent", "stray"]);
}

/// Two engines on one store (two processes on one file): each one's writes
/// must be seen by the other before it plans a write. A stale index made
/// optimize read a block the other engine had pruned, and prune and
/// retention plan from blocks that no longer exist (#263).
#[test]
fn an_engine_reloads_its_index_after_another_engine_writes() {
    let shared = Arc::new(MemSpanStore::new());
    let spy = |s: &Arc<MemSpanStore>| SpyStore {
        inner: Arc::clone(s),
        reads: Arc::new(AtomicUsize::new(0)),
        cancelled: Arc::new(AtomicBool::new(false)),
        put_terms: Arc::new(Mutex::new(Vec::new())),
        replace_terms: Arc::new(Mutex::new(Vec::new())),
    };
    let a = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();
    let b = SpanBlockEngine::new(Box::new(spy(&shared)), auto_config(0, 100)).unwrap();
    for (n, ts) in [(1u8, 100), (2, 101)] {
        a.push(span(1, n, None, "old", "svc", 1, 0, ts, &[]))
            .unwrap();
        a.flush().unwrap();
    }
    // b was built before a's blocks existed; it must still prune them.
    assert_eq!(b.prune(200).unwrap(), 2);
    b.push(span(2, 3, None, "fresh", "svc", 1, 0, 10_000, &[]))
        .unwrap();
    b.flush().unwrap();
    // a's index still lists the two pruned blocks: optimize must not read
    // them, and prune must see b's fresh block, not delete anything stale.
    a.optimize().unwrap();
    assert_eq!(a.prune(200).unwrap(), 0);
    let names: Vec<String> = a
        .query(&full_range_query())
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, vec!["fresh".to_string()]);
    assert_eq!(a.ts_range(), (Some(10_000), Some(10_000)));
}

/// Large spans flush by bytes, not only at the span-count threshold, so a
/// big resource repeated on every span cannot hold gigabytes in the buffer
/// (#267). A prune that empties the buffer resets the byte count.
#[test]
fn buffered_bytes_trigger_a_flush() {
    let config = SpanEngineConfig {
        flush_threshold_bytes: 10_000,
        ..SpanEngineConfig::default()
    };
    let engine = SpanBlockEngine::new(Box::new(MemSpanStore::new()), config).unwrap();
    let big = |n: u8, ts: i64| {
        let mut entry = span(1, n, None, "op", "svc", 1, 0, ts, &[]);
        entry.resource = format!(r#"{{"big":"{}"}}"#, "x".repeat(4_000)).into();
        entry
    };
    engine.push(big(1, 10)).unwrap();
    engine.push(big(2, 20)).unwrap();
    assert_eq!(engine.buffered_count(), 2);
    engine.push(big(3, 30)).unwrap(); // past 10,000 bytes
    assert_eq!(engine.buffered_count(), 0);
    assert_eq!(engine.stats().0, 1);

    engine.push(big(4, 40)).unwrap();
    engine.push(big(5, 50)).unwrap();
    engine.prune(1_000).unwrap(); // empties the buffer
    engine.push(big(6, 60)).unwrap();
    engine.push(big(7, 70)).unwrap();
    assert_eq!(
        engine.buffered_count(),
        2,
        "prune must reset the byte count"
    );
    engine.push_batch(vec![big(8, 80), big(9, 90)]).unwrap();
    assert_eq!(engine.buffered_count(), 0);
}

/// The ordered stream returns exactly the bounded ordered rows, ties and
/// buffered rows included, while holding only overlapping blocks (#275).
#[test]
fn ordered_stream_matches_the_bounded_order_with_bounded_memory() {
    let engine =
        SpanBlockEngine::new(Box::new(MemSpanStore::new()), SpanEngineConfig::default()).unwrap();
    // Twenty time-ordered flushes of 100 spans sharing timestamps with
    // their neighbours, overlapping late spans, and a live buffer.
    let mut n = 0u32;
    let mut next = |start_ts: i64, name: &str| {
        n += 1;
        let mut entry = span(1, 0, None, name, "svc", 1, 1, start_ts, &[]);
        entry.span_id = (n as u64 * 7919 % 1000).to_be_bytes();
        entry
    };
    for flush in 0..20i64 {
        for i in 0..100i64 {
            engine.push(next(flush * 90 + i, "row")).unwrap();
        }
        engine.flush().unwrap();
    }
    for i in 0..50i64 {
        engine.push(next(i * 30, "late")).unwrap();
    }
    engine.flush().unwrap();
    for i in 0..30i64 {
        engine.push(next(i * 60, "buffered")).unwrap();
    }
    for (order, name) in [
        (SpanQueryOrder::Asc, None),
        (SpanQueryOrder::Desc, None),
        (SpanQueryOrder::Asc, Some("late")),
    ] {
        let q = SpanQuery {
            name: name.map(str::to_owned),
            ..full_range_query()
        };
        let want = engine
            .query_ordered_projected_with_duration_after_snapshot(
                &q,
                i64::MIN,
                i64::MAX,
                order,
                Some(usize::MAX),
                SpanColumnMask::ALL,
                || {},
            )
            .unwrap();
        let mut stream = engine
            .query_ordered_stream_projected_with_duration_after_snapshot(
                &q,
                i64::MIN,
                i64::MAX,
                order,
                SpanColumnMask::ALL,
                || {},
            )
            .unwrap();
        let mut got = Vec::new();
        while let Some(row) = engine.query_stream_next(&mut stream).unwrap() {
            got.push(row);
        }
        assert_eq!(got.len(), want.len(), "{order:?} {name:?}");
        assert!(got == want, "{order:?} {name:?}: order differs");
        if name.is_none() {
            assert!(
                stream.merge_peak() < want.len() / 2,
                "{order:?}: peak {} of {}",
                stream.merge_peak(),
                want.len()
            );
        }
    }
}

/// A zstd column inflates no further than the column can hold: a small
/// frame of zeros in a fixed-width column fails at decompression instead
/// of allocating the text cap first (#280).
#[test]
fn fixed_width_columns_inflate_within_their_width() {
    let entry = span(1, 1, Some(2), "op", "svc", 1, 1, 10, &[]);
    let (bytes, _) = encode_span_block(std::slice::from_ref(&entry), CODEC_ZSTD, 7).unwrap();
    const HEADER: usize = 22;
    let lengths: Vec<usize> = (0..24)
        .map(|i| {
            let at = HEADER + 4 * i;
            u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
        })
        .collect();
    let mut columns = Vec::new();
    let mut at = HEADER + 4 * 24;
    for length in &lengths {
        columns.push(bytes[at..at + length].to_vec());
        at += length;
    }
    for (column, name) in [
        (0, "trace_id"),
        (2, "parent_id"),
        (7, "start_ts"),
        (16, "trace_flags"),
    ] {
        let mut columns = columns.clone();
        columns[column] = zstd_compress(&vec![0_u8; 1 << 20], 3).unwrap();
        let mut corrupt = bytes[..HEADER].to_vec();
        for column in &columns {
            corrupt.extend_from_slice(&(column.len() as u32).to_le_bytes());
        }
        for column in &columns {
            corrupt.extend_from_slice(column);
        }
        let error = decode_span_block(&corrupt).unwrap_err();
        assert!(
            error.contains(&format!("zstd decompress of {name} column")),
            "{name}: {error}"
        );
    }
}

/// Generation-4 parent references: a parent in the same block is a row
/// reference (either direction), a parent elsewhere keeps its 8 bytes, a
/// root has none, and duplicate span ids still decode to the same bytes.
/// Projected decodes of parent_id resolve references too.
#[test]
fn parent_references_round_trip_in_every_codec() {
    let with_parent = |trace: u8, id: u8, parent: Option<u8>, ts: i64| {
        span(trace, id, parent, "op", "svc", 1, 1, ts, &[])
    };
    let entries = vec![
        with_parent(1, 2, Some(1), 20), // parent is the next row
        with_parent(1, 1, None, 10),    // root
        with_parent(1, 3, Some(2), 30), // parent two rows back
        with_parent(2, 4, Some(9), 40), // parent outside the block
        with_parent(2, 4, Some(4), 50), // duplicate span id, self-shaped parent
    ];
    for codec in [CODEC_RAW, CODEC_ZSTD, CODEC_COLUMNAR, CODEC_COLUMNAR_V2] {
        let (bytes, _) = encode_span_block(&entries, codec, 3).unwrap();
        assert_eq!(decode_span_block(&bytes).unwrap(), entries, "codec {codec}");
        let (projected, _) = decode_span_block_projected(
            &bytes,
            SpanColumnMask::default(),
            SpanColumnMask::PARENT_SPAN_ID,
            |_| Ok(true),
        )
        .unwrap();
        let parents: Vec<_> = projected.iter().map(|e| e.parent_span_id).collect();
        let expected: Vec<_> = entries.iter().map(|e| e.parent_span_id).collect();
        assert_eq!(parents, expected, "codec {codec} projected parents");
    }
}

/// Optimize merges within a partition, so each pass fills its blocks: the
/// clean traces of two flushes share one block, each trace once. A trace
/// whose error span arrives in a later flush than its root keeps the root in
/// the clean block, and queries still see every span exactly.
#[test]
fn optimize_merges_within_partitions_and_stays_exact() {
    let store = SpyStore::new();
    let inner = Arc::clone(&store.inner);
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    for trace in 1..=4u8 {
        let root = span(
            trace,
            trace * 10,
            None,
            "root",
            "api",
            1,
            1,
            1_000 + i64::from(trace),
            &[],
        );
        engine.push(root).unwrap();
    }
    engine.flush().unwrap();
    engine
        .push(span(2, 21, Some(20), "child", "db", 2, 2, 2_000, &[]))
        .unwrap();
    engine
        .push(span(3, 31, Some(30), "child", "db", 2, 1, 2_001, &[]))
        .unwrap();
    engine.flush().unwrap();
    assert_eq!(
        engine.stats().0,
        3,
        "flush 1, then flush 2's two partitions"
    );
    assert_eq!(inner.query_trace(&tid(2)).unwrap().len(), 2);
    let before = engine.query(&full_range_query()).unwrap();

    engine.optimize().unwrap();
    assert_eq!(
        engine.stats().0,
        2,
        "one clean block, one error-trace block"
    );
    for trace in 1..=4u8 {
        let blocks = if trace == 2 { 2 } else { 1 };
        assert_eq!(
            inner.query_trace(&tid(trace)).unwrap().len(),
            blocks,
            "trace {trace}"
        );
    }
    assert_eq!(engine.query(&full_range_query()).unwrap(), before);
    let candidates = engine.query_profile().query_candidate_blocks;
    let errors = engine
        .query(&SpanQuery {
            status: Some(2),
            ..full_range_query()
        })
        .unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(
        engine.query_profile().query_candidate_blocks - candidates,
        1,
        "status = 'error' reads only the error-trace block"
    );
}

/// The layout remap: blocks an older extension wrote, one per span status in
/// generation 3, are rewritten as whole traces in generation 4, with traces
/// that have an error span in blocks of their own. Queries see the same spans.
#[test]
fn regroup_all_rewrites_status_blocks_into_whole_traces() {
    let store = SpyStore::new();
    let inner = Arc::clone(&store.inner);
    let mut spans = Vec::new();
    for trace in 0..6u8 {
        for child in 0..3u8 {
            let status = if trace == 4 && child == 2 {
                2
            } else {
                child % 2
            };
            spans.push(span(
                trace,
                trace * 3 + child,
                (child > 0).then_some(trace * 3),
                "op",
                "api",
                1,
                status,
                1_000 + i64::from(trace) * 10 + i64::from(child),
                &[],
            ));
        }
    }
    for status in 0..3u8 {
        let run: Vec<SpanEntry> = spans
            .iter()
            .filter(|s| s.status == status)
            .cloned()
            .collect();
        let (data, meta) = encode_span_block_generation3(&run, CODEC_COLUMNAR_V2, 3).unwrap();
        let mut trace_ids: Vec<[u8; 16]> = run.iter().map(|s| s.trace_id).collect();
        trace_ids.sort();
        trace_ids.dedup();
        inner
            .put_blocks(&[EncodedSpanBlock {
                meta,
                data,
                terms: vec![format!("status:{}", super::status_name(status))],
                trace_ids,
                attribute_blooms: Vec::new(),
            }])
            .unwrap();
    }
    let engine = SpanBlockEngine::new(Box::new(store), SpanEngineConfig::default()).unwrap();
    let mut before = engine.query(&full_range_query()).unwrap();
    before.sort_by_key(|s| s.start_ts);
    assert_eq!(
        inner.query_trace(&tid(0)).unwrap().len(),
        2,
        "old layout splits traces"
    );

    let (removed, written) = engine.regroup_all().unwrap();
    assert_eq!((removed, written), (3, 2));
    for trace in 0..6u8 {
        assert_eq!(
            inner.query_trace(&tid(trace)).unwrap().len(),
            1,
            "trace {trace}"
        );
    }
    let mut after = engine.query(&full_range_query()).unwrap();
    after.sort_by_key(|s| s.start_ts);
    assert_eq!(after, before);
    for (loc, _) in inner
        .scan()
        .unwrap()
        .into_iter()
        .map(|(meta, loc)| (loc, meta))
    {
        assert_eq!(
            inner.read_block(&loc).unwrap()[0],
            4,
            "rewritten as generation 4"
        );
    }
    let errors = engine
        .query(&SpanQuery {
            status: Some(2),
            ..full_range_query()
        })
        .unwrap();
    assert_eq!(errors.len(), 1);
}
