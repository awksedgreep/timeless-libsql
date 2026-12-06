//! timeless_traces: the Phase 2 trace-store vtab (PLAN.md Session 6),
//! backed by a timeless_core::SpanBlockEngine persisting through
//! ShadowSpanStore into `<table>_blocks` / `<table>_terms` /
//! `<table>_trace_blocks` / `<table>_meta` on the host db. Same
//! skeleton as logs_vtab.rs (which says "read metrics_vtab.rs first");
//! only the trace-specific parts are commented in depth here.
//!
//!   CREATE VIRTUAL TABLE traces USING timeless_traces;
//!
//! Declared schema (fixed — traces need no index_keys arg; the four
//! indexed dimensions are OTel-conventional, see spans/mod.rs):
//!
//!   CREATE TABLE x(trace_id BLOB, span_id BLOB, parent_span_id BLOB,
//!                  name TEXT, service TEXT, kind TEXT, status TEXT,
//!                  start_ts INTEGER, duration_ns INTEGER,
//!                  attributes TEXT, status_description TEXT,
//!                  events TEXT, resource TEXT,
//!                  instrumentation_scope TEXT, links TEXT,
//!                  trace_state TEXT, trace_flags INTEGER,
//!                  dropped_attributes_count INTEGER,
//!                  dropped_events_count INTEGER, dropped_links_count INTEGER,
//!                  resource_schema_url TEXT, scope_schema_url TEXT,
//!                  resource_dropped_attributes_count INTEGER,
//!                  scope_dropped_attributes_count INTEGER,
//!                  attribute_filter TEXT HIDDEN,
//!                  `"<table>"` HIDDEN)
//!
//! Ids: trace_id/span_id/parent_span_id accept either a BLOB of the
//! exact packed length (16/8/8 bytes) or a hex TEXT string (32/16/16
//! chars) on INSERT — OTel tooling hands out hex, storage wants packed
//! (the timeless_traces lesson). They are ALWAYS returned as BLOBs;
//! use hex(trace_id) in SQL for display.
//!
//! kind/status are TEXT in SQL (internal/server/client/producer/
//! consumer, unset/ok/error) mapped to the storage bytes at the
//! boundary — same strict-vocabulary policy as log levels.
//!
//! start_ts is NANOSECONDS (OTel convention; logs are ms, metrics s).
//! The unit is recorded in `_meta` under 'ts_unit' for tooling.
//!
//! Write path:  INSERT INTO traces(trace_id, span_id, ...) — one span
//!              into the engine buffer (auto-flush at threshold).
//! Commands:    INSERT INTO traces(traces) VALUES ('flush' | 'optimize'
//!              | `optimize:<max_spans>` | `prune:<ts>`) — the FTS5
//!              idiom, ts in ns. The budgeted form bounds one
//!              maintenance call while preserving the same planner.
//! Read path:   flushed blocks + in-memory buffer merged; the HERO
//!              query `WHERE trace_id = x'...'` goes through the
//!              `_trace_blocks` index and decompresses only blocks
//!              containing that trace.
//! Append-only: DELETE/UPDATE rejected; retention is `prune:<ts>`.

use std::borrow::Cow;
use std::ffi::{c_int, CStr, CString};
use std::marker::PhantomData;
use std::sync::Arc;

use rusqlite::ffi;
use rusqlite::types::{Null, Value, ValueRef};
use rusqlite::vtab::{
    escape_double_quote, Context, CreateVTab, Filters, IndexConstraintOp, IndexInfo, Inserts,
    Module, TransactionVTab, UpdateVTab, Updates, VTab, VTabConnection, VTabCursor, VTabKind,
};
use rusqlite::{Connection, Error, Result};
use timeless_core::{
    encode_span_attribute_indexes, kind_from_name, kind_name, parse_span_attribute_indexes,
    status_from_name, status_name, SpanAttributeFilter, SpanAttributeIndex, SpanBlockEngine,
    SpanBlockStore, SpanColumnMask, SpanEngineConfig, SpanEntry, SpanQuery, SpanQueryOrder,
    SpanQueryStream,
};

use crate::batch::BatchReader;
use crate::flatjson::{pairs_to_json, parse_labels_json};
use crate::otel_json;
use crate::schema;
use crate::shadow_meta;
use crate::shadow_span_store::{self, ShadowSpanStore};
use crate::shared::{self, DbGuard, RegistryKey, SharedEngine};
use crate::sql_ident;
use crate::table_args;
use crate::vtab_tx::{self, SavepointVTab};

/// Register the "timeless_traces" module on a freshly-loaded connection.
pub(crate) fn register(db: &Connection) -> Result<()> {
    const MODULE: Module<TracesTab> = vtab_tx::update_module_with_savepoints();
    db.create_module(c"timeless_traces", &MODULE, None::<()>)
}

/// Engine parameters (see SpanEngineConfig for what each knob means).
const FLUSH_THRESHOLD: usize = 8192; // buffered spans before auto-flush
/// Buffered span bytes that also trigger a flush: large spans (a big
/// resource on every span) would otherwise hold gigabytes until 8,192 had
/// arrived (#267).
const FLUSH_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024;
const ZSTD_LEVEL: i32 = 7;
pub(crate) const MERGE_TARGET_ENTRIES: usize = 8192;
/// optimize() also bounds merges by decoded bytes, the same order as the
/// flush threshold (#312).
pub(crate) const MERGE_TARGET_BYTES: u64 = 32 * 1024 * 1024;
/// Auto-optimize riding the flush path — same rationale and cadence as
/// logs_vtab: hosts only guarantee a flush heartbeat, never an optimize
/// schedule, so compression must not depend on one.
const AUTO_OPTIMIZE_INTERVAL_FLUSHES: usize = 30;
const AUTO_OPTIMIZE_BUDGET_ENTRIES: usize = 32_768;
/// HARD CAP on merged-block ts span: 1 hour in NANOSECONDS (this vtab
/// documents start_ts as unix ns). Same retention-boundary rule as the
/// logs vtab (which passes 1h in ms) — the engine is unit-agnostic, the
/// vtab supplies the unit.
const MERGE_MAX_TS_SPAN: i64 = 3_600_000_000_000;
/// F2 retention unit conversion: traces start_ts is epoch NANOSECONDS.
const NATIVE_PER_SECOND: i64 = 1_000_000_000;

/// best_index bitmask. BIT_TRACE is the star: trace_id equality routes
/// the cursor through the `_trace_blocks` index, so it gets a
/// near-point-lookup cost estimate that beats every other plan.
const BIT_TRACE: c_int = 1;
const BIT_SERVICE: c_int = 2;
const BIT_KIND: c_int = 4;
const BIT_STATUS: c_int = 8;
const BIT_NAME: c_int = 16;
const BIT_TS_LO: c_int = 32;
const BIT_TS_HI: c_int = 64;
const BIT_DURATION_LO: c_int = 128;
const BIT_DURATION_HI: c_int = 256;
const PROJECTION_SHIFT: u32 = 9;

const PLAN_BOUNDED_TS_ASC: &str = "bounded-ts-asc";
const PLAN_BOUNDED_TS_ASC_OFFSET: &str = "bounded-ts-asc-offset";
const PLAN_BOUNDED_TS_DESC: &str = "bounded-ts-desc";
const PLAN_BOUNDED_TS_DESC_OFFSET: &str = "bounded-ts-desc-offset";
const PLAN_ATTRIBUTE: &str = "attribute";
const PLAN_ATTRIBUTE_SUFFIX: &str = "+attribute";
const PLAN_TS_GT_SUFFIX: &str = "+ts-gt";
const PLAN_TS_LT_SUFFIX: &str = "+ts-lt";
const PLAN_DUR_GT_SUFFIX: &str = "+dur-gt";
const PLAN_DUR_LT_SUFFIX: &str = "+dur-lt";
/// `start_ts = v`: the one ts argument bounds both sides (#273).
const PLAN_TS_EQ_SUFFIX: &str = "+ts-eq";

/// Declared column indices (argv in xUpdate = these + 2).
const COL_TRACE_ID: usize = 0;
const COL_SPAN_ID: usize = 1;
const COL_PARENT: usize = 2;
const COL_NAME: usize = 3;
const COL_SERVICE: usize = 4;
const COL_KIND: usize = 5;
const COL_STATUS: usize = 6;
const COL_START_TS: usize = 7;
const COL_DURATION: usize = 8;
const COL_ATTRS: usize = 9;
const COL_STATUS_DESCRIPTION: usize = 10;
const COL_EVENTS: usize = 11;
const COL_RESOURCE: usize = 12;
const COL_SCOPE: usize = 13;
const COL_LINKS: usize = 14;
const COL_TRACE_STATE: usize = 15;
const COL_TRACE_FLAGS: usize = 16;
const COL_DROPPED_ATTRIBUTES: usize = 17;
const COL_DROPPED_EVENTS: usize = 18;
const COL_DROPPED_LINKS: usize = 19;
const COL_RESOURCE_SCHEMA_URL: usize = 20;
const COL_SCOPE_SCHEMA_URL: usize = 21;
const COL_RESOURCE_DROPPED_ATTRIBUTES: usize = 22;
const COL_SCOPE_DROPPED_ATTRIBUTES: usize = 23;
const COL_ATTRIBUTE_FILTER: usize = 24;
/// The hidden command column (named after the table, FTS5 idiom).
const COL_COMMAND: usize = 25;

fn module_err(msg: String) -> Error {
    Error::ModuleError(msg)
}

/// Flush-path auto-optimize interval for future connects. Absent meta
/// means the built-in default: a store created before this argument
/// existed keeps the behaviour it has always had.
fn load_auto_optimize(host: &Connection, database: &str, table: &str) -> Result<usize> {
    Ok(
        shadow_meta::load_meta_text(host, database, table, "auto_optimize")
            .map_err(module_err)?
            .as_deref()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(AUTO_OPTIMIZE_INTERVAL_FLUSHES),
    )
}

fn load_attribute_indexes(
    host: &Connection,
    database: &str,
    table: &str,
) -> Result<Vec<SpanAttributeIndex>> {
    let encoded = shadow_meta::load_meta_text(host, database, table, "attribute_indexes")
        .map_err(module_err)?
        .unwrap_or_else(|| "[]".to_owned());
    parse_span_attribute_indexes(&encoded).map_err(module_err)
}

// ---------------------------------------------------------------------------
// Id parsing: BLOB (packed) or hex TEXT in, packed [u8; N] out
// ---------------------------------------------------------------------------

/// Decode a hex string of exactly 2N chars into N bytes. Hand-rolled
/// (no new deps for 12 lines); case-insensitive like every hex tool.
fn hex_to_bytes<const N: usize>(s: &str) -> Option<[u8; N]> {
    let b = s.as_bytes();
    if b.len() != N * 2 {
        return None;
    }
    let mut out = [0u8; N];
    for (i, pair) in b.as_chunks::<2>().0.iter().enumerate() {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

/// Parse an id column value: BLOB of exactly N bytes, or TEXT of
/// exactly 2N hex chars. `what` names the column in errors ("trace_id
/// must be a 16-byte BLOB or 32-char hex string").
fn parse_id<const N: usize>(v: ValueRef<'_>, what: &str) -> Result<[u8; N]> {
    match v {
        ValueRef::Blob(b) => <[u8; N]>::try_from(b).map_err(|_| {
            module_err(format!(
                "{what} BLOB is {} byte(s); expected exactly {N}",
                b.len()
            ))
        }),
        ValueRef::Text(t) => {
            let s = std::str::from_utf8(t)
                .map_err(|_| module_err(format!("{what} TEXT is not valid UTF-8")))?;
            hex_to_bytes::<N>(s).ok_or_else(|| {
                module_err(format!(
                    "{what} TEXT {s:?} is not a {}-char hex string",
                    N * 2
                ))
            })
        }
        _ => Err(module_err(format!(
            "{what} must be a {N}-byte BLOB or {}-char hex TEXT",
            N * 2
        ))),
    }
}

// ---------------------------------------------------------------------------
// The virtual table
// ---------------------------------------------------------------------------

#[repr(C)]
pub struct TracesTab {
    base: ffi::sqlite3_vtab,
    /// Raw handle to the HOST connection, kept for xDestroy's DDL.
    db: *mut ffi::sqlite3,
    /// Generation-stamped identity used by the shared writer gate.
    connection: shared::ConnectionIdentity,
    table_name: String,
    database_name: String,
    /// Shared process-wide across connections via the R4 registry —
    /// see metrics_vtab.rs and shared.rs for the full story.
    shared: Arc<SharedEngine<SpanBlockEngine>>,
    key: RegistryKey,
    /// The schema cookie a close-time flush checks (#270).
    schema_watch: std::rc::Rc<crate::close_flush::SchemaWatch>,
    /// Set by xDestroy: the table is being dropped, so its buffer is not
    /// flushed on the way out.
    dropping: std::cell::Cell<bool>,
    /// True while THIS connection's write txn holds the writer gate.
    gate_held: bool,
    rowid_counter: i64,
}

/// The engine configuration every traces table runs with.
fn engine_config(attribute_indexes: Vec<SpanAttributeIndex>) -> SpanEngineConfig {
    SpanEngineConfig {
        flush_threshold: FLUSH_THRESHOLD,
        flush_threshold_bytes: FLUSH_THRESHOLD_BYTES,
        zstd_level: ZSTD_LEVEL,
        merge_target_entries: MERGE_TARGET_ENTRIES,
        merge_target_bytes: MERGE_TARGET_BYTES,
        merge_max_ts_span: MERGE_MAX_TS_SPAN,
        native_per_second: 1_000_000_000,
        attribute_indexes,
        auto_optimize_interval_flushes: AUTO_OPTIMIZE_INTERVAL_FLUSHES,
        auto_optimize_budget_entries: AUTO_OPTIMIZE_BUDGET_ENTRIES,
    }
}

impl TracesTab {
    pub(crate) fn upgrade_legacy_schema(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<()> {
        let _bind = DbGuard::bind(handle);
        let host = unsafe { Connection::from_handle(handle) }?;
        shadow_span_store::ensure_duration_bounds_table(&host, database, table)?;
        shadow_span_store::ensure_attribute_blooms_table(&host, database, table)?;
        crate::shadow_block_store::ensure_block_sizes_table(&host, database, table)?;
        shadow_meta::ensure_instance_id(&host, database, table).map_err(module_err)?;
        if !shadow_span_store::has_trace_layout(&host, database, table)? {
            // The layout remap: every block is rewritten so blocks hold
            // whole traces with generation-4 parents, and the trace index
            // is rebuilt with suffix keys. No engine for this table can be
            // open (connecting requires the layout), and the whole remap
            // rides this statement's transaction.
            shadow_span_store::reset_trace_index(&host, database, table)?;
            let engine = SpanBlockEngine::new(
                Box::new(ShadowSpanStore::new(database, table)),
                engine_config(load_attribute_indexes(&host, database, table)?),
            )
            .map_err(module_err)?;
            engine.regroup_all().map_err(module_err)?;
            drop(engine);
            shadow_span_store::mark_trace_layout(&host, database, table)?;
        }
        Ok(())
    }

    /// Resolve the shared engine for an EXISTING timeless_traces table on
    /// this connection — the read-side entry point for stats/kernel TVFs
    /// (query_tvf.rs). Mirrors the xConnect tail. A table that was never
    /// a timeless_traces vtab fails on the `_meta` read with SQLite's
    /// own "no such table". Caller must hold a DbGuard binding.
    pub(crate) fn shared_engine_for(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<Arc<SharedEngine<SpanBlockEngine>>> {
        let host = unsafe { Connection::from_handle(handle) }?;
        shadow_span_store::require_read_schema(&host, database, table)?;
        let attribute_indexes = load_attribute_indexes(&host, database, table)?;
        let instance_id =
            shadow_meta::require_instance_id(&host, database, table).map_err(module_err)?;
        let store = ShadowSpanStore::new(database, table);
        let key = shared::registry_key(handle, database.as_bytes(), table, instance_id);
        let shared = shared::get_or_create(&key, move || {
            SpanBlockEngine::new(Box::new(store), engine_config(attribute_indexes))
                .map_err(module_err)
        })?;
        // P1: connection-lifetime pin (see shared::pin_engine).
        shared::pin_engine(handle, &key, shared.clone());
        shared.engine.set_retention(
            shadow_meta::load_retention(&host, database, table).map_err(module_err)?,
        );
        shared
            .engine
            .set_auto_optimize_interval(load_auto_optimize(&host, database, table)?);
        Ok(shared)
    }

    fn connect_create(
        db: &mut VTabConnection,
        _aux: Option<&()>,
        _module_name: &[u8],
        database_name: &[u8],
        table_name: &[u8],
        args: &[&[u8]],
        is_create: bool,
    ) -> Result<(Cow<'static, CStr>, Self)> {
        let table = String::from_utf8_lossy(table_name).into_owned();
        let database = String::from_utf8_lossy(database_name).into_owned();
        // Innocuous (the FTS5 precedent, same as metrics): reads have no
        // side effects, so companion views may reference this vtab under
        // trusted_schema=off — which is exactly how the observability
        // schema reaches ordinary sqlite3 CLI users.
        db.config(rusqlite::vtab::VTabConfig::Innocuous)?;
        let handle = unsafe { db.handle() };
        let connection = shared::connection_identity(handle);
        // Bind the calling connection for every store operation below
        // (DDL, _meta writes, recovery scans). RAII unbind.
        let _bind = DbGuard::bind(handle);

        // The four fixed span dimensions remain indexed unconditionally.
        // Open-ended JSON attributes use only the explicit, bounded
        // attribute_indexes allowlist parsed and persisted below.

        let host = unsafe { Connection::from_handle(handle) }?;
        let store = ShadowSpanStore::new(&database, &table);
        if is_create {
            // Same incremental auto-vacuum attempt as metrics/logs
            // (no-op on a non-empty db; see metrics_vtab.rs).
            let _ = host.execute_batch(&sql_ident::incremental_auto_vacuum(&database));
            host.execute_batch(&shadow_span_store::ddl(&database, &table))?;
            // PLAN.md: the shared block code never assumes a ts unit —
            // record OURS in _meta so tooling (and future readers of
            // this db) know these blocks speak nanoseconds.
            store.save_meta("ts_unit", b"ns").map_err(module_err)?;
            // Observability schema spike (#20/#21): companion views and
            // inventory install in the same CREATE VIRTUAL TABLE
            // transaction, so rollback removes everything and the
            // collision sweep fails before any user object is touched.
            schema::install_trace_views(&host, &database, &table)
                .map_err(|error| module_err(format!("install observability schema: {error}")))?;
        }
        if is_create {
            shadow_span_store::ensure_duration_bounds_table(&host, &database, &table)?;
            shadow_span_store::ensure_attribute_blooms_table(&host, &database, &table)?;
        } else {
            shadow_span_store::require_read_schema(&host, &database, &table)?;
        }
        let instance_id = if is_create {
            shadow_meta::ensure_instance_id(&host, &database, &table)
        } else {
            shadow_meta::require_instance_id(&host, &database, &table)
        }
        .map_err(module_err)?;

        // Retention and attribute index configuration are data properties:
        // xCreate validates and persists them, xConnect loads metadata and
        // never trusts replayed module arguments.
        let (retention, attribute_indexes) = if is_create {
            let mut retention = None;
            let mut attribute_indexes = Vec::new();
            let mut auto_optimize: Option<usize> = None;
            for (name, value) in table_args::parse_kv_args(args).map_err(module_err)? {
                match name.as_str() {
                    "retention" => {
                        retention = Some(
                            table_args::parse_retention(&value, NATIVE_PER_SECOND)
                                .map_err(module_err)?,
                        );
                    }
                    "attribute_indexes" => {
                        attribute_indexes =
                            parse_span_attribute_indexes(&value).map_err(module_err)?;
                    }
                    "auto_optimize" => {
                        auto_optimize =
                            Some(table_args::parse_auto_optimize(&value).map_err(module_err)?);
                    }
                    other => {
                        return Err(module_err(format!(
                            "unrecognized argument {other:?}; timeless_traces supports: retention, attribute_indexes, \
                             auto_optimize"
                        )));
                    }
                }
            }
            if let Some(native) = retention {
                shadow_meta::save_meta_text(
                    &host,
                    &database,
                    &table,
                    "retention",
                    &native.to_string(),
                )
                .map_err(module_err)?;
            }
            // Absent argument writes no meta row, so a store created before
            // this argument existed keeps the built-in default on reconnect.
            if let Some(interval) = auto_optimize {
                shadow_meta::save_meta_text(
                    &host,
                    &database,
                    &table,
                    "auto_optimize",
                    &interval.to_string(),
                )
                .map_err(module_err)?;
            }
            shadow_meta::save_meta_text(
                &host,
                &database,
                &table,
                "attribute_indexes",
                &encode_span_attribute_indexes(&attribute_indexes),
            )
            .map_err(module_err)?;
            (retention, attribute_indexes)
        } else {
            (
                shadow_meta::load_retention(&host, &database, &table).map_err(module_err)?,
                load_attribute_indexes(&host, &database, &table)?,
            )
        };

        // R4: one engine per (db file, schema alias, table, instance). First
        // connection recovers block metadata; later connections share it.
        let key = shared::registry_key(handle, database_name, &table, instance_id);
        let shared_engine = shared::get_or_create(&key, move || {
            SpanBlockEngine::new(Box::new(store), engine_config(attribute_indexes))
                .map_err(module_err)
        })?;
        // Held for the connection's life, not only the vtab's: a schema
        // reset disconnects the old vtab before the new one connects, which
        // dropped a sole-owned engine and its committed, unflushed rows
        // (#270).
        shared::pin_engine(handle, &key, shared_engine.clone());
        shared_engine.engine.set_retention(retention);
        shared_engine
            .engine
            .set_auto_optimize_interval(load_auto_optimize(&host, &database, &table)?);

        let schema = format!(
            "CREATE TABLE x(trace_id BLOB, span_id BLOB, parent_span_id BLOB, \
             name TEXT, service TEXT, kind TEXT, status TEXT, \
             start_ts INTEGER, duration_ns INTEGER, attributes TEXT, \
             status_description TEXT, events TEXT, resource TEXT, \
             instrumentation_scope TEXT, links TEXT, trace_state TEXT, \
             trace_flags INTEGER, dropped_attributes_count INTEGER, \
             dropped_events_count INTEGER, dropped_links_count INTEGER, \
             resource_schema_url TEXT, scope_schema_url TEXT, \
             resource_dropped_attributes_count INTEGER, \
             scope_dropped_attributes_count INTEGER, \
             attribute_filter TEXT HIDDEN, \
             \"{}\" HIDDEN)",
            escape_double_quote(&table)
        );
        let schema = CString::new(schema)
            .map_err(|_| module_err(format!("table name contains NUL: {table:?}")))?;

        let schema_watch = crate::close_flush::SchemaWatch::new(handle, &database);
        Ok((
            Cow::Owned(schema),
            TracesTab {
                base: ffi::sqlite3_vtab::default(),
                db: handle,
                connection,
                table_name: table,
                database_name: database,
                shared: shared_engine,
                key,
                schema_watch,
                dropping: std::cell::Cell::new(false),
                gate_held: false,
                rowid_counter: 0,
            },
        ))
    }

    /// Writer-gate helpers — identical shape to metrics_vtab.rs (read
    /// the comments there); begin() is the primary acquire site.
    fn acquire_write_gate(&mut self) -> Result<()> {
        if self.gate_held {
            return Ok(());
        }
        self.shared
            .write_gate
            .acquire(self.connection, &self.table_name)
            .map_err(module_err)?;
        self.gate_held = true;
        Ok(())
    }

    fn release_write_gate(&mut self) {
        if self.gate_held {
            self.shared.write_gate.release(self.connection);
            self.gate_held = false;
        }
    }

    /// Versioned Tier 2 batch ingest. Both layouts are little-endian.
    /// v0 (0x01) and v1 (0x02) remain byte-for-byte compatible. v2
    /// (0x03) retains the complete v1 prefix and appends fidelity columns.
    ///   0    u8   version = 0x01 (v0) | 0x02 (v1) | 0x03 (v2)
    ///   1    u8   flags = 0
    ///   2    u16  reserved
    ///   4    u32  n_spans
    ///   —    trace_id[]  n × 16 bytes (packed)
    ///   —    span_id[]   n × 8 bytes
    ///   —    parent_id[] n × 8 bytes (all-zero = root/None)
    ///   —    name[]      n × { u32 len, utf8 }
    ///   —    service[]   n × { u32 len, utf8 }
    ///   —    kind[]      n × u8 (0..=4)
    ///   —    status[]    n × u8 (0..=2)
    ///   —    start_ts[]  n × i64 (ns)
    ///   —    duration[]  n × i64 (ns)
    ///   —    attributes[] n × { u32 len, JSON object; '' = {} }
    /// v1 continues with:
    ///   —    status_description[] n × { u32 len, utf8 }
    ///   —    events[] n × { u32 len, JSON array; '' = [] }
    ///   —    resource[] n × { u32 len, JSON object; '' = {} }
    ///   —    instrumentation_scope[] n × { u32 len, JSON object; '' = {} }
    /// v2 continues with the columns documented in
    /// docs/2026-08-08_trace_rich_span_v2_contract.md.
    ///
    /// All-or-nothing, same durability contract as row inserts.
    fn ingest_batch(&self, blob: &[u8]) -> Result<i64> {
        let mut r = BatchReader::new(blob);
        let version = r.u8("version")?;
        if !matches!(version, 0x01..=0x03) {
            return Err(module_err(format!(
                "batch blob: unsupported version 0x{version:02x} (this build speaks v0 = 0x01, v1 = 0x02, and v2 = 0x03)"
            )));
        }
        let flags = r.u8("flags")?;
        if flags != 0 {
            return Err(module_err(format!(
                "batch blob: unknown flags 0x{flags:02x} (v0/v1/v2 define none; must be 0)"
            )));
        }
        let reserved = r.take(2, "reserved header bytes")?;
        if reserved[0] != 0 || reserved[1] != 0 {
            return Err(module_err(format!(
                "batch blob: reserved bytes must be zero (got {:02x}{:02x})",
                reserved[0], reserved[1]
            )));
        }
        let n = r.u32("n_spans")? as usize;

        let trace_ids = r.take_array(n, 16, "trace_id column")?;
        let span_ids = r.take_array(n, 8, "span_id column")?;
        let parent_ids = r.take_array(n, 8, "parent_id column")?;
        let mut names = Vec::with_capacity(n);
        for i in 0..n {
            names.push(r.str(&format!("name {i}"))?.to_owned());
        }
        let mut services = Vec::with_capacity(n);
        for i in 0..n {
            services.push(r.str(&format!("service {i}"))?.to_owned());
        }
        let kinds = r.take(n, "kind column")?;
        if let Some(bad) = kinds.iter().find(|&&k| k > 4) {
            return Err(module_err(format!(
                "batch blob: invalid kind byte {bad} (0..=4); batch rejected"
            )));
        }
        let statuses = r.take(n, "status column")?;
        if let Some(bad) = statuses.iter().find(|&&st| st > 2) {
            return Err(module_err(format!(
                "batch blob: invalid status byte {bad} (0..=2); batch rejected"
            )));
        }
        let start_bytes = r.take_array(n, 8, "start_ts column")?;
        let dur_bytes = r.take_array(n, 8, "duration column")?;

        let mut attributes: Vec<Cow<'static, str>> = Vec::with_capacity(n);
        for i in 0..n {
            let text = r.str(&format!("attributes {i}"))?;
            let canonical = if version == 0x01 {
                if text.is_empty() {
                    Cow::Borrowed("{}")
                } else {
                    let pairs: Vec<(String, String)> = parse_labels_json(text)
                        .map_err(|error| {
                            module_err(format!("batch blob: span {i} attributes: {error}"))
                        })?
                        .into_iter()
                        .collect();
                    Cow::Owned(pairs_to_json(&pairs))
                }
            } else {
                Cow::Owned(
                    otel_json::object(Some(text), "attributes")
                        .map_err(|error| module_err(format!("batch blob: span {i} {error}")))?,
                )
            };
            attributes.push(canonical);
        }

        let mut status_descriptions = vec![Cow::Borrowed(""); n];
        let mut events = vec![Cow::Borrowed("[]"); n];
        let mut resources = vec![Cow::Borrowed("{}"); n];
        let mut scopes = vec![Cow::Borrowed("{}"); n];
        if version >= 0x02 {
            for (i, status_description) in status_descriptions.iter_mut().enumerate() {
                *status_description =
                    Cow::Owned(r.str(&format!("status_description {i}"))?.to_owned());
            }
            for (i, event) in events.iter_mut().enumerate() {
                *event = Cow::Owned(
                    otel_json::array(Some(r.str(&format!("events {i}"))?), "events")
                        .map_err(|error| module_err(format!("batch blob: span {i} {error}")))?,
                );
            }
            for (i, resource) in resources.iter_mut().enumerate() {
                *resource = Cow::Owned(
                    otel_json::object(Some(r.str(&format!("resource {i}"))?), "resource")
                        .map_err(|error| module_err(format!("batch blob: span {i} {error}")))?,
                );
            }
            for (i, scope) in scopes.iter_mut().enumerate() {
                *scope = Cow::Owned(
                    otel_json::object(
                        Some(r.str(&format!("instrumentation_scope {i}"))?),
                        "instrumentation_scope",
                    )
                    .map_err(|error| module_err(format!("batch blob: span {i} {error}")))?,
                );
            }
        }

        let mut links = vec![Cow::Borrowed("[]"); n];
        let mut trace_states = vec![Cow::Borrowed(""); n];
        let mut trace_flags = vec![0_u32; n];
        let mut dropped_attributes = vec![0_u32; n];
        let mut dropped_events = vec![0_u32; n];
        let mut dropped_links = vec![0_u32; n];
        let mut resource_schema_urls = vec![Cow::Borrowed(""); n];
        let mut scope_schema_urls = vec![Cow::Borrowed(""); n];
        let mut resource_dropped_attributes = vec![0_u32; n];
        let mut scope_dropped_attributes = vec![0_u32; n];
        if version == 0x03 {
            for (i, link) in links.iter_mut().enumerate() {
                *link = Cow::Owned(
                    otel_json::array(Some(r.str(&format!("links {i}"))?), "links")
                        .map_err(|error| module_err(format!("batch blob: span {i} {error}")))?,
                );
            }
            for (i, trace_state) in trace_states.iter_mut().enumerate() {
                *trace_state = Cow::Owned(r.str(&format!("trace_state {i}"))?.to_owned());
            }
            for (i, value) in trace_flags.iter_mut().enumerate() {
                *value = r.u32(&format!("trace_flags {i}"))?;
            }
            for (i, value) in dropped_attributes.iter_mut().enumerate() {
                *value = r.u32(&format!("dropped_attributes_count {i}"))?;
            }
            for (i, value) in dropped_events.iter_mut().enumerate() {
                *value = r.u32(&format!("dropped_events_count {i}"))?;
            }
            for (i, value) in dropped_links.iter_mut().enumerate() {
                *value = r.u32(&format!("dropped_links_count {i}"))?;
            }
            for (i, value) in resource_schema_urls.iter_mut().enumerate() {
                *value = Cow::Owned(r.str(&format!("resource_schema_url {i}"))?.to_owned());
            }
            for (i, value) in scope_schema_urls.iter_mut().enumerate() {
                *value = Cow::Owned(r.str(&format!("scope_schema_url {i}"))?.to_owned());
            }
            for (i, value) in resource_dropped_attributes.iter_mut().enumerate() {
                *value = r.u32(&format!("resource_dropped_attributes_count {i}"))?;
            }
            for (i, value) in scope_dropped_attributes.iter_mut().enumerate() {
                *value = r.u32(&format!("scope_dropped_attributes_count {i}"))?;
            }
        }

        if r.remaining() != 0 {
            return Err(module_err(format!(
                "batch blob: {} trailing byte(s) (corrupt or wrong n_spans)",
                r.remaining()
            )));
        }

        let mut entries = Vec::with_capacity(n);
        // Every column above is built to exactly `n` (older versions use
        // defaults), so indexed assembly below cannot run past input.
        // Byte columns still decode through the bounds-checked reader so
        // a short column is a SQL error, never a panic.
        debug_assert_eq!(names.len(), n);
        debug_assert_eq!(services.len(), n);
        debug_assert_eq!(attributes.len(), n);
        debug_assert_eq!(status_descriptions.len(), n);
        debug_assert_eq!(events.len(), n);
        debug_assert_eq!(resources.len(), n);
        debug_assert_eq!(scopes.len(), n);
        debug_assert_eq!(links.len(), n);
        debug_assert_eq!(trace_states.len(), n);
        debug_assert_eq!(trace_flags.len(), n);
        for i in 0..n {
            let parent: [u8; 8] = BatchReader::fixed(parent_ids, i, "parent_id column")?;
            let service = otel_json::derive_service(
                attributes[i].as_ref(),
                resources[i].as_ref(),
                Some(std::mem::take(&mut services[i])),
            )
            .map_err(|error| module_err(format!("batch blob: span {i}: {error}")))?;
            entries.push(SpanEntry {
                trace_id: BatchReader::fixed(trace_ids, i, "trace_id column")?,
                span_id: BatchReader::fixed(span_ids, i, "span_id column")?,
                parent_span_id: (parent != [0u8; 8]).then_some(parent),
                name: std::mem::take(&mut names[i]),
                service,
                kind: kinds[i],
                status: statuses[i],
                status_description: std::mem::take(&mut status_descriptions[i]),
                start_ts: i64::from_le_bytes(BatchReader::fixed(
                    start_bytes,
                    i,
                    "start_ts column",
                )?),
                duration_ns: i64::from_le_bytes(BatchReader::fixed(
                    dur_bytes,
                    i,
                    "duration column",
                )?),
                attributes: std::mem::take(&mut attributes[i]),
                events: std::mem::take(&mut events[i]),
                resource: std::mem::take(&mut resources[i]),
                instrumentation_scope: std::mem::take(&mut scopes[i]),
                links: std::mem::take(&mut links[i]),
                trace_state: std::mem::take(&mut trace_states[i]),
                trace_flags: trace_flags[i],
                dropped_attributes_count: dropped_attributes[i],
                dropped_events_count: dropped_events[i],
                dropped_links_count: dropped_links[i],
                resource_schema_url: std::mem::take(&mut resource_schema_urls[i]),
                scope_schema_url: std::mem::take(&mut scope_schema_urls[i]),
                resource_dropped_attributes_count: resource_dropped_attributes[i],
                scope_dropped_attributes_count: scope_dropped_attributes[i],
            });
        }
        let count = self.shared.engine.push_batch(entries).map_err(module_err)?;
        Ok(count as i64)
    }

    /// Hidden-column command insert ('flush' | 'optimize' |
    /// 'optimize:<max_spans>' | 'prune:<ts>').
    fn run_command(&self, cmd: &str) -> Result<i64> {
        if cmd == "schema" {
            let host = unsafe { Connection::from_handle(self.db) }?;
            schema::install_trace_views(&host, &self.database_name, &self.table_name)?;
        } else if cmd == "flush" {
            self.shared.engine.flush().map_err(module_err)?;
        } else if cmd == "optimize" {
            self.shared.engine.optimize().map_err(module_err)?;
        } else if let Some(max_entries) = cmd.strip_prefix("optimize:") {
            let max_entries: usize = max_entries.trim().parse().map_err(|_| {
                module_err(format!(
                    "optimize: expected 'optimize:<max_spans>', got {cmd:?}"
                ))
            })?;
            self.shared
                .engine
                .optimize_budgeted(max_entries)
                .map_err(module_err)?;
        } else if let Some(value) = cmd.strip_prefix("retention:") {
            // Change the retention window on a live store — same value
            // grammar as the CREATE arg (<n>[s|m|h|d]). Persisted for future
            // connects and applied to this engine immediately; enforcement
            // happens at the next flush/optimize boundary.
            let native =
                table_args::parse_retention(value.trim(), NATIVE_PER_SECOND).map_err(module_err)?;
            let host = unsafe { Connection::from_handle(self.db) }?;
            shadow_meta::save_meta_text(
                &host,
                &self.database_name,
                &self.table_name,
                "retention",
                &native.to_string(),
            )
            .map_err(module_err)?;
            self.shared.engine.set_retention_transactional(Some(native));
        } else if let Some(value) = cmd.strip_prefix("auto_optimize:") {
            // Turn the FLUSH-PATH compaction pass off (or retune it) and
            // persist the choice. A host that already schedules
            // 'optimize:<budget>' on its own connection should turn this
            // off: otherwise the same compaction runs twice, and the
            // flush-path copy runs inline on an ingesting statement inside
            // the host's write transaction.
            let interval = table_args::parse_auto_optimize(value).map_err(module_err)?;
            self.shared
                .engine
                .set_auto_optimize_interval_persistent(interval)
                .map_err(module_err)?;
        } else if let Some(ts_str) = cmd.strip_prefix("prune-after:") {
            // Repair: delete every span starting after the cutoff (ns),
            // such as a stray far-future span retention never expires (#260).
            let ts: i64 = ts_str.trim().parse().map_err(|_| {
                module_err(format!(
                    "prune-after: expected 'prune-after:<ts>' (ns), got {cmd:?}"
                ))
            })?;
            self.shared.engine.prune_after(ts).map_err(module_err)?;
        } else if let Some(ts_str) = cmd.strip_prefix("prune:") {
            let ts: i64 = ts_str.trim().parse().map_err(|_| {
                module_err(format!("prune: expected 'prune:<ts>' (ns), got {cmd:?}"))
            })?;
            self.shared.engine.prune(ts).map_err(module_err)?;
        } else {
            return Err(module_err(format!(
                "unknown command {cmd:?}; supported: 'schema', 'flush', 'optimize', \
                 'optimize:<max_spans>', 'prune:<ts>', 'auto_optimize:<off|n>', \
                 'retention:<n[s|m|h|d]>'"
            )));
        }
        Ok(0)
    }
}

unsafe impl<'vtab> VTab<'vtab> for TracesTab {
    type Aux = ();
    type Cursor = TracesCursor<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        module_name: &[u8],
        database_name: &[u8],
        table_name: &[u8],
        args: &[&[u8]],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        Self::connect_create(db, aux, module_name, database_name, table_name, args, false)
    }

    /// Pushdown, in priority order:
    ///   1. trace_id equality — THE hero plan (cost ~10): filter() will
    ///      hit the `_trace_blocks` index and decompress only blocks
    ///      containing that trace;
    ///   2. service/kind/status/name equality — posting-list terms;
    ///   3. start_ts range — block ts-overlap pruning.
    ///
    /// idx_num bitmask: 1 trace, 2 service, 4 kind, 8 status, 16 name,
    /// 32 ts lower, 64 ts upper. argv slots are claimed in that
    /// canonical order so filter() decodes positions from the mask.
    ///
    /// omit flags: NOT set for anything except trace_id (SQLite
    /// re-checks the rest above us). Strict integer bounds are still
    /// normalized to inclusive bounds in filter() (`> v` → `>= v+1`),
    /// same as the logs vtab, so the engine decodes exactly the rows
    /// SQLite keeps. trace_id is the
    /// exception BY DESIGN: `WHERE trace_id = 'af3e...'` (hex TEXT —
    /// what OTel tooling hands people to copy-paste) must work, but
    /// our column returns BLOBs and SQLite's own re-check would reject
    /// every row because BLOB = TEXT is never true in SQL. Setting
    /// omit makes OUR equality the authority; that is sound because
    /// filter() applies exact per-span trace-id equality itself
    /// (entry_matches), after parsing the value as packed BLOB or hex
    /// TEXT — anything unparseable yields zero rows, exactly like the
    /// SQL comparison it replaces.
    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        use IndexConstraintOp::*;

        // Pass 1 (immutable): first usable constraint of each kind.
        let mut trace_c: Option<usize> = None;
        let mut svc_c: Option<usize> = None;
        let mut kind_c: Option<usize> = None;
        let mut status_c: Option<usize> = None;
        let mut name_c: Option<usize> = None;
        let mut lo_c: Option<usize> = None;
        let mut hi_c: Option<usize> = None;
        let mut duration_lo_c: Option<usize> = None;
        let mut duration_hi_c: Option<usize> = None;
        let mut lo_strict = false;
        let mut hi_strict = false;
        let mut ts_eq = false;
        let mut duration_lo_strict = false;
        let mut duration_hi_strict = false;
        let mut attribute_c: Option<usize> = None;
        let mut limit_c: Option<usize> = None;
        let mut offset_c: Option<usize> = None;
        let mut bounded_safe = true;
        for (i, c) in info.constraints().enumerate() {
            if !c.is_usable() {
                if !matches!(
                    c.operator(),
                    SQLITE_INDEX_CONSTRAINT_LIMIT | SQLITE_INDEX_CONSTRAINT_OFFSET
                ) {
                    bounded_safe = false;
                }
                continue;
            }
            // A TEXT equality pushed to the engine compares bytes: under
            // another collation (`service = 'API' COLLATE NOCASE`) SQLite
            // could only recheck the rows the engine returned, so leave it
            // to SQLite (#272, as logs #229).
            let text_eq_column = c.operator() == SQLITE_INDEX_CONSTRAINT_EQ
                && matches!(
                    c.column() as usize,
                    COL_SERVICE | COL_KIND | COL_STATUS | COL_NAME
                );
            if text_eq_column
                && !info
                    .collation(i)
                    .map_or(true, |collation| collation.eq_ignore_ascii_case("BINARY"))
            {
                bounded_safe = false;
                continue;
            }
            match (c.column() as usize, c.operator()) {
                (_, SQLITE_INDEX_CONSTRAINT_LIMIT) if limit_c.is_none() => limit_c = Some(i),
                (_, SQLITE_INDEX_CONSTRAINT_OFFSET) if offset_c.is_none() => offset_c = Some(i),
                (COL_TRACE_ID, SQLITE_INDEX_CONSTRAINT_EQ) if trace_c.is_none() => {
                    trace_c = Some(i)
                }
                (COL_SERVICE, SQLITE_INDEX_CONSTRAINT_EQ) if svc_c.is_none() => svc_c = Some(i),
                (COL_KIND, SQLITE_INDEX_CONSTRAINT_EQ) if kind_c.is_none() => kind_c = Some(i),
                (COL_STATUS, SQLITE_INDEX_CONSTRAINT_EQ) if status_c.is_none() => {
                    status_c = Some(i)
                }
                (COL_NAME, SQLITE_INDEX_CONSTRAINT_EQ) if name_c.is_none() => name_c = Some(i),
                (COL_START_TS, SQLITE_INDEX_CONSTRAINT_EQ) if lo_c.is_none() && hi_c.is_none() => {
                    lo_c = Some(i);
                    ts_eq = true;
                }
                (COL_START_TS, SQLITE_INDEX_CONSTRAINT_GE) if lo_c.is_none() => lo_c = Some(i),
                (COL_START_TS, SQLITE_INDEX_CONSTRAINT_LE) if hi_c.is_none() => hi_c = Some(i),
                (COL_START_TS, SQLITE_INDEX_CONSTRAINT_GT) if lo_c.is_none() => {
                    lo_c = Some(i);
                    lo_strict = true;
                    bounded_safe = false;
                }
                (COL_START_TS, SQLITE_INDEX_CONSTRAINT_LT) if hi_c.is_none() => {
                    hi_c = Some(i);
                    hi_strict = true;
                    bounded_safe = false;
                }
                (COL_DURATION, SQLITE_INDEX_CONSTRAINT_GE) if duration_lo_c.is_none() => {
                    duration_lo_c = Some(i)
                }
                (COL_DURATION, SQLITE_INDEX_CONSTRAINT_LE) if duration_hi_c.is_none() => {
                    duration_hi_c = Some(i)
                }
                (COL_DURATION, SQLITE_INDEX_CONSTRAINT_GT) if duration_lo_c.is_none() => {
                    duration_lo_c = Some(i);
                    duration_lo_strict = true;
                    bounded_safe = false;
                }
                (COL_DURATION, SQLITE_INDEX_CONSTRAINT_LT) if duration_hi_c.is_none() => {
                    duration_hi_c = Some(i);
                    duration_hi_strict = true;
                    bounded_safe = false;
                }
                (COL_ATTRIBUTE_FILTER, SQLITE_INDEX_CONSTRAINT_EQ) => {
                    // SQLite folds `attribute_filter = 'A' AND attribute_filter
                    // = 'B'` into the constant `'A' = 'B'` before xFilter can
                    // intersect them, so a second equality is refused; one
                    // JSON array of filters intersects them (#276).
                    if attribute_c.is_some() {
                        return Err(module_err(
                            "attribute_filter accepts one equality; to require several \
                             attributes, bind a JSON array of filter objects"
                                .into(),
                        ));
                    }
                    attribute_c = Some(i)
                }
                _ => bounded_safe = false,
            }
        }

        let bounded_order = if bounded_safe && limit_c.is_some() {
            let order = info.order_bys().collect::<Vec<_>>();
            match order.as_slice() {
                [first] if first.column() as usize == COL_START_TS => {
                    Some(if first.is_order_by_desc() {
                        SpanQueryOrder::Desc
                    } else {
                        SpanQueryOrder::Asc
                    })
                }
                [first, second]
                    if first.column() as usize == COL_START_TS
                        && second.column() as usize == COL_SPAN_ID
                        && first.is_order_by_desc() == second.is_order_by_desc() =>
                {
                    Some(if first.is_order_by_desc() {
                        SpanQueryOrder::Desc
                    } else {
                        SpanQueryOrder::Asc
                    })
                }
                _ => None,
            }
        } else {
            None
        };

        // Pass 2 (mutable): claim argv slots in canonical order.
        let mut mask: c_int = 0;
        let mut slot: c_int = 1;
        let mut claim = |info: &mut IndexInfo, c: Option<usize>, bit: c_int| {
            if let Some(i) = c {
                info.constraint_usage(i).set_argv_index(slot);
                if bit == BIT_TRACE {
                    // See the omit note in the doc comment above: hex
                    // TEXT lookups only work if SQLite skips its own
                    // BLOB-vs-TEXT re-check and trusts our equality.
                    info.constraint_usage(i).set_omit(true);
                }
                slot += 1;
                mask |= bit;
            }
        };
        claim(info, trace_c, BIT_TRACE);
        claim(info, svc_c, BIT_SERVICE);
        claim(info, kind_c, BIT_KIND);
        claim(info, status_c, BIT_STATUS);
        claim(info, name_c, BIT_NAME);
        claim(info, lo_c, BIT_TS_LO);
        claim(info, hi_c, BIT_TS_HI);
        claim(info, duration_lo_c, BIT_DURATION_LO);
        claim(info, duration_hi_c, BIT_DURATION_HI);
        claim(info, attribute_c, 0);
        if let Some(index) = attribute_c {
            // The hidden input is an exact extension-owned predicate. Its
            // visible value is not part of the stored span row.
            info.constraint_usage(index).set_omit(true);
        }
        if bounded_order.is_some() {
            claim(info, limit_c, 0);
            claim(info, offset_c, 0);
        }

        // Rowids hash the projected columns (#274), which every scan of a
        // statement shares. A query naming attribute_filter needs identity
        // columns too: that predicate reads attributes, outside the hash.
        let col_used = info.col_used();
        let mut projection = SpanColumnMask::from_col_used(col_used);
        if col_used & (1 << COL_ATTRIBUTE_FILTER) != 0 {
            projection = projection.union(ROWID_IDENTITY);
        }
        let projection = projection.bits() as c_int;
        mask |= projection << PROJECTION_SHIFT;
        info.set_idx_num(mask);
        let bounded_plan = bounded_order.map(|order| match (order, offset_c.is_some()) {
            (SpanQueryOrder::Asc, false) => PLAN_BOUNDED_TS_ASC,
            (SpanQueryOrder::Asc, true) => PLAN_BOUNDED_TS_ASC_OFFSET,
            (SpanQueryOrder::Desc, false) => PLAN_BOUNDED_TS_DESC,
            (SpanQueryOrder::Desc, true) => PLAN_BOUNDED_TS_DESC_OFFSET,
        });
        if let Some(plan) = bounded_plan {
            let mut plan = if attribute_c.is_some() {
                format!("{plan}{PLAN_ATTRIBUTE_SUFFIX}")
            } else {
                plan.to_owned()
            };
            if lo_strict {
                plan.push_str(PLAN_TS_GT_SUFFIX);
            }
            if hi_strict {
                plan.push_str(PLAN_TS_LT_SUFFIX);
            }
            if duration_lo_strict {
                plan.push_str(PLAN_DUR_GT_SUFFIX);
            }
            if duration_hi_strict {
                plan.push_str(PLAN_DUR_LT_SUFFIX);
            }
            if ts_eq {
                plan.push_str(PLAN_TS_EQ_SUFFIX);
            }
            info.set_idx_str(&plan);
            info.set_order_by_consumed(true);
            info.set_estimated_rows(100);
        } else {
            let mut plan = if attribute_c.is_some() {
                PLAN_ATTRIBUTE.to_owned()
            } else {
                String::new()
            };
            if lo_strict {
                plan.push_str(PLAN_TS_GT_SUFFIX);
            }
            if hi_strict {
                plan.push_str(PLAN_TS_LT_SUFFIX);
            }
            if duration_lo_strict {
                plan.push_str(PLAN_DUR_GT_SUFFIX);
            }
            if duration_hi_strict {
                plan.push_str(PLAN_DUR_LT_SUFFIX);
            }
            if ts_eq {
                plan.push_str(PLAN_TS_EQ_SUFFIX);
            }
            if !plan.is_empty() {
                info.set_idx_str(&plan);
            }
        }
        // Cost ladder steers the planner: a trace_id lookup is a
        // point probe of the trace index (the entire reason this vtab
        // exists) and must win against any other join order SQLite
        // considers; term/range plans prune blocks; a bare scan
        // decompresses everything.
        let pruning_mask =
            BIT_TRACE | BIT_SERVICE | BIT_KIND | BIT_STATUS | BIT_NAME | BIT_TS_LO | BIT_TS_HI;
        info.set_estimated_cost(if mask & BIT_TRACE != 0 {
            10.0
        } else if mask & pruning_mask != 0 || attribute_c.is_some() {
            1e3
        } else if mask & (BIT_DURATION_LO | BIT_DURATION_HI) != 0 {
            // Decodes the duration column before the rest. Below a bare
            // scan, so an OR with an attribute_filter branch can still be
            // split into a MULTI-INDEX OR (#274).
            1e5
        } else {
            1e6
        });
        Ok(true)
    }

    fn open(&'vtab mut self) -> Result<Self::Cursor> {
        Ok(TracesCursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            shared: Arc::clone(&self.shared),
            schema_watch: std::rc::Rc::clone(&self.schema_watch),
            db: self.db,
            connection: self.connection,
            table_name: self.table_name.clone(),
            rows: Vec::new(),
            pos: 0,
            rowids: Default::default(),
            stream: None,
            current: None,
            attribute_filter: None,
            projection: SpanColumnMask::ALL,
            phantom: PhantomData,
        })
    }
}

/// Defensive gate release on teardown — see metrics_vtab.rs.
impl Drop for TracesTab {
    fn drop(&mut self) {
        // The last connection out flushes committed rows rather than
        // dropping them with the engine (#270).
        if !self.gate_held && !self.dropping.get() {
            crate::close_flush::flush_on_close(crate::close_flush::Closing {
                db: self.db,
                connection: self.connection,
                table: &self.table_name,
                key: &self.key,
                shared: &self.shared,
                watch: &self.schema_watch,
            });
        }
        self.release_write_gate();
    }
}

impl CreateVTab<'_> for TracesTab {
    const KIND: VTabKind = VTabKind::Default;

    fn create(
        db: &mut VTabConnection,
        aux: Option<&Self::Aux>,
        module_name: &[u8],
        database_name: &[u8],
        table_name: &[u8],
        args: &[&[u8]],
    ) -> Result<(Cow<'static, CStr>, Self)> {
        Self::connect_create(db, aux, module_name, database_name, table_name, args, true)
    }

    fn destroy(&self) -> Result<()> {
        self.dropping.set(true);
        shared::pin_for_drop(self.db, self.connection, &self.key, &self.shared);
        let _bind = DbGuard::bind(self.db);
        let host = unsafe { Connection::from_handle(self.db) }?;
        // Uninstall owned companions first: removal touches only what
        // the inventory attributes to this source table, then the
        // shadow tables go. All inside DROP TABLE's transaction.
        schema::drop_objects(&host, &self.database_name, &self.table_name)
            .map_err(|error| module_err(format!("remove observability schema: {error}")))?;
        host.execute_batch(&shadow_span_store::drop_ddl(
            &self.database_name,
            &self.table_name,
        ))
    }
}

impl UpdateVTab<'_> for TracesTab {
    /// INSERT. argv: [0] NULL, [1] requested rowid, then declared
    /// columns from index 2 (COL_* + 2).
    fn insert(&mut self, args: &Inserts<'_>) -> Result<i64> {
        // Connection routing + writer gate, as in metrics_vtab.rs
        // (gate is normally taken by begin(); this is the defensive
        // re-check). push() auto-flushes, so inserts can write rows.
        let _bind = DbGuard::bind(self.db);
        self.acquire_write_gate()?;

        let cmd_idx = 2 + COL_COMMAND;
        // Command idiom, dispatched by TYPE like metrics/logs: TEXT =
        // command, BLOB reserved for a future Tier 2 batch, NULL = data.
        match args.iter().nth(cmd_idx) {
            Some(ValueRef::Null) | None => {} // plain data row
            Some(ValueRef::Blob(blob)) => {
                // Dispatch by version byte. v0 stays readable forever;
                // v1 carries the original rich shape; v2 completes OTLP fidelity.
                return match blob.first() {
                    Some(0x01..=0x03) => self.ingest_batch(blob),
                    Some(b @ (0x00 | 0x04..=0x08)) => Err(module_err(format!(
                        "unknown batch version 0x{b:02x} (this build speaks v0 = 0x01, v1 = 0x02, and v2 = 0x03)"
                    ))),
                    Some(b) => Err(module_err(format!(
                        "unknown blob format (first byte 0x{b:02x}; traces batches start with 0x01/0x02/0x03)"
                    ))),
                    None => Err(module_err("empty blob".into())),
                };
            }
            Some(_) => {
                let cmd: String = args.get(cmd_idx)?;
                return self.run_command(&cmd);
            }
        }

        // Collect the column ValueRefs once (ids need TYPE dispatch,
        // not just FromSql conversion). SQLite guarantees argc for
        // xUpdate, but index the vector through a checked length anyway:
        // a short argv must be a clean SQL error, never a Rust panic
        // across the FFI boundary (which would abort the host).
        let vals: Vec<ValueRef<'_>> = args.iter().collect();
        if vals.len() < 2 + COL_COMMAND + 1 {
            return Err(module_err(format!(
                "traces insert: expected {} argument(s), got {}",
                2 + COL_COMMAND + 1,
                vals.len()
            )));
        }
        let col = |c: usize| vals[2 + c];
        if !matches!(col(COL_ATTRIBUTE_FILTER), ValueRef::Null) {
            return Err(module_err(
                "attribute_filter is a query-only hidden input".into(),
            ));
        }

        // Required ids: packed BLOB or hex TEXT (see module header).
        let v = col(COL_TRACE_ID);
        if matches!(v, ValueRef::Null) {
            return Err(module_err(
                "trace_id is required (16-byte BLOB or 32-char hex TEXT)".into(),
            ));
        }
        let trace_id = parse_id::<16>(v, "trace_id")?;
        let v = col(COL_SPAN_ID);
        if matches!(v, ValueRef::Null) {
            return Err(module_err(
                "span_id is required (8-byte BLOB or 16-char hex TEXT)".into(),
            ));
        }
        let span_id = parse_id::<8>(v, "span_id")?;
        // parent is optional (NULL = root span).
        let parent_span_id = match col(COL_PARENT) {
            ValueRef::Null => None,
            v => Some(parse_id::<8>(v, "parent_span_id")?),
        };

        // SQLite does not apply a declared column's affinity to a virtual
        // table's xUpdate values, so mirror it (#273): TEXT for the text
        // columns (an INTEGER is its digits), INTEGER for start_ts,
        // duration_ns and the counters ('1000' and 1000.0 are 1000).
        let text_arg = |column: usize, name: &str| -> Result<Option<String>> {
            match crate::sql_value::text_affinity(args.get::<rusqlite::types::Value>(2 + column)?) {
                crate::sql_value::TextArg::Null => Ok(None),
                crate::sql_value::TextArg::Text(text) => Ok(Some(text)),
                crate::sql_value::TextArg::Other => {
                    Err(module_err(format!("{name} must be TEXT or INTEGER")))
                }
            }
        };
        let integer_arg = |column: usize, name: &str| -> Result<Option<i64>> {
            match args.get::<rusqlite::types::Value>(2 + column)? {
                rusqlite::types::Value::Null => Ok(None),
                value => crate::sql_value::integer_affinity(value)
                    .map(Some)
                    .ok_or_else(|| {
                        module_err(format!("{name} must be an integer (or integral text/real)"))
                    }),
            }
        };
        let name = text_arg(COL_NAME, "name")?;
        let Some(name) = name else {
            return Err(module_err("name is required (TEXT)".into()));
        };
        let explicit_service = text_arg(COL_SERVICE, "service")?;

        // kind/status: strict vocabularies; NULL takes the OTel default
        // (kind=internal, status=unset) — the one place we default
        // rather than reject, because the defaults ARE part of the
        // OTel data model, not guesses.
        let kind_txt = text_arg(COL_KIND, "kind")?;
        let kind = match kind_txt {
            Some(k) => kind_from_name(&k).map_err(module_err)?,
            None => 0, // internal
        };
        let status_txt = text_arg(COL_STATUS, "status")?;
        let status = match status_txt {
            Some(s) => status_from_name(&s).map_err(module_err)?,
            None => 0, // unset
        };

        let start_ts = integer_arg(COL_START_TS, "start_ts")?;
        let Some(start_ts) = start_ts else {
            return Err(module_err("start_ts is required (INTEGER, unix ns)".into()));
        };
        // duration defaults to 0 (a point event; OTel allows it).
        let duration_ns = integer_arg(COL_DURATION, "duration_ns")?;
        let duration_ns = duration_ns.unwrap_or(0);

        // Rich OTel fields are public typed JSON, never flattened into
        // metrics/logs-style string pairs.
        let attrs_json: Option<String> = args.get(2 + COL_ATTRS)?;
        let attributes = match attrs_json.as_deref() {
            Some(text) => {
                Cow::Owned(otel_json::object(Some(text), "attributes").map_err(module_err)?)
            }
            None => Cow::Borrowed("{}"),
        };
        let status_description = text_arg(COL_STATUS_DESCRIPTION, "status_description")?;
        let status_description = status_description
            .map(Cow::Owned)
            .unwrap_or(Cow::Borrowed(""));
        let events_json: Option<String> = args.get(2 + COL_EVENTS)?;
        let events = match events_json.as_deref() {
            Some(text) => Cow::Owned(otel_json::array(Some(text), "events").map_err(module_err)?),
            None => Cow::Borrowed("[]"),
        };
        let resource_json: Option<String> = args.get(2 + COL_RESOURCE)?;
        let resource = match resource_json.as_deref() {
            Some(text) => {
                Cow::Owned(otel_json::object(Some(text), "resource").map_err(module_err)?)
            }
            None => Cow::Borrowed("{}"),
        };
        let scope_json: Option<String> = args.get(2 + COL_SCOPE)?;
        let instrumentation_scope = match scope_json.as_deref() {
            Some(text) => Cow::Owned(
                otel_json::object(Some(text), "instrumentation_scope").map_err(module_err)?,
            ),
            None => Cow::Borrowed("{}"),
        };
        let links_json: Option<String> = args.get(2 + COL_LINKS)?;
        let links = match links_json.as_deref() {
            Some(text) => Cow::Owned(otel_json::array(Some(text), "links").map_err(module_err)?),
            None => Cow::Borrowed("[]"),
        };
        let trace_state = text_arg(COL_TRACE_STATE, "trace_state")?;
        let trace_state = trace_state.map(Cow::Owned).unwrap_or(Cow::Borrowed(""));
        // OTel-typed unsigned fields: NULL on insert stores 0, exactly
        // like the kind/status/duration defaults above — 0 IS the OTel
        // default for flags and dropped-value counters, so missing and
        // explicit 0 are contractually identical on both the row and
        // batch paths (batches always carry explicit u32s).
        let unsigned = |column: usize, name: &str| -> Result<u32> {
            match integer_arg(column, name)? {
                None => Ok(0),
                Some(value) => u32::try_from(value).map_err(|_| {
                    module_err(format!(
                        "{name} must be an INTEGER from 0 through {}",
                        u32::MAX
                    ))
                }),
            }
        };
        let trace_flags = unsigned(COL_TRACE_FLAGS, "trace_flags")?;
        let dropped_attributes_count =
            unsigned(COL_DROPPED_ATTRIBUTES, "dropped_attributes_count")?;
        let dropped_events_count = unsigned(COL_DROPPED_EVENTS, "dropped_events_count")?;
        let dropped_links_count = unsigned(COL_DROPPED_LINKS, "dropped_links_count")?;
        let resource_schema_url = text_arg(COL_RESOURCE_SCHEMA_URL, "resource_schema_url")?;
        let resource_schema_url = resource_schema_url
            .map(Cow::Owned)
            .unwrap_or(Cow::Borrowed(""));
        let scope_schema_url = text_arg(COL_SCOPE_SCHEMA_URL, "scope_schema_url")?;
        let scope_schema_url = scope_schema_url
            .map(Cow::Owned)
            .unwrap_or(Cow::Borrowed(""));
        let resource_dropped_attributes_count = unsigned(
            COL_RESOURCE_DROPPED_ATTRIBUTES,
            "resource_dropped_attributes_count",
        )?;
        let scope_dropped_attributes_count = unsigned(
            COL_SCOPE_DROPPED_ATTRIBUTES,
            "scope_dropped_attributes_count",
        )?;
        let service =
            otel_json::derive_service(attributes.as_ref(), resource.as_ref(), explicit_service)
                .map_err(module_err)?;

        // Rich JSON is canonical now; push() validates compact enums
        // and auto-flushes at the threshold.
        self.shared
            .engine
            .push(SpanEntry {
                trace_id,
                span_id,
                parent_span_id,
                name,
                service,
                kind,
                status,
                status_description,
                start_ts,
                duration_ns,
                attributes,
                events,
                resource,
                instrumentation_scope,
                links,
                trace_state,
                trace_flags,
                dropped_attributes_count,
                dropped_events_count,
                dropped_links_count,
                resource_schema_url,
                scope_schema_url,
                resource_dropped_attributes_count,
                scope_dropped_attributes_count,
            })
            .map_err(module_err)?;

        // Synthetic rowid, same as metrics/logs: spans live in blocks,
        // not addressable rows.
        self.rowid_counter += 1;
        Ok(self.rowid_counter)
    }

    fn delete(&mut self, _arg: ValueRef<'_>) -> Result<()> {
        Err(module_err(
            "timeless_traces is append-only; DELETE is not supported \
             (use INSERT INTO t(t) VALUES('prune:<ts>') for retention)"
                .into(),
        ))
    }

    fn update(&mut self, _args: &Updates<'_>) -> Result<()> {
        Err(module_err(
            "timeless_traces is append-only; UPDATE is not supported".into(),
        ))
    }
}

/// Real transaction semantics (PLAN.md R5 — FIXED), same shape as
/// metrics/logs (read metrics_vtab.rs for the full comment): xBegin
/// activates the SpanBlockEngine's journal, xCommit drops it,
/// xRollback undoes engine memory to mirror the host rollback of
/// `_blocks`/`_terms`/`_trace_blocks` (the trace-index rows ride the
/// same host transaction, so they vanish and reappear with their
/// blocks — never-dangle holds through rollback too). Auto-flush
/// inside a transaction is fully covered, as are all commands.
/// vtab_tx.rs supplies the savepoint callbacks missing from rusqlite.
/// R4 ADDITION — writer gate brackets the journal exactly as in
/// metrics_vtab.rs (read the comment there): acquire before
/// txn_begin, holder-only commit/rollback, release after.
impl TransactionVTab<'_> for TracesTab {
    fn begin(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        self.acquire_write_gate()?;
        self.shared.engine.txn_begin();
        // The statement's transaction has verified the schema (#270).
        self.schema_watch.note_verified();
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        // No xSync: unlike MetricsTab, the span engine has no
        // catalog-generation publication protocol to capture/publish
        // here — commit goes straight to the engine. If
        // cross-connection catalog visibility ever needs the
        // metrics-style token optimization, it belongs here; see
        // issue #44.
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_commit();
            self.release_write_gate();
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_rollback();
            self.release_write_gate();
        }
        Ok(())
    }
}

impl SavepointVTab for TracesTab {
    fn savepoint(&mut self, id: c_int) -> std::result::Result<(), String> {
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_savepoint(id);
        }
        Ok(())
    }

    fn release(&mut self, id: c_int) -> std::result::Result<(), String> {
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_release(id);
        }
        Ok(())
    }

    fn rollback_to(&mut self, id: c_int) -> std::result::Result<(), String> {
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_rollback_to(id);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The cursor
// ---------------------------------------------------------------------------

#[repr(C)]
pub struct TracesCursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    shared: Arc<SharedEngine<SpanBlockEngine>>,
    schema_watch: std::rc::Rc<crate::close_flush::SchemaWatch>,
    /// The connection driving this scan (bound in filter()).
    db: *mut ffi::sqlite3,
    connection: shared::ConnectionIdentity,
    table_name: String,
    /// Ordered LIMIT/OFFSET plans retain only their bounded prefix.
    rows: Vec<SpanEntry>,
    pos: usize,
    /// Content rowids, stable across the scans of one statement (#261).
    rowids: crate::rowid::ContentRowids,
    /// This scan's projection, which its rowids hash (#274).
    projection: SpanColumnMask,
    /// Unbounded plans decode one block at a time. `current` is the sole row
    /// exposed to SQLite; stopping a SELECT early cannot leave a database-
    /// sized result vector behind the extension boundary.
    stream: Option<SpanQueryStream>,
    current: Option<SpanEntry>,
    attribute_filter: Option<String>,
    phantom: PhantomData<&'vtab TracesTab>,
}

impl Drop for TracesCursor<'_> {
    fn drop(&mut self) {
        if let Some(mut stream) = self.stream.take() {
            self.shared.engine.finish_query_stream(&mut stream);
        }
    }
}

impl TracesCursor<'_> {
    /// Hold `stream` and position it on its first row.
    fn start_stream(&mut self, mut stream: SpanQueryStream) -> Result<()> {
        self.current = match self.shared.engine.query_stream_next(&mut stream) {
            Ok(row) => row,
            Err(error) => {
                self.shared.engine.finish_query_stream(&mut stream);
                return Err(module_err(error));
            }
        };
        self.stream = Some(stream);
        Ok(())
    }
}

unsafe impl VTabCursor for TracesCursor<'_> {
    /// Decode the pushed constraints per the best_index bitmask, run
    /// one engine query (sequential block reads — no rayon anywhere on
    /// this path, per the Session 3 deadlock lesson). Bounded plans retain a
    /// LIMIT+OFFSET prefix; unbounded plans prime a one-block stream.
    fn filter(&mut self, idx_num: c_int, idx_str: Option<&str>, args: &Filters<'_>) -> Result<()> {
        // The scan's transaction has verified the schema (#270).
        self.schema_watch.note_verified();
        // Route block reads to the connection running this SELECT.
        let _bind = DbGuard::bind(self.db);
        if let Some(mut old) = self.stream.take() {
            self.shared.engine.finish_query_stream(&mut old);
        }
        self.rows.clear();
        self.current = None;
        self.attribute_filter = None;
        self.pos = 0;
        self.rowids.reset();

        // argv slots were claimed in canonical order (trace, service,
        // kind, status, name, ts lo, ts hi) — the mask alone tells us
        // which positional arg is which.
        let mut arg = 0usize;
        let mut next = || {
            let i = arg;
            arg += 1;
            i
        };

        // Strict integer bounds are normalized to inclusive bounds, mirroring
        // logs_vtab.rs: `> v` becomes `>= v+1`, `< v` becomes `<= v-1`,
        // with overflow yielding an empty result. SQLite rechecks the
        // original constraint above us (omit is never set for these
        // columns), so this stays exact while avoiding a one-row
        // over-decode per strict query.
        let mut lo_strict = false;
        let mut hi_strict = false;
        let mut duration_lo_strict = false;
        let mut duration_hi_strict = false;
        let mut ts_eq = false;
        let mut plan_str = idx_str;
        // Strip in reverse append order; loop so mixed orders still parse.
        for _ in 0..5 {
            let mut stripped = false;
            if let Some(rest) = plan_str.and_then(|p| p.strip_suffix(PLAN_TS_EQ_SUFFIX)) {
                ts_eq = true;
                plan_str = Some(rest);
                stripped = true;
            }
            if let Some(rest) = plan_str.and_then(|p| p.strip_suffix(PLAN_DUR_LT_SUFFIX)) {
                duration_hi_strict = true;
                plan_str = Some(rest);
                stripped = true;
            }
            if let Some(rest) = plan_str.and_then(|p| p.strip_suffix(PLAN_DUR_GT_SUFFIX)) {
                duration_lo_strict = true;
                plan_str = Some(rest);
                stripped = true;
            }
            if let Some(rest) = plan_str.and_then(|p| p.strip_suffix(PLAN_TS_LT_SUFFIX)) {
                hi_strict = true;
                plan_str = Some(rest);
                stripped = true;
            }
            if let Some(rest) = plan_str.and_then(|p| p.strip_suffix(PLAN_TS_GT_SUFFIX)) {
                lo_strict = true;
                plan_str = Some(rest);
                stripped = true;
            }
            if !stripped {
                break;
            }
        }
        // Any constraint value that can't possibly match (bad hex, a
        // NULL, an unknown kind name) yields an EMPTY result, not an
        // error — `WHERE status='oops'` is a valid query that selects
        // zero rows, same convention as the logs vtab.
        let mut impossible = false;

        // trace_id: pushed as whatever the user wrote — BLOB literal
        // (x'...') or hex TEXT both work here, because WE parse the
        // value; only the returned column is always BLOB.
        let trace_id: Option<[u8; 16]> = if idx_num & BIT_TRACE != 0 {
            let v: Value = args.get(next())?;
            let parsed = match &v {
                Value::Blob(b) => <[u8; 16]>::try_from(b.as_slice()).ok(),
                Value::Text(s) => hex_to_bytes::<16>(s),
                _ => None,
            };
            if parsed.is_none() {
                impossible = true;
            }
            parsed
        } else {
            None
        };
        // xFilter receives dynamic SQLite values (#273). TEXT columns take
        // TEXT affinity: an INTEGER compares as its digits, NULL matches
        // nothing, and a REAL or BLOB is left unfiltered for SQLite's
        // recheck (every constraint here but trace_id and attribute_filter
        // is rechecked). An unfiltered constraint also makes the plan
        // inexact, so a pushed LIMIT is not applied before the recheck.
        let mut exact = true;
        let mut text_constraint = |bit: c_int| -> Result<Option<String>> {
            if idx_num & bit == 0 {
                return Ok(None);
            }
            Ok(
                match crate::sql_value::text_affinity(args.get::<rusqlite::types::Value>(next())?) {
                    crate::sql_value::TextArg::Text(text) => Some(text),
                    crate::sql_value::TextArg::Null => {
                        impossible = true;
                        None
                    }
                    crate::sql_value::TextArg::Other => {
                        exact = false;
                        None
                    }
                },
            )
        };
        let service = text_constraint(BIT_SERVICE)?;
        let kind_text = text_constraint(BIT_KIND)?;
        let status_text = text_constraint(BIT_STATUS)?;
        let name = text_constraint(BIT_NAME)?;
        // An unknown kind or status name matches no stored span.
        let kind: Option<u8> = match kind_text.as_deref().map(kind_from_name) {
            Some(Ok(kind)) => Some(kind),
            Some(Err(_)) => {
                impossible = true;
                None
            }
            None => None,
        };
        let status: Option<u8> = match status_text.as_deref().map(status_from_name) {
            Some(Ok(status)) => Some(status),
            Some(Err(_)) => {
                impossible = true;
                None
            }
            None => None,
        };
        // INTEGER and REAL bounds become inclusive integer bounds
        // (`start_ts >= 1500.5` is `>= 1501`: SQLite compares an INTEGER with
        // a REAL numerically); NULL matches nothing; TEXT and BLOB are left
        // unbounded for SQLite's recheck, inexactly (#273, as logs #248).
        let mut integer_bound = |bit: c_int, strict: bool, lower: bool| -> Result<i64> {
            let unbounded = if lower { i64::MIN } else { i64::MAX };
            if idx_num & bit == 0 {
                return Ok(unbounded);
            }
            match args.get::<rusqlite::types::Value>(next())? {
                rusqlite::types::Value::Integer(value) => {
                    let bound = if !strict {
                        Some(value)
                    } else if lower {
                        value.checked_add(1)
                    } else {
                        value.checked_sub(1)
                    };
                    if bound.is_none() {
                        impossible = true;
                    }
                    Ok(bound.unwrap_or(unbounded))
                }
                rusqlite::types::Value::Real(value) => {
                    match crate::sql_value::real_integer_bound(value, strict, lower) {
                        crate::sql_value::RealBound::At(bound) => Ok(bound),
                        crate::sql_value::RealBound::Unbounded => Ok(unbounded),
                        crate::sql_value::RealBound::Empty => {
                            impossible = true;
                            Ok(unbounded)
                        }
                    }
                }
                rusqlite::types::Value::Null => {
                    impossible = true;
                    Ok(unbounded)
                }
                _ => {
                    exact = false;
                    Ok(unbounded)
                }
            }
        };
        let ts_min = integer_bound(BIT_TS_LO, lo_strict, true)?;
        let ts_hi = if ts_eq {
            None
        } else {
            Some(integer_bound(BIT_TS_HI, hi_strict, false)?)
        };
        let duration_min = integer_bound(BIT_DURATION_LO, duration_lo_strict, true)?;
        let duration_max = integer_bound(BIT_DURATION_HI, duration_hi_strict, false)?;
        // An equality's one argument bounds both sides when it was
        // translated (a non-integral REAL rounds up, and SQLite's recheck
        // drops what that returns); anything else scans unbounded.
        let ts_max = match ts_hi {
            Some(bound) => bound,
            None if exact && ts_min != i64::MIN => ts_min,
            None => i64::MAX,
        };
        impossible |= ts_min > ts_max || duration_min > duration_max;
        let has_attribute = matches!(plan_str, Some(PLAN_ATTRIBUTE))
            || plan_str.is_some_and(|plan| plan.ends_with(PLAN_ATTRIBUTE_SUFFIX));
        let mut attributes = Vec::new();
        if has_attribute {
            match args.get::<Option<String>>(next())? {
                Some(encoded) => {
                    attributes = parse_attribute_filters(&encoded)?;
                    self.attribute_filter = Some(encoded);
                }
                None => impossible = true,
            }
        }
        let projection = SpanColumnMask::from_bits((idx_num >> PROJECTION_SHIFT) as u16);
        self.projection = projection;

        let plan = plan_str.and_then(|plan| {
            plan.strip_suffix(PLAN_ATTRIBUTE_SUFFIX)
                .or((plan != PLAN_ATTRIBUTE).then_some(plan))
        });
        let bounded_order = match plan {
            Some(PLAN_BOUNDED_TS_ASC) => Some((SpanQueryOrder::Asc, false)),
            Some(PLAN_BOUNDED_TS_ASC_OFFSET) => Some((SpanQueryOrder::Asc, true)),
            Some(PLAN_BOUNDED_TS_DESC) => Some((SpanQueryOrder::Desc, false)),
            Some(PLAN_BOUNDED_TS_DESC_OFFSET) => Some((SpanQueryOrder::Desc, true)),
            _ => None,
        };
        let bounded = if let Some((order, has_offset)) = bounded_order {
            let limit: Option<i64> = args.get(next())?;
            let offset: Option<i64> = if has_offset {
                args.get(next())?
            } else {
                Some(0)
            };
            let capacity = match (limit, offset) {
                (Some(0), _) => Some(0),
                (Some(limit), Some(offset)) if limit > 0 => limit
                    .checked_add(offset.max(0))
                    .and_then(|value| usize::try_from(value).ok()),
                _ => None,
            };
            // A constraint left unfiltered for SQLite's recheck could drop
            // rows after the limit was taken: collect them all instead.
            Some((order, capacity.filter(|_| exact)))
        } else {
            None
        };

        if impossible {
            return Ok(());
        }
        let query = SpanQuery {
            ts_min,
            ts_max,
            trace_id,
            service,
            kind,
            status,
            name,
            attributes,
        };
        let read = self
            .shared
            .write_gate
            .acquire_read(self.connection, &self.table_name)
            .map_err(crate::shared::busy_err)?;
        match bounded {
            Some((order, Some(capacity))) => {
                self.rows = self
                    .shared
                    .engine
                    .query_ordered_projected_with_duration_after_snapshot(
                        &query,
                        duration_min,
                        duration_max,
                        order,
                        Some(capacity),
                        projection,
                        move || drop(read),
                    )
                    .map_err(module_err)?;
            }
            // No limit to bound the ordered rows (`LIMIT -1`, a NULL
            // offset, a recheck SQLite must make): stream them through the
            // engine's time-ordered merge instead of collecting them (#275).
            Some((order, None)) => {
                self.start_stream(
                    self.shared
                        .engine
                        .query_ordered_stream_projected_with_duration_after_snapshot(
                            &query,
                            duration_min,
                            duration_max,
                            order,
                            projection,
                            move || drop(read),
                        )
                        .map_err(module_err)?,
                )?;
            }
            None => {
                let stream = self
                    .shared
                    .engine
                    .query_stream_projected_with_duration_after_snapshot(
                        &query,
                        duration_min,
                        duration_max,
                        projection,
                        move || drop(read),
                    )
                    .map_err(module_err)?;
                self.start_stream(stream)?;
            }
        }
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        self.pos += 1;
        self.rowids.advance();
        if let Some(stream) = self.stream.as_mut() {
            self.current = self
                .shared
                .engine
                .query_stream_next(stream)
                .map_err(module_err)?;
        }
        Ok(())
    }

    fn eof(&self) -> bool {
        if self.stream.is_some() {
            self.current.is_none()
        } else {
            self.pos >= self.rows.len()
        }
    }

    fn column(&self, ctx: &mut Context, i: c_int) -> Result<()> {
        // `eof` guards the position, but a desync must be a SQL error,
        // never a Rust panic across the FFI boundary.
        let row = match self.current.as_ref() {
            Some(row) => row,
            None => self
                .rows
                .get(self.pos)
                .ok_or_else(|| module_err("traces cursor has no current row".into()))?,
        };
        match i as usize {
            // Ids come back as BLOBs, always (hex() in SQL to display).
            COL_TRACE_ID => ctx.set_result(&&row.trace_id[..]),
            COL_SPAN_ID => ctx.set_result(&&row.span_id[..]),
            COL_PARENT => match &row.parent_span_id {
                Some(p) => ctx.set_result(&&p[..]),
                None => ctx.set_result(&Null),
            },
            COL_NAME => ctx.set_result(&row.name),
            COL_SERVICE => ctx.set_result(&row.service),
            COL_KIND => ctx.set_result(&kind_name(row.kind)),
            COL_STATUS => ctx.set_result(&status_name(row.status)),
            COL_START_TS => ctx.set_result(&row.start_ts),
            COL_DURATION => ctx.set_result(&row.duration_ns),
            COL_ATTRS => ctx.set_result(&row.attributes.as_ref()),
            COL_STATUS_DESCRIPTION => ctx.set_result(&row.status_description.as_ref()),
            COL_EVENTS => ctx.set_result(&row.events.as_ref()),
            COL_RESOURCE => ctx.set_result(&row.resource.as_ref()),
            COL_SCOPE => ctx.set_result(&row.instrumentation_scope.as_ref()),
            COL_LINKS => ctx.set_result(&row.links.as_ref()),
            COL_TRACE_STATE => ctx.set_result(&row.trace_state.as_ref()),
            COL_TRACE_FLAGS => ctx.set_result(&(i64::from(row.trace_flags))),
            COL_DROPPED_ATTRIBUTES => ctx.set_result(&(i64::from(row.dropped_attributes_count))),
            COL_DROPPED_EVENTS => ctx.set_result(&(i64::from(row.dropped_events_count))),
            COL_DROPPED_LINKS => ctx.set_result(&(i64::from(row.dropped_links_count))),
            COL_RESOURCE_SCHEMA_URL => ctx.set_result(&row.resource_schema_url.as_ref()),
            COL_SCOPE_SCHEMA_URL => ctx.set_result(&row.scope_schema_url.as_ref()),
            COL_RESOURCE_DROPPED_ATTRIBUTES => {
                ctx.set_result(&(i64::from(row.resource_dropped_attributes_count)))
            }
            COL_SCOPE_DROPPED_ATTRIBUTES => {
                ctx.set_result(&(i64::from(row.scope_dropped_attributes_count)))
            }
            COL_ATTRIBUTE_FILTER => match &self.attribute_filter {
                Some(filter) => ctx.set_result(filter),
                // An UPDATE reads every column it leaves unchanged; the
                // table rejects the UPDATE itself.
                None if ctx.no_change() => Ok(()),
                // Otherwise SQLite asks for the value only to compare it
                // itself: the filter was not pushed to this scan (an OR
                // branch it could not split, a non-equality, a join value),
                // and a NULL would drop every row silently (#274).
                None => Err(module_err(
                    "attribute_filter must be an equality the traces table can evaluate: \
                     AND it with the scan's other filters, or OR it only with indexable \
                     constraints"
                        .into(),
                )),
            },
            // The hidden command column reads as NULL.
            _ => ctx.set_result(&Null),
        }
    }

    fn rowid(&self) -> Result<i64> {
        let row = match self.current.as_ref() {
            Some(row) => row,
            None => self
                .rows
                .get(self.pos)
                .ok_or_else(|| module_err("traces cursor has no current row".into()))?,
        };
        Ok(self.rowids.rowid(ProjectedRow(row, self.projection)))
    }
}

/// One attribute filter object, or a JSON array of them that a span must
/// all match (#276).
fn parse_attribute_filters(encoded: &str) -> Result<Vec<SpanAttributeFilter>> {
    if !encoded.trim_start().starts_with('[') {
        return Ok(vec![
            SpanAttributeFilter::parse(encoded).map_err(module_err)?
        ]);
    }
    let items: Vec<serde_json::Value> = serde_json::from_str(encoded).map_err(|error| {
        module_err(format!("attribute_filter array is not valid JSON: {error}"))
    })?;
    if items.is_empty() {
        return Err(module_err("attribute_filter array is empty".into()));
    }
    items
        .iter()
        .map(|item| {
            if !item.is_object() {
                return Err(module_err(
                    "attribute_filter array items must be filter objects".into(),
                ));
            }
            SpanAttributeFilter::parse(&item.to_string()).map_err(module_err)
        })
        .collect()
}

/// Identity columns a rowid also hashes when the query names
/// attribute_filter, whose predicate the projection cannot see (#274).
const ROWID_IDENTITY: SpanColumnMask = SpanColumnMask::TRACE_ID
    .union(SpanColumnMask::SPAN_ID)
    .union(SpanColumnMask::START_TS);

/// Hash a span's projected columns for its rowid (#274).
///
/// A MULTI-INDEX OR runs one scan per branch and merges them by rowid, so a
/// span must hash alike in each. A decoded row also carries the columns its
/// own predicates read, which differ by branch: only the projection, taken
/// from SQLite's colUsed and shared by every scan of the statement, is
/// hashed. Each branch is a predicate over those columns, so spans equal on
/// all of them match the same branches; occurrence order tells them apart.
fn hash_projected(
    row: &SpanEntry,
    projection: SpanColumnMask,
    hasher: &mut impl std::hash::Hasher,
) {
    use std::hash::Hash;
    let has = |column: SpanColumnMask| projection.contains(column);
    if has(SpanColumnMask::TRACE_ID) {
        row.trace_id.hash(hasher);
    }
    if has(SpanColumnMask::SPAN_ID) {
        row.span_id.hash(hasher);
    }
    if has(SpanColumnMask::PARENT_SPAN_ID) {
        row.parent_span_id.hash(hasher);
    }
    if has(SpanColumnMask::NAME) {
        row.name.hash(hasher);
    }
    if has(SpanColumnMask::SERVICE) {
        row.service.hash(hasher);
    }
    if has(SpanColumnMask::KIND) {
        row.kind.hash(hasher);
    }
    if has(SpanColumnMask::STATUS) {
        row.status.hash(hasher);
    }
    if has(SpanColumnMask::START_TS) {
        row.start_ts.hash(hasher);
    }
    if has(SpanColumnMask::DURATION_NS) {
        row.duration_ns.hash(hasher);
    }
    if has(SpanColumnMask::ATTRIBUTES) {
        row.attributes.hash(hasher);
    }
    if has(SpanColumnMask::STATUS_DESCRIPTION) {
        row.status_description.hash(hasher);
    }
    if has(SpanColumnMask::EVENTS) {
        row.events.hash(hasher);
    }
    if has(SpanColumnMask::RESOURCE) {
        row.resource.hash(hasher);
    }
    if has(SpanColumnMask::INSTRUMENTATION_SCOPE) {
        row.instrumentation_scope.hash(hasher);
    }
    if has(SpanColumnMask::FIDELITY_V2) {
        (
            &row.links,
            &row.trace_state,
            row.trace_flags,
            row.dropped_attributes_count,
            row.dropped_events_count,
            row.dropped_links_count,
            &row.resource_schema_url,
            &row.scope_schema_url,
            row.resource_dropped_attributes_count,
            row.scope_dropped_attributes_count,
        )
            .hash(hasher);
    }
}

/// A row's projected columns, hashable for [`crate::rowid::ContentRowids`].
struct ProjectedRow<'a>(&'a SpanEntry, SpanColumnMask);

impl std::hash::Hash for ProjectedRow<'_> {
    fn hash<H: std::hash::Hasher>(&self, hasher: &mut H) {
        hash_projected(self.0, self.1, hasher);
    }
}

// ---------------------------------------------------------------------------
// Smoke test (issue #44): a normal 26-column INSERT must keep working
// after the xUpdate argv length guard. The guard's error branch is not
// reachable through SQL — SQLite always passes full-width argv — so this
// pins the valid path while the full CLI/crash suites keep covering it
// through the release `.so`.
//
// Embedded-only (see spike.rs): the default `entrypoints` build cannot
// open connections in-process.
// ---------------------------------------------------------------------------

#[cfg(all(test, feature = "embedded"))]
mod tests {
    use super::*;

    pub(super) const SPAN_INSERT: &str = "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
             VALUES ('4bf92f3577b34da6a3ce929d0e0e4736', '00f067aa0ba902b7', \
             'GET /checkout', 'checkout', 'server', 'ok', 1753000000123000000, 8500000);";

    pub(super) fn inventory_rows(db: &Connection, table: &str) -> Vec<(String, String, i64)> {
        let mut stmt = db
            .prepare(
                "SELECT object_name, object_kind, schema_version \
                 FROM timeless_schema_inventory WHERE source_table = ?1 ORDER BY object_name",
            )
            .unwrap();
        stmt.query_map([table], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    pub(super) fn object_names(db: &Connection) -> Vec<String> {
        db.prepare("SELECT name FROM sqlite_master ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// The full Phase-3 trace companion set, in inventory order. Every
    /// install/refresh/drop assertion compares against this one list so
    /// a new companion cannot land without updating the contract.
    pub(super) fn expected_trace_inventory() -> Vec<(String, String, i64)> {
        [
            "timeless_traces_errors",
            "timeless_traces_operations",
            "timeless_traces_roots",
            "timeless_traces_services",
            "timeless_traces_spans",
            "timeless_traces_summary",
        ]
        .into_iter()
        .map(|name| (name.to_string(), "view".to_string(), 1))
        .collect()
    }

    /// SQLite tells a virtual table only of the savepoints opened after it
    /// joins a transaction; rolling back to or releasing an older one must
    /// act on everything written since the join (as #207 found for logs).
    #[test]
    fn savepoints_older_than_the_table_roll_back_and_release() {
        let path = std::env::temp_dir().join(format!(
            "timeless-trace-savepoints-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let span = |id: &str, name: &str, ts: i64| {
            format!(
                "('4bf92f3577b34da6a3ce929d0e0e4736', '{id}', '{name}', 'svc', 'server', 'ok', {ts}, 1000)"
            )
        };
        let insert = |rows: &[String]| {
            format!(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) VALUES {};",
                rows.join(", ")
            )
        };
        db.execute_batch(&format!(
            "BEGIN; SAVEPOINT a; {} ROLLBACK TO a; RELEASE a; COMMIT;",
            insert(&[
                span("0000000000000001", "r1", 100),
                span("0000000000000002", "r2", 110)
            ])
        ))
        .unwrap();
        db.execute_batch(&format!(
            "BEGIN; SAVEPOINT a; SAVEPOINT b; {} INSERT INTO traces(traces) VALUES ('flush'); \
             ROLLBACK TO a; RELEASE a; COMMIT;",
            insert(&[
                span("0000000000000003", "r3", 120),
                span("0000000000000004", "r4", 125)
            ])
        ))
        .unwrap();
        db.execute_batch(&format!(
            "BEGIN; SAVEPOINT a; {} RELEASE a; SAVEPOINT c; {} ROLLBACK TO c; RELEASE c; COMMIT;",
            insert(&[
                span("0000000000000005", "x1", 130),
                span("0000000000000006", "x2", 140)
            ]),
            insert(&[
                span("0000000000000007", "y1", 150),
                span("0000000000000008", "y2", 155)
            ])
        ))
        .unwrap();
        db.execute_batch(&format!(
            "{} INSERT INTO traces(traces) VALUES ('flush'); INSERT INTO traces(traces) VALUES ('optimize');",
            insert(&[span("0000000000000009", "z", 200)])
        ))
        .unwrap();
        let names: Vec<String> = db
            .prepare("SELECT name FROM traces ORDER BY start_ts")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(names, ["x1", "x2", "z"]);
        drop(db);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// A `retention:` command rolled back with its transaction, or with a
    /// savepoint, is not enforced afterwards (#213).
    #[test]
    fn a_rolled_back_retention_command_is_not_enforced() {
        let path = std::env::temp_dir().join(format!(
            "timeless-trace-retention-rollback-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let insert = |span: &str, ts: i64| {
            format!(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES ('4bf92f3577b34da6a3ce929d0e0e4736', '{span}', 'op', 'svc', 'server', 'ok', {ts}, 1000);"
            )
        };
        db.execute_batch(&format!(
            "{} INSERT INTO traces(traces) VALUES ('flush'); {}",
            insert("0000000000000001", 1_000_000_000),
            insert("0000000000000002", 10_000_000_000)
        ))
        .unwrap();
        db.execute_batch(
            "BEGIN; INSERT INTO traces(traces) VALUES ('retention:1s'); ROLLBACK;
             BEGIN; SAVEPOINT a; INSERT INTO traces(traces) VALUES ('retention:1s');
             ROLLBACK TO a; RELEASE a; COMMIT;
             INSERT INTO traces(traces) VALUES ('flush');",
        )
        .unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM traces", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
        drop(db);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// The retention command changes the window on a live store and persists
    /// it for future connects.
    #[test]
    fn retention_command_changes_and_persists_the_window() {
        let dir = std::env::temp_dir().join(format!(
            "timeless_ext_traces_retention_command_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch(
                "CREATE VIRTUAL TABLE traces USING timeless_traces(retention='10000s');",
            )
            .unwrap();
            // Ns timestamps: ts = T (old) and T + 10s (new), 1s window.
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES ('4bf92f3577b34da6a3ce929d0e0e4737', '00f067aa0ba902b7', \
                 'GET /checkout', 'checkout', 'server', 'ok', 1000000000, 8500000);",
                [],
            )
            .unwrap();
            db.execute("INSERT INTO traces(traces) VALUES ('flush')", [])
                .unwrap();

            // Change the window on the live store; it is enforced at the
            // next flush boundary.
            db.execute("INSERT INTO traces(traces) VALUES ('retention:1s')", [])
                .unwrap();
            let retention: i64 = db
                .query_row(
                    "SELECT value FROM timeless_stats('traces') WHERE key = 'retention'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(retention, 1_000_000_000);

            // Advance past the window: the 1s window prunes the old span.
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES ('4bf92f3577b34da6a3ce929d0e0e4738', '00f067aa0ba902b8', \
                 'GET /checkout', 'checkout', 'server', 'ok', 11000000000, 8500000);",
                [],
            )
            .unwrap();
            db.execute("INSERT INTO traces(traces) VALUES ('flush')", [])
                .unwrap();
            let count: i64 = db
                .query_row("SELECT count(*) FROM traces", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 1, "the old span is pruned");
        }

        // The window persisted: a fresh connection sees the 1-second window.
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            let retention: i64 = db
                .query_row(
                    "SELECT value FROM timeless_stats('traces') WHERE key = 'retention'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(retention, 1_000_000_000);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A bad retention command is an error, not a silent no-op.
    #[test]
    fn retention_command_rejects_a_bad_value() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let error = db
            .execute(
                "INSERT INTO traces(traces) VALUES ('retention:not-a-duration')",
                [],
            )
            .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("retention"), "unexpected error: {message}");
    }

    #[test]
    fn insert_guarded_path_round_trips_one_span() {
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        db.execute(
            "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
             VALUES ('4bf92f3577b34da6a3ce929d0e0e4736', '00f067aa0ba902b7', \
             'GET /checkout', 'checkout', 'server', 'ok', 1753000000123000000, 8500000);",
            [],
        )
        .unwrap();
        db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
            .unwrap();
        let (name, duration): (String, i64) = db
            .query_row(
                "SELECT name, duration_ns FROM traces \
                 WHERE trace_id = x'4bf92f3577b34da6a3ce929d0e0e4736';",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(name, "GET /checkout");
        assert_eq!(duration, 8500000);
    }
}

#[cfg(all(test, feature = "embedded"))]
mod schema_spike_tests {
    use super::tests::{expected_trace_inventory, inventory_rows, object_names, SPAN_INSERT};
    use super::*;

    #[test]
    fn create_installs_view_and_inventory() {
        // Phase 0 spike (#20/#21): CREATE VIRTUAL TABLE installs the
        // companion span view plus one inventory row, and the view
        // serves real spans through the public vtab surface.
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        assert_eq!(inventory_rows(&db, "traces"), expected_trace_inventory());
        db.execute(SPAN_INSERT, []).unwrap();
        db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
            .unwrap();
        let (trace_id, name, start_time, duration_ms): (String, String, String, f64) = db
            .query_row(
                "SELECT trace_id, name, start_time, duration_ms \
                 FROM timeless_traces_spans;",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(name, "GET /checkout");
        // Human-friendly side of the timestamp contract: ISO-8601 UTC
        // millis next to the exact native nanoseconds.
        assert!(
            start_time.starts_with("2025-") && start_time.ends_with(".123Z"),
            "{start_time}"
        );
        assert_eq!(duration_ms, 8.5);
        let description: String = db
            .query_row(
                "SELECT description FROM timeless_schema_inventory \
                 WHERE source_table = 'traces';",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!description.is_empty(), "inventory must describe objects");
    }

    #[test]
    fn create_collision_fails_without_touching_user_objects() {
        // A user object at a planned name fails the install BEFORE
        // anything is created: the user table (and its rows) survive,
        // and no inventory trace is left behind.
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch(
            "CREATE TABLE timeless_traces_spans(id INTEGER); \
             INSERT INTO timeless_traces_spans VALUES (7);",
        )
        .unwrap();
        let error = db
            .execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .expect_err("collision must fail the install");
        assert!(error.to_string().contains("already exists"), "{error}");
        let rows: i64 = db
            .query_row("SELECT COUNT(*) FROM timeless_traces_spans;", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 1, "user object must be untouched");
        let inventory: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'timeless_schema_inventory';",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(inventory, 0, "failed install leaves no trace");
    }

    #[test]
    fn rolled_back_create_leaves_nothing_behind() {
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch(
            "BEGIN; \
             CREATE VIRTUAL TABLE traces USING timeless_traces; \
             ROLLBACK;",
        )
        .unwrap();
        for name in [
            "traces",
            "timeless_traces_spans",
            "timeless_schema_inventory",
        ] {
            assert!(
                !object_names(&db).iter().any(|n| n == name),
                "rolled-back object {name:?} still present: {:?}",
                object_names(&db)
            );
        }
    }

    #[test]
    fn drop_removes_only_owned_objects() {
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces; \
             CREATE TABLE user_data(id INTEGER);",
        )
        .unwrap();
        assert!(object_names(&db).contains(&"timeless_traces_spans".to_string()));
        db.execute_batch("DROP TABLE traces;").unwrap();
        let names = object_names(&db);
        assert!(
            !names.iter().any(|n| n == "timeless_traces_spans"),
            "{names:?}"
        );
        assert!(!names.iter().any(|n| n == "traces"), "{names:?}");
        assert!(names.iter().any(|n| n == "user_data"), "{names:?}");
        assert!(inventory_rows(&db, "traces").is_empty());
    }

    #[test]
    fn reopen_keeps_views_queryable_without_duplicates() {
        // Reopening neither mutates inventory rows nor loses the
        // installed surface.
        let path = std::env::temp_dir().join(format!(
            "timeless_schema_spike_reopen_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let db = Connection::open(&path).unwrap();
            register(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
                .unwrap();
            db.execute(SPAN_INSERT, []).unwrap();
            db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
                .unwrap();
        }
        let db = Connection::open(&path).unwrap();
        register(&db).unwrap();
        let count: i64 = db
            .query_row("SELECT COUNT(*) FROM timeless_traces_spans;", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(inventory_rows(&db, "traces"), expected_trace_inventory());
        drop(db);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn stale_version_waits_for_explicit_schema_command() {
        // Opening the source preserves older definitions; only an explicit
        // maintenance command can replace owned objects and their versions.
        let path = std::env::temp_dir().join(format!(
            "timeless_schema_spike_upgrade_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let db = Connection::open(&path).unwrap();
            register(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
                .unwrap();
            // Simulate a previous release's definition: same name, stale
            // shape that still reads the base table, stale version. The
            // command must replace the shape, not just the version number.
            db.execute_batch(
                "DROP VIEW timeless_traces_spans; \
                 CREATE VIEW timeless_traces_spans AS SELECT trace_id FROM traces; \
                 UPDATE timeless_schema_inventory SET schema_version = 0;",
            )
            .unwrap();
        }
        let db = Connection::open(&path).unwrap();
        register(&db).unwrap();
        let count: i64 = db
            .query_row("SELECT COUNT(*) FROM timeless_traces_spans;", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
        let old_sql: String = db
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'timeless_traces_spans';",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            !old_sql.contains("start_time"),
            "a read upgraded the view: {old_sql}"
        );
        assert!(inventory_rows(&db, "traces")
            .iter()
            .all(|(_, _, version)| *version == 0));
        db.execute("INSERT INTO traces(traces) VALUES ('schema')", [])
            .unwrap();
        // The stale shape is gone: the current definition (with the
        // friendly timestamp columns) is installed and versioned.
        let sql: String = db
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'timeless_traces_spans';",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(sql.contains("start_time"), "{sql}");
        assert_eq!(inventory_rows(&db, "traces"), expected_trace_inventory());
        drop(db);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn vacuum_backup_carries_views_and_inventory() {
        // #21 acceptance: companion views and inventory rows are
        // ordinary schema objects, so any host backup mechanism carries
        // them. VACUUM INTO exercises that without extra dependencies.
        let path = std::env::temp_dir().join(format!(
            "timeless_schema_spike_backup_{}",
            std::process::id()
        ));
        let copy = std::env::temp_dir().join(format!(
            "timeless_schema_spike_backup_copy_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&copy);
        {
            let db = Connection::open(&path).unwrap();
            register(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
                .unwrap();
            db.execute(SPAN_INSERT, []).unwrap();
            db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
                .unwrap();
            db.execute_batch(&format!(
                "VACUUM INTO '{}';",
                copy.to_string_lossy().replace('\'', "''")
            ))
            .unwrap();
        }
        let db = Connection::open(&copy).unwrap();
        register(&db).unwrap();
        let count: i64 = db
            .query_row("SELECT COUNT(*) FROM timeless_traces_spans;", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(inventory_rows(&db, "traces"), expected_trace_inventory());
        drop(db);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&copy);
    }

    #[test]
    fn spans_view_matches_base_table_with_documented_transforms() {
        // Conformance foundation (#26 slice): every view row must equal
        // the base vtab row under the documented transforms (hex IDs,
        // ISO-8601 millis, ms durations), verbatim elsewhere. Three
        // spans across two traces, one with a parent.
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        for (trace, span, parent, name, ts) in [
            (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "0101010101010101",
                None,
                "root-a",
                1_753_000_000_000_000_000i64,
            ),
            (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "0202020202020202",
                Some("0101010101010101"),
                "child-a",
                1_753_000_001_000_000_000i64,
            ),
            (
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "0101010101010101",
                None,
                "root-b",
                1_753_000_002_000_000_000i64,
            ),
        ] {
            let parent_sql = parent.map(|p| format!("'{p}'")).unwrap_or_default();
            let parent_col = parent.map(|_| "parent_span_id, ").unwrap_or_default();
            db.execute(
                &format!(
                    "INSERT INTO traces (trace_id, span_id, {parent_col}name, service, kind, status, start_ts, duration_ns) \
                     VALUES ('{trace}', '{span}', {parent_sql}{comma}'{name}', 'svc', 'server', 'ok', {ts}, 2000000);",
                    comma = if parent.is_some() { ", " } else { "" }
                ),
                [],
            )
            .unwrap();
        }
        db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
            .unwrap();

        let hex = |bytes: Vec<u8>| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let mut base = db
            .prepare(
                "SELECT trace_id, span_id, parent_span_id, name, service, kind, status, \
                 start_ts, duration_ns, attributes FROM traces ORDER BY trace_id, span_id;",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    hex(row.get::<_, Vec<u8>>(0)?),
                    hex(row.get::<_, Vec<u8>>(1)?),
                    row.get::<_, Option<Vec<u8>>>(2)?.map(hex),
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, String>(9)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        // Parent ordering: roots sort before children within a trace.
        base.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        let mut view = db
            .prepare(
                "SELECT trace_id, span_id, parent_span_id, name, service, \
                 start_ts, start_time, duration_ns, duration_ms, attributes \
                 FROM timeless_traces_spans ORDER BY trace_id, span_id;",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, f64>(8)?,
                    row.get::<_, String>(9)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        view.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        assert_eq!(base.len(), 3);
        assert_eq!(view.len(), 3);
        for (b, v) in base.iter().zip(view.iter()) {
            assert_eq!(v.0, b.0, "trace_id hex");
            assert_eq!(v.1, b.1, "span_id hex");
            assert_eq!(v.2, b.2, "parent hex (None for roots)");
            assert_eq!((&v.3, &v.4), (&b.3, &b.4), "passthrough text");
            assert_eq!(v.5, b.5, "native ts preserved");
            assert_eq!(v.7, b.6, "native duration preserved");
            assert_eq!(v.9, b.7, "attributes verbatim");
            assert!((v.8 - b.6 as f64 / 1_000_000.0).abs() < 1e-9, "duration_ms");
            assert!(
                v.6.ends_with('Z') && v.6.contains('T'),
                "start_time is ISO-8601 UTC: {}",
                v.6
            );
        }
    }

    /// Insert one span through the vtab, hex TEXT ids. `parent=None` is a
    /// root; durations pass through verbatim (negative/overflowing
    /// included) so edge semantics stay exact.
    // One argument per column the tests vary; a struct would only move them.
    #[allow(clippy::too_many_arguments)]
    fn insert_span(
        db: &Connection,
        trace: &str,
        span: &str,
        parent: Option<&str>,
        service: &str,
        status: &str,
        start_ts: i64,
        duration_ns: i64,
    ) {
        let (parent_col, parent_val) = match parent {
            Some(p) => ("parent_span_id, ", format!("'{p}', ")),
            None => ("", String::new()),
        };
        db.execute(
            &format!(
                "INSERT INTO traces (trace_id, span_id, {parent_col}name, service, kind, status, start_ts, duration_ns) \
                 VALUES ('{trace}', '{span}', {parent_val}'n', '{service}', 'server', '{status}', {start_ts}, {duration_ns});"
            ),
            [],
        )
        .unwrap();
    }

    #[test]
    fn trace_summary_aggregates_with_documented_edge_semantics() {
        // Phase 3 (#24): the summary implements TSQ-04/TSQ-05 exactly —
        // repeated rows count, roots/services are states-or-sets,
        // completeness stays unknown, invalid durations NULL the
        // envelope instead of coercing it.
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let c = "cccccccccccccccccccccccccccccccc";
        let d = "dddddddddddddddddddddddddddddddd";
        let e = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        let s = |n: u8| format!("{n:02x}00000000000000");
        // Trace A: root + child + retried child (same IDs) + error span
        // on a second service.
        insert_span(&db, a, &s(1), None, "svc1", "ok", 1_000, 100);
        insert_span(&db, a, &s(2), Some(&s(1)), "svc1", "ok", 1_050, 100);
        insert_span(&db, a, &s(2), Some(&s(1)), "svc1", "ok", 1_050, 100);
        insert_span(&db, a, &s(3), Some(&s(1)), "svc2", "error", 1_100, 50);
        // Trace B: dangling parent, no root anywhere.
        insert_span(&db, b, &s(1), Some(&s(9)), "svc1", "ok", 2_000, 100);
        // Trace C: two roots — ambiguous, never a picked scalar.
        insert_span(&db, c, &s(1), None, "svc1", "ok", 3_000, 100);
        insert_span(&db, c, &s(2), None, "svc1", "ok", 3_100, 100);
        // Trace D: negative duration — invalid end, NULL envelope.
        insert_span(&db, d, &s(1), None, "svc1", "ok", 4_000, -5);
        // Trace E: end overflows i64 — invalid end, NULL envelope.
        insert_span(&db, e, &s(1), None, "svc1", "ok", i64::MAX - 10, 20);
        db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
            .unwrap();

        let rows: Vec<Summary> = db
            .prepare(
                "SELECT trace_id, span_rows, distinct_span_ids, error_rows, \
                 start_ts, end_ts, duration_ns, invalid_end_rows, root_rows, \
                 root_span_id, root_name, root_service, root_state, \
                 service_count, services, completeness \
                 FROM timeless_traces_summary ORDER BY trace_id;",
            )
            .unwrap()
            .query_map([], |row| {
                Ok(Summary {
                    trace_id: row.get(0)?,
                    span_rows: row.get(1)?,
                    distinct_span_ids: row.get(2)?,
                    error_rows: row.get(3)?,
                    start_ts: row.get(4)?,
                    end_ts: row.get(5)?,
                    duration_ns: row.get(6)?,
                    invalid_end_rows: row.get(7)?,
                    root_rows: row.get(8)?,
                    root_span_id: row.get(9)?,
                    root_name: row.get(10)?,
                    root_service: row.get(11)?,
                    root_state: row.get(12)?,
                    service_count: row.get(13)?,
                    services: row.get(14)?,
                    completeness: row.get(15)?,
                })
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), 5);
        let by_id = |id: &str| rows.iter().find(|r| r.trace_id == id).unwrap();

        let ra = by_id(a);
        assert_eq!(
            (ra.span_rows, ra.distinct_span_ids, ra.error_rows),
            (4, 3, 1),
            "retries count repeatedly, errors count exactly"
        );
        assert_eq!((ra.start_ts, ra.end_ts), (Some(1_000), Some(1_150)));
        assert_eq!(ra.duration_ns, Some(150));
        assert_eq!(ra.invalid_end_rows, 0);
        assert_eq!(ra.root_rows, 1);
        assert_eq!(ra.root_state, "unique");
        assert_eq!(ra.root_name.as_deref(), Some("n"));
        assert_eq!(ra.service_count, 2);
        assert_eq!(ra.services, "svc1,svc2");

        let rb = by_id(b);
        assert_eq!(rb.root_rows, 0);
        assert_eq!(rb.root_state, "missing");
        assert!(rb.root_span_id.is_none() && rb.root_name.is_none());

        let rc = by_id(c);
        assert_eq!(rc.root_rows, 2);
        assert_eq!(rc.root_state, "ambiguous");
        assert!(rc.root_span_id.is_none());

        let rd = by_id(d);
        assert_eq!(rd.invalid_end_rows, 1);
        assert!(rd.end_ts.is_none() && rd.duration_ns.is_none());

        let re = by_id(e);
        assert_eq!(re.invalid_end_rows, 1);
        assert!(re.end_ts.is_none() && re.duration_ns.is_none());

        for row in &rows {
            assert_eq!(row.completeness, "unknown");
        }
    }

    #[derive(Debug)]
    struct Summary {
        trace_id: String,
        span_rows: i64,
        distinct_span_ids: i64,
        error_rows: i64,
        start_ts: Option<i64>,
        end_ts: Option<i64>,
        duration_ns: Option<i64>,
        invalid_end_rows: i64,
        root_rows: i64,
        root_span_id: Option<String>,
        root_name: Option<String>,
        root_service: Option<String>,
        root_state: String,
        service_count: i64,
        services: String,
        completeness: String,
    }

    #[test]
    fn service_operation_error_root_views_agree() {
        // Catalogs list exactly what is retained; error/root views
        // select exactly the spans-view rows their predicate names.
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let t = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let s = |n: u8| format!("{n:02x}00000000000000");
        insert_span(&db, t, &s(1), None, "svc1", "ok", 1_000, 100);
        insert_span(&db, t, &s(2), Some(&s(1)), "svc1", "error", 1_050, 100);
        insert_span(&db, t, &s(3), Some(&s(1)), "svc2", "ok", 1_100, 100);
        db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
            .unwrap();

        let services: Vec<String> = db
            .prepare("SELECT service FROM timeless_traces_services;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(services, vec!["svc1".to_string(), "svc2".to_string()]);

        let operations: Vec<(String, String)> = db
            .prepare("SELECT service, operation FROM timeless_traces_operations;")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            operations,
            vec![
                ("svc1".to_string(), "n".to_string()),
                ("svc2".to_string(), "n".to_string())
            ]
        );

        let errors: Vec<String> = db
            .prepare("SELECT span_id FROM timeless_traces_errors ORDER BY span_id;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(errors, vec![s(2)]);

        let roots: Vec<String> = db
            .prepare("SELECT span_id FROM timeless_traces_roots;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(roots, vec![s(1)]);
    }

    #[test]
    fn spans_view_columns_match_the_shared_list() {
        // The filtered views build their select lists from
        // TRACE_SPAN_COLUMNS: if the spans view gains or loses a
        // column without updating the list, the shapes drift apart.
        // PRAGMA reads the installed definition, so this pins the
        // full install path, not just the builder string.
        use crate::schema::TRACE_SPAN_COLUMNS;
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let columns: Vec<String> = db
            .prepare("SELECT name FROM pragma_table_info('timeless_traces_spans');")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(columns, TRACE_SPAN_COLUMNS);
    }

    #[test]
    fn views_survive_foreign_alias_and_direct_open() {
        // Portability rule (r3 regression): view bodies never qualify
        // their sources, so the installed surface works when the file
        // opens directly or attached under any alias — not just the
        // schema name present at install time.
        let path = std::env::temp_dir().join(format!(
            "timeless_schema_spike_portable_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let db = Connection::open(&path).unwrap();
            register(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
                .unwrap();
            db.execute(SPAN_INSERT, []).unwrap();
            db.execute("INSERT INTO traces(traces) VALUES ('flush');", [])
                .unwrap();
        }
        // Direct open: no alias attached at all.
        {
            let db = Connection::open(&path).unwrap();
            register(&db).unwrap();
            let count: i64 = db
                .query_row("SELECT COUNT(*) FROM timeless_traces_spans;", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 1);
        }
        // Foreign alias: the install-time schema name is nowhere around.
        {
            let db = Connection::open_in_memory().unwrap();
            register(&db).unwrap();
            db.execute_batch(&format!(
                "ATTACH DATABASE '{}' AS data;",
                path.to_string_lossy().replace('\'', "''")
            ))
            .unwrap();
            let count: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM data.timeless_traces_spans;",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
            let summaries: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM data.timeless_traces_summary;",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(summaries, 1);
        }
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(all(test, feature = "embedded"))]
mod or_plan_tests {
    use super::*;

    /// Trace buckets: a sparse range of any length, a work limit checked
    /// before decoding, and no rows for start > stop (#279).
    #[test]
    fn trace_buckets_take_a_work_limit_not_a_grid_cap() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
               SELECT printf('%032x', i), printf('%016x', i), 'op', 'svc', i * 1000000000, 1 FROM n;
             INSERT INTO traces(traces) VALUES ('flush');
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
               VALUES (printf('%032x', 999), printf('%016x', 999), 'op', 'svc', 5, 1);",
        )
        .unwrap();
        let spans = |args: &str| {
            db.query_row(
                &format!(
                    "SELECT count(*), sum(spans) FROM timeless_trace_buckets('traces', {args})"
                ),
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
            )
        };
        // 28,333,334 grid buckets, two of them occupied.
        assert_eq!(
            spans("NULL, 0, 1700000000000000000, 60000000000").unwrap(),
            (2, Some(101))
        );
        assert_eq!(
            spans("NULL, 0, 1700000000000000000, 60000000000, 101").unwrap(),
            (2, Some(101))
        );
        let error = spans("NULL, 0, 1700000000000000000, 60000000000, 100")
            .unwrap_err()
            .to_string();
        assert!(error.contains("max_work_entries=100"), "{error}");
        assert!(spans("NULL, 0, 10, 1, 0").is_err());
        assert_eq!(spans("NULL, 10, 0, 1").unwrap(), (0, None));
    }

    /// A JSON array of attribute filters intersects them; a second
    /// equality is refused rather than folded to false by SQLite (#276).
    #[test]
    fn attribute_filter_arrays_intersect() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            r#"CREATE VIRTUAL TABLE traces USING timeless_traces(attribute_indexes='[{"scope":"span","path":"/http.method"},{"scope":"span","path":"/code"}]');
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns, attributes) VALUES
               (printf('%032x', 1), printf('%016x', 1), 'a', 's', 100, 10, '{"http.method":"GET","code":200}'),
               (printf('%032x', 2), printf('%016x', 2), 'b', 's', 200, 20, '{"http.method":"GET","code":500}'),
               (printf('%032x', 3), printf('%016x', 3), 'c', 's', 300, 30, '{"http.method":"POST","code":200}');"#,
        )
        .unwrap();
        let get = r#"{"scope":"span","path":"/http.method","value":"GET"}"#;
        let get_reordered = r#"{"value":"GET","path":"/http.method","scope":"span"}"#;
        let ok = r#"{"scope":"span","path":"/code","value":200}"#;
        let post = r#"{"scope":"span","path":"/http.method","value":"POST"}"#;
        for _ in 0..2 {
            let starts = |filter: &str, extra: &str| -> String {
                db.query_row(
                    &format!(
                        "SELECT coalesce(group_concat(start_ts), '') FROM \
                         (SELECT start_ts FROM traces WHERE attribute_filter = ?1 {extra} \
                          ORDER BY start_ts)"
                    ),
                    [filter],
                    |row| row.get(0),
                )
                .unwrap()
            };
            assert_eq!(starts(&format!("[{get},{ok}]"), ""), "100");
            assert_eq!(starts(&format!("[{get},{get_reordered}]"), ""), "100,200");
            assert_eq!(starts(&format!("[{get},{post}]"), ""), "");
            assert_eq!(starts(&format!("[{ok}]"), "AND start_ts > 150"), "300");
            assert_eq!(starts(get, ""), "100,200");
            db.execute("INSERT INTO traces(traces) VALUES ('flush')", [])
                .unwrap();
        }
        let refused = db
            .prepare(&format!(
                "SELECT count(*) FROM traces WHERE attribute_filter = '{get}' \
                 AND attribute_filter = '{ok}'"
            ))
            .expect_err("a second equality is refused")
            .to_string();
        assert!(refused.contains("JSON array"), "{refused}");
        for bad in ["[]", "[1]", "[{\"scope\":\"span\"}]", "[oops"] {
            assert!(db
                .query_row(
                    "SELECT count(*) FROM traces WHERE attribute_filter = ?1",
                    [bad],
                    |row| row.get::<_, i64>(0),
                )
                .is_err());
        }
    }

    #[test]
    fn unlimited_ordered_scans_stream_in_order() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 9999)
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
               SELECT printf('%032x', i), printf('%016x', i), 'op', 'svc', (i * 7919) % 5000, 1 FROM n;
             INSERT INTO traces(traces) VALUES ('flush');
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
               VALUES (printf('%032x', 99999), printf('%016x', 99999), 'op', 'svc', 2500, 1);",
        )
        .unwrap();
        let ids = |sql: &str| -> String {
            db.query_row(
                &format!("SELECT group_concat(hex(span_id)) FROM ({sql})"),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        for dir in ["ASC", "DESC"] {
            let want = ids(&format!(
                "SELECT span_id FROM traces ORDER BY start_ts {dir}, span_id {dir}"
            ));
            for limit in ["LIMIT -1", "LIMIT 100000", "LIMIT -1 OFFSET 0"] {
                assert_eq!(
                    ids(&format!(
                        "SELECT span_id FROM traces ORDER BY start_ts {dir} {limit}"
                    )),
                    want,
                    "{dir} {limit}"
                );
            }
        }
    }

    /// OR branches that project different columns agree on rowids (#274).
    #[test]
    fn or_branches_with_different_projections_return_each_span_once() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            r#"CREATE VIRTUAL TABLE traces USING timeless_traces(attribute_indexes='[{"scope":"span","path":"/http.method"}]');
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns, attributes) VALUES
               (printf('%032x', 1), printf('%016x', 1), 'a', 's', 100, 10, '{"http.method":"GET"}'),
               (printf('%032x', 2), printf('%016x', 2), 'b', 's', 200, 20, '{"http.method":"POST"}'),
               (printf('%032x', 3), printf('%016x', 3), 'c', 's', 300, 30, '{"http.method":"GET"}');"#,
        )
        .unwrap();
        let starts = |sql: &str| -> String {
            db.query_row(
                &format!(
                    "SELECT coalesce(group_concat(start_ts), '') FROM \
                     (SELECT start_ts FROM traces WHERE {sql} ORDER BY start_ts)"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        let get = r#"attribute_filter = '{"scope":"span","path":"/http.method","value":"GET"}'"#;
        for _ in 0..2 {
            assert_eq!(starts(&format!("{get} OR start_ts < 250")), "100,200,300");
            assert_eq!(
                starts(&format!("{get} OR duration_ns >= 20")),
                "100,200,300"
            );
            assert_eq!(starts("name = 'a' OR duration_ns < 25"), "100,200");
            db.execute("INSERT INTO traces(traces) VALUES ('flush')", [])
                .unwrap();
        }
        // An OR SQLite cannot split would compare the hidden input itself.
        let unsplit = db.query_row(
            &format!("SELECT count(*) FROM traces WHERE {get} OR name LIKE 'b%'"),
            [],
            |row| row.get::<_, i64>(0),
        );
        assert!(unsplit
            .unwrap_err()
            .to_string()
            .contains("attribute_filter must be"));
    }

    /// Filters and inserts take SQL affinities, REAL bounds prune like
    /// INTEGER ones, and `start_ts =` prunes blocks (#273).
    #[test]
    fn typed_values_behave_like_sql() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 19999)
             INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns)
               SELECT printf('%032x', i), printf('%016x', i), 'op', 'svc', 'server', 'ok', i, i % 40 FROM n;
             INSERT INTO traces(traces) VALUES ('flush');
             INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns, trace_flags)
               VALUES (printf('%032x', 900001), printf('%016x', 900001), 123, 200, 'server', 'ok', '30000', 20.0, '1');
             INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns)
               VALUES (printf('%032x', 900002), printf('%016x', 900002), 'op', '200', 'server', 'ok', 30001.0, 5);",
        )
        .unwrap();
        let candidates = |db: &Connection| -> i64 {
            db.query_row(
                "SELECT value FROM timeless_stats('traces') WHERE key = 'query_candidate_blocks'",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        let run = |sql: &str| -> (String, i64) {
            let before = candidates(&db);
            let rows: String = db
                .query_row(
                    &format!(
                        "SELECT coalesce(group_concat(start_ts), '') FROM \
                         (SELECT start_ts FROM traces WHERE {sql} ORDER BY start_ts)"
                    ),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            (rows, candidates(&db) - before)
        };
        // Typed filter values.
        assert_eq!(run("service = 200").0, "30000,30001");
        assert_eq!(run("service = 200.0").0, "");
        assert_eq!(run("name = 123").0, "30000");
        assert_eq!(run("kind = 1").0, "");
        let (rows, integer_blocks) = run("start_ts >= 19995");
        assert_eq!(rows, "19995,19996,19997,19998,19999,30000,30001");
        assert_eq!(run("start_ts > 19994.5"), (rows.clone(), integer_blocks));
        assert_eq!(run("start_ts >= '19995'").0, rows);
        assert_eq!(run("start_ts >= 29999 AND duration_ns > 19.5").0, "30000");
        // start_ts = prunes like a range.
        let (rows, eq_blocks) = run("start_ts = 19995");
        assert_eq!(rows, "19995");
        assert!(
            eq_blocks <= integer_blocks,
            "{eq_blocks} > {integer_blocks}"
        );
        assert_eq!(run("start_ts = 19995.0").0, "19995");
        assert_eq!(run("start_ts = 19995.5").0, "");
        assert_eq!(run("start_ts = '19995'").0, "19995");
        // A typed value SQLite must recheck does not cut a pushed LIMIT short.
        let limited: String = db
            .query_row(
                "SELECT group_concat(start_ts) FROM (SELECT start_ts FROM traces \
                 WHERE service = 200.0 OR service = '200' ORDER BY start_ts DESC LIMIT 2)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(limited, "30001,30000");
        let flags: i64 = db
            .query_row(
                "SELECT trace_flags FROM traces WHERE start_ts = 30000",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(flags, 1);
        let bad = db.execute(
            "INSERT INTO traces(trace_id, span_id, name, service, start_ts) \
             VALUES (printf('%032x', 9), printf('%016x', 9), 'op', 'svc', 1.5)",
            [],
        );
        assert!(bad.is_err());
    }

    /// TEXT equalities under a non-BINARY collation are left to SQLite: the
    /// engine compares bytes (#272).
    #[test]
    fn collated_text_equalities_are_left_to_sqlite() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces;
             INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns) VALUES
               (printf('%032x', 1), printf('%016x', 1), 'GET /a', 'Checkout', 'server', 'ok', 1, 1),
               (printf('%032x', 2), printf('%016x', 2), 'get /b', 'checkout', 'client', 'error', 2, 1);
             INSERT INTO traces(traces) VALUES ('flush');
             INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns) VALUES
               (printf('%032x', 3), printf('%016x', 3), 'Get /A', 'CHECKOUT', 'server', 'ok', 3, 1);",
        )
        .unwrap();
        let starts = |sql: &str| -> String {
            db.query_row(
                &format!(
                    "SELECT coalesce(group_concat(start_ts), '') FROM \
                     (SELECT start_ts FROM traces WHERE {sql} ORDER BY start_ts)"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(starts("service = 'checkout' COLLATE NOCASE"), "1,2,3");
        assert_eq!(starts("name = 'get /a' COLLATE NOCASE"), "1,3");
        assert_eq!(starts("kind = 'SERVER' COLLATE NOCASE"), "1,3");
        assert_eq!(starts("status = 'ERROR' COLLATE NOCASE"), "2");
        assert_eq!(starts("service = 'checkout'"), "2");
        assert_eq!(starts("kind = 'SERVER'"), "");
    }

    /// A write on the scanning connection between two rows of an unordered
    /// scan neither fails the scan nor feeds it newer spans (#271).
    #[test]
    fn same_connection_writes_mid_scan_keep_the_scan_whole() {
        let fresh = |name: &str| {
            format!(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 299)
                 INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns)
                   SELECT printf('%032x', 900000 + i), printf('%016x', 900000 + i), '{name}', 'svc',
                          'server', 'ok', 5000000 + i, 1 FROM n;
                 INSERT INTO traces(traces) VALUES ('flush');"
            )
        };
        for writes in [
            "INSERT INTO traces(traces) VALUES ('optimize')".to_owned(),
            format!(
                "INSERT INTO traces(traces) VALUES ('prune:999999'); {}",
                fresh("new")
            ),
            format!(
                "INSERT INTO traces(traces) VALUES ('prune-after:1500'); {}",
                fresh("new")
            ),
        ] {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
                .unwrap();
            for flush in 0..3 {
                db.execute_batch(&format!(
                    "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
                     INSERT INTO traces(trace_id, span_id, name, service, kind, status, start_ts, duration_ns)
                       SELECT printf('%032x', {base} + i), printf('%016x', {base} + i), 'old', 'svc',
                              'server', 'ok', {base} + i, 1 FROM n;
                     INSERT INTO traces(traces) VALUES ('flush');",
                    base = 1000 + flush * 1000
                ))
                .unwrap();
            }
            let mut stmt = db.prepare("SELECT name FROM traces").unwrap();
            let mut rows = stmt.query([]).unwrap();
            let mut seen = vec![rows.next().unwrap().unwrap().get::<_, String>(0).unwrap()];
            db.execute_batch(&writes).unwrap();
            while let Some(row) = rows.next().unwrap() {
                seen.push(row.get::<_, String>(0).unwrap());
            }
            assert_eq!(seen.len(), 300, "{writes}");
            assert!(seen.iter().all(|name| name == "old"), "{writes}");
        }
    }

    /// An `OR` across two columns runs as a MULTI-INDEX OR, merged by rowid:
    /// every matching span comes back exactly once (#261).
    #[test]
    fn or_across_columns_returns_each_span_once() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        for i in 0..12_i64 {
            let service = if i % 3 == 0 { "a" } else { "b" };
            let status = if i % 2 == 0 { "error" } else { "ok" };
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES (?1, ?2, 'op', ?3, 'server', ?4, ?5, 1)",
                rusqlite::params![
                    format!("{:032x}", i + 1),
                    format!("{:016x}", i + 1),
                    service,
                    status,
                    1_753_000_000_000_000_000 + i
                ],
            )
            .unwrap();
        }
        db.execute_batch(
            "INSERT INTO traces(traces) VALUES ('flush');
             CREATE TEMP TABLE copy AS SELECT service, status, start_ts FROM traces;",
        )
        .unwrap();
        let condition = "service = 'a' OR status = 'error'";
        let plan: String = db
            .prepare(&format!(
                "EXPLAIN QUERY PLAN SELECT start_ts FROM traces WHERE {condition}"
            ))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap()
            .join(" | ");
        let ts = |table: &str| -> String {
            db.query_row(
                &format!(
                    "SELECT group_concat(start_ts) FROM \
                     (SELECT start_ts FROM {table} WHERE {condition} ORDER BY start_ts)"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(ts("traces"), ts("temp.copy"), "plan: {plan}");
        assert!(plan.contains("MULTI-INDEX OR"), "{plan}");
    }

    /// `prune-after:<ns>` removes a stray far-future span, rewriting the
    /// block it shares with real spans (#260).
    #[test]
    fn prune_after_removes_far_future_spans() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        for (i, start) in [
            (1_i64, 1_000_i64),
            (2, 2_000),
            (3, 9_000_000_000_000_000_000),
        ] {
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES (?1, ?2, 'op', 'svc', 'server', 'ok', ?3, 1)",
                rusqlite::params![format!("{i:032x}"), format!("{i:016x}"), start],
            )
            .unwrap();
        }
        db.execute_batch("INSERT INTO traces(traces) VALUES ('flush');")
            .unwrap();
        db.execute_batch("INSERT INTO traces(traces) VALUES ('prune-after:5000')")
            .unwrap();
        let starts: String = db
            .query_row(
                "SELECT group_concat(start_ts) FROM (SELECT start_ts FROM traces ORDER BY start_ts)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(starts, "1000,2000");
    }

    /// A second engine on the same file (an ATTACH alias here; another
    /// process behaves the same) prunes and flushes, reusing a block id.
    /// The first engine must reload its index before planning, or its
    /// prune deletes the other engine's fresh block (#263). After a
    /// rollback it must not trust the generation it recorded inside the
    /// rolled-back transaction, which the other engine can reach again.
    #[test]
    fn a_stale_index_reloads_before_prune() {
        let path = std::env::temp_dir().join(format!(
            "timeless-trace-stale-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        let span = |schema: &str, n: i64, start: i64| {
            db.execute(
                &format!(
                    "INSERT INTO {schema}.traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                     VALUES (?1, ?2, 'op', 'svc', 'server', 'ok', ?3, 1)"
                ),
                rusqlite::params![format!("{n:032x}"), format!("{n:016x}"), start],
            )
            .unwrap();
        };
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        span("main", 1, 1_000);
        db.execute_batch("INSERT INTO traces(traces) VALUES ('flush');")
            .unwrap();
        db.execute("ATTACH DATABASE ?1 AS b", [path.to_str().unwrap()])
            .unwrap();
        db.execute_batch("INSERT INTO b.traces(traces) VALUES ('prune:1000000');")
            .unwrap();
        span("b", 2, 5_000_000);
        db.execute_batch("INSERT INTO b.traces(traces) VALUES ('flush');")
            .unwrap();
        db.execute_batch("INSERT INTO main.traces(traces) VALUES ('prune:20000');")
            .unwrap();
        let starts = |db: &Connection| -> String {
            db.query_row(
                "SELECT group_concat(start_ts) FROM (SELECT start_ts FROM b.traces ORDER BY start_ts)",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(starts(&db), "5000000");

        // Rolled-back flush on main, then b reaches the same generation.
        db.execute_batch("BEGIN;").unwrap();
        span("main", 3, 2_000);
        db.execute_batch("INSERT INTO main.traces(traces) VALUES ('flush'); ROLLBACK;")
            .unwrap();
        span("b", 4, 1_500);
        db.execute_batch("INSERT INTO b.traces(traces) VALUES ('flush');")
            .unwrap();
        db.execute_batch("INSERT INTO main.traces(traces) VALUES ('prune:2000');")
            .unwrap();
        assert_eq!(starts(&db), "5000000");
        drop(db);
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// A span with an empty service carries no `service:` term, so after a
    /// flush `service = ''`, operation discovery and buckets must not look
    /// it up through the term index (#265).
    #[test]
    fn empty_service_spans_stay_findable_after_flush() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        for (i, service, name) in [(1_i64, "", "opA"), (2, "svc", "opB")] {
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES (?1, ?2, ?3, ?4, 'server', 'ok', ?5, 1)",
                rusqlite::params![format!("{i:032x}"), format!("{i:016x}"), name, service, i * 1000],
            )
            .unwrap();
        }
        let check = |db: &Connection| {
            let count = |sql: &str| -> i64 { db.query_row(sql, [], |row| row.get(0)).unwrap() };
            assert_eq!(count("SELECT count(*) FROM traces WHERE service = ''"), 1);
            assert_eq!(
                count("SELECT count(*) FROM traces WHERE service = '' AND name = 'opA'"),
                1
            );
            let ops: String = db
                .query_row(
                    "SELECT group_concat(value) FROM timeless_trace_operations('traces', '')",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(ops, "opA");
            assert_eq!(
                count(
                    "SELECT sum(spans) FROM timeless_trace_buckets('traces', '', 0, 10000, 10000)"
                ),
                1
            );
            assert_eq!(
                count("SELECT sum(spans) FROM timeless_trace_buckets('traces', NULL, 0, 10000, 10000)"),
                2
            );
        };
        check(&db);
        db.execute_batch("INSERT INTO traces(traces) VALUES ('flush');")
            .unwrap();
        check(&db);
    }

    /// A name or service longer than the block format stores is refused at
    /// INSERT. It used to be buffered, then fail every flush, so the good
    /// spans buffered beside it never became durable (#266).
    #[test]
    fn an_oversized_name_is_refused_at_insert() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE traces USING timeless_traces;")
            .unwrap();
        let insert = |i: i64, name: &str, service: &str| {
            db.execute(
                "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
                 VALUES (?1, ?2, ?3, ?4, 'server', 'ok', ?5, 1)",
                rusqlite::params![format!("{i:032x}"), format!("{i:016x}"), name, service, i * 1000],
            )
        };
        insert(1, "good", "svc").unwrap();
        let long = "a".repeat(70_000);
        let error = insert(2, &long, "svc").unwrap_err().to_string();
        assert!(error.contains("span name is 70000 bytes"), "{error}");
        assert!(insert(3, "op", &long).is_err());
        insert(4, &"b".repeat(65_535), "svc").unwrap();
        db.execute_batch("INSERT INTO traces(traces) VALUES ('flush');")
            .unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM traces", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }
}
