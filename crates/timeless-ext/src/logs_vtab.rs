//! timeless_logs: the Phase 2 log-store vtab (PLAN.md Session 5),
//! backed by a timeless_core::BlockEngine persisting through
//! ShadowBlockStore into `<table>_blocks` / `<table>_terms` /
//! `<table>_meta` on the host db. Same skeleton as metrics_vtab.rs —
//! read that file first; only the differences are commented here.
//!
//!   CREATE VIRTUAL TABLE logs USING timeless_logs(index_keys='service,path,status');
//!
//! Declared schema (runtime-built):
//!
//!   CREATE TABLE x(ts INTEGER, level TEXT, message TEXT, metadata TEXT,
//!                  "service" TEXT HIDDEN, "path" TEXT HIDDEN,
//!                  "status" TEXT HIDDEN, message_contains TEXT HIDDEN,
//!                  max_work_entries INTEGER HIDDEN,
//!                  `"<table>"` HIDDEN)
//!
//! THE DESIGN IMPROVEMENT over the Elixir donor's query API: each
//! index key gets its own HIDDEN column. `WHERE service = 'api'`
//! then arrives at best_index as a plain column-equality constraint we
//! can push into the `_terms` posting lists — no JSON operators, no
//! special syntax, it reads like a real column. column() also RETURNS
//! the value (extracted from entry metadata), so `SELECT service FROM
//! logs` works even though the column is hidden.
//!
//! Write path:  INSERT INTO logs(ts, level, message, metadata) — one
//!              entry into the engine buffer (auto-flushes at the
//!              threshold). Index-key hidden columns may be used as
//!              INSERT shorthand: a non-NULL value is merged into the
//!              metadata pairs.
//! Commands:    INSERT INTO logs(logs) VALUES ('flush' | 'optimize' |
//!              `optimize:<max_entries>` | `prune:<ts>` |
//!              `reindex:<keys>`) — the same
//!              FTS5 idiom as metrics. The bounded optimize form lets
//!              embedded hosts cap one maintenance turn.
//! Read path:   flushed blocks and the in-memory buffer are merged, so
//!              entries are queryable immediately after INSERT and
//!              durable (as durable as the enclosing transaction) after
//!              'flush'.
//! Append-only: DELETE/UPDATE rejected; retention is `prune:<ts>`.

use std::borrow::Cow;
use std::ffi::{c_int, CStr, CString};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use rusqlite::ffi;
use rusqlite::types::{Null, ValueRef};
use rusqlite::vtab::{
    escape_double_quote, Context, CreateVTab, Filters, IndexConstraintOp, IndexInfo, Inserts,
    Module, TransactionVTab, UpdateVTab, Updates, VTab, VTabConnection, VTabCursor, VTabKind,
};
use rusqlite::{Connection, Error, Result};
use timeless_core::blocks::codec::message_contains_ci;
use timeless_core::{
    canonical_severity, level_from_name, BlockEngine, BlockEngineConfig, BlockStore, LogEntry,
    LogProjection, LogQuery, LogQueryExecutionReport, LogQueryOrder, LogQueryStream,
};

use crate::batch::BatchReader;
use crate::flatjson::{pairs_to_json, parse_labels_json};
use crate::query_report::LogQueryReportState;
use crate::schema;
use crate::shadow_block_store::{self, ShadowBlockStore};
use crate::shadow_meta;
use crate::shared::{self, DbGuard, RegistryKey, SharedEngine};
use crate::sql_ident;
use crate::table_args;
use crate::vtab_tx::{self, SavepointVTab};

/// Register the "timeless_logs" module on a freshly-loaded connection.
pub(crate) fn register(db: &Connection, query_reports: Arc<LogQueryReportState>) -> Result<()> {
    const MODULE: Module<LogsTab> = vtab_tx::update_module_with_savepoints();
    db.create_module(c"timeless_logs", &MODULE, Some(query_reports))
}

/// Engine parameters (see BlockEngineConfig for what each knob means).
const FLUSH_THRESHOLD: usize = 8192; // buffered entries before auto-flush
const ZSTD_LEVEL: i32 = 7;
pub(crate) const MERGE_TARGET_ENTRIES: usize = 8192;
/// Auto-optimize riding the flush path (the embedded Elixir engines send
/// 'flush' on a 1s heartbeat but never 'optimize' — compression must not
/// depend on the host knowing to schedule it). 30 flushes ≈ the API
/// services' 30s optimize cadence; the budget bounds each pause and doubles
/// as the raw-backlog size that triggers a pass immediately.
/// Cap on how far a compressed merge may widen a block's ts span, as a
/// multiple of the span its sources cover. Range pruning pays for block
/// width, and the merge planner pairs blocks by SIZE, so without this it
/// welds time-distant blocks together. 2 tolerates a gap as wide as the
/// data itself. Closed windows are exempt, so stragglers still coalesce.
const MERGE_SPAN_GROWTH_LIMIT: i64 = 2;

const AUTO_OPTIMIZE_INTERVAL_FLUSHES: usize = 30;
const AUTO_OPTIMIZE_BUDGET_ENTRIES: usize = 32_768;
/// HARD CAP on merged-block ts span: 1 hour in the table's declared unit.
/// PLAN.md "Pruning & retention": merge
/// compaction must never produce blocks straddling retention
/// boundaries, or expired entries stay pinned until the whole merged
/// block ages out. 1h granules keep 'prune:<ts>' effective at typical
/// (hours-to-days) log retention windows.
#[derive(Clone, Copy)]
struct TimestampUnit {
    name: &'static str,
    per_second: i64,
    hour: i64,
}

fn timestamp_unit(value: &str) -> std::result::Result<TimestampUnit, String> {
    match value {
        "ms" => Ok(TimestampUnit {
            name: "ms",
            per_second: 1_000,
            hour: 3_600_000,
        }),
        "us" => Ok(TimestampUnit {
            name: "us",
            per_second: 1_000_000,
            hour: 3_600_000_000,
        }),
        other => Err(format!("timestamp_unit={other:?}; expected 'ms' or 'us'")),
    }
}

fn load_timestamp_unit(
    conn: &Connection,
    database: &str,
    table: &str,
) -> std::result::Result<TimestampUnit, String> {
    let value = shadow_meta::load_meta_text(conn, database, table, "timestamp_unit")?
        .unwrap_or_else(|| "ms".into());
    timestamp_unit(&value)
}

/// best_index bitmask layout (fixed bits first, then one bit per index
/// key). c_int gives 31 usable bits → 3 fixed + up to 28 index keys.
const BIT_LEVEL: c_int = 1;
const BIT_TS_LO: c_int = 2;
const BIT_TS_HI: c_int = 4;
/// F6: message LIKE pattern claimed for trigram block pruning (top
/// usable bit; index keys occupy 3..=29, capping MAX_INDEX_KEYS at 27).
const BIT_MSG_LIKE: c_int = 1 << 30;
/// Exact case-insensitive substring constraint on the public hidden
/// `message_contains` column. idxNum is an arbitrary signed C integer, so the
/// sign bit is available without reducing the 27-key compatibility limit.
const BIT_MSG_CONTAINS: c_int = c_int::MIN;
const FIRST_KEY_BIT_SHIFT: usize = 3;
const MAX_INDEX_KEYS: usize = 27;

const PLAN_BOUNDED_TS_ASC: &str = "bounded-ts-asc";
const PLAN_BOUNDED_TS_ASC_OFFSET: &str = "bounded-ts-asc-offset";
const PLAN_BOUNDED_TS_DESC: &str = "bounded-ts-desc";
const PLAN_BOUNDED_TS_DESC_OFFSET: &str = "bounded-ts-desc-offset";
const PLAN_WORK_LIMIT: &str = "work-limit";
const PLAN_WORK_LIMIT_SUFFIX: &str = "+work-limit";
const PLAN_TS_GT_SUFFIX: &str = "+ts-gt";
const PLAN_TS_LT_SUFFIX: &str = "+ts-lt";
/// `ts = ?`, pushed as the lower bound and used for both bounds (#248).
const PLAN_TS_EQ_SUFFIX: &str = "+ts-eq";
const PLAN_ORDERED_SUFFIX: &str = "+ordered";
/// `+contains=` then one letter per further `message_contains` constraint
/// beyond the one the engine filters on, in argv order after every other
/// argument: `e` an equality, `i` an IN list consumed all at once (#262).
const PLAN_CONTAINS_PREFIX: &str = "+contains=";

/// Number of fixed (non-hidden) columns before the index-key columns:
/// 0=ts 1=level 2=message 3=metadata.
const FIXED_COLS: usize = 4;

fn module_err(msg: String) -> Error {
    Error::ModuleError(msg)
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Parse metadata JSON once into a sorted map plus stable string
/// projections. The map is the single source for canonical encoding,
/// flatness checks, and index-key overrides — callers must not re-parse
/// the text they just parsed.
type ParsedMetadata = (
    std::collections::BTreeMap<String, serde_json::Value>,
    Vec<(String, String)>,
);

enum RealBound {
    At(i64),
    Unbounded,
    Empty,
}

/// The inclusive INTEGER bound equivalent to comparing `ts` with a REAL:
/// a lower bound rounds up, an upper bound rounds down, and a strict
/// comparison with a whole number steps past it.
fn real_timestamp_bound(value: f64, strict: bool, lower: bool) -> RealBound {
    const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;
    const I64_MAX_PLUS_ONE_F64: f64 = 9_223_372_036_854_775_808.0;
    if value.is_nan() {
        return RealBound::Empty;
    }
    let rounded = if lower { value.ceil() } else { value.floor() };
    let rounded = if strict && rounded == value {
        if lower {
            rounded + 1.0
        } else {
            rounded - 1.0
        }
    } else {
        rounded
    };
    if rounded >= I64_MAX_PLUS_ONE_F64 {
        if lower {
            RealBound::Empty
        } else {
            RealBound::Unbounded
        }
    } else if rounded < I64_MIN_F64 {
        if lower {
            RealBound::Unbounded
        } else {
            RealBound::Empty
        }
    } else {
        RealBound::At(rounded as i64)
    }
}

/// Whether `db`'s LIKE is SQLite's built-in one, which folds ASCII case
/// only. ICU, or an application's like(), may match what trigram pruning
/// would skip. When unsure, says no.
fn builtin_like(db: *mut ffi::sqlite3) -> bool {
    if db.is_null() {
        return false;
    }
    let Ok(conn) = (unsafe { Connection::from_handle(db) }) else {
        return false;
    };
    conn.query_row(
        "SELECT 'aXc' LIKE 'A_c' AND 'abc' LIKE '%B%' \
         AND NOT ('\u{c9}' LIKE '\u{e9}') AND NOT ('\u{212a}' LIKE 'k')",
        [],
        |row| row.get::<_, bool>(0),
    )
    .unwrap_or(false)
}

fn parse_metadata(text: &str) -> std::result::Result<ParsedMetadata, String> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|error| format!("invalid JSON: {error}"))?;
    let serde_json::Value::Object(object) = value else {
        return Err("expected a JSON object".into());
    };
    let sorted: std::collections::BTreeMap<String, serde_json::Value> =
        object.into_iter().collect();
    let pairs = sorted
        .iter()
        .map(|(key, value)| {
            let value = match value {
                serde_json::Value::String(value) => value.clone(),
                other => serde_json::to_string(other).unwrap_or_default(),
            };
            (key.clone(), value)
        })
        .collect();
    Ok((sorted, pairs))
}

fn canonical_rich_metadata(
    text: &str,
) -> std::result::Result<(String, Vec<(String, String)>), String> {
    let (sorted, pairs) = parse_metadata(text)?;
    let canonical =
        serde_json::to_string(&sorted).map_err(|error| format!("encode JSON: {error}"))?;
    Ok((canonical, pairs))
}

/// Load the persisted F6 message_index setting ('trigram' => true).
/// Flush-path auto-optimize interval for future connects. Absent meta
/// means the built-in default: a store created before this argument
/// existed keeps the behaviour it has always had.
fn load_auto_optimize(
    conn: &Connection,
    database: &str,
    table: &str,
) -> std::result::Result<usize, String> {
    Ok(
        shadow_meta::load_meta_text(conn, database, table, "auto_optimize")?
            .as_deref()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(AUTO_OPTIMIZE_INTERVAL_FLUSHES),
    )
}

fn load_message_index(
    conn: &Connection,
    database: &str,
    table: &str,
) -> std::result::Result<bool, String> {
    Ok(
        shadow_meta::load_meta_text(conn, database, table, "message_index")?.as_deref()
            == Some("trigram"),
    )
}

// ---------------------------------------------------------------------------
// The virtual table
// ---------------------------------------------------------------------------

#[repr(C)]
pub struct LogsTab {
    base: ffi::sqlite3_vtab,
    /// Raw handle to the HOST connection, kept for xDestroy's DDL.
    db: *mut ffi::sqlite3,
    /// Generation-stamped identity used by the shared writer gate.
    connection: shared::ConnectionIdentity,
    table_name: String,
    database_name: String,
    /// The allowlist of indexed metadata keys, in declared-column order
    /// (position k ↔ column FIXED_COLS+k ↔ bitmask bit 8<<k).
    index_keys: Vec<String>,
    /// Native timestamp ticks per second — the unit context runtime
    /// commands need (e.g. parsing 'retention:<n>[s|m|h|d]').
    native_per_second: i64,
    /// Shared process-wide across connections via the R4 registry —
    /// see metrics_vtab.rs and shared.rs for the full story.
    shared: Arc<SharedEngine<BlockEngine>>,
    key: RegistryKey,
    /// The schema cookie a close-time flush checks (#270).
    schema_watch: std::rc::Rc<crate::close_flush::SchemaWatch>,
    /// Set by xDestroy: the table is being dropped, so its buffer is not
    /// flushed on the way out.
    dropping: std::cell::Cell<bool>,
    query_reports: Arc<LogQueryReportState>,
    /// True while THIS connection's write txn holds the writer gate.
    gate_held: bool,
    rowid_counter: i64,
}

impl LogsTab {
    pub(crate) fn upgrade_legacy_schema(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<()> {
        let _bind = DbGuard::bind(handle);
        let host = unsafe { Connection::from_handle(handle) }?;
        shadow_meta::ensure_instance_id(&host, database, table).map_err(module_err)?;
        Ok(())
    }

    /// Resolve the shared engine for an EXISTING timeless_logs table on
    /// this connection — the read-side entry point for stats/kernel TVFs
    /// (query_tvf.rs). Mirrors the xConnect tail: index_keys come from
    /// `_meta` (a property of the data, never of the caller), instance
    /// identity from shadow_meta, engine from the process registry with
    /// the same builder. A table that was never a timeless_logs vtab
    /// fails on the `_meta` read with SQLite's own "no such table".
    ///
    /// Caller must hold a DbGuard binding for `handle`.
    pub(crate) fn shared_engine_for(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<Arc<SharedEngine<BlockEngine>>> {
        let host = unsafe { Connection::from_handle(handle) }?;
        let instance_id =
            shadow_meta::require_instance_id(&host, database, table).map_err(module_err)?;
        let store = ShadowBlockStore::new(database, table);
        let index_keys = match store.load_meta("index_keys").map_err(module_err)? {
            Some(bytes) => {
                let joined = String::from_utf8(bytes).map_err(|_| {
                    module_err(format!("{table}: index_keys in _meta is not UTF-8"))
                })?;
                if joined.is_empty() {
                    Vec::new()
                } else {
                    joined.split(',').map(str::to_owned).collect()
                }
            }
            None => Vec::new(),
        };
        let message_trigrams = load_message_index(&host, database, table).map_err(module_err)?;
        let timestamp_unit = load_timestamp_unit(&host, database, table).map_err(module_err)?;
        let key = shared::registry_key(handle, database.as_bytes(), table, instance_id);
        let shared = shared::get_or_create(&key, move || {
            BlockEngine::new(
                Box::new(store),
                BlockEngineConfig {
                    flush_threshold: FLUSH_THRESHOLD,
                    zstd_level: ZSTD_LEVEL,
                    merge_target_entries: MERGE_TARGET_ENTRIES,
                    merge_max_ts_span: timestamp_unit.hour,
                    native_per_second: timestamp_unit.per_second,
                    merge_span_growth_limit: MERGE_SPAN_GROWTH_LIMIT,
                    message_trigrams,
                    index_keys,
                    auto_optimize_interval_flushes: AUTO_OPTIMIZE_INTERVAL_FLUSHES,
                    auto_optimize_budget_entries: AUTO_OPTIMIZE_BUDGET_ENTRIES,
                },
            )
            .map_err(module_err)
        })?;
        // P1: connection-lifetime pin (see shared::pin_engine).
        shared::pin_engine(handle, &key, shared.clone());
        shared.engine.set_retention(
            shadow_meta::load_retention(&host, database, table).map_err(module_err)?,
        );
        shared.engine.set_auto_optimize_interval(
            load_auto_optimize(&host, database, table).map_err(module_err)?,
        );
        Ok(shared)
    }

    fn connect_create(
        db: &mut VTabConnection,
        aux: Option<&Arc<LogQueryReportState>>,
        _module_name: &[u8],
        database_name: &[u8],
        table_name: &[u8],
        args: &[&[u8]],
        is_create: bool,
    ) -> Result<(Cow<'static, CStr>, Self)> {
        let query_reports = aux.cloned().ok_or_else(|| {
            module_err("timeless_logs: missing connection query-report state".into())
        })?;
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
        // (DDL, _meta reads/writes, recovery scans). RAII unbind.
        let _bind = DbGuard::bind(handle);

        let host = unsafe { Connection::from_handle(handle) }?;
        let store = ShadowBlockStore::new(&database, &table);

        if is_create {
            // Same incremental auto-vacuum attempt as metrics (no-op on
            // a non-empty db; see metrics_vtab.rs for the rationale).
            let _ = host.execute_batch(&sql_ident::incremental_auto_vacuum(&database));
            host.execute_batch(&shadow_block_store::ddl(&database, &table))?;
        }
        let instance_id = if is_create {
            shadow_meta::ensure_instance_id(&host, &database, &table)
        } else {
            shadow_meta::require_instance_id(&host, &database, &table)
        }
        .map_err(module_err)?;

        let (index_keys, retention, timestamp_unit) = if is_create {
            // index_keys comes from the CREATE args and is PERSISTED in
            // _meta: the key set is baked into the terms already written
            // to `_terms`, so it is a property of the DATA, not of
            // whoever reconnects. xConnect reads it back from _meta and
            // never trusts (or receives) fresh args. F2 retention rides
            // the same convention (unit-resolved to ms, persisted).
            let mut keys_value: Option<String> = None;
            let mut retention_value: Option<String> = None;
            let mut message_index: Option<bool> = None;
            let mut auto_optimize: Option<usize> = None;
            let mut timestamp_unit_value = "ms".to_owned();
            for (name, value) in table_args::parse_kv_args(args).map_err(module_err)? {
                match name.as_str() {
                    "index_keys" => keys_value = Some(value),
                    "retention" => retention_value = Some(value),
                    "timestamp_unit" => timestamp_unit_value = value,
                    "auto_optimize" => {
                        auto_optimize =
                            Some(table_args::parse_auto_optimize(&value).map_err(module_err)?);
                    }
                    "message_index" => {
                        message_index = Some(match value.as_str() {
                            "trigram" => true,
                            "none" => false,
                            other => {
                                return Err(module_err(format!(
                                    "message_index={other:?}; expected 'trigram' or 'none'"
                                )));
                            }
                        });
                    }
                    other => {
                        return Err(module_err(format!(
                            "unrecognized argument {other:?}; timeless_logs supports: \
                             index_keys, retention, message_index, timestamp_unit, \
                             auto_optimize"
                        )));
                    }
                }
            }
            let keys = parse_index_keys_value(&table, keys_value.as_deref().unwrap_or(""))
                .and_then(reject_reserved_index_keys)
                .map_err(module_err)?;
            store
                .save_meta("index_keys", keys.join(",").as_bytes())
                .map_err(module_err)?;
            let timestamp_unit = timestamp_unit(&timestamp_unit_value).map_err(module_err)?;
            shadow_meta::save_meta_text(
                &host,
                &database,
                &table,
                "timestamp_unit",
                timestamp_unit.name,
            )
            .map_err(module_err)?;
            let retention = retention_value
                .as_deref()
                .map(|value| table_args::parse_retention(value, timestamp_unit.per_second))
                .transpose()
                .map_err(module_err)?;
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
            if message_index == Some(true) {
                shadow_meta::save_meta_text(&host, &database, &table, "message_index", "trigram")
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
            (keys, retention, timestamp_unit)
        } else {
            let keys = match store.load_meta("index_keys").map_err(module_err)? {
                Some(bytes) => {
                    let joined = String::from_utf8(bytes).map_err(|_| {
                        module_err(format!("{table}: index_keys in _meta is not UTF-8"))
                    })?;
                    if joined.is_empty() {
                        Vec::new()
                    } else {
                        joined.split(',').map(str::to_owned).collect()
                    }
                }
                // _meta row missing (shouldn't happen — xCreate always
                // writes it). Treat as "no index keys".
                None => Vec::new(),
            };
            let timestamp_unit =
                load_timestamp_unit(&host, &database, &table).map_err(module_err)?;
            (
                keys,
                shadow_meta::load_retention(&host, &database, &table).map_err(module_err)?,
                timestamp_unit,
            )
        };

        if is_create {
            // Observability schema companions (#20/#21) install in the
            // same CREATE VIRTUAL TABLE transaction: rollback removes
            // everything, and the collision sweep fails before any user
            // object is touched. The entries view bakes this table's
            // timestamp unit; services/fields follow the declared keys.
            schema::install_log_views(
                &host,
                &database,
                &table,
                &index_keys,
                timestamp_unit.per_second,
            )
            .map_err(|error| module_err(format!("install observability schema: {error}")))?;
        }

        // R4: one engine per (db file, schema alias, table, instance). First
        // connection in builds it — BlockEngine::new recovers the block
        // index via store.scan() (a re-entrant SELECT routed to the
        // calling connection by the DbGuard above, safe because THIS
        // thread already holds the connection mutex recursively) —
        // every later xConnect just bumps the Arc, no re-recovery.
        let message_trigrams = load_message_index(&host, &database, &table).map_err(module_err)?;
        let key = shared::registry_key(handle, database_name, &table, instance_id);
        let index_keys_for_engine = index_keys.clone();
        let shared_engine = shared::get_or_create(&key, move || {
            BlockEngine::new(
                Box::new(store),
                BlockEngineConfig {
                    flush_threshold: FLUSH_THRESHOLD,
                    zstd_level: ZSTD_LEVEL,
                    merge_target_entries: MERGE_TARGET_ENTRIES,
                    merge_max_ts_span: timestamp_unit.hour,
                    native_per_second: timestamp_unit.per_second,
                    merge_span_growth_limit: MERGE_SPAN_GROWTH_LIMIT,
                    message_trigrams,
                    index_keys: index_keys_for_engine,
                    auto_optimize_interval_flushes: AUTO_OPTIMIZE_INTERVAL_FLUSHES,
                    auto_optimize_budget_entries: AUTO_OPTIMIZE_BUDGET_ENTRIES,
                },
            )
            .map_err(module_err)
        })?;
        // Held for the connection's life, not only the vtab's: a schema
        // reset disconnects the old vtab before the new one connects, which
        // dropped a sole-owned engine and its committed, unflushed rows
        // (#270).
        shared::pin_engine(handle, &key, shared_engine.clone());
        shared_engine.engine.set_retention(retention);
        shared_engine.engine.set_auto_optimize_interval(
            load_auto_optimize(&host, &database, &table).map_err(module_err)?,
        );

        // Declared schema, built at runtime: fixed columns + one HIDDEN
        // TEXT column per index key + exact message search input + an optional
        // hard decode-work bound + the hidden command column named after the
        // table (FTS5 idiom).
        let mut schema =
            String::from("CREATE TABLE x(ts INTEGER, level TEXT, message TEXT, metadata TEXT");
        for key in &index_keys {
            schema.push_str(&format!(", \"{}\" TEXT HIDDEN", escape_double_quote(key)));
        }
        schema.push_str(", message_contains TEXT HIDDEN");
        schema.push_str(", max_work_entries INTEGER HIDDEN");
        schema.push_str(&format!(", \"{}\" HIDDEN)", escape_double_quote(&table)));
        let schema = CString::new(schema)
            .map_err(|_| module_err(format!("table/key name contains NUL: {table:?}")))?;

        let schema_watch = crate::close_flush::SchemaWatch::new(handle, &database);
        Ok((
            Cow::Owned(schema),
            LogsTab {
                base: ffi::sqlite3_vtab::default(),
                db: handle,
                connection,
                table_name: table,
                database_name: database,
                index_keys,
                native_per_second: timestamp_unit.per_second,
                shared: shared_engine,
                key,
                query_reports,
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

    /// Versioned Tier 2 batch ingest. Layouts are little-endian.
    ///
    /// v0 keeps the original millisecond/four-bucket/flat-string contract:
    ///   0    u8   version = 0x01
    ///   1    u8   flags = 0
    ///   2    u16  reserved = 0
    ///   4    u32  n_entries
    ///   —    ts[]       n × i64 (ms; scaled ×1000 on ingest into `us` tables)
    ///   —    level[]    n × u8 (0..=3, strict vocabulary)
    ///   —    message[]  n × { u32 len, utf8 }
    ///   —    metadata[] n × { u32 len, flat-JSON; '' = {} }
    ///
    /// All-or-nothing: the whole blob is parsed and validated before a
    /// single entry reaches the engine buffer; durability is identical
    /// to row inserts (buffered until 'flush', auto-flush included).
    /// v1 starts with version 0x02 and replaces the level byte column with
    /// length-prefixed exact severity strings. Metadata is canonical typed
    /// JSON, and the table's persisted timestamp_unit declares ms or us.
    fn ingest_batch(&self, blob: &[u8]) -> Result<i64> {
        let decode_started = std::time::Instant::now();
        let mut r = BatchReader::new(blob);
        let version = r.u8("version")?;
        if version != 0x01 && version != 0x02 {
            return Err(module_err(format!(
                "batch blob: unsupported version 0x{version:02x} (this build speaks v0 = 0x01 and v1 = 0x02)"
            )));
        }
        let flags = r.u8("flags")?;
        if flags != 0 {
            return Err(module_err(format!(
                "batch blob: unknown flags 0x{flags:02x} (v0/v1 define none; must be 0)"
            )));
        }
        let reserved = r.take(2, "reserved header bytes")?;
        if reserved[0] != 0 || reserved[1] != 0 {
            return Err(module_err(format!(
                "batch blob: reserved bytes must be zero (got {:02x}{:02x})",
                reserved[0], reserved[1]
            )));
        }
        let n = r.u32("n_entries")? as usize;

        let ts_bytes = r.take_array(n, 8, "timestamp column")?;
        let mut severities = Vec::with_capacity(n);
        let mut levels = Vec::with_capacity(n);
        if version == 0x01 {
            let level_bytes = r.take(n, "level column")?;
            if let Some(bad) = level_bytes.iter().find(|&&l| l > 3) {
                return Err(module_err(format!(
                    "batch blob: invalid level byte {bad} (0=debug 1=info 2=warning 3=error); batch rejected"
                )));
            }
            levels.extend_from_slice(level_bytes);
            severities.resize(n, None);
        } else {
            for i in 0..n {
                let severity = canonical_severity(r.str(&format!("severity {i}"))?)
                    .map_err(|error| module_err(format!("batch blob: entry {i}: {error}")))?;
                levels.push(level_from_name(severity).map_err(module_err)?);
                severities.push(Some(severity.to_owned()));
            }
        }
        let mut entries = Vec::with_capacity(n);
        let mut messages = Vec::with_capacity(n);
        for i in 0..n {
            messages.push(r.str(&format!("message {i}"))?.to_owned());
        }
        // `levels`/`severities` are built to exactly `n` above.
        debug_assert_eq!(levels.len(), n);
        debug_assert_eq!(severities.len(), n);
        for (i, message) in messages.into_iter().enumerate() {
            let meta_txt = r.str(&format!("metadata {i}"))?;
            let (metadata, metadata_json) = if version == 0x01 {
                let metadata = if meta_txt.is_empty() {
                    Vec::new()
                } else {
                    parse_labels_json(meta_txt)
                        .map_err(|e| module_err(format!("batch blob: entry {i} metadata: {e}")))?
                        .into_iter()
                        .collect()
                };
                (metadata, None)
            } else {
                let (canonical, metadata) = canonical_rich_metadata(meta_txt)
                    .map_err(|e| module_err(format!("batch blob: entry {i} metadata: {e}")))?;
                (metadata, Some(canonical))
            };
            entries.push(LogEntry {
                ts: {
                    let raw = i64::from_le_bytes(BatchReader::fixed::<8>(
                        ts_bytes,
                        i,
                        "timestamp column",
                    )?);
                    if version == 0x01 && self.native_per_second == 1_000_000 {
                        // v0 timestamps are milliseconds; us tables store
                        // microseconds. Scale without silent time-travel;
                        // overflow rejects the whole batch.
                        raw.checked_mul(1_000).ok_or_else(|| {
                            module_err(format!(
                                "batch blob: entry {i}: timestamp {raw}ms overflows microseconds"
                            ))
                        })?
                    } else {
                        raw
                    }
                },
                level: levels[i],
                severity: severities[i].clone(),
                message,
                metadata,
                metadata_json,
            });
        }
        if r.remaining() != 0 {
            return Err(module_err(format!(
                "batch blob: {} trailing byte(s) (corrupt or wrong n_entries)",
                r.remaining()
            )));
        }
        self.shared
            .engine
            .record_ingest_wire_decode(decode_started.elapsed());
        let count = self.shared.engine.push_batch(entries).map_err(module_err)?;
        Ok(count as i64)
    }

    /// Hidden-column command insert ('schema' | 'flush' | 'optimize' |
    /// 'optimize:<max_entries>' | 'prune:<ts>').
    fn run_command(&self, cmd: &str) -> Result<i64> {
        if cmd == "schema" {
            let host = unsafe { Connection::from_handle(self.db) }?;
            // A reindex earlier in this session persists new keys, while
            // xConnect's hidden columns keep their old layout until reopen.
            let keys = shadow_meta::load_meta_text(
                &host,
                &self.database_name,
                &self.table_name,
                "index_keys",
            )
            .map_err(module_err)?
            .unwrap_or_else(|| self.index_keys.join(","));
            let keys = parse_index_keys_value(&self.table_name, &keys).map_err(module_err)?;
            schema::install_log_views(
                &host,
                &self.database_name,
                &self.table_name,
                &keys,
                self.native_per_second,
            )?;
        } else if cmd == "flush" {
            // Drain the buffer into one RAW block (+ terms). Durable as
            // soon as the enclosing SQLite transaction commits.
            self.shared.engine.flush().map_err(module_err)?;
        } else if cmd == "optimize" {
            // Unbounded manual maintenance: raw compression plus eligible
            // size-tiered compressed merges in one atomic swap.
            self.shared.engine.optimize().map_err(module_err)?;
        } else if let Some(value) = cmd.strip_prefix("optimize:") {
            let max_entries: usize = value.trim().parse().map_err(|_| {
                module_err(format!(
                    "optimize: expected 'optimize:<positive max entries>', got {cmd:?}"
                ))
            })?;
            self.shared
                .engine
                .optimize_budgeted(max_entries)
                .map_err(module_err)?;
        } else if let Some(keys) = cmd.strip_prefix("reindex:") {
            // Rewrite every block's postings against a new index_keys
            // allowlist and persist it. Postings are written at insert time,
            // so widening the allowlist without this makes pruning on a newly
            // indexed key skip every block written before the change — the
            // entries survive, but queries stop finding them.
            //
            // The engine switches to the new allowlist at once, so later
            // flushes from every session post the new keys (#215). The
            // connection's hidden columns stay those it declared at
            // xConnect; callers that need columns for the new keys
            // reconnect after this returns.
            let parsed = parse_index_keys_value(&self.table_name, keys.trim())
                .and_then(reject_reserved_index_keys)
                .map_err(|e| module_err(format!("reindex: {e}")))?;

            let host = unsafe { Connection::from_handle(self.db) }?;
            schema::install_log_views(
                &host,
                &self.database_name,
                &self.table_name,
                &parsed,
                self.native_per_second,
            )?;
            return self
                .shared
                .engine
                .reindex(&parsed)
                .map(|rewritten| rewritten as i64)
                .map_err(module_err);
        } else if let Some(ts_str) = cmd.strip_prefix("prune-after:") {
            // Repair: delete every entry newer than the cutoff, such as a
            // stray far-future row retention never expires (#260).
            let ts: i64 = ts_str.trim().parse().map_err(|_| {
                module_err(format!(
                    "prune-after: expected 'prune-after:<ts>', got {cmd:?}"
                ))
            })?;
            self.shared.engine.prune_after(ts).map_err(module_err)?;
        } else if let Some(ts_str) = cmd.strip_prefix("prune:") {
            // Retention: whole-block deletes by ts_max, term rows
            // removed in the same operation.
            let ts: i64 = ts_str
                .trim()
                .parse()
                .map_err(|_| module_err(format!("prune: expected 'prune:<ts>', got {cmd:?}")))?;
            self.shared.engine.prune(ts).map_err(module_err)?;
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
        } else if let Some(value) = cmd.strip_prefix("message_index:") {
            // Opt out of (or back into) the F6 trigram message index.
            // 'none' persists the choice and drops every tg: posting now;
            // 'trigram' persists the opt-in — postings for existing
            // blocks backfill via 'reindex:<keys>' after reconnect, and
            // new blocks index from the next connect on (a live
            // connection keeps the setting it loaded).
            match value.trim() {
                "none" => {
                    self.shared
                        .engine
                        .save_message_index_meta("none")
                        .map_err(module_err)?;
                    let removed = self
                        .shared
                        .engine
                        .purge_trigram_postings()
                        .map_err(module_err)?;
                    return Ok(removed as i64);
                }
                "trigram" => {
                    self.shared
                        .engine
                        .save_message_index_meta("trigram")
                        .map_err(module_err)?;
                }
                other => {
                    return Err(module_err(format!(
                        "message_index: expected 'none' or 'trigram', got {other:?}"
                    )));
                }
            }
        } else if let Some(value) = cmd.strip_prefix("retention:") {
            // Change the retention window on a live store — same value
            // grammar as the CREATE arg (<n>[s|m|h|d]). Persisted for
            // future connects and applied to this engine immediately;
            // enforcement happens at the next flush/optimize boundary.
            let native = table_args::parse_retention(value.trim(), self.native_per_second)
                .map_err(|e| module_err(format!("retention: {e}")))?;
            self.shared
                .engine
                .set_retention_persistent(native)
                .map_err(module_err)?;
        } else {
            return Err(module_err(format!(
                "unknown command {cmd:?}; supported: 'schema', 'flush', 'optimize', \
                 'optimize:<max_entries>', 'prune:<ts>', 'reindex:<keys>', \
                 'retention:<n[s|m|h|d]>', 'message_index:<none|trigram>', \
                 'auto_optimize:<off|n>'"
            )));
        }
        Ok(0)
    }
}

/// Refuse index keys whose postings would share another namespace: the
/// trigram index owns every `tg:` term, so a key `tg` had its postings
/// purged or read as trigram markers, and a key containing `:` can spell
/// another key's posting (`a:b` = `c` and `a` = `b:c`). Checked when keys
/// are chosen (create, reindex), not when a stored list is reloaded, so an
/// existing table still opens (#233).
fn reject_reserved_index_keys(keys: Vec<String>) -> std::result::Result<Vec<String>, String> {
    match keys.iter().find(|key| *key == "tg" || key.contains(':')) {
        Some(key) => Err(format!(
            "index key {key:?} is reserved: `tg` is the trigram index's namespace, \
             and a key may not contain ':'"
        )),
        None => Ok(keys),
    }
}

/// Parse `index_keys='a,b,c'` from the CREATE VIRTUAL TABLE args.
/// No args (or an empty list) is allowed: level + ts + message-scan
/// queries still work, there are just no metadata posting lists.
fn parse_index_keys_value(table: &str, value: &str) -> std::result::Result<Vec<String>, String> {
    let mut keys: Vec<String> = Vec::new();
    {
        for k in value.split(',') {
            let k = k.trim();
            if k.is_empty() {
                continue; // index_keys='' means "none"
            }
            // Each key becomes a declared column name: reject collisions
            // with the fixed columns and the hidden command column now,
            // with a message better than SQLite's "duplicate column".
            if [
                "ts",
                "level",
                "message",
                "metadata",
                "message_contains",
                "max_work_entries",
            ]
            .contains(&k)
                || k == table
            {
                return Err(format!(
                    "index key {k:?} collides with a built-in column name"
                ));
            }
            if !keys.iter().any(|e| e == k) {
                keys.push(k.to_owned());
            }
        }
    }
    if keys.len() > MAX_INDEX_KEYS {
        return Err(format!(
            "too many index keys ({}); the pushdown bitmask supports at most {MAX_INDEX_KEYS}",
            keys.len()
        ));
    }
    Ok(keys)
}

unsafe impl<'vtab> VTab<'vtab> for LogsTab {
    type Aux = Arc<LogQueryReportState>;
    type Cursor = LogsCursor<'vtab>;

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

    /// Pushdown: level equality, ts range, and equality on any of the
    /// index-key hidden columns (each becomes a posting-list term).
    ///
    /// idx_num bitmask: 1 = level eq, 2 = ts lower, 4 = ts upper,
    /// 8<<k = equality on index key k. argv slots are claimed in that
    /// canonical order so filter() decodes positions from the mask.
    ///
    /// `message LIKE '%...%'` remains a compatibility path: the vtab uses it
    /// for sound trigram block pruning and SQLite rechecks individual rows.
    /// `message_contains = ?` is the exact case-insensitive substring path;
    /// it filters inside the engine and can therefore participate in bounded
    /// ORDER BY ts LIMIT/OFFSET execution.
    ///
    /// `ORDER BY ts ASC|DESC LIMIT/OFFSET` is consumed only when every
    /// row-filtering constraint is exact in the engine. SQLite still rechecks
    /// those constraints and still applies LIMIT/OFFSET; xFilter returns the
    /// already ordered `LIMIT + OFFSET` prefix so that rechecking is harmless.
    /// Strict integer timestamp bounds are normalized to inclusive bounds.
    /// Compatibility message LIKE still requires SQLite's exact recheck.
    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        use IndexConstraintOp::*;

        // Pass 1 (immutable): find the first usable constraint of each
        // kind. Columns: 0 ts, 1 level, 2 message, 3 metadata, then
        // FIXED_COLS + k for index key k.
        let mut level_c: Option<usize> = None;
        let mut lo_c: Option<usize> = None;
        let mut hi_c: Option<usize> = None;
        let mut lo_strict = false;
        let mut ts_eq = false;
        let mut hi_strict = false;
        let mut like_c: Option<usize> = None;
        let mut contains_c: Option<usize> = None;
        // Every further message_contains constraint, and whether it is an
        // IN list; the cursor checks them itself (#230, #262).
        let mut extra_contains: Vec<(usize, bool)> = Vec::new();
        let mut work_limit_c: Option<usize> = None;
        let mut limit_c: Option<usize> = None;
        let mut offset_c: Option<usize> = None;
        let mut key_c: Vec<Option<usize>> = vec![None; self.index_keys.len()];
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
            // to SQLite (#229).
            let text_eq_column = c.operator() == SQLITE_INDEX_CONSTRAINT_EQ
                && (c.column() == 1
                    || (c.column() as usize >= FIXED_COLS
                        && (c.column() as usize) < FIXED_COLS + self.index_keys.len()));
            if text_eq_column
                && !info
                    .collation(i)
                    .map_or(true, |collation| collation.eq_ignore_ascii_case("BINARY"))
            {
                bounded_safe = false;
                continue;
            }
            let contains_column = FIXED_COLS + self.index_keys.len();
            if c.column() as usize == contains_column && c.operator() == SQLITE_INDEX_CONSTRAINT_EQ
            {
                // An IN list is consumed in one xFilter call: run once per
                // value, a row containing two needles came back twice.
                let is_in = crate::vtab_in::consume_in_list(info, i);
                if contains_c.is_none() && !is_in {
                    contains_c = Some(i);
                } else {
                    extra_contains.push((i, is_in));
                    bounded_safe = false;
                }
                continue;
            }
            match (c.column(), c.operator()) {
                (_, SQLITE_INDEX_CONSTRAINT_LIMIT) if limit_c.is_none() => limit_c = Some(i),
                (_, SQLITE_INDEX_CONSTRAINT_OFFSET) if offset_c.is_none() => offset_c = Some(i),
                (1, SQLITE_INDEX_CONSTRAINT_EQ) if level_c.is_none() => level_c = Some(i),
                // F6: message LIKE — claimed for trigram PRUNING only.
                // omit is never set, so SQLite still rechecks the LIKE
                // row-exactly (and ESCAPE'd LIKEs never reach vtabs).
                (2, SQLITE_INDEX_CONSTRAINT_LIKE) if like_c.is_none() => {
                    like_c = Some(i);
                    bounded_safe = false;
                }
                (col, SQLITE_INDEX_CONSTRAINT_EQ)
                    if col as usize == FIXED_COLS + self.index_keys.len() + 1
                        && work_limit_c.is_none() =>
                {
                    work_limit_c = Some(i);
                }
                (0, SQLITE_INDEX_CONSTRAINT_EQ) if lo_c.is_none() && hi_c.is_none() => {
                    lo_c = Some(i);
                    ts_eq = true;
                }
                (0, SQLITE_INDEX_CONSTRAINT_GE) if lo_c.is_none() => lo_c = Some(i),
                (0, SQLITE_INDEX_CONSTRAINT_LE) if hi_c.is_none() => hi_c = Some(i),
                (0, SQLITE_INDEX_CONSTRAINT_GT) if lo_c.is_none() => {
                    lo_c = Some(i);
                    lo_strict = true;
                }
                (0, SQLITE_INDEX_CONSTRAINT_LT) if hi_c.is_none() => {
                    hi_c = Some(i);
                    hi_strict = true;
                }
                (col, SQLITE_INDEX_CONSTRAINT_EQ) => {
                    let col = col as usize;
                    if col >= FIXED_COLS && col < FIXED_COLS + self.index_keys.len() {
                        let k = col - FIXED_COLS;
                        if key_c[k].is_none() {
                            key_c[k] = Some(i);
                        } else {
                            bounded_safe = false;
                        }
                    } else {
                        bounded_safe = false;
                    }
                }
                _ => bounded_safe = false,
            }
        }

        let bounded_order = if bounded_safe && limit_c.is_some() && info.num_of_order_by() == 1 {
            let mut order_bys = info.order_bys();
            order_bys.next().and_then(|order_by| {
                (order_by.column() == 0).then_some(if order_by.is_order_by_desc() {
                    LogQueryOrder::Desc
                } else {
                    LogQueryOrder::Asc
                })
            })
        } else {
            None
        };

        // Pass 2 (mutable): claim argv slots in canonical order.
        let mut mask: c_int = 0;
        let mut slot: c_int = 1;
        let mut claim = |info: &mut IndexInfo, c: Option<usize>, bit: c_int| {
            if let Some(i) = c {
                info.constraint_usage(i).set_argv_index(slot);
                slot += 1;
                mask |= bit;
            }
        };
        claim(info, level_c, BIT_LEVEL);
        if let Some(i) = level_c {
            // The engine answers level equality exactly, aliases included
            // (`'warn'` is `warning`, as in the TVFs and LogsQL). SQLite's
            // recheck would compare the stored `'warning'` with `'warn'`
            // and drop every row (#243). Every other value, after TEXT
            // affinity, can only match nothing, which the engine also says.
            info.constraint_usage(i).set_omit(true);
        }
        claim(info, lo_c, BIT_TS_LO);
        claim(info, hi_c, BIT_TS_HI);
        claim(info, like_c, BIT_MSG_LIKE);
        for (k, c) in key_c.iter().enumerate() {
            claim(info, *c, 1 << (FIRST_KEY_BIT_SHIFT + k));
        }
        claim(info, contains_c, BIT_MSG_CONTAINS);
        if bounded_order.is_some() {
            claim(info, limit_c, 0);
            claim(info, offset_c, 0);
        }
        claim(info, work_limit_c, 0);
        let mut contains_plan = String::new();
        for &(i, is_in) in &extra_contains {
            claim(info, Some(i), 0);
            info.constraint_usage(i).set_omit(true);
            contains_plan.push(if is_in { 'i' } else { 'e' });
        }

        info.set_idx_num(mask);
        let bounded_plan = bounded_order.map(|order| match (order, offset_c.is_some()) {
            (LogQueryOrder::Asc, false) => PLAN_BOUNDED_TS_ASC,
            (LogQueryOrder::Asc, true) => PLAN_BOUNDED_TS_ASC_OFFSET,
            (LogQueryOrder::Desc, false) => PLAN_BOUNDED_TS_DESC,
            (LogQueryOrder::Desc, true) => PLAN_BOUNDED_TS_DESC_OFFSET,
        });
        let mut plan = bounded_plan.unwrap_or("").to_owned();
        if bounded_plan.is_some() {
            info.set_order_by_consumed(bounded_order.is_some());
            info.set_estimated_rows(100);
        }
        if work_limit_c.is_some() {
            plan.push_str(if plan.is_empty() {
                PLAN_WORK_LIMIT
            } else {
                PLAN_WORK_LIMIT_SUFFIX
            });
        }
        if lo_strict {
            plan.push_str(PLAN_TS_GT_SUFFIX);
        }
        if hi_strict {
            plan.push_str(PLAN_TS_LT_SUFFIX);
        }
        if ts_eq {
            plan.push_str(PLAN_TS_EQ_SUFFIX);
        }
        if info.num_of_order_by() != 0 {
            plan.push_str(PLAN_ORDERED_SUFFIX);
        }
        let columns = info.col_used();
        let key_mask = ((1_u64 << self.index_keys.len()) - 1) << FIXED_COLS;
        if !contains_plan.is_empty() {
            plan.push_str(PLAN_CONTAINS_PREFIX);
            plan.push_str(&contains_plan);
        }
        // The message_contains column is a predicate on the message: when
        // a statement uses it, the message is part of what the statement
        // observes, for the cursor's extra needles and for its rowid.
        let contains_bit = 1_u64 << (FIXED_COLS + self.index_keys.len()).min(63);
        let projection = LogProjection {
            message: columns & (1 << 2) != 0 || columns & contains_bit != 0,
            metadata: columns & (1 << 3) != 0,
            metadata_pairs: columns & key_mask != 0,
            severity: columns & (1 << 1) != 0,
        };
        plan.push_str(&format!("+projection={}", projection.bits()));
        if !plan.is_empty() {
            info.set_idx_str(&plan);
        }
        // Any pushed constraint prunes blocks via terms or ts range; a
        // bare scan decompresses everything. Steer the planner.
        info.set_estimated_cost(if mask != 0 { 1e3 } else { 1e6 });
        Ok(true)
    }

    fn open(&'vtab mut self) -> Result<Self::Cursor> {
        Ok(LogsCursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            shared: Arc::clone(&self.shared),
            schema_watch: std::rc::Rc::clone(&self.schema_watch),
            db: self.db,
            connection: self.connection,
            table_name: self.table_name.clone(),
            database_name: self.database_name.clone(),
            index_keys: self.index_keys.clone(),
            query_reports: Arc::clone(&self.query_reports),
            rows: Vec::new(),
            stream: None,
            current: None,
            pos: 0,
            message_contains: None,
            extra_contains: Vec::new(),
            max_work_entries: None,
            projection: LogProjection::ALL,
            rowid_seen: Default::default(),
            rowid_current: Default::default(),
            phantom: PhantomData,
        })
    }
}

/// Defensive gate release on teardown — see metrics_vtab.rs.
impl Drop for LogsTab {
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
        self.query_reports
            .clear(&self.database_name, &self.table_name);
    }
}

impl CreateVTab<'_> for LogsTab {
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
        schema::drop_objects(&host, &self.database_name, &self.table_name)
            .map_err(|error| module_err(format!("remove observability schema: {error}")))?;
        host.execute_batch(&shadow_block_store::drop_ddl(
            &self.database_name,
            &self.table_name,
        ))
    }
}

impl UpdateVTab<'_> for LogsTab {
    /// INSERT. argv: [0] NULL, [1] requested rowid, then declared
    /// columns from index 2: 2=ts, 3=level, 4=message, 5=metadata,
    /// 6..6+K = index keys, 6+K = message_contains query input,
    /// 7+K = max_work_entries query input, 8+K = hidden command column.
    fn insert(&mut self, args: &Inserts<'_>) -> Result<i64> {
        // Connection routing + writer gate, as in metrics_vtab.rs
        // (gate is normally taken by begin(); this is the defensive
        // re-check). Matters even more here: push() AUTO-FLUSHES at
        // the threshold, so an insert can write real block rows.
        let _bind = DbGuard::bind(self.db);
        self.acquire_write_gate()?;

        let cmd_idx = 2 + FIXED_COLS + self.index_keys.len() + 2;
        // Command idiom, dispatched by TYPE like metrics: TEXT command,
        // BLOB reserved for a future Tier 2 batch format, NULL = data.
        match args.iter().nth(cmd_idx) {
            Some(ValueRef::Null) | None => {} // plain data row
            Some(ValueRef::Blob(blob)) => {
                // Versioned public batches. Unknown revisions fail loudly.
                return match blob.first() {
                    Some(0x01 | 0x02) => self.ingest_batch(blob),
                    Some(b @ (0x00 | 0x03..=0x08)) => Err(module_err(format!(
                        "unknown batch version 0x{b:02x} (this build speaks v0 = 0x01 and v1 = 0x02)"
                    ))),
                    Some(b) => Err(module_err(format!(
                        "unknown blob format (first byte 0x{b:02x}; logs batches start with 0x01/0x02)"
                    ))),
                    None => Err(module_err("empty blob".into())),
                };
            }
            Some(_) => {
                let cmd: String = args.get(cmd_idx)?;
                return self.run_command(&cmd);
            }
        }

        // SQLite does not apply a declared column's affinity to a virtual
        // table's xUpdate values, so mirror it: INTEGER for ts ('103' and
        // 104.0 are 103 and 104), TEXT for the text columns (#242).
        let ts = match args.get::<rusqlite::types::Value>(2)? {
            rusqlite::types::Value::Null => None,
            value => Some(crate::sql_value::integer_affinity(value).ok_or_else(|| {
                module_err("ts must be an integer (or integral text/real)".into())
            })?),
        };
        let Some(ts) = ts else {
            return Err(module_err("ts is required (INTEGER)".into()));
        };
        let text_arg = |index: usize, column: &str| -> Result<Option<String>> {
            match crate::sql_value::text_affinity(args.get::<rusqlite::types::Value>(index)?) {
                crate::sql_value::TextArg::Null => Ok(None),
                crate::sql_value::TextArg::Text(text) => Ok(Some(text)),
                crate::sql_value::TextArg::Other => {
                    Err(module_err(format!("{column} must be TEXT or INTEGER")))
                }
            }
        };
        let level_txt: Option<String> = text_arg(3, "level")?;
        let Some(level_txt) = level_txt else {
            return Err(module_err(
                "level is required (TEXT product severity)".into(),
            ));
        };
        let severity = canonical_severity(&level_txt)
            .map_err(module_err)?
            .to_owned();
        let level = level_from_name(&severity).map_err(module_err)?;
        let message: Option<String> = text_arg(4, "message")?;
        let Some(message) = message else {
            return Err(module_err("message is required (TEXT)".into()));
        };

        // Rich metadata is retained as canonical typed JSON. Scalar/nested
        // values also derive stable string projections for equality indexes.
        // Parsed ONCE: the map below is the single source for overrides,
        // canonical encoding, and the flatness check.
        let metadata_json: Option<String> = args.get(5)?;
        let (mut sorted, mut metadata): (
            std::collections::BTreeMap<String, serde_json::Value>,
            Vec<(String, String)>,
        ) = match metadata_json {
            Some(txt) => parse_metadata(&txt).map_err(module_err)?,
            None => (std::collections::BTreeMap::new(), Vec::new()),
        };

        // Index-key hidden columns as INSERT shorthand: a non-NULL
        // value is merged into the metadata pairs (overriding a same-key
        // pair from the JSON — the more specific binding wins).
        for (k, key_name) in self.index_keys.iter().enumerate() {
            if let Some(v) = text_arg(6 + k, key_name)? {
                sorted.insert(key_name.clone(), serde_json::Value::String(v.clone()));
                metadata.retain(|(mk, _)| mk != key_name);
                metadata.push((key_name.clone(), v));
            }
        }
        let canonical_json = serde_json::to_string(&sorted)
            .map_err(|error| module_err(format!("encode metadata JSON: {error}")))?;

        // push() canonicalizes (sorts) metadata, validates, and
        // auto-flushes at the threshold.
        let rich = severity != timeless_core::level_name(level)
            || !sorted.values().all(serde_json::Value::is_string);
        self.shared
            .engine
            .push(LogEntry {
                ts,
                level,
                severity: rich.then_some(severity),
                message,
                metadata,
                metadata_json: rich.then_some(canonical_json),
            })
            .map_err(module_err)?;

        // Synthetic rowid, same as metrics: entries live in blocks, not
        // addressable rows.
        self.rowid_counter += 1;
        Ok(self.rowid_counter)
    }

    fn delete(&mut self, _arg: ValueRef<'_>) -> Result<()> {
        Err(module_err(
            "timeless_logs is append-only; DELETE is not supported \
             (use INSERT INTO t(t) VALUES('prune:<ts>') for retention)"
                .into(),
        ))
    }

    fn update(&mut self, _args: &Updates<'_>) -> Result<()> {
        Err(module_err(
            "timeless_logs is append-only; UPDATE is not supported".into(),
        ))
    }
}

/// Real transaction semantics (PLAN.md R5 — FIXED), same shape as
/// metrics_vtab.rs (read the full comment there): xBegin activates the
/// BlockEngine's journal (cheap on purpose — SQLite brackets every
/// autocommit write statement with xBegin/xCommit, verified
/// empirically), xCommit drops it, xRollback undoes engine memory to
/// mirror the host rollback of `_blocks`/`_terms`.
///
/// This matters MORE here than for metrics: push() AUTO-FLUSHES at the
/// threshold, so a big INSERT inside a transaction writes real block
/// rows mid-txn. On ROLLBACK those rows vanish — the journal removes
/// their index entries (no dangling locs) and returns any pre-txn
/// buffered entries the flush drained back to the buffer. All commands
/// ('flush', 'optimize', 'optimize:<entries>', 'prune:<ts>') are journaled and roll back
/// fully. vtab_tx.rs supplies the savepoint callbacks missing from
/// rusqlite so failed statements and explicit ROLLBACK TO are covered.
/// R4 ADDITION — writer gate brackets the journal exactly as in
/// metrics_vtab.rs (read the comment there): acquire before
/// txn_begin, holder-only commit/rollback, release after.
impl TransactionVTab<'_> for LogsTab {
    fn begin(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        self.acquire_write_gate()?;
        self.shared.engine.txn_begin();
        // The statement's transaction has verified the schema (#270).
        self.schema_watch.note_verified();
        Ok(())
    }

    // No xSync: unlike MetricsTab, the block engine has no
    // catalog-generation publication protocol to capture/publish here —
    // commit goes straight to the engine. If cross-connection catalog
    // visibility ever needs the metrics-style token optimization, it
    // belongs here; see issue #44.
    fn commit(&mut self) -> Result<()> {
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

impl SavepointVTab for LogsTab {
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
pub struct LogsCursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    shared: Arc<SharedEngine<BlockEngine>>,
    schema_watch: std::rc::Rc<crate::close_flush::SchemaWatch>,
    /// The connection driving this scan (bound in filter()).
    db: *mut ffi::sqlite3,
    connection: shared::ConnectionIdentity,
    table_name: String,
    database_name: String,
    index_keys: Vec<String>,
    query_reports: Arc<LogQueryReportState>,
    rows: Vec<LogEntry>,
    stream: Option<LogQueryStream>,
    current: Option<LogEntry>,
    pos: usize,
    /// Bound value of the public exact-search hidden column. Returning it from
    /// column() lets SQLite safely recheck `message_contains = ?`.
    message_contains: Option<String>,
    /// Further `message_contains` constraints, all required: each is a set
    /// of needles of which a row's message must contain one (#230).
    extra_contains: Vec<Vec<String>>,
    max_work_entries: Option<usize>,
    /// The fields this statement observes, which its rowid hashes.
    projection: LogProjection,
    /// Rowid occurrences per row hash in this scan, and the current row's
    /// rowid once computed (see `rowid`).
    rowid_seen: std::cell::RefCell<std::collections::HashMap<u64, u64>>,
    rowid_current: std::cell::Cell<Option<i64>>,
    phantom: PhantomData<&'vtab LogsTab>,
}

impl LogsCursor<'_> {
    fn finish_stream(&mut self, successful: bool) {
        if let Some(mut stream) = self.stream.take() {
            let _bind = DbGuard::bind(self.db);
            let report = self.shared.engine.finish_query_stream(&mut stream);
            if let (true, Ok(report)) = (successful, report) {
                self.query_reports
                    .publish(&self.database_name, &self.table_name, report);
            } else {
                self.query_reports
                    .clear(&self.database_name, &self.table_name);
            }
        }
    }

    fn extra_contains_match(&self, row: &LogEntry) -> bool {
        self.extra_contains.iter().all(|needles| {
            needles
                .iter()
                .any(|needle| message_contains_ci(&row.message, needle))
        })
    }

    fn advance_stream(&mut self) -> Result<()> {
        // `next` only advances a live stream; a missing stream means the
        // scan already ended, so there is simply no current row.
        let Some(stream) = self.stream.as_mut() else {
            self.current = None;
            return Ok(());
        };
        let mut result = self.shared.engine.query_stream_next(stream);
        while let Ok(Some(row)) = &result {
            if self.extra_contains_match(row) {
                break;
            }
            let stream = self.stream.as_mut().expect("live stream");
            result = self.shared.engine.query_stream_next(stream);
        }
        match result {
            Ok(row) => {
                self.current = row;
                if self.current.is_none() {
                    self.finish_stream(true);
                }
                Ok(())
            }
            Err(error) => {
                self.current = None;
                self.finish_stream(false);
                Err(module_err(error))
            }
        }
    }
}

impl Drop for LogsCursor<'_> {
    fn drop(&mut self) {
        // SQLite may stop an unordered stream at LIMIT before xNext sees EOF.
        self.finish_stream(true);
    }
}

unsafe impl VTabCursor for LogsCursor<'_> {
    /// Decode the pushed constraints per the best_index bitmask, run
    /// one engine query (sequential block reads — no rayon anywhere on
    /// this path). Ordered scans retain their canonical row order; unordered
    /// scans prime a projection-aware stream over an owned snapshot.
    fn filter(&mut self, idx_num: c_int, idx_str: Option<&str>, args: &Filters<'_>) -> Result<()> {
        // The scan's transaction has verified the schema (#270).
        self.schema_watch.note_verified();
        let started = Instant::now();
        self.finish_stream(true);
        self.rows.clear();
        self.current = None;
        self.pos = 0;
        self.rowid_seen.get_mut().clear();
        self.rowid_current.set(None);
        let (idx_str, projection) = match idx_str.and_then(|plan| plan.rsplit_once("+projection="))
        {
            Some((plan, bits)) => (
                Some(plan),
                LogProjection::from_bits(
                    bits.parse::<u8>()
                        .map_err(|_| module_err("invalid log projection plan".into()))?,
                ),
            ),
            None => (idx_str, LogProjection::ALL),
        };
        self.projection = projection;
        let (idx_str, contains_plan) =
            match idx_str.and_then(|plan| plan.rsplit_once(PLAN_CONTAINS_PREFIX)) {
                Some((plan, kinds)) => (Some(plan), kinds),
                None => (idx_str, ""),
            };
        let (idx_str, ordered) =
            match idx_str.and_then(|plan| plan.strip_suffix(PLAN_ORDERED_SUFFIX)) {
                Some(plan) => (Some(plan), true),
                None => (idx_str, false),
            };
        let (idx_str, ts_eq) = match idx_str.and_then(|plan| plan.strip_suffix(PLAN_TS_EQ_SUFFIX)) {
            Some(plan) => (Some(plan), true),
            None => (idx_str, false),
        };
        let (idx_str, hi_strict) =
            match idx_str.and_then(|plan| plan.strip_suffix(PLAN_TS_LT_SUFFIX)) {
                Some(plan) => (Some(plan), true),
                None => (idx_str, false),
            };
        let (idx_str, lo_strict) =
            match idx_str.and_then(|plan| plan.strip_suffix(PLAN_TS_GT_SUFFIX)) {
                Some(plan) => (Some(plan), true),
                None => (idx_str, false),
            };
        // A failed or cancelled scan must never leave a prior successful
        // statement's report observable.
        self.query_reports
            .clear(&self.database_name, &self.table_name);
        // Route block reads to the connection running this SELECT.
        let _bind = DbGuard::bind(self.db);
        // argv slots were claimed in canonical order (level, ts lo,
        // ts hi, index keys), so the mask alone tells us which
        // positional arg is which. Exact message_contains follows all dynamic
        // index keys, then bounded LIMIT/OFFSET arguments follow it.
        let mut arg = 0usize;
        let mut next = || {
            let i = arg;
            arg += 1;
            i
        };

        // Level: pushed as TEXT. An unknown level name (or NULL) can
        // match nothing — empty result, not an error (WHERE level='oops'
        // is a valid query that happens to select zero rows).
        let mut impossible = false;
        let (level, severity): (Option<u8>, Option<String>) = if idx_num & BIT_LEVEL != 0 {
            // A non-text value never equals a TEXT level (#242).
            let v = match crate::sql_value::text_affinity(
                args.get::<rusqlite::types::Value>(next())?,
            ) {
                crate::sql_value::TextArg::Text(text) => Some(text),
                _ => None,
            };
            match v.as_deref().map(canonical_severity) {
                Some(Ok(severity)) => (
                    Some(level_from_name(severity).map_err(module_err)?),
                    Some(severity.to_owned()),
                ),
                _ => {
                    impossible = true;
                    (None, None)
                }
            }
        } else {
            (None, None)
        };
        // xFilter receives dynamic SQLite values. Integer and REAL bounds
        // become inclusive integer bounds (`ts >= 39990.5` is `ts >= 39991`:
        // SQLite compares an INTEGER with a REAL numerically, #248). Other
        // types keep an ordered, unbounded scan for SQLite's recheck, which
        // runs on every bound either way.
        let mut exact_ts = true;
        let mut timestamp_bound = |bit: c_int, strict: bool, lower: bool| -> Result<i64> {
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
                    match real_timestamp_bound(value, strict, lower) {
                        RealBound::At(bound) => Ok(bound),
                        RealBound::Unbounded => Ok(unbounded),
                        RealBound::Empty => {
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
                    exact_ts = false;
                    Ok(unbounded)
                }
            }
        };
        let ts_min = timestamp_bound(BIT_TS_LO, lo_strict, true)?;
        let ts_max = if ts_eq {
            // The one argument is the equality: an integral value bounds
            // both sides, anything else matches no INTEGER timestamp.
            if exact_ts && ts_min != i64::MIN {
                ts_min
            } else {
                i64::MAX
            }
        } else {
            timestamp_bound(BIT_TS_HI, hi_strict, false)?
        };
        impossible |= ts_min > ts_max;
        // F6: the LIKE pattern, for trigram block pruning only (SQLite
        // rechecks rows — omit was never set). NULL pattern: LIKE NULL
        // matches nothing, but leave that to SQLite's recheck.
        // Trigram pruning assumes SQLite's built-in LIKE: ASCII case
        // folding, `%` and `_`. A non-ASCII pattern, or a connection whose
        // like() was replaced (ICU folds `É` to `é`), prunes nothing (#250).
        let message_like_prune: Option<String> = if idx_num & BIT_MSG_LIKE != 0 {
            match args.get::<rusqlite::types::Value>(next())? {
                rusqlite::types::Value::Text(pattern)
                    if pattern.is_ascii() && builtin_like(self.db) =>
                {
                    Some(pattern)
                }
                _ => None,
            }
        } else {
            None
        };
        let mut metadata_eq: Vec<(String, String)> = Vec::new();
        for (k, key_name) in self.index_keys.iter().enumerate() {
            if idx_num & (1 << (FIRST_KEY_BIT_SHIFT + k)) != 0 {
                // TEXT affinity (#242): `status = 200` pushes '200'. A
                // REAL or BLOB is left to SQLite's recheck, unpushed.
                match crate::sql_value::text_affinity(args.get::<rusqlite::types::Value>(next())?) {
                    crate::sql_value::TextArg::Text(v) => metadata_eq.push((key_name.clone(), v)),
                    crate::sql_value::TextArg::Null => impossible = true, // key = NULL matches nothing
                    crate::sql_value::TextArg::Other => {}
                }
            }
        }
        let message_contains: Option<String> = if idx_num & BIT_MSG_CONTAINS != 0 {
            let value: Option<String> = args.get(next())?;
            if value.is_none() {
                impossible = true;
            }
            value
        } else {
            None
        };
        self.message_contains = message_contains.clone();

        let (bounded_idx_str, has_work_limit) = match idx_str {
            Some(PLAN_WORK_LIMIT) => (None, true),
            Some(plan) if plan.ends_with(PLAN_WORK_LIMIT_SUFFIX) => (
                Some(&plan[..plan.len() - PLAN_WORK_LIMIT_SUFFIX.len()]),
                true,
            ),
            plan => (plan, false),
        };
        let bounded_order = match bounded_idx_str {
            Some(PLAN_BOUNDED_TS_ASC) => Some((LogQueryOrder::Asc, false)),
            Some(PLAN_BOUNDED_TS_ASC_OFFSET) => Some((LogQueryOrder::Asc, true)),
            Some(PLAN_BOUNDED_TS_DESC) => Some((LogQueryOrder::Desc, false)),
            Some(PLAN_BOUNDED_TS_DESC_OFFSET) => Some((LogQueryOrder::Desc, true)),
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
                (Some(limit), Some(offset)) if limit > 0 => {
                    let offset = offset.max(0);
                    limit
                        .checked_add(offset)
                        .and_then(|n| usize::try_from(n).ok())
                }
                // LIMIT -1 means unbounded. NULL/non-integral values are
                // rejected by SQLite's own LIMIT bytecode after xFilter.
                _ => None,
            };
            Some((order, capacity.filter(|_| exact_ts)))
        } else {
            None
        };
        let max_work_entries = if has_work_limit {
            let value: Option<i64> = args.get(next())?;
            let value = value.ok_or_else(|| {
                module_err("max_work_entries must not be NULL and must be positive".into())
            })?;
            if value <= 0 {
                return Err(module_err("max_work_entries must be positive".into()));
            }
            Some(usize::try_from(value).map_err(|_| {
                module_err(format!(
                    "max_work_entries {value} exceeds this platform's usize"
                ))
            })?)
        } else {
            None
        };
        self.max_work_entries = max_work_entries;
        self.extra_contains.clear();
        for kind in contains_plan.chars() {
            let index = next();
            let needles: Vec<String> = if kind == 'i' {
                crate::vtab_in::in_list_texts(args, index).map_err(module_err)?
            } else {
                args.get::<Option<String>>(index)?.into_iter().collect()
            };
            // NULL, or an IN list of NULLs, matches nothing.
            impossible |= needles.is_empty();
            self.extra_contains.push(needles);
        }

        let (entries, mut report) = if impossible {
            (Vec::new(), LogQueryExecutionReport::default())
        } else {
            let read = self
                .shared
                .write_gate
                .acquire_read(self.connection, &self.table_name)
                .map_err(shared::busy_err)?;
            let query = LogQuery {
                ts_min,
                ts_max,
                level,
                severity,
                metadata_eq,
                message_contains,
                message_like_prune,
            };
            // Preserve canonical timestamp ties for all ordered scans,
            // including LIKE/other predicates SQLite must recheck itself.
            // Without a LIMIT to bound them, ordered rows stream through the
            // engine's time-ordered merge instead of being collected first;
            // SQLite's sorter (stable) keeps their order on ties (#235).
            let unbounded_order = match bounded {
                None if ordered => Some(LogQueryOrder::Asc),
                Some((order, None)) => Some(order),
                _ => None,
            };
            if let Some(order) = unbounded_order {
                self.stream = Some(
                    self.shared
                        .engine
                        .query_ordered_stream_after_snapshot(
                            &query,
                            order,
                            max_work_entries,
                            move || drop(read),
                        )
                        .map_err(module_err)?,
                );
                return self.advance_stream();
            }
            if bounded.is_none() && !ordered {
                self.stream = Some(
                    self.shared
                        .engine
                        .query_stream_after_snapshot(
                            &query,
                            projection,
                            max_work_entries,
                            move || drop(read),
                        )
                        .map_err(module_err)?,
                );
                return self.advance_stream();
            }
            let (order, capacity) = bounded.unwrap_or((LogQueryOrder::Asc, None));
            self.shared
                .engine
                .query_ordered_with_work_limit_report_after_snapshot(
                    &query,
                    order,
                    capacity,
                    max_work_entries,
                    move || drop(read),
                )
                .map_err(module_err)?
        };

        self.rows = entries;
        if !self.extra_contains.is_empty() {
            let rows = std::mem::take(&mut self.rows);
            self.rows = rows
                .into_iter()
                .filter(|row| self.extra_contains_match(row))
                .collect();
        }
        report.query_total_ns = elapsed_ns(started);
        report.returned_entries = self.rows.len() as u64;
        self.query_reports
            .publish(&self.database_name, &self.table_name, report);
        self.pos = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        self.pos += 1;
        self.rowid_current.set(None);
        if self.stream.is_some() {
            self.advance_stream()?;
        }
        Ok(())
    }

    fn eof(&self) -> bool {
        self.current.is_none() && self.pos >= self.rows.len()
    }

    fn column(&self, ctx: &mut Context, i: c_int) -> Result<()> {
        // `eof` guards the position, but a desync must be a SQL error,
        // never a Rust panic across the FFI boundary.
        let row = match self.current.as_ref() {
            Some(row) => row,
            None => self
                .rows
                .get(self.pos)
                .ok_or_else(|| module_err("logs cursor has no current row".into()))?,
        };
        let i = i as usize;
        match i {
            0 => ctx.set_result(&row.ts),
            1 => ctx.set_result(&row.severity_name()),
            2 => ctx.set_result(&row.message),
            3 => match &row.metadata_json {
                Some(json) => ctx.set_result(json),
                None => ctx.set_result(&pairs_to_json(&row.metadata)),
            },
            _ if i >= FIXED_COLS && i < FIXED_COLS + self.index_keys.len() => {
                // Index-key hidden column: surface the value from the
                // entry's metadata so SELECT service works. NULL when
                // the entry has no such key.
                match row.meta_value(&self.index_keys[i - FIXED_COLS]) {
                    Some(v) => ctx.set_result(&v),
                    None => ctx.set_result(&Null),
                }
            }
            _ if i == FIXED_COLS + self.index_keys.len() => match &self.message_contains {
                Some(value) => ctx.set_result(value),
                None => ctx.set_result(&Null),
            },
            _ if i == FIXED_COLS + self.index_keys.len() + 1 => match self.max_work_entries {
                Some(value) => ctx.set_result(&(value as i64)),
                None => ctx.set_result(&Null),
            },
            // The hidden command column reads as NULL.
            _ => ctx.set_result(&Null),
        }
    }

    /// A row's identity, stable across the scans of one statement. SQLite
    /// unions the branches of a MULTI-INDEX OR plan by rowid: the scan
    /// position used before made distinct rows from two branches collide
    /// (one dropped) and the same row differ (returned twice). Rows carry
    /// no identity of their own, so the rowid hashes every field the
    /// statement observes, numbered by occurrence for rows that hash alike:
    /// such rows are indistinguishable to the statement, so any one of
    /// them stands for another (#230).
    fn rowid(&self) -> Result<i64> {
        use std::hash::{Hash, Hasher};
        if let Some(rowid) = self.rowid_current.get() {
            return Ok(rowid);
        }
        let row = match self.current.as_ref() {
            Some(row) => row,
            None => self
                .rows
                .get(self.pos)
                .ok_or_else(|| module_err("logs cursor has no current row".into()))?,
        };
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        row.ts.hash(&mut hasher);
        if self.projection.severity {
            row.severity_name().hash(&mut hasher);
        }
        if self.projection.message {
            row.message.hash(&mut hasher);
        }
        if self.projection.metadata || self.projection.metadata_pairs {
            match &row.metadata_json {
                Some(json) => json.hash(&mut hasher),
                None => row.metadata.hash(&mut hasher),
            }
        }
        let hash = hasher.finish();
        let occurrence = {
            let mut seen = self.rowid_seen.borrow_mut();
            let count = seen.entry(hash).or_insert(0);
            *count += 1;
            *count - 1
        };
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (hash, occurrence).hash(&mut hasher);
        let rowid = hasher.finish() as i64;
        self.rowid_current.set(Some(rowid));
        Ok(rowid)
    }
}

#[cfg(all(test, feature = "embedded"))]
mod schema_tests {
    use super::*;

    fn inventory_names(db: &Connection) -> Vec<(String, String, i64)> {
        let mut stmt = db
            .prepare(
                "SELECT object_name, object_kind, schema_version \
                 FROM timeless_schema_inventory ORDER BY object_name",
            )
            .unwrap();
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn register_logs(db: &Connection) {
        crate::logs_vtab::register(
            db,
            Arc::new(crate::query_report::LogQueryReportState::default()),
        )
        .unwrap();
    }

    #[test]
    fn schema_installs_entries_services_and_fields() {
        // Phase 4 (#23 MVP): normalized entries plus discovery over
        // declared keys, inventoried exactly. Typed metadata must
        // survive the view verbatim (number stays number).
        let db = Connection::open_in_memory().unwrap();
        register_logs(&db);
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs(index_keys='service,host');",
        )
        .unwrap();
        assert_eq!(
            inventory_names(&db),
            vec![
                ("timeless_logs_entries".to_string(), "view".to_string(), 1),
                ("timeless_logs_fields".to_string(), "view".to_string(), 1),
                ("timeless_logs_services".to_string(), "view".to_string(), 1),
            ]
        );
        db.execute_batch(
            r#"INSERT INTO logs(ts, level, message, metadata) VALUES
             (1753000000123, 'error', 'payment declined',
              '{"service":"payments","retryable":false,"attempt":2}');"#,
        )
        .unwrap();
        db.execute("INSERT INTO logs(logs) VALUES ('flush');", [])
            .unwrap();

        let (ts, ts_time, level, message): (i64, String, String, String) = db
            .query_row(
                "SELECT ts, ts_time, level, message FROM timeless_logs_entries;",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            (ts, level, message.as_str()),
            (1753000000123, "error".to_string(), "payment declined")
        );
        assert!(
            ts_time.starts_with("2025-") && ts_time.ends_with(".123Z"),
            "{ts_time}"
        );
        // Typed fidelity through the view: number/boolean are JSON
        // values, not strings.
        let attempt: i64 = db
            .query_row(
                "SELECT json_extract(metadata, '$.attempt') FROM timeless_logs_entries;",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(attempt, 2);
        let retryable: i64 = db
            .query_row(
                "SELECT json_extract(metadata, '$.retryable') FROM timeless_logs_entries;",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retryable, 0);

        let services: Vec<String> = db
            .prepare("SELECT service FROM timeless_logs_services;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(services, vec!["payments".to_string()]);

        let fields: Vec<String> = db
            .prepare("SELECT field FROM timeless_logs_fields;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(fields, vec!["service".to_string(), "host".to_string()]);
    }

    #[test]
    fn schema_without_keys_installs_entries_only() {
        // Partial install: no declared keys means no services or fields
        // views — inventoried exactly, not as empty views.
        let db = Connection::open_in_memory().unwrap();
        register_logs(&db);
        db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs;")
            .unwrap();
        assert_eq!(
            inventory_names(&db),
            vec![("timeless_logs_entries".to_string(), "view".to_string(), 1)]
        );
    }

    #[test]
    fn schema_microsecond_unit_bakes_into_entries_view() {
        let db = Connection::open_in_memory().unwrap();
        register_logs(&db);
        db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs(timestamp_unit='us');")
            .unwrap();
        db.execute_batch(
            "INSERT INTO logs(ts, level, message, metadata) VALUES \
             (1753000000123456, 'info', 'tick', '{}');",
        )
        .unwrap();
        db.execute("INSERT INTO logs(logs) VALUES ('flush');", [])
            .unwrap();
        let ts_time: String = db
            .query_row("SELECT ts_time FROM timeless_logs_entries;", [], |row| {
                row.get(0)
            })
            .unwrap();
        // Millis precision by contract; the microsecond divisor is
        // pinned by the date itself (a ms divisor would land in 1970).
        assert!(
            ts_time.starts_with("2025-07-20") && ts_time.ends_with(".123Z"),
            "microsecond divisor wrong: {ts_time}"
        );
    }

    /// SQLite tells a virtual table only of the savepoints opened after it
    /// joins a transaction. Rolling back to or releasing one opened before
    /// (#207) must act on everything written since the join.
    #[test]
    fn savepoints_older_than_the_table_roll_back_and_release() {
        let path = std::env::temp_dir().join(format!(
            "timeless-log-savepoints-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs;")
            .unwrap();
        // A multi-row INSERT opens a statement savepoint as the table joins.
        db.execute_batch(
            "BEGIN; SAVEPOINT a;
             INSERT INTO logs(ts, level, message) VALUES (100, 'info', 'r1'), (110, 'info', 'r2');
             ROLLBACK TO a; RELEASE a; COMMIT;",
        )
        .unwrap();
        // Nested savepoints and a flush, rolled back to the outer one.
        db.execute_batch(
            "BEGIN; SAVEPOINT a; SAVEPOINT b;
             INSERT INTO logs(ts, level, message) VALUES (120, 'info', 'r3'), (125, 'info', 'r4');
             INSERT INTO logs(logs) VALUES ('flush');
             ROLLBACK TO a; RELEASE a; COMMIT;",
        )
        .unwrap();
        // A released savepoint keeps what it wrote, and leaves no stale
        // frame for a later rollback to reuse.
        db.execute_batch(
            "BEGIN; SAVEPOINT a;
             INSERT INTO logs(ts, level, message) VALUES (130, 'info', 'x1'), (140, 'info', 'x2');
             RELEASE a;
             SAVEPOINT c;
             INSERT INTO logs(ts, level, message) VALUES (150, 'info', 'y1'), (155, 'info', 'y2');
             ROLLBACK TO c; RELEASE c; COMMIT;",
        )
        .unwrap();
        db.execute_batch(
            "INSERT INTO logs(ts, level, message) VALUES (200, 'info', 'z');
             INSERT INTO logs(logs) VALUES ('flush');
             INSERT INTO logs(logs) VALUES ('optimize');",
        )
        .unwrap();
        let messages: Vec<String> = db
            .prepare("SELECT message FROM logs ORDER BY ts")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(messages, ["x1", "x2", "z"]);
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
            "timeless-log-retention-rollback-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs;")
            .unwrap();
        db.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
             INSERT INTO logs(ts, level, message) SELECT 1000 + i, 'info', 'old' FROM n;
             INSERT INTO logs(logs) VALUES ('flush');
             INSERT INTO logs(ts, level, message) VALUES (10000, 'info', 'new');",
        )
        .unwrap();
        db.execute_batch(
            "BEGIN; INSERT INTO logs(logs) VALUES ('retention:1s'); ROLLBACK;
             BEGIN; SAVEPOINT a; INSERT INTO logs(logs) VALUES ('retention:1s');
             ROLLBACK TO a; RELEASE a; COMMIT;
             INSERT INTO logs(logs) VALUES ('flush');",
        )
        .unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM logs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 101);
        drop(db);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// Collations other than BINARY are left to SQLite (#229); several,
    /// IN-listed or OR-ed message_contains constraints, and any OR across
    /// columns, return each matching row exactly once (#230, #262).
    #[test]
    fn collations_multiple_needles_and_or_plans_return_each_row_once() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            r#"CREATE VIRTUAL TABLE logs USING timeless_logs(index_keys='service');
            INSERT INTO logs(ts, level, message, metadata) VALUES
              (1,'info','alpha beta','{"service":"a"}'),
              (2,'error','alpha','{"service":"b"}'),
              (3,'info','beta','{"service":"c"}'),
              (4,'info','gamma','{"service":"A"}'),
              (5,'error','dup','{"service":"a"}'),
              (5,'error','dup','{"service":"a"}');
            INSERT INTO logs(logs) VALUES ('flush');
            INSERT INTO logs(ts, level, message, metadata)
              VALUES (6,'error','late alpha','{"service":"c"}');"#,
        )
        .unwrap();
        let ts = |sql: &str| -> String {
            db.query_row(
                &format!("SELECT coalesce(group_concat(ts), '') FROM (SELECT ts FROM logs WHERE {sql} ORDER BY ts)"),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(ts("service = 'a' COLLATE NOCASE"), "1,4,5,5");
        assert_eq!(ts("level = 'ERROR' COLLATE NOCASE"), "2,5,5,6");
        assert_eq!(ts("message_contains IN ('alpha', 'beta')"), "1,2,3,6");
        assert_eq!(
            ts("message_contains = 'alpha' OR message_contains = 'beta'"),
            "1,2,3,6"
        );
        assert_eq!(
            ts("message_contains IN ('alpha', 'gamma') AND service = 'c'"),
            "6"
        );
        assert_eq!(ts("service = 'a' OR level = 'error'"), "1,2,5,5,6");
        assert_eq!(ts("service = 'c' OR message_contains = 'alpha'"), "1,2,3,6");
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM logs WHERE service = 'a' OR level = 'error'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            5
        );
    }

    /// `tg` and keys containing `:` are refused at create and reindex
    /// (#233).
    #[test]
    fn reserved_index_keys_are_refused() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        for keys in ["tg", "service,tg", "a:b"] {
            let error = db
                .execute_batch(&format!(
                    "CREATE VIRTUAL TABLE bad USING timeless_logs(index_keys='{keys}')"
                ))
                .unwrap_err()
                .to_string();
            assert!(error.contains("reserved"), "{keys}: {error}");
        }
        db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs(index_keys='service')")
            .unwrap();
        let error = db
            .execute_batch("INSERT INTO logs(logs) VALUES ('reindex:service,tg')")
            .unwrap_err()
            .to_string();
        assert!(error.contains("reserved"), "{error}");
        db.execute_batch("INSERT INTO logs(logs) VALUES ('reindex:service,tgx')")
            .unwrap();
    }

    /// A write on the scanning connection between two rows of an unordered
    /// scan neither fails the scan nor feeds it newer rows (#234).
    #[test]
    fn same_connection_writes_mid_scan_keep_the_scan_whole() {
        for writes in [
            "INSERT INTO logs(logs) VALUES ('optimize')",
            "INSERT INTO logs(logs) VALUES ('prune:999999');
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 299)
             INSERT INTO logs(ts, level, message) SELECT 5000000 + i, 'info', 'new' FROM n;
             INSERT INTO logs(logs) VALUES ('flush');",
        ] {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE logs USING timeless_logs;")
                .unwrap();
            for flush in 0..3 {
                db.execute_batch(&format!(
                    "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
                     INSERT INTO logs(ts, level, message)
                       SELECT {} + i, 'info', 'old' FROM n;
                     INSERT INTO logs(logs) VALUES ('flush');",
                    1000 + flush * 1000
                ))
                .unwrap();
            }
            let mut stmt = db.prepare("SELECT ts, message FROM logs").unwrap();
            let mut rows = stmt.query([]).unwrap();
            let mut seen = Vec::new();
            let first = rows.next().unwrap().unwrap();
            seen.push(first.get::<_, String>(1).unwrap());
            db.execute_batch(writes).unwrap();
            while let Some(row) = rows.next().unwrap() {
                seen.push(row.get::<_, String>(1).unwrap());
            }
            assert_eq!(seen.len(), 300, "{writes}");
            assert!(seen.iter().all(|message| message == "old"), "{writes}");
        }
    }

    /// TEXT/INTEGER affinity for filters and inserts (#242), and the
    /// `warn` alias in a level equality (#243).
    #[test]
    fn typed_values_and_level_aliases_behave_like_sql() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            r#"CREATE VIRTUAL TABLE logs USING timeless_logs(index_keys='status');
            INSERT INTO logs(ts, level, message, metadata) VALUES
              (1, 'warning', 'a', '{"status":"200"}'),
              (2, 'warn', 'b', '{"status":"500"}');
            INSERT INTO logs(ts, level, message, status) VALUES ('103', 'info', 42, 200);
            INSERT INTO logs(ts, level, message) VALUES (104.0, 'info', 'd');"#,
        )
        .unwrap();
        let ts = |sql: &str| -> String {
            db.query_row(
                &format!(
                    "SELECT coalesce(group_concat(ts), '') FROM \
                     (SELECT ts FROM logs WHERE {sql} ORDER BY ts)"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(ts("status = 200"), "1,103");
        assert_eq!(ts("status = '200'"), "1,103");
        assert_eq!(ts("status = 200.0"), "");
        assert_eq!(ts("level = 1"), "");
        assert_eq!(ts("level = 'warn'"), "1,2");
        assert_eq!(ts("level = 'warning'"), "1,2");
        assert_eq!(ts("ts = 104"), "104");
        assert_eq!(ts("message = '42'"), "103");
        assert!(db
            .execute_batch("INSERT INTO logs(ts, level, message) VALUES (105.5, 'info', 'x')")
            .is_err());
        assert!(db
            .execute_batch("INSERT INTO logs(ts, level, message) VALUES (106, 'info', 1.5)")
            .is_err());
    }

    /// A read blocked by another connection's write transaction fails with
    /// SQLITE_BUSY, so hosts retry it as such (#245).
    #[test]
    fn a_gate_blocked_read_is_sqlite_busy() {
        let path = std::env::temp_dir().join(format!(
            "timeless-gate-busy-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let writer = Connection::open(&path).unwrap();
        crate::register_telemetry(&writer).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE VIRTUAL TABLE logs USING timeless_logs;
                 BEGIN;
                 INSERT INTO logs(ts, level, message) VALUES (1, 'info', 'x');",
            )
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        crate::register_telemetry(&reader).unwrap();
        let error = reader
            .query_row("SELECT count(*) FROM logs", [], |row| row.get::<_, i64>(0))
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
            "{error}"
        );
        assert!(error.to_string().contains("retry"), "{error}");
        writer.execute_batch("COMMIT").unwrap();
        drop(reader);
        drop(writer);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// The TVFs and query stats resolve a table name as SQL does,
    /// case-insensitively (#246).
    #[test]
    fn log_tvfs_resolve_table_names_case_insensitively() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE Logs USING timeless_logs;
             INSERT INTO Logs(ts, level, message) VALUES (1, 'info', 'a'), (2, 'error', 'b');",
        )
        .unwrap();
        for spec in ["logs", "LOGS", "main.logs", "Logs"] {
            let count: i64 = db
                .query_row(
                    &format!("SELECT n FROM timeless_log_count('{spec}')"),
                    [],
                    |row| row.get(0),
                )
                .unwrap_or_else(|error| panic!("{spec}: {error}"));
            assert_eq!(count, 2, "{spec}");
        }
        let n: i64 = db
            .query_row("SELECT count(*) FROM (SELECT ts FROM Logs)", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(n, 2);
        let returned: i64 = db
            .query_row(
                "SELECT returned_entries FROM timeless_log_query_stats('logs')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(returned, 2);
    }

    /// Another log TVF over the table supersedes the last scan's report,
    /// so query stats never describe an earlier statement (#247).
    #[test]
    fn log_tvfs_clear_the_previous_scan_report() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs;
             INSERT INTO logs(ts, level, message) VALUES (1, 'info', 'a'), (2, 'error', 'b');",
        )
        .unwrap();
        let stats = |db: &Connection| {
            db.query_row(
                "SELECT returned_entries FROM timeless_log_query_stats('logs')",
                [],
                |row| row.get::<_, i64>(0),
            )
        };
        for tvf in [
            "SELECT n FROM timeless_log_count('logs')",
            "SELECT count(*) FROM timeless_log_values('logs', 'level')",
            "SELECT count(*) FROM timeless_log_buckets('logs', 'level', '{}', 0, 10, 1)",
        ] {
            db.query_row("SELECT count(*) FROM (SELECT ts FROM logs)", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
            db.query_row(tvf, [], |row| row.get::<_, i64>(0))
                .unwrap_or_else(|error| panic!("{tvf}: {error}"));
            assert!(stats(&db).is_err(), "{tvf} left the earlier report");
        }
        db.query_row("SELECT count(*) FROM (SELECT ts FROM logs)", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
        assert_eq!(stats(&db).unwrap(), 2);
    }

    /// REAL bounds and `ts = ?` prune blocks like integer ranges and keep
    /// SQL's numeric comparison semantics (#248).
    #[test]
    fn real_bounds_and_ts_equality_prune_blocks() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 39999)
             INSERT INTO logs(ts, level, message) SELECT i, 'info', 'm' || i FROM n;
             INSERT INTO logs(logs) VALUES ('flush');",
        )
        .unwrap();
        let run = |sql: &str| -> (String, i64) {
            let rows: String = db
                .query_row(
                    &format!(
                        "SELECT coalesce(group_concat(ts), '') FROM \
                         (SELECT ts FROM logs WHERE {sql} ORDER BY ts)"
                    ),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let blocks: i64 = db
                .query_row(
                    "SELECT candidate_blocks FROM timeless_log_query_stats('logs')",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            (rows, blocks)
        };
        let (rows, integer_blocks) = run("ts >= 39990");
        assert_eq!(run("ts >= 39990.0"), (rows.clone(), integer_blocks));
        assert_eq!(run("ts > 39989.5"), (rows.clone(), integer_blocks));
        assert_eq!(run("ts > 39989.0").0, rows);
        assert_eq!(
            run("ts >= 39989.5 AND ts < 39995.0").0,
            "39990,39991,39992,39993,39994"
        );
        assert_eq!(run("ts <= 2.9").0, "0,1,2");
        let (rows, blocks) = run("ts = 39990");
        assert_eq!(rows, "39990");
        assert_eq!(blocks, integer_blocks);
        assert_eq!(run("ts = 39990.0").0, "39990");
        assert_eq!(run("ts = 39990.5").0, "");
        assert_eq!(run("ts = 1e30").0, "");
        assert_eq!(run("ts < -1e30").0, "");
        assert_eq!(run("ts = 7 AND ts >= 3").0, "7");
        assert!(integer_blocks < 5, "{integer_blocks}");
    }

    /// LIKE trigram pruning applies only under SQLite's built-in LIKE and
    /// an ASCII pattern; an ICU-style like() keeps every block (#250).
    #[test]
    fn like_pruning_yields_to_a_replaced_like() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs(message_index='trigram');
             INSERT INTO logs(ts, level, message) VALUES (1, 'info', 'plain words only');
             INSERT INTO logs(logs) VALUES ('flush');
             INSERT INTO logs(ts, level, message) VALUES (2, 'info', '\u{212a}elvin CAFÉ');
             INSERT INTO logs(logs) VALUES ('flush');",
        )
        .unwrap();
        let blocks = |db: &Connection, pattern: &str| -> (i64, i64) {
            let n: i64 = db
                .query_row(
                    "SELECT count(*) FROM (SELECT ts FROM logs WHERE message LIKE ?1)",
                    [pattern],
                    |row| row.get(0),
                )
                .unwrap();
            let blocks: i64 = db
                .query_row(
                    "SELECT decoded_entries FROM timeless_log_query_stats('logs')",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            (n, blocks)
        };
        // Built-in LIKE: ASCII patterns prune.
        assert_eq!(blocks(&db, "%plain%"), (1, 1));
        // A Unicode-folding like(), as ICU installs. (Named through a
        // binding: the query harness reads literal registrations in this
        // crate as public SQL symbols.)
        let like = "like";
        db.create_scalar_function(
            like,
            2,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
                | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
            |ctx| {
                let pattern: String = ctx.get::<String>(0)?.to_lowercase();
                let text: String = ctx.get::<String>(1)?.to_lowercase();
                let parts: Vec<&str> = pattern.split('%').collect();
                Ok(match parts.as_slice() {
                    ["", middle, ""] => text.contains(middle),
                    _ => text == pattern,
                })
            },
        )
        .unwrap();
        assert_eq!(blocks(&db, "%kelvin%"), (1, 2));
        assert_eq!(blocks(&db, "%café%"), (1, 2));
    }

    /// `prune-after:<ts>` removes a stray far-future row, rewriting the
    /// block it shares with real rows, and rolls back with the host (#260).
    #[test]
    fn prune_after_removes_far_future_rows() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs;
             INSERT INTO logs(ts, level, message) VALUES
               (1, 'info', 'a'), (2, 'info', 'b'), (1000000000000000, 'info', 'stray');
             INSERT INTO logs(logs) VALUES ('flush');
             INSERT INTO logs(ts, level, message) VALUES
               (3, 'info', 'c'), (2000000000000000, 'info', 'buffered stray');",
        )
        .unwrap();
        let ts = |db: &Connection| -> String {
            db.query_row(
                "SELECT group_concat(ts) FROM (SELECT ts FROM logs ORDER BY ts)",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        db.execute_batch("BEGIN; INSERT INTO logs(logs) VALUES ('prune-after:100'); ROLLBACK;")
            .unwrap();
        assert_eq!(ts(&db), "1,2,3,1000000000000000,2000000000000000");
        db.execute_batch("INSERT INTO logs(logs) VALUES ('prune-after:100')")
            .unwrap();
        assert_eq!(ts(&db), "1,2,3");
        // Retention now expires the real rows the stray used to pin.
        db.execute_batch(
            "INSERT INTO logs(logs) VALUES ('flush');
             INSERT INTO logs(logs) VALUES ('prune:10');",
        )
        .unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM logs", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert!(db
            .execute_batch("INSERT INTO logs(logs) VALUES ('prune-after:soon')")
            .is_err());
    }

    /// After a rollback the engine must not trust the generation it recorded
    /// inside the rolled-back transaction: another engine on the same file
    /// (an ATTACH alias here) can reach that number with a different change,
    /// and planning from the unreloaded index misses its block (#263).
    #[test]
    fn a_rollback_forgets_the_recorded_block_generation() {
        let path = std::env::temp_dir().join(format!(
            "timeless-log-generation-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = Connection::open(&path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs;
             INSERT INTO logs(ts, level, message) VALUES (5000000, 'info', 'keep');
             INSERT INTO logs(logs) VALUES ('flush');",
        )
        .unwrap();
        db.execute("ATTACH DATABASE ?1 AS b", [path.to_str().unwrap()])
            .unwrap();
        db.execute_batch(
            "BEGIN;
             INSERT INTO main.logs(ts, level, message) VALUES (2000, 'info', 'rolled');
             INSERT INTO main.logs(logs) VALUES ('flush');
             ROLLBACK;
             INSERT INTO b.logs(ts, level, message) VALUES (1500, 'info', 'old');
             INSERT INTO b.logs(logs) VALUES ('flush');
             INSERT INTO main.logs(logs) VALUES ('prune:2000');",
        )
        .unwrap();
        let messages: String = db
            .query_row(
                "SELECT group_concat(message) FROM (SELECT message FROM b.logs ORDER BY ts)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(messages, "keep");
        drop(db);
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
