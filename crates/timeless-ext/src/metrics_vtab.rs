//! timeless_metrics: the real writable vtab, modeled on the spike but
//! backed by a full timeless-core Engine persisting through
//! ShadowTableStore into `<table>_chunks` / `<table>_meta` on the host db.
//!
//! Exposed schema (declared at runtime because the hidden command column
//! is named after the table — the FTS5 command idiom):
//!
//!   CREATE TABLE x(name TEXT, ts INTEGER, value REAL, labels TEXT,
//!                  series_id INTEGER HIDDEN, `"<table>"` HIDDEN)
//!
//! Write path:  INSERT INTO metrics(name, ts, value, labels) VALUES (...)
//!              → resolve series → in-memory partition buffer (Tier 1).
//!
//! The hidden command column accepts THREE payload kinds, dispatched by
//! SQLite TYPE and then (for blobs) by the first byte:
//!
//!   TEXT  → maintenance/configuration command: `flush` | `compact` |
//!           `compact-step:<series>[:<points>:<bytes>][:<cutoff>[:<sweep>]]` |
//!           `prune:<unix_ts>` |
//!           `prune-after:<unix_ts>` (repair chunks stored under a mistaken
//!           timestamp unit) | `rollups:none|<ladder>` | `clear-rollups` |
//!           `clear-rollups-step:<chunks>`
//!           (the FTS5 idiom: an insert that sets only the hidden column
//!           runs maintenance instead of storing a row).
//!   BLOB, first byte 0x01
//!         → Tier 2 batch-blob-v0 ingest (PLAN.md "Batch blob format
//!           v0"; 0x01 is the v0 version byte).
//!   BLOB, first byte 0x02
//!         → resolved-series batch v1 ingest (durable series ids +
//!           timestamp/value columns).
//!   BLOB, first byte anything else printable
//!         → Prometheus text exposition body — a raw scrape:
//!             INSERT INTO metrics(metrics) VALUES (readfile('scrape'));
//!           Valid exposition text can only start with a metric-name
//!           byte, '#', or whitespace, so it can never collide with the
//!           batch version byte. Bytes 0x00 and 0x03–0x08 are RESERVED
//!           for future batch versions and rejected loudly ("unknown
//!           blob format") so a future v1 blob fed to an old build fails
//!           instead of being mis-parsed as text.
//!
//! ── TIMESTAMP UNIT: EPOCH SECONDS ────────────────────────────────────
//! The Prometheus spec says explicit sample timestamps are MILLISECONDS,
//! but engine.ingest_prometheus NORMALIZES them: any explicit ts >
//! 1_000_000_000_000 (i.e. an epoch in ms) is divided by 1000, and
//! samples WITHOUT a timestamp receive default_ts verbatim. ts is an
//! opaque i64 to the engine — the only thing that matters is that one
//! table stays internally consistent — so we pass default_ts as the
//! current wall clock in EPOCH SECONDS, matching what the normalizer
//! produces for explicit timestamps, matching Tier 1 usage throughout
//! this repo, and matching 'prune:<unix_ts>'. Everything in a
//! timeless_metrics table is epoch SECONDS.
//!
//! Prometheus error semantics (engine contract, mirrored here): NaN and
//! ±Inf are valid float-series values and retain their IEEE bits. Malformed
//! non-comment lines are COUNTED but do not abort the body — partial success
//! (some samples + some errors) succeeds silently. Only a
//! body that yields ZERO samples with ≥1 error is rejected, because
//! that means the payload wasn't exposition text at all.
//!
//! Durability semantics are IDENTICAL across all ingest paths: points
//! land in the same engine buffers and become durable at the same
//! 'flush'.
//!
//! Read path:   buffered points and flushed chunks are merged by the
//!              engine, so data is queryable immediately after INSERT and
//!              durable after 'flush'.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::ffi::{c_int, CStr, CString};
use std::marker::PhantomData;
use std::mem::size_of;
use std::sync::Arc;

use rusqlite::ffi;
use rusqlite::types::{Null, Value, ValueRef};
use rusqlite::vtab::{
    escape_double_quote, Context, CreateVTab, Filters, IndexConstraintOp, IndexInfo, Inserts,
    Module, TransactionVTab, UpdateVTab, Updates, VTab, VTabConnection, VTabCursor, VTabKind,
};
use rusqlite::{Connection, Error, Result};
use timeless_core::{Engine, Labels};

use crate::batch::BatchReader;
use crate::flatjson::{labels_to_json, parse_labels_json};
use crate::schema;
use crate::shadow_meta;
use crate::shadow_store::{self, ShadowTableStore};
use crate::shared::{self, DbGuard, RegistryKey, SharedEngine};
use crate::sql_ident;
use crate::sql_value::integer_affinity;
use crate::table_args;
use crate::vtab_tx::{self, SavepointVTab};

/// Register the "timeless_metrics" module on a freshly-loaded connection.
pub(crate) fn register(db: &Connection) -> Result<()> {
    const MODULE: Module<MetricsTab> = vtab_tx::update_module_with_savepoints();
    db.create_module(c"timeless_metrics", &MODULE, None::<()>)
}

/// Engine parameters for the POC (see PLAN.md Session 3).
const FLUSH_THRESHOLD: usize = 4096; // points per series before auto-queue
const MIN_FLUSH_SIZE: usize = 0; // flush everything, however small
const COMPRESSION_LEVEL: usize = 8; // pco level
const MEMORY_BUDGET: usize = 256 * 1024 * 1024; // 256 MiB of buffers
                                                // Keep ingest flushes cheap and make first compression an explicit bounded
                                                // maintenance phase. The size-tiered planner never mixes these raw arrivals
                                                // directly into an existing compressed tail.
const DEFER_COMPRESSION: bool = true;
/// Raw chunks a series still being written collects before a scheduled
/// `compact-step` compresses them together (`MetricsCompactionBudget::
/// raw_min_chunks`, #122); an explicit `compact` takes everything. Matches
/// the merge ladder's own run length: four one-point raw chunks become one
/// four-point chunk, the ladder's first rung, in one rewrite instead of two.
const RAW_COMPRESS_MIN_CHUNKS: usize = 4;
/// Wall time a `compact-step` spends taking up its selected compaction
/// groups before it leaves the rest for the next step (#121). A step holds
/// the writer and the engine's transition lock, so this bounds how long a
/// query or an ingest batch waits behind one.
const COMPACT_STEP_TIME_BUDGET: std::time::Duration = std::time::Duration::from_millis(100);
/// F2 retention unit conversion: metrics ts is epoch SECONDS.
const NATIVE_PER_SECOND: i64 = 1;
const PLAN_LIMIT: &str = "limit";
const PLAN_LIMIT_OFFSET: &str = "limit-offset";

/// Map an engine error String into the vtab error type SQLite surfaces
/// to the user (rusqlite renders ModuleError's message verbatim).
fn module_err(msg: String) -> Error {
    Error::ModuleError(msg)
}

fn validate_named_series_count(n_series: usize, remaining: usize) -> Result<()> {
    const MIN_SERIES_BYTES: usize = 2 * size_of::<u32>();
    let minimum = n_series.checked_mul(MIN_SERIES_BYTES).ok_or_else(|| {
        module_err("batch blob: n_series overflows minimum series table length".into())
    })?;
    if minimum > remaining {
        return Err(module_err(format!(
            "batch blob truncated: {n_series} series require at least {minimum} series-table byte(s), but only {remaining} remain"
        )));
    }
    Ok(())
}

/// Load the persisted F3 ladder ("res:ret,..." native units) if any.
fn load_rollups(
    conn: &Connection,
    database: &str,
    table: &str,
) -> std::result::Result<Option<Vec<timeless_core::RollupTier>>, String> {
    match crate::shadow_meta::load_meta_text(conn, database, table, "rollups")? {
        None => Ok(None),
        Some(spec) => timeless_core::parse_ladder(&spec)
            .map(Some)
            .map_err(|e| format!("{table}: rollups in _meta is invalid: {e}")),
    }
}

// ---------------------------------------------------------------------------
// The virtual table
// ---------------------------------------------------------------------------

/// One instance per CREATE VIRTUAL TABLE / per re-connect. `#[repr(C)]` +
/// `base` first is mandatory: SQLite treats a pointer to this struct as a
/// pointer to sqlite3_vtab (C-style inheritance).
#[repr(C)]
pub struct MetricsTab {
    base: ffi::sqlite3_vtab,
    /// Raw handle to the HOST connection, kept for xDestroy's DDL.
    /// pub(crate): health_vtab wraps MetricsTab and samples through it.
    pub(crate) db: *mut ffi::sqlite3,
    /// Address plus connection-registration generation. Unlike `db`, this
    /// cannot alias a later connection if SQLite reuses the allocation.
    connection: shared::ConnectionIdentity,
    /// The vtab's own name — needed to drop its shadow tables.
    pub(crate) table_name: String,
    /// Owning SQLite schema ("main", "temp", or an ATTACH alias).
    pub(crate) database_name: String,
    /// The whole timeless-core engine, chunk-persisting into shadow
    /// tables via ShadowTableStore — SHARED process-wide with every
    /// other connection's vtab instance over the same (db file, table)
    /// via the R4 registry (see shared.rs). Arc so cursors can hold a
    /// reference without lifetime gymnastics, and so instances across
    /// connections co-own one engine.
    pub(crate) shared: Arc<SharedEngine<Engine>>,
    /// Durable instance key used to bridge transactional xDestroy rollback.
    key: RegistryKey,
    /// True while THIS connection's write transaction holds the shared
    /// engine's writer gate (acquired in begin(), released in commit()/
    /// rollback()). Lives in the vtab instance because the instance is
    /// per-connection — exactly the granularity a "who holds it" flag
    /// needs — and it lets the insert hot path skip the gate mutex.
    gate_held: bool,
    /// Exact authoritative token captured in xSync after this transaction's
    /// final shadow-table mutation. xCommit publishes it together with the
    /// already-updated shared engine state, preventing the next reader from
    /// redundantly reloading the complete series and chunk catalogs. xRollback
    /// discards it, so an aborted transaction can never publish its token.
    pending_catalog_generation: Option<(i64, i64)>,
    /// Synthetic rowid source for inserts (see insert()).
    rowid_counter: i64,
}

/// The `index_cache` budget of a table created without one: 64 MB, enough
/// to cache the identity of ~1.4 million series, and far below what holding
/// their labels in memory costs (#132).
const DEFAULT_INDEX_CACHE_BYTES: u64 = 64 << 20;

/// How long a buffered point waits for a flush on a table that has no
/// `flush_interval` of its own. A flush writes points uncompressed, so this
/// buys durability and bounded memory, not compression: that is the
/// compaction ladder's, whatever size the flushed chunks are.
const DEFAULT_FLUSH_INTERVAL_SECS: u64 = 60;
/// Series a table's own compaction step takes up, as a server's does.
const SELF_COMPACT_SERIES: usize = 1024;

/// A `flush_interval` setting in whole seconds: `<n>[s|m|h]`, or `0` or
/// `off` to leave flushing to the point threshold and the host.
fn validate_flush_interval(value: &str) -> std::result::Result<u64, String> {
    let value = value.trim();
    if value.eq_ignore_ascii_case("off") {
        return Ok(0);
    }
    let (digits, per_unit) = match value.as_bytes().last() {
        Some(b's') => (&value[..value.len() - 1], 1),
        Some(b'm') => (&value[..value.len() - 1], 60),
        Some(b'h') => (&value[..value.len() - 1], 3600),
        _ => (value, 1),
    };
    digits
        .trim()
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(per_unit))
        .ok_or_else(|| {
            format!("flush_interval must be 'off' or a time such as '60s' or '5m', got {value:?}")
        })
}

fn flush_interval(seconds: u64) -> Option<std::time::Duration> {
    (seconds > 0).then(|| std::time::Duration::from_secs(seconds))
}

/// What `index_cache='unbounded'` is stored as: the largest budget there
/// is. A number, because versions 0.8.12 to 0.8.17 read the word as "keep
/// the index in memory" and drop the chunk indexes this version reads
/// from; they read a number as a budget and leave the indexes alone.
pub(crate) const UNBOUNDED_INDEX_CACHE: u64 = u64::MAX;

/// An `index_cache` setting as it is reported: `unbounded`, or the budget
/// in bytes.
pub(crate) fn reported_index_cache(stored: &str) -> String {
    if stored == "unbounded" || stored == UNBOUNDED_INDEX_CACHE.to_string() {
        "unbounded".to_owned()
    } else {
        stored.to_owned()
    }
}

/// A table from before `index_cache`, or one that asked for its index in
/// memory when there was such a thing, is unbounded: record that in the
/// form older versions leave the indexes alone for. A connection that
/// cannot write leaves the table as it is; the engine reads both forms
/// the same way.
fn settle_index_cache(
    host: &Connection,
    database: &str,
    table: &str,
) -> std::result::Result<(), String> {
    if matches!(
        shadow_meta::load_meta_text(host, database, table, "index_cache")?.as_deref(),
        None | Some("unbounded")
    ) {
        let _ = shadow_meta::save_meta_text(
            host,
            database,
            table,
            "index_cache",
            &UNBOUNDED_INDEX_CACHE.to_string(),
        );
    }
    Ok(())
}

/// Normalize an `index_cache` setting, the budget of the cache that
/// remembers series identities and selections: `unbounded`, or bytes such
/// as `64MB` or `0` (#132).
fn validate_index_cache(value: &str) -> std::result::Result<String, String> {
    let value = value.trim();
    if value.eq_ignore_ascii_case("unbounded") {
        return Ok(UNBOUNDED_INDEX_CACHE.to_string());
    }
    crate::shadow_label_index::parse_budget(value)
        .map(|bytes| bytes.to_string())
        .ok_or_else(|| {
            format!(
                "index_cache must be 'unbounded' or a size such as '64MB' or '0', got {value:?}"
            )
        })
}

impl MetricsTab {
    pub(crate) fn upgrade_legacy_schema(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<()> {
        let _bind = DbGuard::bind(handle);
        let host = unsafe { Connection::from_handle(handle) }?;
        host.execute_batch(&shadow_store::series_ddl(database, table))?;
        shadow_store::ensure_max_ts_val_column(&host, database, table)?;
        shadow_meta::ensure_instance_id(&host, database, table).map_err(module_err)?;
        let store = ShadowTableStore::new(database, table);
        Engine::with_store(
            Box::new(store),
            FLUSH_THRESHOLD,
            MIN_FLUSH_SIZE,
            COMPRESSION_LEVEL,
            MEMORY_BUDGET,
            DEFER_COMPRESSION,
        )
        .map_err(module_err)?;
        Ok(())
    }

    pub(crate) fn connect_create(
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
        // Innocuous (the FTS5 precedent): reads have no side effects, so
        // the vtab may be referenced from VIEWS under trusted_schema=off
        // — dbhealth's companion report views require this.
        db.config(rusqlite::vtab::VTabConfig::Innocuous)?;
        let handle = unsafe { db.handle() };
        let connection = shared::connection_identity(handle);
        // Bind the calling connection for the store operations below
        // (DDL, and the recovery SELECTs Engine::with_store performs
        // through ShadowTableStore). RAII: unbinds when we return.
        let _bind = DbGuard::bind(handle);

        // Re-entrant SQL against the host connection (the FTS5 trick
        // proven by the spike): from_handle borrows without owning.
        let host = unsafe { Connection::from_handle(handle) }?;
        if is_create {
            // Retention plan (PLAN.md "Pruning & retention"): incremental
            // auto-vacuum lets maintenance return freed pages to the OS in
            // small slices instead of a full VACUUM rewrite. The pragma
            // only takes effect if the database has no pages yet (it
            // changes the file format), so on a non-empty db it is a
            // silent no-op — hence: attempt and ignore errors.
            let _ = host.execute_batch(&sql_ident::incremental_auto_vacuum(&database));

            host.execute_batch(&shadow_store::ddl(&database, &table))?;
            shadow_store::ensure_max_ts_val_column(&host, &database, &table)?;
            // Observability schema companions (#20/#21), same contract
            // as traces/logs: same-transaction install, explicit upgrades,
            // owned-only removal on drop.
            schema::install_metric_views(&host, &database, &table)
                .map_err(|error| module_err(format!("install observability schema: {error}")))?;
        } else {
            shadow_store::require_read_schema(&host, &database, &table)?;
        }
        // #132: where the series catalog lives is a property of the table,
        // persisted before the engine is built so the first engine already
        // opens it the right way.
        if is_create {
            // A new table is embedded-sized unless it says otherwise: a
            // small cache of series identities. A dedicated server asks
            // for 'unbounded' explicitly.
            let mut index_cache = DEFAULT_INDEX_CACHE_BYTES.to_string();
            for (name, value) in table_args::parse_kv_args(args).map_err(module_err)? {
                if name == "index_cache" {
                    index_cache = validate_index_cache(&value).map_err(module_err)?;
                }
            }
            shadow_meta::save_meta_text(&host, &database, &table, "index_cache", &index_cache)
                .map_err(module_err)?;
        } else {
            settle_index_cache(&host, &database, &table).map_err(module_err)?;
        }
        let instance_id = if is_create {
            shadow_meta::ensure_instance_id(&host, &database, &table)
        } else {
            shadow_meta::require_instance_id(&host, &database, &table)
        }
        .map_err(module_err)?;
        // xConnect: the shadow tables already exist in the reopened db.

        // R4: one engine per (db file, schema alias, table, instance)
        // per process. First connection in builds it (Engine::with_store
        // performs recovery itself: it loads the series registry via
        // store.load_registry() and rebuilds the chunk index via
        // store.scan() — both re-entrant SELECTs routed to the calling
        // connection by the DbGuard above, safe because THIS thread
        // already holds the connection mutex recursively); every later
        // xConnect just bumps the Arc.
        let key = shared::registry_key(handle, database_name, &table, instance_id);
        let shared_engine = shared::get_or_create(&key, || {
            let store = if is_create {
                ShadowTableStore::new(&database, &table)
            } else {
                ShadowTableStore::new_read_only(&database, &table)
            };
            Engine::with_store(
                Box::new(store),
                FLUSH_THRESHOLD,
                MIN_FLUSH_SIZE,
                COMPRESSION_LEVEL,
                MEMORY_BUDGET,
                DEFER_COMPRESSION,
            )
            .map_err(module_err)
        })?;

        // F2 retention: the CREATE argument is unit-resolved (epoch
        // seconds here) and PERSISTED in _meta — a property of the data,
        // like logs' index_keys. xConnect loads it back and never trusts
        // the replayed args.
        let (retention, rollups) = if is_create {
            let mut retention = None;
            let mut rollups: Option<(Vec<timeless_core::RollupTier>, String)> = None;
            for (name, value) in table_args::parse_kv_args(args).map_err(module_err)? {
                match name.as_str() {
                    "retention" => {
                        retention = Some(
                            table_args::parse_retention(&value, NATIVE_PER_SECOND)
                                .map_err(module_err)?,
                        );
                    }
                    "rollups" => {
                        rollups = Some(
                            table_args::parse_rollups(&value, NATIVE_PER_SECOND)
                                .map_err(module_err)?,
                        );
                    }
                    // Saved before the engine was built (above).
                    "index_cache" => {}
                    "flush_interval" => {
                        let seconds = validate_flush_interval(&value).map_err(module_err)?;
                        shadow_meta::save_meta_text(
                            &host,
                            &database,
                            &table,
                            "flush_interval",
                            &seconds.to_string(),
                        )
                        .map_err(module_err)?;
                    }
                    other => {
                        return Err(module_err(format!(
                            "unrecognized argument {other:?}; timeless_metrics supports: retention, rollups, index_cache, flush_interval"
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
            if let Some((_, spec)) = &rollups {
                shadow_meta::save_meta_text(&host, &database, &table, "rollups", spec)
                    .map_err(module_err)?;
            }
            (retention, rollups.map(|(tiers, _)| tiers))
        } else {
            (
                shadow_meta::load_retention(&host, &database, &table).map_err(module_err)?,
                load_rollups(&host, &database, &table).map_err(module_err)?,
            )
        };
        shared_engine.engine.set_retention(retention);
        // A table with no setting, new or old, flushes on the default.
        let flush_seconds =
            match shadow_meta::load_meta_text(&host, &database, &table, "flush_interval")
                .map_err(module_err)?
            {
                Some(saved) => validate_flush_interval(&saved).map_err(module_err)?,
                None => DEFAULT_FLUSH_INTERVAL_SECS,
            };
        shared_engine
            .engine
            .set_flush_interval(flush_interval(flush_seconds));
        shared_engine
            .engine
            .set_rollups(rollups.unwrap_or_default());

        // Declared schema. `series_id` is an embedding fast path: callers
        // may resolve once and write by durable catalog id. The final hidden
        // column is named after the table
        // itself so `INSERT INTO metrics(metrics) VALUES('flush')` works.
        let schema = format!(
            "CREATE TABLE x(name TEXT, ts INTEGER, value REAL, labels TEXT, \
             series_id INTEGER HIDDEN, \"{}\" HIDDEN)",
            escape_double_quote(&table)
        );
        let schema = CString::new(schema)
            .map_err(|_| module_err(format!("table name contains NUL: {table:?}")))?;

        Ok((
            Cow::Owned(schema),
            MetricsTab {
                base: ffi::sqlite3_vtab::default(),
                db: handle,
                connection,
                table_name: table,
                database_name: database,
                shared: shared_engine,
                key,
                gate_held: false,
                pending_catalog_generation: None,
                rowid_counter: 0,
            },
        ))
    }

    /// Resolve the shared engine for an EXISTING timeless_metrics table
    /// on this connection — the read-side entry point for the Q2 TVFs
    /// (query_tvf.rs). Mirrors the xConnect tail exactly (legacy catalog
    /// upgrade, durable instance identity, process registry with the
    /// same builder), so a TVF query on a fresh connection constructs
    /// the same engine xConnect would have. It never runs the CREATE
    /// path: a table that was never a timeless_metrics vtab fails on the
    /// `<table>_meta` read with SQLite's own "no such table" error.
    ///
    /// Caller must hold a DbGuard binding for `handle`.
    pub(crate) fn shared_engine_for(
        handle: *mut ffi::sqlite3,
        database: &str,
        table: &str,
    ) -> Result<Arc<SharedEngine<Engine>>> {
        let host = unsafe { Connection::from_handle(handle) }?;
        shadow_store::require_read_schema(&host, database, table)?;
        let instance_id =
            shadow_meta::require_instance_id(&host, database, table).map_err(module_err)?;
        let key = shared::registry_key(handle, database.as_bytes(), table, instance_id);
        let mut created = false;
        let shared = shared::get_or_create(&key, || {
            created = true;
            settle_index_cache(&host, database, table).map_err(module_err)?;
            let store = ShadowTableStore::new_read_only(database, table);
            Engine::with_store(
                Box::new(store),
                FLUSH_THRESHOLD,
                MIN_FLUSH_SIZE,
                COMPRESSION_LEVEL,
                MEMORY_BUDGET,
                DEFER_COMPRESSION,
            )
            .map_err(module_err)
        })?;
        // P1: keep the engine alive for this connection's lifetime, so
        // TVF-only readers stop rebuilding it every statement.
        shared::pin_engine(handle, &key, shared.clone());
        // Retention and the rollup ladder are the writer's to set: it reads
        // them when it connects and at the start of each write transaction
        // (`begin`). A read sets them only for an engine it has just made.
        // Setting them from every read let a reader's older snapshot
        // overwrite a ladder the writer had changed and not yet committed,
        // and each such change restarts rollup and retention bookkeeping.
        if created {
            shared.engine.set_retention(
                shadow_meta::load_retention(&host, database, table).map_err(module_err)?,
            );
            shared.engine.set_rollups(
                load_rollups(&host, database, table)
                    .map_err(module_err)?
                    .unwrap_or_default(),
            );
        }

        Ok(shared)
    }

    /// Read the table's retention and rollup ladder as this connection now
    /// sees them, and give them to the engine. A no-op when they have not
    /// changed.
    fn reload_configuration(&self) -> Result<()> {
        let host = unsafe { Connection::from_handle(self.db) }?;
        self.shared.engine.set_retention(
            shadow_meta::load_retention(&host, &self.database_name, &self.table_name)
                .map_err(module_err)?,
        );
        self.shared.engine.set_rollups(
            load_rollups(&host, &self.database_name, &self.table_name)
                .map_err(module_err)?
                .unwrap_or_default(),
        );
        // The flush interval too: another connection may have changed it,
        // and a rolled-back change must not outlive its transaction (#166).
        let flush_seconds = match shadow_meta::load_meta_text(
            &host,
            &self.database_name,
            &self.table_name,
            "flush_interval",
        )
        .map_err(module_err)?
        {
            Some(saved) => validate_flush_interval(&saved).map_err(module_err)?,
            None => DEFAULT_FLUSH_INTERVAL_SECS,
        };
        self.shared
            .engine
            .set_flush_interval(flush_interval(flush_seconds));
        Ok(())
    }

    /// Take the shared engine's writer gate for THIS connection if we
    /// do not hold it already. Primary call site is begin() — SQLite
    /// fires xBegin before the first write statement of every
    /// transaction — with a defensive re-check in insert().
    pub(crate) fn acquire_write_gate(&mut self) -> Result<()> {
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

    /// Release the gate at the end of this connection's transaction
    /// (commit or rollback). No-op if this connection never wrote.
    fn release_write_gate(&mut self) {
        if self.gate_held {
            self.shared.write_gate.release(self.connection);
            self.gate_held = false;
        }
    }

    /// What every ingest statement ends with: store the series that have
    /// reached the point threshold, and the largest buffers if together
    /// they are over the memory budget, so that a long transaction does
    /// not hold everything it writes in memory until it commits.
    fn after_ingest(&self) -> Result<()> {
        let engine = &self.shared.engine;
        engine.flush_pending().map_err(module_err)?;
        engine.flush_by_memory().map_err(module_err)?;
        Ok(())
    }

    /// Store every point the open transaction has buffered. Called as the
    /// transaction commits, when a savepoint opens, and before the
    /// transaction reads or maintains the table.
    fn store_buffered(&self) -> Result<()> {
        if self.shared.engine.has_buffered_points() {
            self.shared.engine.flush_all().map_err(module_err)?;
        }
        Ok(())
    }

    /// Before `db` reads this table: if it is the connection writing to
    /// it, store what it has buffered (see `query_tvf::metrics_read`).
    pub(crate) fn store_own_writes(
        shared: &SharedEngine<Engine>,
        db: *mut ffi::sqlite3,
    ) -> Result<()> {
        if shared.engine.has_buffered_points()
            && shared.write_gate.is_writer(shared::connection_identity(db))
        {
            let _rowid = shared::KeepLastInsertRowid::of(db);
            shared.engine.flush_all().map_err(|error| {
                module_err(format!(
                    "cannot store this transaction's points before reading them: {error}"
                ))
            })?;
        }
        Ok(())
    }

    /// A table that maintains itself (`flush_interval` not `off`) takes a
    /// bounded compaction step as a transaction commits, at most once an
    /// interval, as a server's maintenance would on its timer.
    ///
    /// Maintenance is the table's own work, not the caller's: a step that
    /// fails is counted (`self_maintenance_errors`) and does not fail the
    /// commit that ran it (#178). What a failed step wrote is whole chunks
    /// holding points already stored, which reads dedupe.
    fn self_maintain(&self) {
        let engine = &self.shared.engine;
        if !engine.self_compaction_due() {
            return;
        }
        if self.self_maintain_step().is_err() {
            engine.self_compaction_failed();
        }
    }

    fn self_maintain_step(&self) -> Result<()> {
        let engine = &self.shared.engine;
        {
            let (_, _, raw_more) = engine
                .compact_partitions_budgeted(
                    i64::MAX,
                    timeless_core::MetricsCompactionBudget {
                        max_series: SELF_COMPACT_SERIES,
                        max_input_points: timeless_core::METRICS_COMPACTION_STEP_INPUT_POINTS,
                        max_input_bytes: timeless_core::METRICS_COMPACTION_STEP_INPUT_BYTES,
                        max_duration: Some(COMPACT_STEP_TIME_BUDGET),
                        raw_min_chunks: RAW_COMPRESS_MIN_CHUNKS,
                    },
                )
                .map_err(module_err)?;
            let (_, _, rollup_more) = engine
                .rollup_bounded(SELF_COMPACT_SERIES)
                .map_err(module_err)?;
            engine.self_compaction_stepped(raw_more || rollup_more);
        }
        Ok(())
    }

    /// Handle a hidden-column command insert. Returns the (synthetic,
    /// meaningless) rowid 0 — commands do not create rows.
    pub(crate) fn run_command(&self, cmd: &str) -> Result<i64> {
        // A command works on what is stored: maintenance reads rows, and
        // a setting should not be changed around half-written points.
        self.store_buffered()?;
        if cmd == "schema" {
            let host = unsafe { Connection::from_handle(self.db) }?;
            schema::install_metric_views(&host, &self.database_name, &self.table_name)?;
        } else if cmd == "flush" {
            // Drain every partition buffer into pco chunks in _chunks and
            // persist the series registry into _meta. After this the data
            // is exactly as durable as the enclosing SQLite transaction.
            self.shared.engine.flush_all().map_err(module_err)?;
        } else if cmd == "compact" {
            // Merge small/raw chunks into large high-compression chunks.
            // POC: cutoff i64::MAX makes every persisted chunk eligible.
            // Production would pass now - 3600 (the engine's
            // COMPACT_MIN_AGE_SECS recent-window rule) so narrow
            // dashboard queries keep cheap small chunks; for the POC we
            // want compaction observable immediately.
            self.shared
                .engine
                .compact_partitions(i64::MAX)
                .map_err(module_err)?;
            // F3: compaction is the natural rollup moment (both are
            // "reorganize storage" maintenance).
            self.shared.engine.rollup().map_err(module_err)?;
        } else if let Some(raw_budget) = cmd.strip_prefix("compact-step:") {
            let invalid = || {
                module_err(format!(
                    "compact-step: expected 'compact-step:<positive series>[:<positive points>:<positive bytes>][:<cutoff unix seconds>[:<positive sweep>]]', got {cmd:?}"
                ))
            };
            let parts: Vec<_> = raw_budget.trim().split(':').collect();
            if !matches!(parts.len(), 1..=5) {
                return Err(invalid());
            }
            let series: usize = parts[0].parse().map_err(|_| invalid())?;
            let (points, bytes) = if parts.len() >= 3 {
                (
                    parts[1].parse().map_err(|_| invalid())?,
                    parts[2].parse().map_err(|_| invalid())?,
                )
            } else {
                (
                    timeless_core::METRICS_COMPACTION_STEP_INPUT_POINTS,
                    timeless_core::METRICS_COMPACTION_STEP_INPUT_BYTES,
                )
            };
            // The cutoff is the sweep's: chunks whose newest sample is at or
            // past it are left for the next sweep, so that a sweep over a
            // store that is being written to can end. A sweep keeps passing
            // the same one, and is planned once for it. Without one, every
            // chunk is eligible, as the unbounded command has it.
            let cutoff_ts: i64 = match parts.len() {
                2 => parts[1].parse().map_err(|_| invalid())?,
                4 | 5 => parts[3].parse().map_err(|_| invalid())?,
                _ => i64::MAX,
            };
            // A host that names its sweep gets one rollup cycle per sweep
            // (#123); without a name, every step may begin a cycle.
            let sweep: Option<u64> = match parts.len() {
                5 => Some(
                    parts[4]
                        .parse()
                        .ok()
                        .filter(|sweep| *sweep > 0)
                        .ok_or_else(invalid)?,
                ),
                _ => None,
            };
            if series == 0 || points == 0 || bytes == 0 {
                return Err(invalid());
            }
            // One public INSERT is one SQLite transaction and therefore one
            // writer-gate hold. Bound raw-series and rollup-group work to the
            // same small budget; the server repeats this command with a pause
            // between transactions until both backlogs complete a cycle.
            let (_, _, raw_more) = self
                .shared
                .engine
                .compact_partitions_budgeted(
                    cutoff_ts,
                    timeless_core::MetricsCompactionBudget {
                        max_series: series,
                        max_input_points: points,
                        max_input_bytes: bytes,
                        max_duration: Some(COMPACT_STEP_TIME_BUDGET),
                        raw_min_chunks: RAW_COMPRESS_MIN_CHUNKS,
                    },
                )
                .map_err(module_err)?;
            let (_, _, rollup_more) = match sweep {
                Some(sweep) => self.shared.engine.rollup_bounded_for_sweep(series, sweep),
                None => self.shared.engine.rollup_bounded(series),
            }
            .map_err(module_err)?;
            return Ok(i64::from(raw_more || rollup_more));
        } else if cmd == "rollup" {
            // F3: produce settled buckets for every declared tier. A
            // no-op (0 chunks) without a rollups= ladder.
            self.shared.engine.rollup().map_err(module_err)?;
        } else if let Some(value) = cmd.strip_prefix("retention:") {
            // Change the retention window on a live store — same value
            // grammar as the CREATE arg (<n>[s|m|h|d]). Persisted for future
            // connects and applied to this engine immediately; enforcement
            // happens at the next flush/compaction boundary.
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
        } else if let Some(value) = cmd.strip_prefix("flush_interval:") {
            let seconds = validate_flush_interval(value).map_err(module_err)?;
            let host = unsafe { Connection::from_handle(self.db) }?;
            shadow_meta::save_meta_text(
                &host,
                &self.database_name,
                &self.table_name,
                "flush_interval",
                &seconds.to_string(),
            )
            .map_err(module_err)?;
            self.shared
                .engine
                .set_flush_interval_transactional(flush_interval(seconds));
        } else if let Some(value) = cmd.strip_prefix("index_cache:") {
            // Recorded for the table; the cache takes its new size when the
            // engine is next opened, not under a live one.
            let value = validate_index_cache(value).map_err(module_err)?;
            let host = unsafe { Connection::from_handle(self.db) }?;
            shadow_meta::save_meta_text(
                &host,
                &self.database_name,
                &self.table_name,
                "index_cache",
                &value,
            )
            .map_err(module_err)?;
        } else if let Some(spec) = cmd.strip_prefix("rollups:") {
            let host = unsafe { Connection::from_handle(self.db) }?;
            let spec = spec.trim();
            if spec.eq_ignore_ascii_case("none") {
                shadow_meta::delete_meta_key(
                    &host,
                    &self.database_name,
                    &self.table_name,
                    "rollups",
                )
                .map_err(module_err)?;
                self.shared.engine.set_rollups_transactional(Vec::new());
            } else {
                let (tiers, persisted) =
                    table_args::parse_rollups(spec, NATIVE_PER_SECOND).map_err(module_err)?;
                shadow_meta::save_meta_text(
                    &host,
                    &self.database_name,
                    &self.table_name,
                    "rollups",
                    &persisted,
                )
                .map_err(module_err)?;
                self.shared.engine.set_rollups_transactional(tiers);
            }
        } else if let Some(raw_budget) = cmd.strip_prefix("clear-rollups-step:") {
            if !self.shared.engine.rollup_tiers().is_empty() {
                return Err(module_err(
                    "clear-rollups-step requires rollups:none first; refusing to delete an active tier"
                        .into(),
                ));
            }
            let budget: usize = raw_budget.trim().parse().map_err(|_| {
                module_err(format!(
                    "clear-rollups-step: expected 'clear-rollups-step:<positive chunks>', got {cmd:?}"
                ))
            })?;
            if budget == 0 {
                return Err(module_err(
                    "clear-rollups-step: chunk budget must be positive".into(),
                ));
            }
            let (_deleted, more, errors) = self.shared.engine.clear_rollups_bounded(budget);
            if !errors.is_empty() {
                return Err(module_err(format!(
                    "clear-rollups-step errors: {}",
                    errors.join("; ")
                )));
            }
            return Ok(i64::from(more));
        } else if cmd == "clear-rollups" {
            if !self.shared.engine.rollup_tiers().is_empty() {
                return Err(module_err(
                    "clear-rollups requires rollups:none first; refusing to delete an active tier"
                        .into(),
                ));
            }
            let (deleted, _more, errors) = self.shared.engine.clear_rollups_batch();
            if !errors.is_empty() {
                return Err(module_err(format!(
                    "clear-rollups errors: {}",
                    errors.join("; ")
                )));
            }
            return i64::try_from(deleted)
                .map_err(|_| module_err("clear-rollups count exceeds i64::MAX".into()));
        } else if let Some(spec) = cmd.strip_prefix("delete-scope:") {
            // Delete what matches a label scope from a window. The spec is
            // `<start>:<stop>:<metric>:<filter-json>` — the filter JSON is the
            // same shape the series catalog filter takes, so an embedder can
            // compute one spec once and reuse it for reads and deletes. An
            // empty metric is a global scope. Chunks are the deletion unit:
            // a chunk straddling an edge is deleted whole, so the window is
            // widened to whole chunks.
            let mut parts = spec.splitn(4, ':');
            let start = parts
                .next()
                .ok_or_else(|| module_err(format!("delete-scope: expected 'delete-scope:<start>:<stop>:<metric>:<filter-json>', got {cmd:?}")))?
                .trim()
                .parse::<i64>()
                .map_err(|_| module_err(format!("delete-scope: bad start timestamp in {cmd:?}")))?;
            let stop = parts
                .next()
                .ok_or_else(|| module_err(format!("delete-scope: expected 'delete-scope:<start>:<stop>:<metric>:<filter-json>', got {cmd:?}")))?
                .trim()
                .parse::<i64>()
                .map_err(|_| module_err(format!("delete-scope: bad stop timestamp in {cmd:?}")))?;
            let metric = parts.next().unwrap_or_default().trim().to_string();
            let filter_json = parts.next().unwrap_or_default();
            let (eq, matchers) = crate::query_tvf::compile_filter("delete-scope", filter_json)?;
            let matching: Vec<i64> = if metric.is_empty() {
                // Global scope: walk every series and apply both filters.
                let mut ids: Vec<i64> = Vec::new();
                self.shared
                    .engine
                    .visit_series(None, &mut |id, info| {
                        if eq.iter().all(|(k, v)| info.labels.get(k) == Some(v))
                            && crate::query_tvf::matchers_pass(&info.labels, &matchers)
                        {
                            ids.push(id);
                        }
                        Ok(std::ops::ControlFlow::Continue(()))
                    })
                    .map_err(module_err)?;
                ids
            } else {
                // Metric-scoped selection: the label index narrows the
                // candidates; the returned ids already pass the filter.
                crate::query_tvf::metric_candidate_ids(
                    &self.shared.engine,
                    &metric,
                    &eq,
                    &matchers,
                )?
            };
            let outcome = self
                .shared
                .engine
                .delete_by_scope(&matching, start, stop)
                .map_err(module_err)?;
            return Ok((outcome.raw_chunks + outcome.rollup_chunks) as i64);
        } else if let Some(ts_str) = cmd.strip_prefix("prune:") {
            // Retention: drop whole chunks whose max_ts < the cutoff.
            // Block-granular deletes — one DELETE row removes a whole
            // compressed chunk (see PLAN.md "Pruning & retention").
            let ts: i64 = ts_str.trim().parse().map_err(|_| {
                module_err(format!("prune: expected 'prune:<unix_ts>', got {cmd:?}"))
            })?;
            let (_chunks, _units, errors) = self.shared.engine.delete_before(ts);
            if !errors.is_empty() {
                return Err(module_err(format!("prune errors: {}", errors.join("; "))));
            }
        } else if let Some(ts_str) = cmd.strip_prefix("prune-after:") {
            // Repair: drop whole chunks whose coverage STARTS after the cutoff,
            // raw and rollup. This is the bounded operator path for chunks
            // stored under a mistaken timestamp unit (e.g. milliseconds in a
            // seconds store), which retention can never remove because they
            // sit newer than every cutoff. Returns 1 while more rollup chunks
            // remain to sweep.
            let ts: i64 = ts_str.trim().parse().map_err(|_| {
                module_err(format!(
                    "prune-after: expected 'prune-after:<unix_ts>', got {cmd:?}"
                ))
            })?;
            let (_deleted, more, errors) = self.shared.engine.prune_after(ts);
            if !errors.is_empty() {
                return Err(module_err(format!(
                    "prune-after errors: {}",
                    errors.join("; ")
                )));
            }
            return Ok(i64::from(more));
        } else {
            return Err(module_err(format!(
                "unknown command {cmd:?}; supported: 'schema', 'flush', 'compact', \
                 'compact-step:<series>[:<points>:<bytes>][:<cutoff>[:<sweep>]]', 'rollup', \
                 'rollups:none|<ladder>', \
                 'clear-rollups', 'clear-rollups-step:<chunks>', \
                 'prune:<unix_ts>', 'prune-after:<unix_ts>', \
                 'delete-scope:<start>:<stop>:<filter-json>', \
                 'retention:<n[s|m|h|d]>', \
                 'index_cache:unbounded|<size>', 'flush_interval:off|<time>'"
            )));
        }
        Ok(0)
    }

    /// Tier 2 ingest: decode one batch blob (format v0, PLAN.md) and push
    /// every point into the engine's partition buffers in one call.
    ///
    /// All-or-nothing: the ENTIRE blob is validated — header, series
    /// table, column lengths, and every per-point series index — before a
    /// single point is written. A malformed batch is a hard error and
    /// stores nothing.
    ///
    /// Series below the 4,096-point threshold remain buffered with the Tier 1
    /// durability contract. Series reaching it are drained through the
    /// engine's existing pending-flush path before the statement commits.
    /// Returns the point count as the synthetic rowid so callers can
    /// sanity-check via last_insert_rowid().
    fn ingest_batch(&mut self, blob: &[u8]) -> Result<i64> {
        // ── 1. Header (12 bytes, all little-endian) ──────────────────
        let mut r = BatchReader::new(blob);
        let version = r.u8("version")?;
        if version != 0x01 {
            return Err(module_err(format!(
                "batch blob: unsupported version 0x{version:02x} (this build speaks v0 = 0x01)"
            )));
        }
        let flags = r.u8("flags")?;
        if flags != 0 {
            return Err(module_err(format!(
                "batch blob: unknown flags 0x{flags:02x} (v0 defines none; must be 0)"
            )));
        }
        let reserved = r.take(2, "reserved header bytes")?;
        if reserved[0] != 0 || reserved[1] != 0 {
            return Err(module_err(format!(
                "batch blob: reserved bytes must be zero (got {:02x}{:02x})",
                reserved[0], reserved[1]
            )));
        }
        let n_series = r.u32("n_series")? as usize;
        let n_points = r.u32("n_points")? as usize;

        // ── 2. Series table: n_series × { name, labels-JSON } ────────
        // Every entry needs at least two u32 length fields. Prove the blob
        // can contain that much structure before allowing its count to drive
        // an allocation, then keep allocation failure on the SQLite-error
        // path instead of letting it abort the host.
        validate_named_series_count(n_series, r.remaining())?;
        let mut entries: Vec<(String, Labels)> = Vec::new();
        entries.try_reserve(n_series).map_err(|_| {
            module_err(format!(
                "batch blob: cannot allocate series table for {n_series} entries"
            ))
        })?;
        for i in 0..n_series {
            let name_len = r.u32("series name length")? as usize;
            let name_bytes = r.take(name_len, "series name")?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| {
                    module_err(format!("batch blob: series {i}: name is not valid UTF-8"))
                })?
                .to_owned();

            let labels_len = r.u32("series labels length")? as usize;
            let labels_bytes = r.take(labels_len, "series labels")?;
            // Empty labels field = no labels; otherwise it must be the
            // same flat JSON object Tier 1 accepts (same parser, so the
            // two tiers can never disagree about what a label set means).
            let labels: Labels = if labels_bytes.is_empty() {
                BTreeMap::new()
            } else {
                let txt = std::str::from_utf8(labels_bytes).map_err(|_| {
                    module_err(format!(
                        "batch blob: series {i}: labels are not valid UTF-8"
                    ))
                })?;
                parse_labels_json(txt)
                    .map_err(|e| module_err(format!("batch blob: series {i}: {e}")))?
                    .into_iter()
                    .collect() // HashMap -> BTreeMap (engine's Labels)
            };
            entries.push((name, labels));
        }

        // ── 3. The three columnar sections, sized exactly by n_points ─
        // take() bounds-checks each one, so a truncated blob fails with a
        // message naming the section that fell short.
        let idx_bytes = r.take_array(n_points, 4, "per-point series index column")?;
        let ts_bytes = r.take_array(n_points, 8, "timestamp column")?;
        let val_bytes = r.take_array(n_points, 8, "value column")?;
        if r.remaining() != 0 {
            return Err(module_err(format!(
                "batch blob: {} trailing byte(s) after value column (corrupt or wrong n_points)",
                r.remaining()
            )));
        }

        // ── 4. Validate EVERY series index before writing anything ───
        // (all-or-nothing contract: write_batch_raw below cannot be
        // un-done, so nothing may reach it until the whole batch checks
        // out).
        for (i, chunk) in idx_bytes.as_chunks::<4>().0.iter().enumerate() {
            let idx = u32::from_le_bytes(*chunk) as usize;
            if idx >= n_series {
                return Err(module_err(format!(
                    "batch blob: point {i}: series index {idx} out of range \
                     (series table has {n_series} entries); batch rejected"
                )));
            }
        }

        // ── 5. Resolve the whole series table in ONE registry pass ───
        let sids = self
            .shared
            .engine
            .resolve_series_batch(&entries)
            .map_err(module_err)?;

        // ── 6. Scatter points into per-series runs and append once ──
        // Counting sort on the dense series index: one partition lookup,
        // one reserve+extend, and one memory update per series instead of
        // per point. No intermediate byte packing — columns decode
        // straight into the flat per-series runs. All-or-nothing holds:
        // every index was validated in step 4 (and rechecked below).
        let mut counts: Vec<usize> = Vec::new();
        counts.try_reserve_exact(n_series).map_err(|_| {
            module_err(format!(
                "batch blob: cannot allocate series counts for {n_series} entries"
            ))
        })?;
        counts.resize(n_series, 0);
        for chunk in idx_bytes.as_chunks::<4>().0 {
            let idx = u32::from_le_bytes(*chunk) as usize;
            *counts.get_mut(idx).ok_or_else(|| {
                module_err(format!("batch blob: series index {idx} out of range"))
            })? += 1;
        }
        let mut starts: Vec<usize> = Vec::new();
        starts
            .try_reserve_exact(n_series.saturating_add(1))
            .map_err(|_| module_err("batch blob: cannot allocate series run table".into()))?;
        let mut acc = 0usize;
        starts.push(0);
        for &c in &counts {
            acc = acc
                .checked_add(c)
                .ok_or_else(|| module_err("batch blob: point count overflows run table".into()))?;
            starts.push(acc);
        }
        let mut flat_ts: Vec<i64> = Vec::new();
        flat_ts.try_reserve_exact(n_points).map_err(|_| {
            module_err(format!(
                "batch blob: cannot allocate timestamp run for {n_points} points"
            ))
        })?;
        flat_ts.resize(n_points, 0);
        let mut flat_val: Vec<f64> = Vec::new();
        flat_val.try_reserve_exact(n_points).map_err(|_| {
            module_err(format!(
                "batch blob: cannot allocate value run for {n_points} points"
            ))
        })?;
        flat_val.resize(n_points, 0.0);
        let mut pos: Vec<usize> = Vec::new();
        pos.try_reserve_exact(n_series)
            .map_err(|_| module_err("batch blob: cannot allocate series write cursors".into()))?;
        pos.extend_from_slice(
            starts
                .get(..n_series)
                .ok_or_else(|| module_err("batch blob: series run table is short".into()))?,
        );
        for i in 0..n_points {
            let idx = u32::from_le_bytes(BatchReader::fixed::<4>(
                idx_bytes,
                i,
                "series index column",
            )?) as usize;
            let slot = pos.get_mut(idx).ok_or_else(|| {
                module_err(format!(
                    "batch blob: point {i}: series index {idx} out of range"
                ))
            })?;
            let ts = i64::from_le_bytes(BatchReader::fixed::<8>(ts_bytes, i, "timestamp column")?);
            // Values stay opaque 8-byte payloads: from_bits/to_bits round-trips
            // without interpreting the float, so NaN payloads survive byte-exact.
            let val = f64::from_bits(u64::from_le_bytes(BatchReader::fixed::<8>(
                val_bytes,
                i,
                "value column",
            )?));
            if let (Some(slot_ts), Some(slot_val)) =
                (flat_ts.get_mut(*slot), flat_val.get_mut(*slot))
            {
                *slot_ts = ts;
                *slot_val = val;
            } else {
                return Err(module_err(format!(
                    "batch blob: point {i}: run slot out of range"
                )));
            }
            *slot += 1;
        }
        self.shared
            .engine
            .write_batch_partitioned(&sids, &starts, &flat_ts, &flat_val)
            .map_err(module_err)?;
        self.after_ingest()?;

        Ok(n_points as i64)
    }

    /// Resolved-series batch v1 (version byte 0x02). This is the embedded
    /// host fast path: resolve each durable catalog id once, then send only
    /// columnar ids/timestamps/value bits on subsequent batches.
    ///
    /// Layout, little-endian:
    ///   version:u8=2, flags:u8=0, reserved:u16=0, n_points:u32,
    ///   series_id:i64[n], ts:i64[n], value_bits:u64[n].
    fn ingest_resolved_batch(&mut self, blob: &[u8]) -> Result<i64> {
        let mut r = BatchReader::new(blob);
        let version = r.u8("version")?;
        if version != 0x02 {
            return Err(module_err(format!(
                "resolved batch: unsupported version 0x{version:02x}"
            )));
        }
        let flags = r.u8("flags")?;
        if flags != 0 {
            return Err(module_err(format!(
                "resolved batch: unknown flags 0x{flags:02x}; must be 0"
            )));
        }
        let reserved = r.take(2, "reserved header bytes")?;
        if reserved[0] != 0 || reserved[1] != 0 {
            return Err(module_err(format!(
                "resolved batch: reserved bytes must be zero (got {:02x}{:02x})",
                reserved[0], reserved[1]
            )));
        }
        let n_points = r.u32("n_points")? as usize;
        let column_bytes = n_points
            .checked_mul(8)
            .ok_or_else(|| module_err("resolved batch: point count overflows this host".into()))?;
        let sid_bytes = r.take(column_bytes, "series id column")?;
        let ts_bytes = r.take(column_bytes, "timestamp column")?;
        let val_bytes = r.take(column_bytes, "value column")?;
        if r.remaining() != 0 {
            return Err(module_err(format!(
                "resolved batch: {} trailing byte(s) after value column",
                r.remaining()
            )));
        }

        // Validate all ids before mutating any partition buffer, and
        // renumber them dense for the counting-sort scatter below.
        let mut dense_of: HashMap<i64, usize> = HashMap::new();
        let mut uniq: Vec<i64> = Vec::new();
        for bytes in sid_bytes.as_chunks::<8>().0 {
            let sid = i64::from_le_bytes(*bytes);
            if let std::collections::hash_map::Entry::Vacant(e) = dense_of.entry(sid) {
                e.insert(uniq.len());
                uniq.push(sid);
            }
        }
        // One catalog check for the batch's distinct ids, not one a point.
        if let Some(sid) = self
            .shared
            .engine
            .first_missing_series(&uniq)
            .map_err(module_err)?
        {
            let i = sid_bytes
                .as_chunks::<8>()
                .0
                .iter()
                .position(|bytes| i64::from_le_bytes(*bytes) == sid)
                .unwrap_or(0);
            return Err(module_err(format!(
                "resolved batch: point {i}: unknown series id {sid}; batch rejected"
            )));
        }
        if uniq.len() > n_points {
            return Err(module_err(
                "resolved batch: more distinct series than points".into(),
            ));
        }

        let n_dense = uniq.len();
        let mut counts: Vec<usize> = Vec::new();
        counts
            .try_reserve_exact(n_dense)
            .map_err(|_| module_err("resolved batch: cannot allocate series counts".into()))?;
        counts.resize(n_dense, 0);
        for bytes in sid_bytes.as_chunks::<8>().0 {
            let sid = i64::from_le_bytes(*bytes);
            // Validated + interned in the loop above.
            let d = dense_of
                .get(&sid)
                .copied()
                .ok_or_else(|| module_err(format!("resolved batch: series id {sid} vanished")))?;
            *counts.get_mut(d).ok_or_else(|| {
                module_err(format!("resolved batch: series id {sid} out of range"))
            })? += 1;
        }
        let mut starts: Vec<usize> = Vec::new();
        starts
            .try_reserve_exact(n_dense.saturating_add(1))
            .map_err(|_| module_err("resolved batch: cannot allocate series run table".into()))?;
        let mut acc = 0usize;
        starts.push(0);
        for &c in &counts {
            acc = acc.checked_add(c).ok_or_else(|| {
                module_err("resolved batch: point count overflows run table".into())
            })?;
            starts.push(acc);
        }
        let mut flat_ts: Vec<i64> = Vec::new();
        flat_ts.try_reserve_exact(n_points).map_err(|_| {
            module_err(format!(
                "resolved batch: cannot allocate timestamp run for {n_points} points"
            ))
        })?;
        flat_ts.resize(n_points, 0);
        let mut flat_val: Vec<f64> = Vec::new();
        flat_val.try_reserve_exact(n_points).map_err(|_| {
            module_err(format!(
                "resolved batch: cannot allocate value run for {n_points} points"
            ))
        })?;
        flat_val.resize(n_points, 0.0);
        let mut pos: Vec<usize> = Vec::new();
        pos.try_reserve_exact(n_dense).map_err(|_| {
            module_err("resolved batch: cannot allocate series write cursors".into())
        })?;
        pos.extend_from_slice(
            starts
                .get(..n_dense)
                .ok_or_else(|| module_err("resolved batch: series run table is short".into()))?,
        );
        for i in 0..n_points {
            let sid = i64::from_le_bytes(BatchReader::fixed::<8>(
                sid_bytes,
                i,
                "resolved batch series id column",
            )?);
            let d = dense_of.get(&sid).copied().ok_or_else(|| {
                module_err(format!(
                    "resolved batch: point {i}: unknown series id {sid}"
                ))
            })?;
            let slot = pos.get_mut(d).ok_or_else(|| {
                module_err(format!("resolved batch: point {i}: run slot out of range"))
            })?;
            let ts = i64::from_le_bytes(BatchReader::fixed::<8>(
                ts_bytes,
                i,
                "resolved batch timestamp column",
            )?);
            let val = f64::from_bits(u64::from_le_bytes(BatchReader::fixed::<8>(
                val_bytes,
                i,
                "resolved batch value column",
            )?));
            if let (Some(slot_ts), Some(slot_val)) =
                (flat_ts.get_mut(*slot), flat_val.get_mut(*slot))
            {
                *slot_ts = ts;
                *slot_val = val;
            } else {
                return Err(module_err(format!(
                    "resolved batch: point {i}: run slot out of range"
                )));
            }
            *slot += 1;
        }
        self.shared
            .engine
            .write_batch_partitioned(&uniq, &starts, &flat_ts, &flat_val)
            .map_err(module_err)?;
        self.after_ingest()?;
        Ok(n_points as i64)
    }

    /// Prometheus text-exposition ingest: the blob is a raw scrape body
    /// (`curl target:9100/metrics`), parsed and buffered in one fused
    /// pass by the engine. The scraping LOOP stays external by design —
    /// cron/curl/Elixir drive it; the vtab is passive.
    ///
    /// ── UNIT DECISION (see module docs): default_ts is EPOCH SECONDS ─
    /// engine.ingest_prometheus divides explicit millisecond timestamps
    /// (the Prometheus wire unit) by 1000, so within one body explicit
    /// timestamps come out as seconds. Passing wall-clock seconds for
    /// the timestamp-less samples is therefore the ONLY choice that
    /// keeps a single body — and the whole table — internally
    /// consistent. (ts is opaque i64 to the engine; consistency is the
    /// contract, not the unit itself.)
    ///
    /// Error semantics (engine contract, documented in module docs):
    /// malformed lines are counted, not fatal; NaN/Inf are valid samples —
    /// partial success succeeds silently, matching how a real
    /// Prometheus server treats a scrape. Only "zero samples AND at
    /// least one error" is rejected: that body was not exposition text.
    ///
    /// Like the batch path, this flushes only series which reach the engine's
    /// 4,096-point threshold; smaller buffers retain the Tier 1 durability
    /// contract. Returns the sample count as the synthetic rowid, visible via
    /// last_insert_rowid().
    fn ingest_prometheus_text(&self, body: &[u8]) -> Result<i64> {
        // Wall clock in EPOCH SECONDS (the unit decision above). A
        // pre-1970 system clock would make duration_since fail; falling
        // back to 0 keeps ingest alive on such a broken clock (ts 0 is
        // as good as any other wrong answer there).
        let default_ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        let (count, errors) = self
            .shared
            .engine
            .ingest_prometheus(body, default_ts)
            .map_err(module_err)?;

        if count == 0 && errors > 0 {
            return Err(module_err(format!(
                "prometheus body: 0 samples ingested, {errors} malformed line(s)"
            )));
        }
        self.after_ingest()?;
        Ok(count as i64)
    }
}

// ---------------------------------------------------------------------------
// Batch blob format v0 reader (PLAN.md "Batch blob format v0")
// ---------------------------------------------------------------------------

unsafe impl<'vtab> VTab<'vtab> for MetricsTab {
    type Aux = ();
    type Cursor = MetricsCursor<'vtab>;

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

    /// Query planning: recognize the constraints we can push down and
    /// tell SQLite which ones to hand to filter() as arguments.
    ///
    /// idx_num bitmask:  1 = name equality,  2 = ts lower bound,
    ///                   4 = ts upper bound, 8 = series_id equality.
    /// argv slots are assigned in that canonical order, so filter() can
    /// decode positions from the mask alone.
    ///
    /// We deliberately do NOT set omit on any constraint: SQLite keeps
    /// double-checking each row after we return it. That makes it safe to
    /// treat strict bounds (>, <) as their inclusive cousins (>=, <=) —
    /// we may return one extra edge row, SQLite filters it back out.
    fn best_index(&self, info: &mut IndexInfo) -> Result<bool> {
        use IndexConstraintOp::*;

        // Pass 1 (immutable borrow): find the first usable constraint of
        // each kind. Column order: 0 name, 1 ts, 2 value, 3 labels,
        // 4 hidden series_id.
        let mut name_c: Option<usize> = None;
        let mut lo_c: Option<usize> = None;
        let mut hi_c: Option<usize> = None;
        let mut series_c: Option<usize> = None;
        let mut limit_c: Option<usize> = None;
        let mut offset_c: Option<usize> = None;
        let mut bounded_safe = info.num_of_order_by() == 0;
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
            match (c.column(), c.operator()) {
                (_, SQLITE_INDEX_CONSTRAINT_LIMIT) if limit_c.is_none() => limit_c = Some(i),
                (_, SQLITE_INDEX_CONSTRAINT_OFFSET) if offset_c.is_none() => offset_c = Some(i),
                (0, SQLITE_INDEX_CONSTRAINT_EQ) if name_c.is_none() => name_c = Some(i),
                (1, SQLITE_INDEX_CONSTRAINT_GE) | (1, SQLITE_INDEX_CONSTRAINT_GT)
                    if lo_c.is_none() =>
                {
                    lo_c = Some(i);
                    bounded_safe &= c.operator() == SQLITE_INDEX_CONSTRAINT_GE;
                }
                (1, SQLITE_INDEX_CONSTRAINT_LE) | (1, SQLITE_INDEX_CONSTRAINT_LT)
                    if hi_c.is_none() =>
                {
                    hi_c = Some(i);
                    bounded_safe &= c.operator() == SQLITE_INDEX_CONSTRAINT_LE;
                }
                (4, SQLITE_INDEX_CONSTRAINT_EQ) if series_c.is_none() => series_c = Some(i),
                _ => bounded_safe = false,
            }
        }
        // Pass 2 (mutable borrows): claim argv slots in canonical order.
        let mut mask: c_int = 0;
        let mut slot: c_int = 1; // argv indexes are 1-based
        if let Some(i) = name_c {
            info.constraint_usage(i).set_argv_index(slot);
            slot += 1;
            mask |= 1;
        }
        if let Some(i) = lo_c {
            info.constraint_usage(i).set_argv_index(slot);
            slot += 1;
            mask |= 2;
        }
        if let Some(i) = hi_c {
            info.constraint_usage(i).set_argv_index(slot);
            slot += 1;
            mask |= 4;
        }
        if let Some(i) = series_c {
            let mut usage = info.constraint_usage(i);
            usage.set_argv_index(slot);
            usage.set_omit(true);
            // The LIMIT below takes the next slot; sharing this one was an
            // xBestIndex malfunction (#177).
            slot += 1;
            mask |= 8;
        }
        if bounded_safe && limit_c.is_some() {
            if let Some(i) = limit_c {
                info.constraint_usage(i).set_argv_index(slot);
                slot += 1;
            }
            if let Some(i) = offset_c {
                info.constraint_usage(i).set_argv_index(slot);
            }
            info.set_idx_str(if offset_c.is_some() {
                PLAN_LIMIT_OFFSET
            } else {
                PLAN_LIMIT
            });
            info.set_estimated_rows(100);
        }

        info.set_idx_num(mask);
        // A name-equality plan touches one metric's series; a bare scan
        // touches everything. Rough costs steer the planner accordingly.
        if mask & 8 != 0 {
            info.set_estimated_cost(10.0);
            info.set_estimated_rows(100);
        } else {
            info.set_estimated_cost(if mask & 1 != 0 { 1e3 } else { 1e6 });
            info.set_estimated_rows(if mask & 1 != 0 { 1000 } else { 1_000_000 });
        }
        Ok(true)
    }

    fn open(&'vtab mut self) -> Result<Self::Cursor> {
        Ok(MetricsCursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            shared: Arc::clone(&self.shared),
            // The cursor re-binds this connection in filter(): its
            // chunk reads must run on the connection driving the scan.
            db: self.db,
            connection: self.connection,
            table_name: self.table_name.clone(),
            rows: Vec::new(),
            rowids: Default::default(),
            series: Vec::new(),
            pos: 0,
            phantom: PhantomData,
        })
    }
}

/// Defensive gate release: xDisconnect/xDestroy drop the vtab instance,
/// and the normal paths (commit/rollback) have already released by
/// then — but if SQLite ever tears a vtab down mid-transaction, a
/// leaked holder token would lock the table for every other connection
/// until process exit. Drop makes that impossible.
impl Drop for MetricsTab {
    fn drop(&mut self) {
        self.release_write_gate();
    }
}

impl CreateVTab<'_> for MetricsTab {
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

    /// DROP TABLE removes the shadow tables. The registry entry is left
    /// untouched until its Weak dies: rollback reconnects with the restored
    /// instance_id, while committed recreate receives a new identity.
    fn destroy(&self) -> Result<()> {
        shared::pin_for_drop(self.db, self.connection, &self.key, &self.shared);
        let _bind = DbGuard::bind(self.db);
        let host = unsafe { Connection::from_handle(self.db) }?;
        schema::drop_objects(&host, &self.database_name, &self.table_name)
            .map_err(|error| module_err(format!("remove observability schema: {error}")))?;
        host.execute_batch(&shadow_store::drop_ddl(
            &self.database_name,
            &self.table_name,
        ))
    }
}

impl UpdateVTab<'_> for MetricsTab {
    /// INSERT. argv layout: [0] NULL, [1] requested rowid, then the
    /// declared columns from index 2:
    ///   2 = name, 3 = ts, 4 = value, 5 = labels,
    ///   6 = hidden series_id, 7 = hidden command.
    fn insert(&mut self, args: &Inserts<'_>) -> Result<i64> {
        // Route this callback's store operations (flush/compact/prune
        // rows, registry saves) to the calling connection...
        let _bind = DbGuard::bind(self.db);
        // ...and make sure this connection's transaction owns the
        // shared engine. Normally already true — SQLite fired begin()
        // for this statement's transaction — this is the defensive
        // re-check (no-op when gate_held).
        self.acquire_write_gate()?;

        // The FTS5 command idiom, extended for Tier 2: a non-NULL hidden
        // column means this "insert" is NOT a data row. We dispatch on the
        // hidden column's SQLite TYPE (which we can only see through the
        // raw ValueRef — args.get::<String> would stringify blobs):
        //   TEXT → maintenance command ('flush', 'compact', ...)
        //   BLOB → binary payload, sub-dispatched on the FIRST BYTE:
        //          0x01        = named batch blob v0
        //          0x02        = resolved-series batch v1
        //          0x00, 0x03–0x08 = RESERVED future batch versions →
        //                        loud error, never mis-parsed as text
        //          anything else = Prometheus text exposition body (valid
        //                        exposition starts with a name byte, '#',
        //                        or whitespace — all ≥ 0x09)
        //   NULL → ordinary Tier 1 data row (fall through below)
        match args.iter().nth(7) {
            Some(ValueRef::Blob(blob)) => {
                return match blob.first().copied() {
                    Some(0x01) => self.ingest_batch(blob),
                    Some(0x02) => self.ingest_resolved_batch(blob),
                    Some(v @ (0x00 | 0x03..=0x08)) => Err(module_err(format!(
                        "unknown blob format: version byte 0x{v:02x} \
                         (this build speaks named batch 0x01, resolved batch 0x02, \
                          and Prometheus text)"
                    ))),
                    Some(_) => self.ingest_prometheus_text(blob),
                    None => Err(module_err(
                        "empty blob: cannot determine payload format \
                         (batch v0 starts with 0x01; Prometheus text is non-empty)"
                            .into(),
                    )),
                };
            }
            Some(ValueRef::Null) | None => {} // plain data row
            Some(_) => {
                // TEXT (or something coercible to it — anything else gets
                // rusqlite's clear InvalidType error) is a command.
                let cmd: String = args.get(7)?;
                if cmd == "resolve" {
                    let name: Option<String> = args.get(2)?;
                    let name =
                        name.ok_or_else(|| module_err("resolve requires name (TEXT)".into()))?;
                    let labels_json: Option<String> = args.get(5)?;
                    let labels: HashMap<String, String> = match labels_json {
                        Some(txt) => parse_labels_json(&txt).map_err(module_err)?,
                        None => HashMap::new(),
                    };
                    return self
                        .shared
                        .engine
                        .resolve_cached(&name, &labels)
                        .map_err(module_err);
                }
                return self.run_command(&cmd);
            }
        }

        let ts: Option<i64> = args.get(3)?;
        let Some(ts) = ts else {
            return Err(module_err("ts is required (INTEGER)".into()));
        };
        let value: Option<f64> = args.get(4)?;
        let Some(value) = value else {
            return Err(module_err("value is required (REAL)".into()));
        };
        let requested_sid: Option<i64> = args.get(6)?;
        let sid = match requested_sid {
            Some(sid) => {
                if !self.shared.engine.series_exists(sid).map_err(module_err)? {
                    return Err(module_err(format!("unknown series_id {sid}")));
                }
                sid
            }
            None => {
                let name: Option<String> = args.get(2)?;
                let name = name.ok_or_else(|| module_err("name is required (TEXT)".into()))?;
                let labels_json: Option<String> = args.get(5)?;
                let labels: HashMap<String, String> = match labels_json {
                    // Empty/whitespace labels mean no labels, matching the
                    // batch path (empty field = {}) and TVF filters.
                    Some(txt) if txt.trim().is_empty() => HashMap::new(),
                    Some(txt) => parse_labels_json(&txt).map_err(module_err)?,
                    None => HashMap::new(),
                };
                self.shared
                    .engine
                    .resolve_cached(&name, &labels)
                    .map_err(module_err)?
            }
        };
        self.shared.engine.write_point(sid, ts, value);
        self.after_ingest()?;

        // Vtab rowids here are SYNTHETIC: points live in partition
        // buffers/chunks, not addressable rows, so we just hand SQLite a
        // monotonically increasing number to satisfy the interface.
        self.rowid_counter += 1;
        Ok(self.rowid_counter)
    }

    /// The vtab is append-only: points are folded into compressed chunks
    /// and have no per-row identity to delete by.
    fn delete(&mut self, _arg: ValueRef<'_>) -> Result<()> {
        Err(module_err(
            "timeless_metrics is append-only; DELETE is not supported \
             (use INSERT INTO t(t) VALUES('prune:<unix_ts>') for retention)"
                .into(),
        ))
    }

    /// Same story for UPDATE.
    fn update(&mut self, _args: &Updates<'_>) -> Result<()> {
        Err(module_err(
            "timeless_metrics is append-only; UPDATE is not supported".into(),
        ))
    }
}

/// Real transaction semantics (PLAN.md risk R5 — FIXED):
///
/// SQLite calls xBegin before the FIRST write to the vtab in ANY
/// transaction — verified empirically: in autocommit mode every bare
/// INSERT statement gets its own xBegin/xSync/xCommit bracket, and an
/// explicit BEGIN...COMMIT gets exactly one for all its statements.
/// (SELECTs never trigger xBegin. One quirk seen in the wild: CREATE
/// VIRTUAL TABLE produces a lone xCommit with no matching xBegin —
/// txn_commit on an inactive journal is a deliberate no-op.) That
/// per-statement reality is why Engine::txn_begin is O(active
/// partitions) marks into reused, capacity-retaining collections — it
/// is on the autocommit hot path.
///
/// - begin(): activate the engine's transaction journal. From here,
///   buffered-point growth, intra-txn flush/compact/prune index
///   mutations, and pre-txn points drained by an intra-txn flush are
///   all recorded.
/// - commit(): drop the journal — the host transaction just made the
///   shadow-table side permanent, and engine memory already reflects
///   it. We still do NOT flush per-commit: a flush per tiny transaction
///   would produce confetti chunks and defeat the buffering design.
///   Durability of buffered points still begins at 'flush'.
/// - rollback(): undo engine memory to mirror what the host rollback
///   did to the shadow tables — txn-era buffered points vanish, index
///   entries for rolled-back chunk rows are removed (no dangling locs),
///   entries whose rows were restored come back, and pre-txn points
///   drained by an intra-txn flush return to the buffer.
///
/// ALL commands (`flush`, `compact`, `prune:<ts>`, rollup configuration and
/// cleanup) are allowed inside explicit transactions and roll back fully —
/// the journal covers their index/configuration mutations, and their row/meta
/// mutations ride the host transaction.
///
/// SAVEPOINT ADDITION — rusqlite's update_module_with_tx does not wire
/// xSavepoint/xRelease/xRollbackTo, so vtab_tx.rs fills those version-2
/// module slots. The engine keeps one undo frame per SQLite savepoint;
/// statement failures and explicit ROLLBACK TO therefore restore engine
/// memory together with the shadow rows, including authoritative series
/// rows first created inside the rolled-back frame.
/// R4 ADDITION — the writer gate brackets the journal: begin() takes
/// the shared engine's gate BEFORE activating the journal, and
/// commit()/rollback() release it after closing the journal. Why here
/// and not at the first insert: SQLite fires xBegin on connection B
/// before B's first xUpdate, and txn_begin() RESETS the journal — if B
/// could reach it while A's transaction is journaling, A's rollback
/// state would be clobbered. Gating xBegin keeps the engine-global
/// journal provably single-writer, and it is still lazy in the way
/// that matters: xBegin only fires for transactions that WRITE to this
/// vtab, so reads never wait. A blocked begin() times out after 5s
/// with a busy-style error (see shared.rs for the deadlock analysis).
impl TransactionVTab<'_> for MetricsTab {
    fn begin(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        self.pending_catalog_generation = None;
        self.acquire_write_gate()?;
        if let Err(err) = self.shared.engine.refresh_authoritative_state() {
            self.release_write_gate();
            return Err(module_err(err));
        }
        // Another process may have changed the retention or the ladder
        // since this one last wrote.
        if let Err(err) = self.reload_configuration() {
            self.release_write_gate();
            return Err(err);
        }
        self.shared.engine.txn_begin();
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            // The transaction is committing: its points become rows now,
            // inside it, so that what commits is what was written. SQLite
            // has stopped calling savepoint hooks by this point, and a
            // failure here fails the commit and rolls the transaction
            // back.
            let _rowid = shared::KeepLastInsertRowid::of(self.db);
            self.store_buffered()?;
            self.self_maintain();
            // xSync is the prepare phase: all virtual-table writes are done,
            // the caller sees its own uncommitted shadow rows, and SQLite's
            // write transaction still excludes another writer. Capturing now
            // avoids the post-commit race that reading the token in xCommit
            // would introduce. A later commit publishes it; rollback drops it.
            self.pending_catalog_generation = self
                .shared
                .engine
                .capture_catalog_generation()
                .map_err(module_err)?;
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        // Only the gate holder may close the journal: an xCommit that
        // arrives WITHOUT a gated xBegin on this connection (the lone
        // xCommit SQLite emits at CREATE VIRTUAL TABLE is the known
        // case) must not touch a journal that may belong to ANOTHER
        // connection's in-flight transaction.
        if self.gate_held {
            let generation = self.pending_catalog_generation.take();
            self.shared.engine.txn_commit_published(generation);
            self.release_write_gate();
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        let _bind = DbGuard::bind(self.db);
        // Same holder-only rule as commit().
        if self.gate_held {
            self.pending_catalog_generation = None;
            self.shared.engine.txn_rollback();
            self.release_write_gate();
        }
        Ok(())
    }
}

impl SavepointVTab for MetricsTab {
    // Each hook first asks whether it was fired by one of the extension's
    // own statements (see `shared::in_callback`): a statement journal that
    // SQLite opened for the store's DML in the middle of an engine
    // operation is not a savepoint of the host's, and the engine is not to
    // be re-entered for it.
    fn savepoint(&mut self, id: c_int) -> std::result::Result<(), String> {
        if shared::in_callback() {
            return Ok(());
        }
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            // What has been written so far is stored before the savepoint
            // opens, so the rows are outside it: rolling back to it undoes
            // only what is written after, and the engine has nothing of
            // its own to put back.
            let _rowid = shared::KeepLastInsertRowid::of(self.db);
            self.shared
                .engine
                .flush_all()
                .map_err(|error| format!("store points before savepoint {id}: {error}"))?;
            self.shared.engine.txn_savepoint(id);
        }
        Ok(())
    }

    fn release(&mut self, id: c_int) -> std::result::Result<(), String> {
        if shared::in_callback() {
            return Ok(());
        }
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_release(id);
        }
        Ok(())
    }

    fn rollback_to(&mut self, id: c_int) -> std::result::Result<(), String> {
        if shared::in_callback() {
            return Ok(());
        }
        let _bind = DbGuard::bind(self.db);
        if self.gate_held {
            self.shared.engine.txn_rollback_to(id);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The cursor (one per active SELECT scan)
// ---------------------------------------------------------------------------

/// One output row, fully materialized at filter() time.
/// One point of a scan: 24 bytes. The series' name and labels are held
/// once per series, not copied into every row (#184).
struct OutRow {
    ts: i64,
    value: f64,
    /// Index into the cursor's `series`.
    series: u32,
}

/// The identity of a series a scan returned points for.
struct SeriesRow {
    series_id: i64,
    name: String,
    labels_json: String,
}

#[repr(C)]
pub struct MetricsCursor<'vtab> {
    base: ffi::sqlite3_vtab_cursor,
    shared: Arc<SharedEngine<Engine>>,
    /// The connection driving this scan — filter() binds it so the
    /// engine's chunk reads run on the caller (see shared.rs).
    db: *mut ffi::sqlite3,
    connection: shared::ConnectionIdentity,
    table_name: String,
    rows: Vec<OutRow>,
    /// Content rowids, stable across the scans of one statement (#261).
    rowids: crate::rowid::ContentRowids,
    series: Vec<SeriesRow>,
    pos: usize,
    /// Ties the cursor lifetime to its vtab so Rust prevents use-after-free.
    phantom: PhantomData<&'vtab MetricsTab>,
}

impl MetricsCursor<'_> {
    /// Query one durable catalog handle without enumerating a metric's series.
    /// An optional name constraint is intersected here before any chunk read.
    #[allow(clippy::too_many_arguments)]
    fn collect_series(
        &self,
        series_id: i64,
        expected_name: Option<&str>,
        t0: i64,
        t1: i64,
        capacity: Option<usize>,
        series: &mut Vec<SeriesRow>,
        rows: &mut Vec<OutRow>,
    ) -> Result<()> {
        let Some((name, labels)) = self
            .shared
            .engine
            .series_info(series_id)
            .map_err(module_err)?
            .filter(|info| expected_name.is_none_or(|expected| info.metric_name == expected))
            .map(|info| (info.metric_name, info.labels))
        else {
            return Ok(());
        };

        let points = match capacity {
            Some(capacity) => self
                .shared
                .engine
                .query_range_prefix_by_id(series_id, t0, t1, capacity),
            None => self.shared.engine.query_range_by_id(series_id, t0, t1),
        }
        .map_err(module_err)?;
        push_series_points(series, rows, series_id, name, &labels, points)
    }

    /// Query every series of one metric SEQUENTIALLY on this thread.
    ///
    /// Deliberate deviation: we do NOT call engine.query_range_labeled()
    /// here. That path fans out over rayon workers, and each worker would
    /// re-enter SQLite (store.read_chunk) on the HOST connection — whose
    /// per-connection mutex THIS thread is currently holding (we are
    /// inside xFilter). Workers would block on that mutex while we block
    /// on the workers: deadlock. query_range_by_id is rayon-free, so
    /// looping it here keeps every SQLite call on the mutex-owning thread.
    fn collect_metric(
        &self,
        metric: &str,
        t0: i64,
        t1: i64,
        capacity: Option<usize>,
        series: &mut Vec<SeriesRow>,
        rows: &mut Vec<OutRow>,
    ) -> Result<()> {
        // Snapshot (series_id, labels) pairs, then drop the registry lock
        // before querying (queries take their own locks).
        let candidates: Vec<(i64, Labels)> = self
            .shared
            .engine
            .select_series(metric, &BTreeMap::new())
            .map_err(module_err)?;

        let start = rows.len();
        if capacity.is_none() {
            // Unbounded: batched reads. A read a series at a time compiled
            // the store's chunk statement once a series, because every
            // store call borrows the connection afresh and so starts with
            // an empty statement cache; a batch reads up to
            // SCAN_BATCH_SERIES series with one statement.
            for batch in candidates.chunks(SCAN_BATCH_SERIES) {
                let ids: Vec<i64> = batch.iter().map(|(sid, _)| *sid).collect();
                let results = self
                    .shared
                    .engine
                    .query_range_batch_by_id(&ids, t0, t1)
                    .map_err(module_err)?;
                for ((sid, labels), (result_sid, points)) in batch.iter().zip(results) {
                    if *sid != result_sid {
                        return Err(module_err(format!(
                            "metrics scan: batch read returned series {result_sid} for {sid}"
                        )));
                    }
                    push_series_points(series, rows, *sid, metric.to_string(), labels, points)?;
                }
            }
            return Ok(());
        }
        for (sid, labels) in candidates {
            let remaining = capacity.map(|capacity| capacity.saturating_sub(rows.len() - start));
            if remaining == Some(0) {
                break;
            }
            let points = match remaining {
                Some(remaining) => self
                    .shared
                    .engine
                    .query_range_prefix_by_id(sid, t0, t1, remaining),
                None => self.shared.engine.query_range_by_id(sid, t0, t1),
            }
            .map_err(module_err)?;
            push_series_points(series, rows, sid, metric.to_string(), &labels, points)?;
        }
        Ok(())
    }
}

/// Series an unbounded scan reads per batch: the most the store reads
/// with one prepared statement (`ShadowTableStore::PROBE_SERIES_AT_MOST`).
const SCAN_BATCH_SERIES: usize = 256;

/// Add one series' points to a scan, its name and labels held once.
fn push_series_points(
    series: &mut Vec<SeriesRow>,
    rows: &mut Vec<OutRow>,
    series_id: i64,
    name: String,
    labels: &Labels,
    points: Vec<(i64, f64)>,
) -> Result<()> {
    if points.is_empty() {
        return Ok(());
    }
    let index = u32::try_from(series.len())
        .map_err(|_| module_err("metrics scan holds more than u32::MAX series".into()))?;
    series.push(SeriesRow {
        series_id,
        name,
        labels_json: labels_to_json(labels),
    });
    rows.reserve(points.len());
    rows.extend(points.into_iter().map(|(ts, value)| OutRow {
        ts,
        value,
        series: index,
    }));
    Ok(())
}

unsafe impl VTabCursor for MetricsCursor<'_> {
    /// Start of a scan: decode the pushed-down constraints per the
    /// best_index bitmask, materialize all matching rows, iterate.
    fn filter(&mut self, idx_num: c_int, idx_str: Option<&str>, args: &Filters<'_>) -> Result<()> {
        // Route chunk reads to the connection running this SELECT. It
        // reads that connection's snapshot and waits for no writer; if it
        // is the writer, what it has buffered is stored first.
        let _bind = DbGuard::bind(self.db);
        self.rowids.reset();
        MetricsTab::store_own_writes(&self.shared, self.db)?;
        self.shared
            .engine
            .refresh_authoritative_state()
            .map_err(module_err)?;

        // argv slots were assigned in canonical order (name, lo, hi), so
        // the mask alone tells us which positional arg is which.
        let mut arg = 0usize;
        let name: Option<String> = if idx_num & 1 != 0 {
            let v = args.get(arg)?;
            arg += 1;
            v // NULL name matches nothing, handled below
        } else {
            None
        };
        let mut impossible = idx_num & 1 != 0 && name.is_none();
        // Unconstrained bounds cover the full i64 range. A pushed NULL
        // bound makes the SQL predicate UNKNOWN, so the scan is empty.
        let t0: i64 = if idx_num & 2 != 0 {
            let v: Option<i64> = args.get(arg)?;
            arg += 1;
            match v {
                Some(v) => v,
                None => {
                    impossible = true;
                    i64::MIN
                }
            }
        } else {
            i64::MIN
        };
        let t1: i64 = if idx_num & 4 != 0 {
            let value = args.get::<Option<i64>>(arg)?;
            arg += 1;
            match value {
                Some(v) => v,
                None => {
                    impossible = true;
                    i64::MAX
                }
            }
        } else {
            i64::MAX
        };
        let series_id = if idx_num & 8 != 0 {
            let value = args.get::<Value>(arg)?;
            arg += 1;
            match integer_affinity(value) {
                Some(series_id) => Some(series_id),
                None => {
                    impossible = true;
                    None
                }
            }
        } else {
            None
        };
        let capacity = if matches!(idx_str, Some(PLAN_LIMIT | PLAN_LIMIT_OFFSET)) {
            let limit: Option<i64> = args.get(arg)?;
            arg += 1;
            let offset: Option<i64> = if idx_str == Some(PLAN_LIMIT_OFFSET) {
                args.get(arg)?
            } else {
                Some(0)
            };
            match (limit, offset) {
                (Some(0), _) => Some(0),
                (Some(limit), Some(offset)) if limit > 0 => limit
                    .checked_add(offset.max(0))
                    .and_then(|value| usize::try_from(value).ok()),
                _ => None,
            }
        } else {
            None
        };

        let mut rows = Vec::new();
        let mut series = Vec::new();
        if !impossible {
            if let Some(series_id) = series_id {
                self.collect_series(
                    series_id,
                    name.as_deref(),
                    t0,
                    t1,
                    capacity,
                    &mut series,
                    &mut rows,
                )?;
            } else if idx_num & 1 != 0 {
                // Name pushdown: only this metric's series.
                if let Some(name) = name {
                    self.collect_metric(&name, t0, t1, capacity, &mut series, &mut rows)?;
                }
            } else {
                // Full scan: every metric the registry knows about.
                let metrics = self.shared.engine.metric_names().map_err(module_err)?;
                for metric in metrics {
                    let remaining = capacity.map(|capacity| capacity.saturating_sub(rows.len()));
                    if remaining == Some(0) {
                        break;
                    }
                    self.collect_metric(&metric, t0, t1, remaining, &mut series, &mut rows)?;
                }
            }
        }

        // Deterministic output order: ts ascending, then name/labels as
        // tie-breakers (points inside one series are already ts-sorted,
        // but rows from different series interleave).
        // Rank the series by (name, labels) once, then sort the rows by
        // (ts, rank): the same order, without comparing strings per row.
        let mut order: Vec<usize> = (0..series.len()).collect();
        order.sort_by(|&a, &b| {
            (&series[a].name, &series[a].labels_json)
                .cmp(&(&series[b].name, &series[b].labels_json))
        });
        let mut rank = vec![0_u32; series.len()];
        for (position, index) in order.into_iter().enumerate() {
            rank[index] = position as u32;
        }
        rows.sort_by_key(|row| (row.ts, rank[row.series as usize]));

        self.rows = rows;
        self.series = series;
        self.pos = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.pos += 1;
        self.rowids.advance();
        Ok(())
    }

    fn eof(&self) -> bool {
        self.pos >= self.rows.len()
    }

    fn column(&self, ctx: &mut Context, i: c_int) -> Result<()> {
        // `eof` guards the position, but a desync must be a SQL error,
        // never a Rust panic across the FFI boundary.
        let row = self
            .rows
            .get(self.pos)
            .ok_or_else(|| module_err("metrics cursor has no current row".into()))?;
        let series = self
            .series
            .get(row.series as usize)
            .ok_or_else(|| module_err("metrics cursor row has no series".into()))?;
        match i {
            0 => ctx.set_result(&series.name),
            1 => ctx.set_result(&row.ts),
            2 => ctx.set_result(&row.value),
            3 => ctx.set_result(&series.labels_json),
            4 => ctx.set_result(&series.series_id),
            // 5 = the hidden command column: always NULL when read.
            _ => ctx.set_result(&Null),
        }
    }

    /// A rowid from the point's content (series id, ts, value bits), not
    /// its scan position: a MULTI-INDEX OR merges scans by rowid (#261).
    fn rowid(&self) -> Result<i64> {
        let row = self
            .rows
            .get(self.pos)
            .ok_or_else(|| module_err("metrics cursor has no current row".into()))?;
        let series = self
            .series
            .get(row.series as usize)
            .ok_or_else(|| module_err("metrics cursor row has no series".into()))?;
        Ok(self
            .rowids
            .rowid((&series.series_id, row.ts, row.value.to_bits())))
    }
}

#[cfg(test)]
mod tests {
    use super::validate_named_series_count;
    use rusqlite::Error;

    #[test]
    fn named_batch_rejects_unrepresentable_series_table_before_allocation() {
        let error = validate_named_series_count(u32::MAX as usize, 0).unwrap_err();
        let Error::ModuleError(message) = error else {
            panic!("expected module error");
        };
        assert!(
            message.contains("n_series overflows minimum series table length")
                || (message.contains("4294967295 series require at least")
                    && message.contains("but only 0 remain"))
        );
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

    #[test]
    fn schema_installs_series_and_latest() {
        // Phase 4 (#22 MVP): series catalog plus latest values over the
        // public TVFs and base table, inventoried exactly.
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE metrics USING timeless_metrics;")
            .unwrap();
        assert_eq!(
            inventory_names(&db),
            vec![
                ("timeless_metrics_latest".to_string(), "view".to_string(), 1),
                (
                    "timeless_metrics_series".to_string(),
                    "table".to_string(),
                    2
                ),
            ]
        );
        // Same series, labels in different key order across inserts:
        // canonical grouping must keep it one series.
        db.execute_batch(
            "INSERT INTO metrics(name, ts, value, labels) VALUES \
             ('cpu', 1700000000, 1.5, '{\"host\":\"a\",\"region\":\"x\"}'); \
             INSERT INTO metrics(name, ts, value, labels) VALUES \
             ('cpu', 1700000060, 2.5, '{\"region\":\"x\",\"host\":\"a\"}'); \
             INSERT INTO metrics(name, ts, value, labels) VALUES \
             ('mem', 1700000000, 512.0, '{\"host\":\"a\"}');",
        )
        .unwrap();
        db.execute("INSERT INTO metrics(metrics) VALUES ('flush');", [])
            .unwrap();

        let series: Vec<(String, String)> = db
            .prepare("SELECT name, labels FROM timeless_metrics_series ORDER BY name, labels;")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            series,
            vec![
                (
                    "cpu".to_string(),
                    "{\"host\":\"a\",\"region\":\"x\"}".to_string()
                ),
                ("mem".to_string(), "{\"host\":\"a\"}".to_string()),
            ]
        );

        let latest: Vec<(String, i64, f64, String)> = db
            .prepare("SELECT name, ts, value, ts_time FROM timeless_metrics_latest;")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(latest.len(), 2, "one row per series: {latest:?}");
        let cpu = latest.iter().find(|row| row.0 == "cpu").unwrap();
        assert_eq!((cpu.1, cpu.2), (1700000060, 2.5), "newest wins");
        assert!(
            cpu.3.starts_with("2023-") && cpu.3.ends_with(".000Z"),
            "friendly UTC seconds: {}",
            cpu.3
        );
    }

    #[test]
    fn schema_drop_removes_owned_views() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE metrics USING timeless_metrics; \
             CREATE TABLE user_data(id INTEGER);",
        )
        .unwrap();
        db.execute_batch("DROP TABLE metrics;").unwrap();
        let names: Vec<String> = db
            .prepare("SELECT name FROM sqlite_master ORDER BY name;")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            !names.iter().any(|n| n.starts_with("timeless_metrics_")),
            "{names:?}"
        );
        assert!(names.contains(&"user_data".to_string()));
        assert!(inventory_names(&db).is_empty());
    }

    use rusqlite::params;

    fn series_rows(db: &Connection, table: &str) -> Vec<String> {
        db.prepare(&format!("SELECT name FROM {table}_series ORDER BY name"))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn stat(db: &Connection, table: &str, key: &str) -> i64 {
        db.query_row(
            "SELECT value FROM timeless_stats(?1) WHERE key = ?2",
            params![table, key],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// A series retention has left nothing of goes with its last chunk:
    /// out of the catalog row, the registry, and the public views. A
    /// rollup chunk keeps it, until that expires too.
    #[test]
    fn retention_removes_a_series_with_its_last_chunk() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics(retention='100s', rollups='10s@1000s');",
        )
        .unwrap();
        let write = |name: &str, ts: i64| {
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES (?1, ?2, 1.0, '{}')",
                params![name, ts],
            )
            .unwrap();
        };
        let command = |what: &str| {
            db.execute("INSERT INTO m(m) VALUES (?1)", [what]).unwrap();
        };
        // Both begin at 1000; `kept` goes on to 1050, which settles the
        // 1000 bucket, and the rollup for both is built.
        write("gone", 1000);
        write("kept", 1000);
        write("kept", 1050);
        command("flush");
        command("compact");
        assert_eq!(series_rows(&db, "m"), ["gone", "kept"]);
        assert_eq!(stat(&db, "m", "rollup_chunks"), 2);

        // At 1200 the raw cutoff is 1100: `gone`'s only raw chunk is
        // pruned, and its rollup chunk keeps it a series.
        write("kept", 1200);
        command("flush");
        assert_eq!(
            series_rows(&db, "m"),
            ["gone", "kept"],
            "kept by its rollup"
        );
        assert_eq!(stat(&db, "m", "retention_series_removed"), 0);

        // At 2100 the rollup cutoff is 1100: the rollup goes, and with it
        // the series.
        write("kept", 2100);
        command("flush");
        assert_eq!(series_rows(&db, "m"), ["kept"]);
        assert_eq!(stat(&db, "m", "retention_series_removed"), 1);
        assert_eq!(stat(&db, "m", "series"), 1);
        let names: Vec<String> = db
            .prepare("SELECT name FROM timeless_m_series ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(names, ["kept"], "and out of the public catalog");

        // The name is free to be a new series.
        write("gone", 2100);
        command("flush");
        assert_eq!(series_rows(&db, "m"), ["gone", "kept"]);
        let points: i64 = db
            .query_row("SELECT count(*) FROM m WHERE name = 'gone'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(points, 1);
    }

    /// Removed inside a transaction that is rolled back, the series is
    /// back: its row with SQLite's rollback, its registry entry with the
    /// engine's journal, and its data readable as before.
    /// What `m` holds, as (name, ts, labels), in timestamp order.
    fn stored_points(db: &Connection) -> Vec<(String, i64, String)> {
        db.prepare("SELECT name, ts, labels FROM m ORDER BY ts")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// The newest write of a timestamp wins even when its chunk starts
    /// earlier than the older chunk holding the same timestamp (#204).
    #[test]
    fn a_newer_chunk_that_starts_earlier_wins_a_duplicate() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES ('g', 100, 1, '{}'), ('g', 200, 1, '{}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(name, ts, value, labels) VALUES ('g', 50, 9, '{}'), ('g', 200, 2, '{}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        let at_200: f64 = db
            .query_row(
                "SELECT value FROM m WHERE name = 'g' AND ts = 200",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(at_200, 2.0);
        let latest: f64 = db
            .query_row(
                "SELECT value FROM timeless_latest('m', 'g', NULL, 0, 1000)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(latest, 2.0);
    }

    /// `max_work_points` bounds what the window kernel folds — every
    /// window's samples, not just the samples read — in the row and batch
    /// forms alike (#183).
    #[test]
    fn window_work_limit_counts_every_window_fold() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 2000)
             INSERT INTO m(name, ts, value, labels) SELECT 'g', n, n, '{}' FROM i;
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        // 2,000 samples read and 2,000 grid points, but about two million
        // samples folded.
        for sql in [
            "SELECT count(*) FROM timeless_window('m', 'g', NULL, 1, 2000, 1, 2000, 'p50', NULL, 5000)",
            "SELECT count(*) FROM timeless_window_batches('m', 'g', NULL, 1, 2000, 1, 2000, 'p50', NULL, 5000)",
        ] {
            let error = db
                .query_row(sql, [], |row| row.get::<_, i64>(0))
                .unwrap_err()
                .to_string();
            assert!(error.contains("window fold points"), "{sql}: {error}");
        }
        let rows: i64 = db
            .query_row(
                "SELECT count(*) FROM timeless_window('m', 'g', NULL, 1, 2000, 100, 100, 'p50', NULL, 5000)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 20);
    }

    /// A constraint on a TVF argument column that is not its one `=` value
    /// is refused; it once returned no rows without an error (#182).
    #[test]
    fn unconsumed_argument_constraints_are_refused() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 110, 1, '{}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        for sql in [
            "SELECT count(*) FROM timeless_raw('m', 'cpu', NULL, 100, 120) WHERE tbl = 'm'",
            "SELECT count(*) FROM timeless_raw('m', 'cpu', NULL, 100, 120) WHERE start > 5",
        ] {
            let error = db
                .query_row(sql, [], |row| row.get::<_, i64>(0))
                .unwrap_err()
                .to_string();
            assert!(error.contains("takes one '=' value"), "{sql}: {error}");
        }
        let named: i64 = db
            .query_row(
                "SELECT count(*) FROM timeless_raw WHERE tbl = 'm' AND metric = 'cpu'
                   AND start = 100 AND stop = 120",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(named, 1);
    }

    /// An empty-string equality matches a series without the label, in
    /// the TVFs as in PromQL (#181).
    #[test]
    fn empty_equality_filter_matches_series_without_the_label() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            r#"CREATE VIRTUAL TABLE m USING timeless_metrics;
               INSERT INTO m(name, ts, value, labels) VALUES
                 ('g', 1, 1, '{"host":"web"}'),
                 ('g', 1, 2, '{"host":""}'),
                 ('g', 1, 3, '{"env":"prod"}');
               INSERT INTO m(m) VALUES ('flush');"#,
        )
        .unwrap();
        let count = |filter: &str| -> i64 {
            db.query_row(
                "SELECT count(*) FROM timeless_series('m', 'g', ?1)",
                [filter],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(count(r#"{"host":""}"#), 2);
        assert_eq!(count(r#"{"host":{"neq":""}}"#), 1);
        assert_eq!(count(r#"{"host":"web"}"#), 1);
    }

    /// A self-maintenance step that fails — here on an unreadable chunk —
    /// is counted and does not fail the commit that ran it, nor every
    /// commit after it (#178).
    #[test]
    fn a_failing_maintenance_step_does_not_fail_commits() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();
        // Flushed chunks, with the table's own maintenance off while they
        // are written, so none is compacted yet.
        db.execute_batch("INSERT INTO m(m) VALUES ('flush_interval:off');")
            .unwrap();
        for n in 0..6 {
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('g', ?1, 1, '{}')",
                [n * 10],
            )
            .unwrap();
            db.execute_batch("INSERT INTO m(m) VALUES ('flush');")
                .unwrap();
        }
        db.execute_batch(
            "UPDATE m_chunks SET ts_data = x'00', val_data = x'00'
              WHERE id = (SELECT min(id) FROM m_chunks);
             INSERT INTO m(m) VALUES ('flush_interval:60s');",
        )
        .unwrap();
        for n in 0..3 {
            db.execute_batch(&format!(
                "BEGIN;
                 INSERT INTO m(name, ts, value, labels) VALUES ('h', {n}, 1, '{{}}');
                 COMMIT;"
            ))
            .expect("an unrelated commit succeeds");
        }
        let h: i64 = db
            .query_row("SELECT count(*) FROM m WHERE name = 'h'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(h, 3);
        let errors: i64 = db
            .query_row(
                "SELECT value FROM timeless_stats('m') WHERE key = 'self_maintenance_errors'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(errors, 1, "tried once, then not again within the interval");
    }

    /// A series-id equality with a LIMIT (and OFFSET) plans and pages
    /// (#177: the two shared an argv slot, an xBestIndex malfunction).
    #[test]
    fn series_id_with_limit_and_offset() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES
               ('g', 1, 1, '{}'), ('g', 2, 2, '{}'), ('g', 3, 3, '{}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        let sid: i64 = db
            .query_row("SELECT series_id FROM m LIMIT 1", [], |row| row.get(0))
            .unwrap();
        let read = |sql: &str| -> Vec<i64> {
            db.prepare(sql)
                .unwrap()
                .query_map([sid], |row| row.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        assert_eq!(
            read("SELECT ts FROM m WHERE series_id = ?1 LIMIT 1"),
            vec![1]
        );
        assert_eq!(
            read("SELECT ts FROM m WHERE series_id = ?1 LIMIT 2 OFFSET 1"),
            vec![2, 3]
        );
        assert_eq!(
            read("SELECT ts FROM m WHERE series_id = ?1 AND ts >= 2 LIMIT 1"),
            vec![2]
        );
    }

    /// A work counter read by key takes the in-memory fast path; it must
    /// agree with the full stats, also when several are asked with `IN`
    /// (#172).
    #[test]
    fn work_counters_by_key_match_the_full_stats() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 100, 1, '{}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 200, 2, '{}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(m) VALUES ('compact');",
        )
        .unwrap();
        let read = |sql: &str| -> Vec<(String, i64)> {
            let mut stmt = db.prepare(sql).unwrap();
            let mut rows: Vec<(String, i64)> = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            rows.sort();
            rows
        };
        let keys = "'compaction_raw_steps', 'compaction_raw_chunks', \
                    'compaction_merge_steps', 'prometheus_ingest_errors'";
        let full: Vec<(String, i64)> = db
            .prepare("SELECT key, value FROM timeless_stats('m')")
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, rusqlite::types::Value>(1)?,
                ))
            })
            .unwrap()
            .map(Result::unwrap)
            .filter(|(key, _)| keys.contains(&format!("'{key}'")))
            .map(|(key, value)| match value {
                rusqlite::types::Value::Integer(value) => (key, value),
                other => panic!("{key}: {other:?}"),
            })
            .collect::<std::collections::BTreeMap<_, _>>()
            .into_iter()
            .collect();
        let fast = read(&format!(
            "SELECT key, value FROM timeless_stats('m') WHERE key IN ({keys})"
        ));
        assert_eq!(fast.len(), 4, "{fast:?}");
        assert_eq!(fast, full);
        assert!(
            fast.iter()
                .any(|(key, value)| key == "compaction_raw_steps" && *value > 0),
            "{fast:?}"
        );
    }

    /// Setting commands rolled back with their savepoint or transaction
    /// stop applying: a rolled-back `retention:` was still enforced later
    /// in the transaction and deleted data, and a rolled-back
    /// `flush_interval:` stayed in effect (#166).
    #[test]
    fn rolled_back_settings_stop_applying() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 100, 1, '{}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        let stat = |key: &str| -> Option<i64> {
            db.query_row(
                "SELECT value FROM timeless_stats('m') WHERE key = ?1",
                [key],
                |row| row.get(0),
            )
            .unwrap()
        };
        let flush_before = stat("flush_interval");
        db.execute_batch(
            "BEGIN;
             SAVEPOINT s;
             INSERT INTO m(m) VALUES ('retention:10s');
             INSERT INTO m(m) VALUES ('flush_interval:1s');
             ROLLBACK TO s;
             RELEASE s;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1000, 2, '{}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(m) VALUES ('compact');
             COMMIT;",
        )
        .unwrap();
        let points: i64 = db
            .query_row("SELECT count(*) FROM m", [], |row| row.get(0))
            .unwrap();
        assert_eq!(points, 2, "the rolled-back retention deleted nothing");
        assert_eq!(stat("flush_interval"), flush_before);

        db.execute_batch("BEGIN; INSERT INTO m(m) VALUES ('flush_interval:1s'); ROLLBACK;")
            .unwrap();
        assert_eq!(stat("flush_interval"), flush_before);
    }

    /// LIMIT/OFFSET pages of timeless_raw and timeless_raw_batches must
    /// partition the full answer: series were once read in id order and
    /// sorted by labels afterwards, so pages repeated and skipped rows
    /// (#165). An overwritten point must not reappear under a LIMIT (#164).
    #[test]
    fn limited_raw_reads_page_through_the_full_answer() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             INSERT INTO m(name, ts, value, labels) VALUES
               ('cpu', 100, 1, '{\"h\":\"z\"}'), ('cpu', 110, 2, '{\"h\":\"z\"}'),
               ('cpu', 120, 3, '{\"h\":\"z\"}');
             INSERT INTO m(name, ts, value, labels) VALUES
               ('cpu', 100, 4, '{\"h\":\"a\"}'), ('cpu', 110, 5, '{\"h\":\"a\"}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 100, 9, '{\"h\":\"z\"}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        let read = |sql: &str| -> Vec<String> {
            db.prepare(sql)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let raw = "SELECT json_extract(labels, '$.h') || '@' || ts || '=' || value \
                   FROM timeless_raw('m', 'cpu', NULL, 0, 1000)";
        let all = read(raw);
        assert_eq!(
            all,
            [
                "a@100=4.0",
                "a@110=5.0",
                "z@100=9.0",
                "z@110=2.0",
                "z@120=3.0"
            ]
        );
        for size in 1..=all.len() {
            let mut paged = Vec::new();
            for offset in (0..all.len()).step_by(size) {
                paged.extend(read(&format!("{raw} LIMIT {size} OFFSET {offset}")));
            }
            assert_eq!(paged, all, "pages of {size}");
        }
        let batches = "SELECT json_extract(labels, '$.h') \
                       FROM timeless_raw_batches('m', 'cpu', NULL, 0, 1000)";
        assert_eq!(read(batches), ["a", "z"]);
        assert_eq!(read(&format!("{batches} LIMIT 1")), ["a"]);
        assert_eq!(read(&format!("{batches} LIMIT 1 OFFSET 1")), ["z"]);
    }

    /// SQLite tells a virtual table only of the savepoints opened after it
    /// joins a transaction. Rolling back to one opened before (#158) must
    /// still take the points with it: they were once stored at commit under
    /// the series id the rollback had freed, so the next new series
    /// inherited them and the table could not be opened again.
    #[test]
    fn rolling_back_to_a_savepoint_older_than_the_table_drops_its_points() {
        let path = std::env::temp_dir().join(format!(
            "timeless-savepoints-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let open = || {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db
        };
        let db = open();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();
        // A multi-row INSERT opens a statement savepoint as the table joins.
        db.execute_batch(
            "BEGIN; SAVEPOINT a;
             INSERT INTO m(name, ts, value, labels)
               VALUES ('cpu', 100, 1.0, '{\"h\":\"x\"}'), ('cpu', 110, 2.0, '{\"h\":\"x\"}');
             ROLLBACK TO a; RELEASE a; COMMIT;",
        )
        .unwrap();
        // Nested savepoints, rolled back to the outer one.
        db.execute_batch(
            "BEGIN; SAVEPOINT a; SAVEPOINT b;
             INSERT INTO m(name, ts, value, labels) VALUES ('disk', 120, 3.0, '{}');
             ROLLBACK TO a; RELEASE a; COMMIT;",
        )
        .unwrap();
        // A released savepoint keeps what it wrote.
        db.execute_batch(
            "BEGIN; SAVEPOINT a;
             INSERT INTO m(name, ts, value, labels)
               VALUES ('net', 130, 4.0, '{}'), ('net', 140, 5.0, '{}');
             RELEASE a; COMMIT;",
        )
        .unwrap();
        db.execute_batch(
            "INSERT INTO m(name, ts, value, labels) VALUES ('mem', 200, 5.0, '{\"h\":\"other\"}');
             INSERT INTO m(m) VALUES ('flush');",
        )
        .unwrap();
        let expected = vec![
            ("net".to_string(), 130, "{}".to_string()),
            ("net".to_string(), 140, "{}".to_string()),
            ("mem".to_string(), 200, r#"{"h":"other"}"#.to_string()),
        ];
        assert_eq!(stored_points(&db), expected);
        drop(db);
        assert_eq!(stored_points(&open()), expected, "after reopening");
    }

    #[test]
    fn rollback_restores_a_series_retention_removed() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(retention='100s');")
            .unwrap();
        let write = |name: &str, ts: i64| {
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES (?1, ?2, 1.0, '{}')",
                params![name, ts],
            )
            .unwrap();
        };
        write("gone", 1000);
        write("kept", 1000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        let id: i64 = db
            .query_row("SELECT id FROM m_series WHERE name = 'gone'", [], |r| {
                r.get(0)
            })
            .unwrap();

        db.execute_batch("BEGIN;").unwrap();
        write("kept", 1200);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(
            series_rows(&db, "m"),
            ["kept"],
            "removed inside the transaction"
        );
        db.execute_batch("ROLLBACK;").unwrap();

        assert_eq!(series_rows(&db, "m"), ["gone", "kept"]);
        let again: i64 = db
            .query_row("SELECT id FROM m_series WHERE name = 'gone'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(again, id, "with the id it had");
        let points: Vec<i64> = db
            .prepare("SELECT ts FROM m WHERE name = 'gone'")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(points, [1000], "and its chunk, and its place in the index");
        assert_eq!(stat(&db, "m", "series"), 2);
    }

    /// Another connection on the same database sees the removal: the
    /// catalog token changes, and its next refresh drops the series.
    #[test]
    fn another_connection_sees_a_removed_series() {
        let dir = std::env::temp_dir().join(format!(
            "timeless_ext_series_removal_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("m.db");
        let writer = Connection::open(&path).unwrap();
        crate::register_telemetry(&writer).unwrap();
        writer
            .execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(retention='100s');")
            .unwrap();
        let write = |name: &str, ts: i64| {
            writer
                .execute(
                    "INSERT INTO m(name, ts, value, labels) VALUES (?1, ?2, 1.0, '{}')",
                    params![name, ts],
                )
                .unwrap();
        };
        write("gone", 1000);
        write("kept", 1000);
        writer
            .execute("INSERT INTO m(m) VALUES ('flush')", [])
            .unwrap();

        let reader = Connection::open(&path).unwrap();
        crate::register_telemetry(&reader).unwrap();
        let catalog = |db: &Connection| -> Vec<String> {
            db.prepare("SELECT name FROM timeless_m_series ORDER BY name")
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        assert_eq!(catalog(&reader), ["gone", "kept"]);

        write("kept", 1200);
        writer
            .execute("INSERT INTO m(m) VALUES ('flush')", [])
            .unwrap();
        assert_eq!(catalog(&reader), ["kept"]);
        assert_eq!(stat(&reader, "m", "series"), 1);

        drop(reader);
        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rollup chunks written a pass at a time are merged into few, and
    /// what they say does not change.
    #[test]
    fn rollup_chunks_are_merged_and_say_the_same() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(rollups='10s@0');")
            .unwrap();
        let rollup = |db: &Connection| -> Vec<(i64, f64)> {
            db.prepare(
                "SELECT ts, value FROM timeless_rollup('m', 'cpu', NULL, 10, 0, 1000000, 'sum') \
                 ORDER BY ts",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
        };
        // Twenty passes, each settling one more bucket of two samples, and
        // each writing a rollup chunk of its own: as an hourly pass does.
        let mut expected = Vec::new();
        for pass in 0..20_i64 {
            let bucket = 1000 + pass * 10;
            for (ts, value) in [(bucket, 1.0), (bucket + 5, 2.0)] {
                db.execute(
                    "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, ?2, '{}')",
                    params![ts, value],
                )
                .unwrap();
            }
            // A bucket settles once a whole bucket has passed it.
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 0.0, '{}')",
                params![bucket + 20],
            )
            .unwrap();
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('rollup')", [])
                .unwrap();
            expected.push((bucket, 3.0));
        }
        let chunks = stat(&db, "m", "rollup_chunks");
        assert!(chunks < 8, "twenty passes left {chunks} chunks, not twenty");
        assert!(stat(&db, "m", "rollup_merge_chunks_removed") >= 12);
        assert!(stat(&db, "m", "rollup_merge_chunks_written") >= 1);
        let rolled = rollup(&db);
        // The settle margin keeps the last bucket or two in raw.
        assert!(rolled.len() >= 18, "{rolled:?}");
        assert_eq!(rolled, expected[..rolled.len()], "every bucket as it was");

        // Rolled back, the pieces are back and say the same.
        let before = stat(&db, "m", "rollup_chunks");
        db.execute_batch("BEGIN;").unwrap();
        for pass in 20..30_i64 {
            let bucket = 1000 + pass * 10;
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 3.0, '{}')",
                params![bucket],
            )
            .unwrap();
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 0.0, '{}')",
                params![bucket + 20],
            )
            .unwrap();
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('rollup')", [])
                .unwrap();
        }
        assert!(rollup(&db).len() >= 28);
        db.execute_batch("ROLLBACK;").unwrap();
        assert_eq!(stat(&db, "m", "rollup_chunks"), before);
        assert_eq!(rollup(&db), rolled);
    }

    /// A shortened tier is applied at the next maintenance pass, and not
    /// once the newest sample has moved a slice of the old window.
    #[test]
    fn a_shortened_rollup_tier_is_applied_at_once() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        // A long window to begin with, so that maintenance has set its
        // floor under it.
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(rollups='10s@100000s');")
            .unwrap();
        // Twelve passes of five buckets each, so the tier is in several
        // chunks and a cutoff can fall between them.
        for pass in 0..12_i64 {
            for bucket in (0..5).map(|n| 1000 + pass * 50 + n * 10) {
                db.execute(
                    "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 1.0, '{}')",
                    params![bucket],
                )
                .unwrap();
            }
            db.execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 0.0, '{}')",
                params![1000 + pass * 50 + 60],
            )
            .unwrap();
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('compact')", [])
                .unwrap();
        }
        let buckets = |db: &Connection| -> i64 {
            db.query_row(
                "SELECT count(*) FROM timeless_rollup('m', 'cpu', NULL, 10, 0, 100000, 'sum')",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        let all = buckets(&db);
        assert!(all >= 55, "{all}");

        // Then for a hundred seconds: the next compaction
        // prunes the chunks wholly older than that behind the newest
        // sample, with nothing new written.
        db.execute("INSERT INTO m(m) VALUES ('rollups:10s@100s')", [])
            .unwrap();
        db.execute("INSERT INTO m(m) VALUES ('compact')", [])
            .unwrap();
        let left = buckets(&db);
        assert!(left < all / 2, "{left} buckets left of {all}");
    }
}

/// The series catalog on disk behind a bounded resolve cache (#132).
#[cfg(all(test, feature = "embedded"))]
mod disk_series_tests {
    use rusqlite::{params, Connection};

    fn stat(db: &Connection, table: &str, key: &str) -> i64 {
        db.query_row(
            "SELECT value FROM timeless_stats(?1) WHERE key = ?2",
            params![table, key],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn strings(db: &Connection, sql: &str) -> Vec<String> {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn strings_i64(db: &Connection, sql: &str) -> Vec<i64> {
        db.prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn write(db: &Connection, name: &str, labels: &str, ts: i64) {
        db.execute(
            "INSERT INTO m(name, ts, value, labels) VALUES (?1, ?2, 1.0, ?3)",
            params![name, ts, labels],
        )
        .unwrap();
    }

    fn fleet(db: &Connection) {
        for (name, host, env) in [
            ("cpu", "a", "prod"),
            ("cpu", "b", "prod"),
            ("cpu", "c", "dev"),
            ("mem", "a", "prod"),
        ] {
            write(
                db,
                name,
                &format!(r#"{{"host":"{host}","env":"{env}"}}"#),
                1_000,
            );
        }
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
    }

    /// Every read surface answers the same whatever the cache may hold:
    /// everything, a little, or nothing.
    #[test]
    fn reads_answer_the_same_whatever_the_cache_budget() {
        let answers = |index_cache: &str| {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch(&format!(
                "CREATE VIRTUAL TABLE m USING timeless_metrics({index_cache});"
            ))
            .unwrap();
            fleet(&db);
            vec![
                strings(&db, "SELECT value FROM timeless_label_values('m', NULL, '__name__')"),
                strings(&db, "SELECT value FROM timeless_label_values('m', NULL, 'host')"),
                strings(&db, "SELECT value FROM timeless_label_values('m', 'cpu', 'env')"),
                strings(&db, "SELECT name FROM timeless_label_names('m')"),
                strings(&db, "SELECT name FROM timeless_label_names('m', 'mem')"),
                strings(
                    &db,
                    r#"SELECT labels FROM timeless_series('m', 'cpu', '{"env":"prod"}') ORDER BY labels"#,
                ),
                strings(
                    &db,
                    r#"SELECT labels FROM timeless_series('m', 'cpu', '{"env":"prod"}', 1000, 100000) ORDER BY labels"#,
                ),
                strings(
                    &db,
                    r#"SELECT labels FROM timeless_series('m', 'cpu', '{"host":{"re":"a|c"}}') ORDER BY labels"#,
                ),
                strings(&db, "SELECT name FROM timeless_series('m') ORDER BY name, labels"),
                strings(
                    &db,
                    "SELECT name || ' ' || labels || ' ' || ts FROM m WHERE name = 'cpu' ORDER BY labels",
                ),
                vec![stat(&db, "m", "series").to_string()],
            ]
        };
        let unbounded = answers("index_cache='unbounded'");
        assert_eq!(answers("index_cache='1MB'"), unbounded);
        assert_eq!(answers("index_cache='0'"), unbounded);
        assert_eq!(unbounded[0], ["cpu", "mem"]);
        assert_eq!(unbounded[2], ["dev", "prod"]);
        assert_eq!(unbounded[10], ["4"]);
    }

    /// A zero budget caches nothing and still resolves every write to the
    /// same series.
    #[test]
    fn a_zero_budget_resolves_every_write_through_the_store() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='0');")
            .unwrap();
        for ts in 0..5 {
            write(&db, "cpu", r#"{"host":"a"}"#, 1_000 + ts);
        }
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(stat(&db, "m", "series"), 1);
        assert_eq!(stat(&db, "m", "series_resolve_cache_entries"), 0);
        let points: i64 = db
            .query_row("SELECT count(*) FROM m WHERE name = 'cpu'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(points, 5);
    }

    /// A series created inside a rolled-back transaction is gone from the
    /// catalog, the label index, and the cache.
    #[test]
    fn a_rolled_back_series_leaves_no_trace() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='1MB');")
            .unwrap();
        fleet(&db);
        db.execute_batch("BEGIN").unwrap();
        write(&db, "disk", r#"{"host":"z"}"#, 1_000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(stat(&db, "m", "series"), 5);
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(stat(&db, "m", "series"), 4);
        assert_eq!(
            strings(
                &db,
                "SELECT value FROM timeless_label_values('m', NULL, '__name__')"
            ),
            ["cpu", "mem"]
        );
        // Written again, it gets a fresh identity and is readable.
        write(&db, "disk", r#"{"host":"z"}"#, 1_000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(
            strings(&db, "SELECT labels FROM timeless_series('m', 'disk')"),
            [r#"{"host":"z"}"#]
        );
    }

    /// Retention removes a series with its last chunk from the disk
    /// catalog and its label index.
    #[test]
    fn retention_removes_a_series_from_the_disk_catalog() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics(retention='100s', index_cache='1MB');",
        )
        .unwrap();
        write(&db, "gone", r#"{"host":"a"}"#, 1_000);
        write(&db, "kept", r#"{"host":"b"}"#, 1_000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        write(&db, "kept", r#"{"host":"b"}"#, 1_200);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(stat(&db, "m", "retention_series_removed"), 1);
        assert_eq!(
            strings(
                &db,
                "SELECT value FROM timeless_label_values('m', NULL, '__name__')"
            ),
            ["kept"]
        );
        assert_eq!(
            strings(
                &db,
                "SELECT value FROM timeless_label_values('m', NULL, 'host')"
            ),
            ["b"]
        );
    }

    /// The retention command changes the window on a live store, persists
    /// it for future connects, and enforces it at the next flush.
    #[test]
    fn retention_command_changes_the_window_and_persists_it() {
        let dir = std::env::temp_dir().join(format!(
            "timeless_ext_retention_command_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("m.db");
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(retention='10000s');")
                .unwrap();
            write(&db, "cpu", r#"{"host":"a"}"#, 1_000);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            assert_eq!(stat(&db, "m", "retention"), 10_000);

            // Same grammar as the CREATE arg: an effect at the next flush.
            db.execute("INSERT INTO m(m) VALUES ('retention:1s')", [])
                .unwrap();
            assert_eq!(stat(&db, "m", "retention"), 1);

            // Advance far enough that the 1-second window prunes the chunk.
            write(&db, "cpu", r#"{"host":"a"}"#, 5_000);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            assert_eq!(stat(&db, "m", "series"), 1);
            let points: i64 = db
                .query_row("SELECT count(*) FROM m WHERE name = 'cpu'", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(points, 1, "the old point is pruned");
        }

        // The window persisted: a fresh connection sees the 1-second window
        // and enforces it, not the 10,000-second window from the CREATE.
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            assert_eq!(stat(&db, "m", "retention"), 1);
            write(&db, "cpu", r#"{"host":"b"}"#, 5_001);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            let points: i64 = db
                .query_row("SELECT count(*) FROM m WHERE name = 'cpu'", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(points, 2, "both fresh series are within the window");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A bad retention command is an error, not a silent no-op.
    #[test]
    fn retention_command_rejects_a_bad_value() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();
        let error = db
            .execute("INSERT INTO m(m) VALUES ('retention:not-a-duration')", [])
            .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("retention"), "unexpected error: {message}");
    }

    /// A scoped delete removes exactly the matched series' data in the
    /// window, and nothing else.
    #[test]
    fn delete_scope_command_removes_the_matched_series_window() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();

        // One matched series and one unrelated one, each with two points
        // in a single transaction: one chunk per series.
        db.execute_batch(
            "BEGIN;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1000, 1.0, '{\"host\":\"ohm\"}');
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 2000, 1.0, '{\"host\":\"ohm\"}');
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1000, 1.0, '{\"host\":\"wall\"}');
             INSERT INTO m(m) VALUES ('flush');
             COMMIT;",
        )
        .unwrap();

        // Delete the matched series' data in [1500, 1999] — a window inside
        // its single chunk. Whole chunks are deleted: the chunk goes with it.
        db.execute(
            "INSERT INTO m(m) VALUES ('delete-scope:1500:1999::{\"host\":\"ohm\"}')",
            [],
        )
        .unwrap();
        let chunks_deleted = db.last_insert_rowid();
        assert_eq!(chunks_deleted, 1);

        // The unrelated series is untouched; the matched series has no
        // data left and leaves the catalog with its last chunk.
        let remaining: i64 = db
            .query_row("SELECT count(*) FROM m", [], |row| row.get(0))
            .unwrap();
        assert_eq!(remaining, 1);
        let names: Vec<String> = db
            .prepare("SELECT name FROM m_series ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(names, ["cpu"]);

        let wall_points: i64 = db
            .query_row(
                "SELECT count(*) FROM m WHERE labels = '{\"host\":\"wall\"}'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(wall_points, 1);
    }

    /// The exact-metric form of a scoped delete deletes only that metric's
    /// matching series.
    #[test]
    fn delete_scope_command_honors_the_metric_scope() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();

        db.execute_batch(
            "BEGIN;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1000, 1.0, '{\"host\":\"ohm\"}');
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 2000, 1.0, '{\"host\":\"ohm\"}');
             INSERT INTO m(name, ts, value, labels) VALUES ('mem', 1000, 1.0, '{\"host\":\"ohm\"}');
             INSERT INTO m(m) VALUES ('flush');
             COMMIT;",
        )
        .unwrap();

        db.execute(
            "INSERT INTO m(m) VALUES ('delete-scope:1500:1999:cpu:{\"host\":\"ohm\"}')",
            [],
        )
        .unwrap();
        assert_eq!(db.last_insert_rowid(), 1);

        // The cpu series is gone; the mem series is untouched.
        let remaining: i64 = db
            .query_row("SELECT count(*) FROM m", [], |row| row.get(0))
            .unwrap();
        assert_eq!(remaining, 1);
        let names: Vec<String> = db
            .prepare("SELECT name FROM m_series ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(names, vec!["mem".to_string()]);
    }

    /// A bad delete-scope command is an error, not a silent no-op.
    #[test]
    fn delete_scope_command_rejects_a_bad_spec() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();
        let error = db
            .execute(
                "INSERT INTO m(m) VALUES ('delete-scope:not-a-window:1999:{}')",
                [],
            )
            .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("delete-scope"),
            "unexpected error: {message}"
        );
    }

    /// A rollup index read from disk (#144) answers as the one held in
    /// memory does, through everything that changes rollup chunks: a pass,
    /// merges, retention of a tier, a rolled-back pass, clearing. Its
    /// totals are moved, not read again, so they are checked against the
    /// rows each time.
    #[test]
    fn rollups_read_from_disk_as_from_memory() {
        let table = |index_cache: &str| {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch(&format!(
                "CREATE VIRTUAL TABLE m USING timeless_metrics(\
                 retention='500s', rollups='10s@2000s,100s@0', index_cache='{index_cache}');"
            ))
            .unwrap();
            db
        };
        let memory = table("unbounded");
        let disk = table("1MB");
        assert_eq!(stat(&disk, "m", "series_on_disk"), 1);
        let both = |sql: &str| {
            for db in [&memory, &disk] {
                db.execute_batch(sql).unwrap();
            }
        };
        let rolled = |db: &Connection, resolution: i64, agg: &str| -> Vec<(String, i64, f64)> {
            let mut statement = db
                .prepare(&format!(
                    "SELECT labels, ts, value FROM timeless_rollup('m', 'cpu', NULL, \
                     {resolution}, 0, 1000000, '{agg}') ORDER BY labels, ts"
                ))
                .unwrap();
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            rows
        };
        let agree = |when: &str| -> i64 {
            for resolution in [10, 100] {
                for agg in ["sum", "count", "max"] {
                    assert_eq!(
                        rolled(&disk, resolution, agg),
                        rolled(&memory, resolution, agg),
                        "{resolution}s {agg} {when}"
                    );
                }
            }
            for key in ["rollup_chunks", "rollup_single_bucket_chunks", "series"] {
                assert_eq!(
                    stat(&disk, "m", key),
                    stat(&memory, "m", key),
                    "{key} {when}"
                );
            }
            let (chunks, single): (i64, i64) = disk
                .query_row(
                    "SELECT COUNT(*), COALESCE(SUM(point_count = 1), 0) FROM m_chunks \
                     WHERE resolution > 0",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(stat(&disk, "m", "rollup_chunks"), chunks, "rows {when}");
            assert_eq!(
                stat(&disk, "m", "rollup_single_bucket_chunks"),
                single,
                "one-bucket rows {when}"
            );
            chunks
        };
        // Asked before there is anything, so every later total was moved.
        assert_eq!(agree("empty"), 0);

        // Many short passes: each leaves a one-bucket chunk a series a
        // tier, which the merges then put together.
        let mut most = 0;
        for round in 0..40_i64 {
            for host in ["a", "b", "c"] {
                for offset in [0, 3, 7] {
                    let sql = format!(
                        "INSERT INTO m(name, ts, value, labels) VALUES \
                         ('cpu', {}, {}, '{{\"host\":\"{host}\"}}');",
                        1_000 + round * 10 + offset,
                        round + offset
                    );
                    both(&sql);
                }
            }
            both("INSERT INTO m(m) VALUES ('flush'); INSERT INTO m(m) VALUES ('rollup');");
            most = most.max(agree("after a pass"));
        }
        assert!(agree("after the passes") > 0);
        both("INSERT INTO m(m) VALUES ('compact');");
        assert!(
            agree("after merging") < most,
            "merging put one-bucket chunks together"
        );

        // A pass that is rolled back takes its chunks with it.
        both(
            "BEGIN;
             INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1500, 1.0, '{\"host\":\"a\"}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(m) VALUES ('rollup');
             ROLLBACK;",
        );
        agree("after a rollback");

        // Far enough ahead that the 10 s tier's window has passed. A tier
        // loses whole chunks, so what is checked is that it lost some.
        let fine_before = rolled(&disk, 10, "count").len();
        // The raw samples are past their own, shorter window too: a tier
        // whose raw samples remain is rolled up again by the next pass.
        both(
            "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 9000, 1.0, '{\"host\":\"a\"}');
             INSERT INTO m(m) VALUES ('flush');
             INSERT INTO m(m) VALUES ('rollup');",
        );
        agree("after a tier's retention");
        assert!(
            rolled(&disk, 10, "count").len() < fine_before,
            "the 10 s tier keeps 2,000 s"
        );
        assert!(
            !rolled(&disk, 100, "count").is_empty(),
            "the 100 s tier keeps all"
        );

        both(
            "INSERT INTO m(m) VALUES ('rollups:none'); INSERT INTO m(m) VALUES ('clear-rollups');",
        );
        assert_eq!(agree("after clearing"), 0);
    }

    /// A disk index's totals are moved by each flush and compaction rather
    /// than read again (a scan of every raw chunk row per write, #144), so
    /// they must stay what the rows say through every way the rows change.
    #[test]
    fn disk_chunk_totals_follow_the_rows() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics(retention='10000s', index_cache='1MB');",
        )
        .unwrap();
        let agree = |when: &str| {
            let (chunks, points, oldest, newest): (i64, i64, Option<i64>, Option<i64>) = db
                .query_row(
                    "SELECT COUNT(*), COALESCE(SUM(point_count), 0), MIN(ts_min), MAX(ts_max) \
                     FROM m_chunks WHERE resolution = 0",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(stat(&db, "m", "chunks"), chunks, "chunks {when}");
            assert_eq!(stat(&db, "m", "disk_points"), points, "points {when}");
            if chunks > 0 {
                assert_eq!(Some(stat(&db, "m", "ts_min")), oldest, "oldest {when}");
                assert_eq!(Some(stat(&db, "m", "ts_max")), newest, "newest {when}");
            }
            chunks
        };
        // Asked before anything is written, so every later answer is one
        // that was moved, not read.
        assert_eq!(agree("empty"), 0);
        for round in 0..6 {
            for host in ["a", "b", "c"] {
                let labels = format!(r#"{{"host":"{host}"}}"#);
                write(&db, "cpu", &labels, 1_000 + round * 10);
                write(&db, "cpu", &labels, 1_005 + round * 10);
            }
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            agree("after a flush");
        }
        let before = agree("before compaction");
        db.execute("INSERT INTO m(m) VALUES ('compact')", [])
            .unwrap();
        assert!(
            agree("after compaction") < before,
            "compaction merged chunks"
        );

        // A flush that is rolled back takes its chunks with it.
        db.execute_batch("BEGIN").unwrap();
        write(&db, "cpu", r#"{"host":"a"}"#, 2_000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        agree("inside the transaction");
        db.execute_batch("ROLLBACK").unwrap();
        agree("after a rollback");

        // Far enough ahead that retention removes the old chunks.
        write(&db, "cpu", r#"{"host":"a"}"#, 50_000);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(agree("after retention"), 1);
        write(&db, "cpu", r#"{"host":"b"}"#, 50_010);
        db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
        assert_eq!(agree("after a flush following retention"), 2);
    }

    #[test]
    fn compaction_keeps_the_later_value_at_a_duplicate_timestamp() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();

        // Different transaction sizes make the compactor's size ordering
        // differ from write order. The one-point transaction overwrites the
        // last point of the preceding six-point transaction.
        for points in [
            vec![(10, 10.0), (11, 11.0)],
            vec![
                (12, 12.0),
                (13, 13.0),
                (14, 14.0),
                (15, 15.0),
                (16, 16.0),
                (17, 17.0),
            ],
            vec![(17, -17.0)],
            vec![(18, 18.0), (19, 19.0), (20, 20.0), (21, 21.0), (22, 22.0)],
            vec![(23, 23.0)],
        ] {
            db.execute_batch("BEGIN").unwrap();
            for (ts, value) in points {
                db.execute(
                    "INSERT INTO m(name, ts, value, labels) VALUES ('disk', ?1, ?2, '{}')",
                    params![ts, value],
                )
                .unwrap();
            }
            db.execute_batch("COMMIT").unwrap();
        }

        let value = || {
            db.query_row(
                "SELECT value FROM m WHERE name='disk' AND ts=17",
                [],
                |row| row.get::<_, f64>(0),
            )
            .unwrap()
        };
        assert_eq!(value(), -17.0);
        db.execute("INSERT INTO m(m) VALUES ('compact')", [])
            .unwrap();
        assert_eq!(value(), -17.0);
    }

    /// A table from before #132 has no label index and no `index_cache`
    /// setting. The first open that can write builds the index from the
    /// catalog and records the setting as unbounded, in the form older
    /// versions leave the indexes alone for.
    #[test]
    fn a_table_from_before_the_label_index_gets_one_at_its_first_open() {
        let path = std::env::temp_dir().join(format!(
            "timeless-disk-series-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let tables = |db: &Connection| -> i64 {
            db.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name IN ('m_labels', 'm_postings')",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
                .unwrap();
            fleet(&db);
        }
        {
            // With no engine open, make it a table from before #132.
            let db = Connection::open(&path).unwrap();
            db.execute_batch(
                "DROP TABLE m_postings; DROP TABLE m_labels;
                 DELETE FROM m_meta WHERE k = 'index_cache';",
            )
            .unwrap();
            assert_eq!(tables(&db), 0);
        }
        {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            assert_eq!(stat(&db, "m", "series"), 4);
            assert_eq!(tables(&db), 2, "the first writable open builds the index");
            let postings: i64 = db
                .query_row("SELECT count(*) FROM m_postings", [], |row| row.get(0))
                .unwrap();
            assert_eq!(postings, 12, "four series, three postings each");
            assert_eq!(
                strings(
                    &db,
                    "SELECT value FROM timeless_stats('m') WHERE key = 'index_cache'"
                ),
                ["unbounded"]
            );
            assert_eq!(
                strings(
                    &db,
                    "SELECT CAST(v AS TEXT) FROM m_meta WHERE k = 'index_cache'"
                ),
                [u64::MAX.to_string()]
            );
            assert_eq!(
                strings(
                    &db,
                    r#"SELECT labels FROM timeless_series('m', 'cpu', '{"env":"prod"}') ORDER BY labels"#
                ),
                [
                    r#"{"env":"prod","host":"a"}"#,
                    r#"{"env":"prod","host":"b"}"#
                ]
            );
            write(&db, "cpu", r#"{"host":"d","env":"dev"}"#, 2_000);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            assert_eq!(
                strings(
                    &db,
                    "SELECT value FROM timeless_label_values('m', 'cpu', 'host')"
                ),
                ["a", "b", "c", "d"]
            );
        }
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// The chunk indexes are every table's: one over raw rows, one over
    /// rollup rows (#138, #144). A table that 0.8.x kept its index in
    /// memory for has neither, or an older index over every row; the first
    /// open that can write makes them, and a connection that cannot write
    /// says so rather than read without them.
    #[test]
    fn a_table_without_its_chunk_indexes_gets_them_at_its_first_writable_open() {
        let path = std::env::temp_dir().join(format!(
            "timeless-chunk-index-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let index_sql = |db: &Connection, name: &str| -> Option<String> {
            use rusqlite::OptionalExtension;
            db.query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                [name],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
        };
        let setting = |db: &Connection| {
            strings(
                db,
                "SELECT CAST(v AS TEXT) FROM m_meta WHERE k = 'index_cache'",
            )
        };
        let hosts = |db: &Connection| {
            strings(
                db,
                "SELECT value FROM timeless_label_values('m', 'cpu', 'host')",
            )
        };
        let points = |db: &Connection| -> i64 {
            db.query_row("SELECT count(*) FROM m", [], |row| row.get(0))
                .unwrap()
        };
        let open = || {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db
        };
        {
            // Unbounded is a budget, not a way of reading: indexed as any.
            let db = open();
            db.execute_batch(
                "CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='unbounded');",
            )
            .unwrap();
            fleet(&db);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            assert!(index_sql(&db, "m_chunks_series_ts").is_some());
            assert!(index_sql(&db, "m_rollups_series_ts").is_some());
            assert_eq!(setting(&db), [u64::MAX.to_string()]);
            assert_eq!(points(&db), 4);
        }
        {
            // As 0.8.17 left a table it read from memory: the word, and an
            // older table's index over every row in place of the two.
            let db = Connection::open(&path).unwrap();
            db.execute_batch(
                "DROP INDEX m_chunks_series_ts;
                 DROP INDEX m_rollups_series_ts;
                 CREATE INDEX m_chunks_series_ts ON m_chunks(series_id, ts_min);
                 UPDATE m_meta SET v = 'unbounded' WHERE k = 'index_cache';",
            )
            .unwrap();
        }
        {
            // A connection that cannot write cannot make them, and does not
            // read without them.
            let db = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
            crate::register_telemetry(&db).unwrap();
            let err = db
                .query_row("SELECT count(*) FROM m", [], |row| row.get::<_, i64>(0))
                .unwrap_err()
                .to_string();
            assert!(err.contains("a connection that can write"), "{err}");
        }
        {
            let db = open();
            assert_eq!(points(&db), 4);
            let sql = index_sql(&db, "m_chunks_series_ts").expect("the raw index");
            assert!(sql.contains("WHERE resolution = 0"), "{sql}");
            let sql = index_sql(&db, "m_rollups_series_ts").expect("the rollup index");
            assert!(sql.contains("WHERE resolution > 0"), "{sql}");
            assert_eq!(setting(&db), [u64::MAX.to_string()]);
            assert_eq!(hosts(&db), ["a", "b", "c"]);
            write(&db, "cpu", r#"{"host":"d","env":"dev"}"#, 2_000);
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('compact')", [])
                .unwrap();
            assert_eq!(points(&db), 5);
            db.execute("INSERT INTO m(m) VALUES ('index_cache:1MB')", [])
                .unwrap();
        }
        {
            // A budget changes what is remembered, never the indexes.
            let db = open();
            assert_eq!(points(&db), 5);
            assert_eq!(setting(&db), [(1u64 << 20).to_string()]);
            assert!(index_sql(&db, "m_chunks_series_ts").is_some());
            assert!(index_sql(&db, "m_rollups_series_ts").is_some());
            assert_eq!(hosts(&db), ["a", "b", "c", "d"]);
            db.execute("INSERT INTO m(m) VALUES ('index_cache:unbounded')", [])
                .unwrap();
            assert_eq!(setting(&db), [u64::MAX.to_string()]);
        }
        {
            // And now a connection that cannot write reads it.
            let db = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
            crate::register_telemetry(&db).unwrap();
            assert_eq!(points(&db), 5);
            assert_eq!(hosts(&db), ["a", "b", "c", "d"]);
        }
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// A regex matcher that cannot match the empty string selects through
    /// the label index; one that can, and every negative matcher, must not
    /// be narrowed, because an absent label is the empty string. Either way
    /// the disk catalog answers what the memory catalog answers.
    #[test]
    fn regex_matchers_answer_the_same_narrowed_or_not() {
        let answers = |index_cache: &str| {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch(&format!(
                "CREATE VIRTUAL TABLE m USING timeless_metrics({index_cache});"
            ))
            .unwrap();
            fleet(&db);
            // One series carries a label the others lack.
            write(
                &db,
                "cpu",
                r#"{"host":"e","env":"prod","zone":"east"}"#,
                1_000,
            );
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            let select = |filter: &str, bounded: bool| {
                let limits = if bounded { ", 1000, 100000" } else { "" };
                strings(
                    &db,
                    &format!(
                        "SELECT labels FROM timeless_series('m', 'cpu', '{filter}'{limits}) ORDER BY labels"
                    ),
                )
            };
            let mut rows = Vec::new();
            for bounded in [false, true] {
                for filter in [
                    r#"{"zone":{"re":"e.*"}}"#,               // narrowed: 1 series
                    r#"{"zone":{"re":"|east"}}"#,             // matches "": all 4
                    r#"{"host":{"re":"[bc]"}}"#,              // narrowed: 2
                    r#"{"env":"prod","host":{"re":"[be]"}}"#, // narrowed with an equality
                    r#"{"host":{"re":"nothing"}}"#,           // narrowed to none
                    r#"{"host":{"nre":"a|b"}}"#,              // negative: not narrowed
                    r#"{"zone":{"neq":"east"}}"#,             // negative, absent label
                ] {
                    rows.push(select(filter, bounded));
                }
            }
            rows
        };
        let memory = answers("index_cache='unbounded'");
        let disk = answers("index_cache='1MB'");
        assert_eq!(disk, memory);
        assert_eq!(memory[0], [r#"{"env":"prod","host":"e","zone":"east"}"#]);
        assert_eq!(
            memory[1].len(),
            4,
            "a regex accepting \"\" keeps series without the label"
        );
        assert_eq!(memory[2].len(), 2);
        assert_eq!(memory[3].len(), 2);
        assert!(memory[4].is_empty());
        assert_eq!(memory[5].len(), 2);
        assert_eq!(memory[6].len(), 3);
    }

    /// The concurrency gate (#132, #143): one connection creates series in
    /// transactions, committing some and rolling others back, flushing and
    /// compacting as it goes, while another reads the catalog throughout.
    /// The reader is never told the table is busy, and never sees a row
    /// that does not match its selector, a series from a rolled-back
    /// transaction, or any other error.
    #[test]
    fn readers_stay_consistent_while_a_writer_creates_and_rolls_back_series() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;

        let path = std::env::temp_dir().join(format!(
            "timeless-disk-concurrent-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let open = |path: &std::path::Path| {
            let db = Connection::open(path).unwrap();
            db.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
            crate::register_telemetry(&db).unwrap();
            db
        };
        let writer = open(&path);
        writer
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='1MB');",
            )
            .unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicUsize::new(0));
        let reader = {
            let (done, reads, path) = (Arc::clone(&done), Arc::clone(&reads), path.clone());
            std::thread::spawn(move || -> Result<(), String> {
                let db = open(&path);
                // Every read answers: a refusal is an error like any other.
                let rows = |sql: &str| -> Result<Option<Vec<String>>, String> {
                    let mut stmt = db.prepare(sql).map_err(|error| format!("{sql}: {error}"))?;
                    let collected: rusqlite::Result<Vec<String>> = stmt
                        .query_map([], |row| row.get(0))
                        .and_then(Iterator::collect);
                    collected
                        .map(Some)
                        .map_err(|error| format!("{sql}: {error}"))
                };
                let mut last_committed = 0usize;
                while !done.load(Ordering::Relaxed) {
                    if let Some(found) = rows(
                        r#"SELECT labels FROM timeless_series('m', 'cpu', '{"fate":"kept"}', 100000, 100000000)"#,
                    )? {
                        for labels in &found {
                            if !labels.contains(r#""fate":"kept""#) {
                                return Err(format!("selector returned {labels}"));
                            }
                        }
                        // Committed series only ever accumulate.
                        if found.len() < last_committed {
                            return Err(format!(
                                "kept series went from {last_committed} to {}",
                                found.len()
                            ));
                        }
                        last_committed = found.len();
                    }
                    if let Some(found) = rows(
                        r#"SELECT labels FROM timeless_series('m', 'cpu', '{"fate":"dropped"}')"#,
                    )? {
                        // A rolled-back series may be visible only inside
                        // its own transaction, never to another connection.
                        if !found.is_empty() {
                            return Err(format!("saw rolled-back series: {found:?}"));
                        }
                    }
                    if let Some(found) =
                        rows("SELECT value FROM timeless_label_values('m', NULL, 'fate')")?
                    {
                        if found.iter().any(|value| value != "kept") {
                            return Err(format!("label values: {found:?}"));
                        }
                    }
                    rows(
                        r#"SELECT labels FROM timeless_series('m', 'cpu', '{"host":{"re":"h1.*"}}')"#,
                    )?;
                    rows("SELECT name FROM timeless_label_names('m')")?;
                    rows("SELECT CAST(count(*) AS TEXT) FROM m WHERE name = 'cpu'")?;
                    reads.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            })
        };

        let mut kept = 0usize;
        for round in 0..120 {
            let keep = round % 3 != 0;
            writer.execute_batch("BEGIN IMMEDIATE").unwrap();
            for i in 0..25 {
                let fate = if keep { "kept" } else { "dropped" };
                writer
                    .execute(
                        "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', ?1, 1.0, ?2)",
                        params![
                            1_000 + round,
                            format!(r#"{{"host":"h{round}-{i}","fate":"{fate}"}}"#)
                        ],
                    )
                    .unwrap();
            }
            writer
                .execute("INSERT INTO m(m) VALUES ('flush')", [])
                .unwrap();
            if keep {
                writer.execute_batch("COMMIT").unwrap();
                kept += 25;
            } else {
                writer.execute_batch("ROLLBACK").unwrap();
            }
            if round % 20 == 19 {
                writer
                    .execute("INSERT INTO m(m) VALUES ('compact')", [])
                    .unwrap();
            }
        }
        // Let the reader run against the finished store too.
        let seen = reads.load(Ordering::Relaxed);
        while reads.load(Ordering::Relaxed) < seen + 3 && !reader.is_finished() {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        done.store(true, Ordering::Relaxed);
        reader.join().unwrap().unwrap();
        assert!(reads.load(Ordering::Relaxed) > 0, "the reader ran");

        assert_eq!(stat(&writer, "m", "series") as usize, kept);
        assert_eq!(
            strings(
                &writer,
                r#"SELECT labels FROM timeless_series('m', 'cpu', '{"fate":"kept"}')"#
            )
            .len(),
            kept
        );
        assert_eq!(
            strings(
                &writer,
                "SELECT value FROM timeless_label_values('m', NULL, 'fate')"
            ),
            ["kept"]
        );
        let postings: i64 = writer
            .query_row("SELECT count(*) FROM m_postings", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            postings as usize,
            kept * 3,
            "name, host and fate for each kept series"
        );
        drop(writer);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// A read on another connection never waits for a write and never sees
    /// it before it commits (#143): through an open write transaction, a
    /// rollback, a compaction inside a transaction and a commit, a second
    /// connection reads what is committed, and so does a new one.
    #[test]
    fn a_read_on_another_connection_sees_what_is_committed_and_does_not_wait() {
        let path = std::env::temp_dir().join(format!(
            "timeless-read-beside-write-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let open = || {
            let db = Connection::open(&path).unwrap();
            // A read that had to wait for the writer would fail at once.
            db.busy_timeout(std::time::Duration::ZERO).unwrap();
            crate::register_telemetry(&db).unwrap();
            db
        };
        // Everything a reader can ask, as text.
        let answers = |db: &Connection| -> Vec<Vec<String>> {
            vec![
                strings(db, "SELECT CAST(count(*) AS TEXT) FROM m"),
                strings(
                    db,
                    "SELECT name || labels || ts || value FROM m ORDER BY name, labels, ts",
                ),
                strings(
                    db,
                    "SELECT name || labels FROM timeless_series('m') ORDER BY 1",
                ),
                strings(
                    db,
                    "SELECT value FROM timeless_label_values('m', NULL, 'host')",
                ),
                strings(db, "SELECT name FROM timeless_label_names('m')"),
                strings(
                    db,
                    r#"SELECT labels FROM timeless_series('m', 'cpu', '{"env":"prod"}') ORDER BY 1"#,
                ),
                strings(
                    db,
                    "SELECT key || '=' || CAST(value AS TEXT) FROM timeless_stats('m') \
                     WHERE key IN ('series', 'chunks', 'disk_points', 'buffered_points', \
                                   'ts_min', 'ts_max') ORDER BY key",
                ),
            ]
        };
        let writer = open();
        writer
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE VIRTUAL TABLE m USING timeless_metrics(flush_interval='off');",
            )
            .unwrap();
        fleet(&writer);
        let reader = open();
        let committed = answers(&reader);
        assert_eq!(committed[0], ["4"]);
        assert_eq!(committed[6].len(), 6, "{:?}", committed[6]);

        // An open transaction: new series, more points, some of them
        // stored (the multi-row statement opens a savepoint, which stores
        // what was buffered before it) and some still buffered.
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        write(&writer, "cpu", r#"{"host":"x","env":"prod"}"#, 5_000);
        writer
            .execute_batch(
                r#"INSERT INTO m(name, ts, value, labels) VALUES
                     ('cpu', 5001, 1.0, '{"host":"y","env":"prod"}'),
                     ('cpu', 5002, 1.0, '{"host":"a","env":"prod"}');"#,
            )
            .unwrap();
        write(&writer, "mem", r#"{"host":"z"}"#, 5_003);
        assert_eq!(answers(&reader), committed, "during the transaction");
        assert_eq!(answers(&open()), committed, "a new connection, during it");
        // The writer reads its own writes.
        assert_eq!(answers(&writer)[0], ["8"]);
        assert_eq!(answers(&reader), committed, "after the writer read");

        writer.execute_batch("ROLLBACK").unwrap();
        assert_eq!(answers(&reader), committed, "after the rollback");
        assert_eq!(
            answers(&writer),
            committed,
            "the writer, after its rollback"
        );

        // A compaction inside a transaction replaces every chunk; the
        // reader goes on reading the ones that are committed.
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        write(&writer, "cpu", r#"{"host":"a","env":"prod"}"#, 6_000);
        writer
            .execute("INSERT INTO m(m) VALUES ('compact')", [])
            .unwrap();
        assert_eq!(answers(&reader), committed, "during a compaction");

        // A reader that began before the commit keeps its snapshot until
        // it ends its transaction; one that begins after sees the commit.
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(answers(&reader), committed);
        writer.execute_batch("COMMIT").unwrap();
        let after = answers(&writer);
        assert_eq!(after[0], ["5"]);
        assert_eq!(
            answers(&open()),
            after,
            "a new connection, after the commit"
        );
        assert_eq!(
            answers(&reader),
            committed,
            "an older snapshot is still read"
        );
        // And what it read did not displace what newer readers are told.
        assert_eq!(answers(&open()), after);
        reader.execute_batch("COMMIT").unwrap();
        assert_eq!(answers(&reader), after, "its next read sees the commit");

        drop((writer, reader));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// Index bytes are never compression bytes. `bytes_on_disk` and
    /// `bytes_per_point` are the chunk payload and nothing else: two tables
    /// holding the same points report the same figures however large their
    /// label index is, and the figure is exactly the payload stored.
    #[test]
    fn the_label_index_is_not_counted_in_compression_figures() {
        let figures = |index_cache: &str, label_bytes: usize| {
            let db = Connection::open_in_memory().unwrap();
            crate::register_telemetry(&db).unwrap();
            db.execute_batch(&format!(
                "CREATE VIRTUAL TABLE m USING timeless_metrics({index_cache});"
            ))
            .unwrap();
            let padding = "x".repeat(label_bytes);
            for series in 0..200 {
                for point in 0..20 {
                    write(
                        &db,
                        "cpu",
                        &format!(r#"{{"host":"h{series}","note":"{padding}{series}"}}"#),
                        1_000 + point,
                    );
                }
            }
            db.execute("INSERT INTO m(m) VALUES ('flush')", []).unwrap();
            db.execute("INSERT INTO m(m) VALUES ('compact')", [])
                .unwrap();
            let payload: i64 = db
                .query_row(
                    "SELECT sum(length(ts_data) + length(val_data)) FROM m_chunks",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let index: i64 = db
                .query_row(
                    "SELECT (SELECT sum(length(key) + length(value)) FROM m_labels)
                          + (SELECT count(*) FROM m_postings)",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let per_point: f64 = db
                .query_row(
                    "SELECT value FROM timeless_stats('m') WHERE key = 'bytes_per_point'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            (stat(&db, "m", "bytes_on_disk"), payload, index, per_point)
        };
        for index_cache in ["index_cache='unbounded'", "index_cache='1MB'"] {
            let (small_bytes, small_payload, small_index, small_per_point) =
                figures(index_cache, 0);
            let (large_bytes, large_payload, large_index, large_per_point) =
                figures(index_cache, 400);
            assert!(
                large_index > small_index * 10,
                "the second table's label index is far larger ({large_index} vs {small_index})"
            );
            assert_eq!(
                small_bytes, small_payload,
                "bytes_on_disk is the chunk payload"
            );
            assert_eq!(
                large_bytes, large_payload,
                "bytes_on_disk is the chunk payload"
            );
            assert_eq!(
                large_bytes, small_bytes,
                "index size does not move bytes_on_disk"
            );
            assert_eq!(large_per_point, small_per_point);
        }
    }

    /// A table created without `index_cache` is embedded-sized: a 64 MB
    /// cache of series identities. `unbounded` is asked for, reported as
    /// asked, and stored as the largest budget there is.
    #[test]
    fn a_new_table_defaults_to_the_embedded_budget() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics;
             CREATE VIRTUAL TABLE big USING timeless_metrics(index_cache='unbounded');",
        )
        .unwrap();
        let setting = |table: &str| -> String {
            db.query_row(
                "SELECT value FROM timeless_stats(?1) WHERE key = 'index_cache'",
                [table],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(setting("m"), (64u64 << 20).to_string());
        assert_eq!(setting("big"), "unbounded");
        assert_eq!(
            strings(
                &db,
                "SELECT CAST(v AS TEXT) FROM big_meta WHERE k = 'index_cache'"
            ),
            [u64::MAX.to_string()]
        );
    }

    /// Points are stored when their transaction commits: nothing a
    /// committed statement wrote waits in memory, whatever `flush_interval`
    /// says. Inside an open transaction they are buffered until it reads
    /// them, opens a savepoint, or commits.
    #[test]
    fn points_are_stored_when_their_transaction_commits() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE m USING timeless_metrics(flush_interval='1s');
             CREATE VIRTUAL TABLE unset USING timeless_metrics;
             CREATE VIRTUAL TABLE host USING timeless_metrics(flush_interval='off');",
        )
        .unwrap();
        assert_eq!(stat(&db, "m", "flush_interval"), 1);
        assert_eq!(stat(&db, "unset", "flush_interval"), 60);
        assert_eq!(stat(&db, "host", "flush_interval"), 0);

        // Autocommit: each statement is a transaction.
        write(&db, "cpu", r#"{"host":"a"}"#, 1_000);
        write(&db, "cpu", r#"{"host":"b"}"#, 1_000);
        assert_eq!(stat(&db, "m", "buffered_points"), 0);
        assert_eq!(stat(&db, "m", "disk_points"), 2);
        assert_eq!(stat(&db, "m", "chunks"), 2);
        db.execute(
            "INSERT INTO host(name, ts, value, labels) VALUES ('cpu', 1000, 1.0, '{}')",
            [],
        )
        .unwrap();
        assert_eq!(stat(&db, "host", "disk_points"), 1, "off or not");

        // One transaction: its points share a chunk a series, stored at
        // commit and not before.
        db.execute_batch("BEGIN").unwrap();
        for ts in [1_300, 1_310, 1_320] {
            write(&db, "cpu", r#"{"host":"a"}"#, ts);
        }
        let stored: i64 = db
            .query_row(
                "SELECT COALESCE(SUM(point_count), 0) FROM m_chunks",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored, 2, "the transaction's points are not rows yet");
        db.execute_batch("COMMIT").unwrap();
        assert_eq!(stat(&db, "m", "disk_points"), 5);
        assert_eq!(stat(&db, "m", "chunks"), 3, "three points, one chunk");

        // A transaction reads its own writes: they are stored for it.
        db.execute_batch("BEGIN").unwrap();
        write(&db, "cpu", r#"{"host":"a"}"#, 1_600);
        assert_eq!(
            db.query_row("SELECT count(*) FROM m", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            6
        );
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM m", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            5
        );
        assert_eq!(stat(&db, "m", "disk_points"), 5);
    }

    /// The answer a batch gives through `last_insert_rowid()` is not lost
    /// to the rows stored as its statement commits.
    #[test]
    fn storing_at_commit_leaves_last_insert_rowid_to_the_statement() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics;")
            .unwrap();
        // Several rows first, so that the chunk table's next row id is not
        // the same number as the answer below.
        for ts in 0..5 {
            write(&db, "cpu", r#"{"host":"a"}"#, 1_000 + ts);
        }
        let body = "cpu{host=\"b\"} 1 2000\ncpu{host=\"c\"} 2 2000\n";
        db.execute("INSERT INTO m(m) VALUES (?1)", [body.as_bytes()])
            .unwrap();
        assert_eq!(db.last_insert_rowid(), 2, "two samples ingested");
        assert_eq!(stat(&db, "m", "disk_points"), 7);
    }

    /// A table that maintains itself takes a compaction step as a
    /// transaction commits, at most once an interval, so that nobody has
    /// to ask for its small raw chunks to be put together. A table whose
    /// host maintains it (`off`) is left alone.
    #[test]
    fn a_table_that_maintains_itself_compacts_as_it_commits() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(flush_interval='off');")
            .unwrap();
        for ts in 0..4 {
            write(&db, "cpu", r#"{"host":"a"}"#, 1_000 + ts * 300);
        }
        assert_eq!(stat(&db, "m", "chunks"), 4, "the host has not asked");

        // Told to look after itself, it does so as that very statement
        // commits: the four chunks are put together.
        db.execute("INSERT INTO m(m) VALUES ('flush_interval:1h')", [])
            .unwrap();
        assert_eq!(stat(&db, "m", "chunks"), 1);
        assert_eq!(stat(&db, "m", "disk_points"), 4);
        // Not again until the interval has passed.
        for ts in 0..4 {
            write(&db, "cpu", r#"{"host":"a"}"#, 2_200 + ts * 300);
        }
        assert_eq!(stat(&db, "m", "chunks"), 5);
        assert_eq!(stat(&db, "m", "disk_points"), 8);
    }

    #[test]
    fn flush_interval_rejects_what_is_not_a_time() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        let err = db
            .execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(flush_interval='soon');")
            .unwrap_err()
            .to_string();
        assert!(err.contains("flush_interval"), "{err}");
    }

    /// A repeated selection is answered from the cache, and never with
    /// an answer the catalog has moved on from: a series created, a
    /// creation rolled back, another connection's commit.
    #[test]
    fn remembered_selections_follow_the_catalog() {
        const PROD: &str = r#"SELECT series_id FROM timeless_series('m', 'cpu', '{"env":"prod"}')"#;
        let path = std::env::temp_dir().join(format!(
            "timeless_selection_cache_{}.db",
            std::process::id()
        ));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
        let open = || {
            let db = Connection::open(&path).unwrap();
            crate::register_telemetry(&db).unwrap();
            db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            db
        };
        let db = open();
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='1MB');",
        )
        .unwrap();
        fleet(&db);
        let count = |db: &Connection| strings_i64(db, PROD).len();
        assert_eq!(count(&db), 2);
        assert_eq!(stat(&db, "m", "selection_cache_entries"), 1);
        assert_eq!(count(&db), 2);

        // A series created: the answer is worked out again.
        write(&db, "cpu", r#"{"host":"d","env":"prod"}"#, 1_000);
        assert_eq!(stat(&db, "m", "selection_cache_entries"), 0);
        assert_eq!(count(&db), 3);
        assert_eq!(stat(&db, "m", "selection_cache_entries"), 1);

        // A creation rolled back: seen inside the transaction, never
        // remembered, gone after it.
        db.execute_batch("BEGIN").unwrap();
        write(&db, "cpu", r#"{"host":"e","env":"prod"}"#, 1_000);
        assert_eq!(count(&db), 4);
        assert_eq!(stat(&db, "m", "selection_cache_entries"), 0);
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(count(&db), 3);
        assert_eq!(count(&db), 3);

        // Another connection's transaction: a read goes on answering what
        // is committed, and then sees what the transaction committed.
        let other = open();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        other
            .execute(
                "INSERT INTO m(name, ts, value, labels) VALUES ('cpu', 1000, 1.0, ?1)",
                params![r#"{"host":"f","env":"prod"}"#],
            )
            .unwrap();
        assert_eq!(count(&db), 3);
        other.execute_batch("COMMIT").unwrap();
        assert_eq!(count(&db), 4);
        assert_eq!(count(&other), 4);
    }

    /// With no cache budget nothing is remembered.
    #[test]
    fn no_selections_are_remembered_without_a_cache() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='0');")
            .unwrap();
        fleet(&db);
        for _ in 0..2 {
            assert_eq!(
                strings_i64(
                    &db,
                    r#"SELECT series_id FROM timeless_series('m', 'cpu', '{"env":"prod"}')"#
                )
                .len(),
                2
            );
        }
        assert_eq!(stat(&db, "m", "selection_cache_entries"), 0);
    }

    #[test]
    fn index_cache_rejects_what_is_not_a_size() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        let err = db
            .execute_batch("CREATE VIRTUAL TABLE m USING timeless_metrics(index_cache='lots');")
            .unwrap_err()
            .to_string();
        assert!(err.contains("index_cache"), "{err}");
    }
}

#[cfg(all(test, feature = "embedded"))]
mod or_plan_tests {
    use super::*;

    /// An `OR` across two columns runs as a MULTI-INDEX OR, merged by rowid:
    /// every matching point comes back exactly once (#261).
    #[test]
    fn or_across_columns_returns_each_point_once() {
        let db = Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch("CREATE VIRTUAL TABLE metrics USING timeless_metrics;")
            .unwrap();
        for i in 0..12_i64 {
            let name = if i % 3 == 0 { "cpu" } else { "mem" };
            db.execute(
                "INSERT INTO metrics(name, ts, value, labels) VALUES (?1, ?2, ?3, '{\"host\":\"h\"}')",
                rusqlite::params![name, 1_000 + i, i as f64],
            )
            .unwrap();
        }
        db.execute_batch(
            "INSERT INTO metrics(metrics) VALUES ('flush');
             CREATE TEMP TABLE copy AS SELECT name, ts, value, series_id FROM metrics;",
        )
        .unwrap();
        let mem_series: i64 = db
            .query_row(
                "SELECT series_id FROM temp.copy WHERE name = 'mem' LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let condition = format!("name = 'cpu' OR series_id = {mem_series}");
        let plan: String = db
            .prepare(&format!(
                "EXPLAIN QUERY PLAN SELECT ts FROM metrics WHERE {condition}"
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
                    "SELECT group_concat(ts) FROM \
                     (SELECT ts FROM {table} WHERE {condition} ORDER BY ts)"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(ts("metrics"), ts("temp.copy"), "plan: {plan}");
        assert!(plan.contains("MULTI-INDEX OR"), "{plan}");
    }
}
