//! timeless-ext: loadable SQLite extension exposing the timeless-core
//! time-series engine as virtual tables.
//!
//! The loadable artifact registers three production storage modules, their
//! public query modules and capability scalar, plus one compatibility-only
//! reference module:
//!   - "timeless_spike"   (spike.rs)        - a compatibility/reference vtab;
//!     it is not registered by the Rust embedding API.
//!   - "timeless_metrics" (metrics_vtab.rs) - a writable
//!     vtab whose chunks persist into shadow tables on the HOST database
//!     through shadow_store::ShadowTableStore (timeless_core::ChunkStore).
//!   - "timeless_logs"    (logs_vtab.rs)    - compressed log
//!     blocks + inverted term index in `<name>_blocks`/`<name>_terms`
//!     via shadow_block_store::ShadowBlockStore (BlockStore).
//!   - "timeless_traces"  (traces_vtab.rs)  - span
//!     blocks + term index + packed-trace-id index in `<name>_blocks`/
//!     `<name>_terms`/`<name>_trace_blocks` via
//!     shadow_span_store::ShadowSpanStore (SpanBlockStore).
//!
//! `register_telemetry` is the canonical embedded-Rust registration surface.
//! It installs the three storage modules, all query TVFs, and
//! `timeless_capabilities()`, but deliberately excludes `timeless_spike` and
//! the separately packaged dbhealth modules.
//!
//! MULTI-CONNECTION (PLAN.md R4, shared.rs): all connections in one
//! process that open the same (db file, table) share ONE engine via a
//! process-global registry; store SQL is routed to the calling
//! connection through a thread-local, and write transactions are
//! serialized per table by a 5s-bounded writer gate (busy-style error
//! on contention). Short read permits prevent cross-connection readers
//! from following transaction-private shadow locations; a read that arrives
//! during another connection's write transaction gets a retryable busy-style
//! error. See shared.rs for the full design + semantics notes.
//!
//! PANIC SAFETY: virtual-table callbacks must not panic. rusqlite's vtab
//! adapters use the non-unwinding C ABI, so a residual panic aborts the host
//! process. This is an explicit fail-stop policy: catching a panic after a
//! mutating callback could expose partially changed engine or transaction
//! state. Public input and recoverable runtime failures must therefore return
//! `rusqlite::Error`, never rely on panic. See `docs/FFI_PANIC_POLICY.md`.
//!
//! Usage:
//!   .load target/release/libtimeless_ext
//!   CREATE VIRTUAL TABLE metrics USING timeless_metrics;
//!   INSERT INTO metrics(name, ts, value, labels)
//!     VALUES ('cpu', 1700000000, 0.42, '{"host":"a"}');
//!   INSERT INTO metrics(metrics) VALUES ('flush');   -- FTS5-style command
//!   SELECT * FROM metrics WHERE name = 'cpu' AND ts >= 1700000000;

// The dbhealth shell build (default-features = false) compiles this
// crate without the entry points, leaving the telemetry registers
// unused by design — silence dead-code for that config wholesale.
#![cfg_attr(not(feature = "entrypoints"), allow(dead_code))]

#[cfg(all(feature = "entrypoints", feature = "embedded"))]
compile_error!(
    "features `entrypoints` and `embedded` are mutually exclusive; use default features for the loadable artifact or --no-default-features --features embedded for a linked Rust host"
);

mod batch;
mod capabilities;
mod catalog;
mod close_flush;
mod flatjson;
mod health_vtab;
mod logs_vtab;
mod metrics_vtab;
mod otel_json;
pub mod query_frame;
mod query_report;
mod query_tvf;
mod rowid;
mod schema;
mod shadow_block_store;
mod shadow_label_index;
mod shadow_meta;
mod shadow_span_store;
mod shadow_store;
mod shared;
mod spike;
mod sql_ident;
mod sql_value;
mod table_args;
mod traces_vtab;
mod upgrade;
mod vtab_in;
mod vtab_tx;

#[cfg(feature = "entrypoints")]
use std::ffi::{c_char, c_int};

#[cfg(feature = "entrypoints")]
use rusqlite::ffi;
use rusqlite::{Connection, Result};

// ---------------------------------------------------------------------------
// Extension entry points
// ---------------------------------------------------------------------------
// SQLite dlopen()s the .so and calls an init function. Depending on version
// and filename it looks for "sqlite3_extension_init" or a name derived from
// the filename (libtimeless_ext.so -> sqlite3_timelessext_init, possibly
// keeping the underscore). We export all three; they share one body.
//
// `#[no_mangle]` keeps the symbol name exactly as written (Rust normally
// mangles names). `extern "C"` uses the C calling convention. `unsafe`
// because we're trusting raw pointers handed to us by SQLite.

/// Register ONLY the dbhealth module family on a connection — the
/// public API the separate `dbhealth-ext` cdylib builds its extension
/// entry points from.
///
/// "Family" includes the `timeless_series` TVF and schema-bound
/// `timeless_series_catalog` module. A dbhealth table uses metrics storage
/// underneath and installs the same series companion. Both modules remain
/// available for new catalogs and legacy view validation during ALTER TABLE
/// (issue #56). No other telemetry module is registered.
pub fn register_dbhealth(db: &Connection) -> Result<()> {
    health_vtab::register(db)?;
    query_tvf::register_series(db)
}

/// Register the telemetry virtual tables and query functions on an existing
/// SQLite connection.
///
/// This is the embedding API used by hosts which link `timeless-ext` as a Rust
/// library and provide their own loadable-extension entry points. It deliberately
/// excludes the development-only `timeless_spike` module and the separately
/// packaged dbhealth modules.
pub fn register_telemetry(db: &Connection) -> Result<()> {
    register_conn_pins(db)?;
    let log_query_reports = std::sync::Arc::new(query_report::LogQueryReportState::default());
    capabilities::register(db)?;
    upgrade::register(db)?;
    metrics_vtab::register(db)?;
    logs_vtab::register(db, std::sync::Arc::clone(&log_query_reports))?;
    traces_vtab::register(db)?;
    query_tvf::register(db, log_query_reports)
}

/// P1: the per-connection engine-pin anchor. The scalar function's
/// boxed closure owns this connection's [`shared::ConnPinScope`];
/// SQLite drops function state at `sqlite3_close`, which is exactly
/// the connection-close hook the pin map needs (no clientdata API, no
/// SQLite version dependency). Calling `timeless_pins()` returns how
/// many engines this connection currently pins — a deterministic
/// observable for the test suite, and a handy diagnostic.
fn register_conn_pins(db: &Connection) -> Result<()> {
    use rusqlite::functions::FunctionFlags;
    let scope = shared::ConnPinScope::new(unsafe { db.handle() });
    db.create_scalar_function(
        "timeless_pins",
        0,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DIRECTONLY,
        move |_ctx| Ok(scope.count()),
    )
}

#[cfg(feature = "entrypoints")]
unsafe extern "C" fn init_common(
    db: *mut ffi::sqlite3,
    pz_err_msg: *mut *mut c_char,
    p_api: *mut ffi::sqlite3_api_routines,
) -> c_int {
    vtab_in::remember_api(p_api);
    Connection::extension_init2(db, pz_err_msg, p_api, extension_init)
}

#[cfg(feature = "entrypoints")]
#[no_mangle]
/// SQLite's conventional loadable-extension entry point.
///
/// # Safety
///
/// SQLite must provide valid initialization pointers according to its
/// loadable-extension ABI. The function forwards them unchanged to rusqlite.
pub unsafe extern "C" fn sqlite3_extension_init(
    db: *mut ffi::sqlite3,
    pz_err_msg: *mut *mut c_char,
    p_api: *mut ffi::sqlite3_api_routines,
) -> c_int {
    init_common(db, pz_err_msg, p_api)
}

#[cfg(feature = "entrypoints")]
#[no_mangle]
/// Filename-derived alias for SQLite extension loading.
///
/// # Safety
///
/// The arguments must satisfy SQLite's loadable-extension ABI.
pub unsafe extern "C" fn sqlite3_timelessext_init(
    db: *mut ffi::sqlite3,
    pz_err_msg: *mut *mut c_char,
    p_api: *mut ffi::sqlite3_api_routines,
) -> c_int {
    init_common(db, pz_err_msg, p_api)
}

#[cfg(feature = "entrypoints")]
#[no_mangle]
/// Underscore-preserving filename-derived SQLite entry-point alias.
///
/// # Safety
///
/// The arguments must satisfy SQLite's loadable-extension ABI.
pub unsafe extern "C" fn sqlite3_timeless_ext_init(
    db: *mut ffi::sqlite3,
    pz_err_msg: *mut *mut c_char,
    p_api: *mut ffi::sqlite3_api_routines,
) -> c_int {
    init_common(db, pz_err_msg, p_api)
}

/// Runs once per connection when the loadable telemetry extension is loaded.
#[cfg(feature = "entrypoints")]
fn extension_init(db: Connection) -> Result<bool> {
    spike::register(&db)?;
    register_telemetry(&db)?;
    // false = loaded per-connection (fine here; sqld preloads into every
    // connection anyway).
    Ok(false)
}

#[cfg(all(test, feature = "embedded"))]
mod limit_pushdown_tests {
    use super::*;

    fn plan(db: &Connection, sql: &str) -> String {
        db.query_row(&format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get(3))
            .unwrap()
    }

    #[test]
    fn plain_limits_are_bounded_but_rechecked_predicates_are_not() {
        let db = Connection::open_in_memory().unwrap();
        register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE metrics USING timeless_metrics;
             CREATE VIRTUAL TABLE logs USING timeless_logs;",
        )
        .unwrap();

        assert!(plan(&db, "SELECT * FROM metrics LIMIT 1").contains("limit"));
        assert!(plan(&db, "SELECT * FROM metrics LIMIT 1 OFFSET 2").contains("limit-offset"));
        assert!(!plan(&db, "SELECT * FROM metrics WHERE ts > 0 LIMIT 1").contains("limit"));

        // Logs bound a LIMIT only where the order is the table's own: by
        // `ts`, either way. A bare LIMIT has no bounded plan (69fcf2f): the
        // unordered scan streams, and SQLite stops it at the limit.
        assert!(plan(&db, "SELECT * FROM logs ORDER BY ts LIMIT 1").contains("bounded-ts-asc"));
        assert!(
            plan(&db, "SELECT * FROM logs ORDER BY ts DESC LIMIT 1 OFFSET 2")
                .contains("bounded-ts-desc-offset")
        );
        for unbounded in [
            "SELECT * FROM logs LIMIT 1",
            "SELECT * FROM logs LIMIT 1 OFFSET 2",
            "SELECT * FROM logs WHERE message LIKE '%x%' ORDER BY ts LIMIT 1",
            "SELECT * FROM logs WHERE json_extract(metadata,'$.a') = 1 ORDER BY ts LIMIT 1",
        ] {
            assert!(!plan(&db, unbounded).contains("bounded"), "{unbounded}");
        }

        assert!(plan(
            &db,
            "SELECT * FROM timeless_raw('metrics','cpu','',0,10) LIMIT 1"
        )
        .contains("limit"));
        assert!(plan(
            &db,
            "SELECT * FROM timeless_raw_batches('metrics','cpu','',0,10) LIMIT 1 OFFSET 2"
        )
        .contains("limit-offset"));
        assert!(!plan(
            &db,
            "SELECT * FROM timeless_raw('metrics','cpu','',0,10) WHERE value > 0 LIMIT 1"
        )
        .contains("limit"));
    }
}
