//! Best-effort flush of a logs or traces buffer when its last connection
//! closes (#270).
//!
//! Committed rows wait in the engine's in-memory buffer until a flush. A
//! clean `sqlite3_close` used to drop them along with the engine, which
//! users do not expect: only a crash should lose committed rows. So when a
//! table's vtab disconnects, no transaction is open, and no other
//! connection holds the engine, the disconnect flushes the buffer in its
//! own host transaction first.
//!
//! WHY THE SCHEMA WATCH. `sqlite3_close` disconnects vtabs from inside a
//! loop over the schema's table hash. A statement run there that finds the
//! schema cookie changed resets the schema, which frees that hash under
//! the loop. So the flush runs only when the cookie is provably the one
//! the connection's cached schema matches: [`SchemaWatch`] reads it where
//! SQLite has just verified the cache against the file (xBegin, xFilter),
//! and the flush requires the file's cookie to be unchanged since. Reading
//! it uses `PRAGMA schema_version`, which reads the header without
//! checking or resetting the schema.
//!
//! Best effort: a crash still loses the buffer, as does a close whose
//! flush fails (a busy or read-only database, defensive mode, a schema
//! changed since the connection last read or wrote the table). Flush
//! before closing when every row matters.

use std::cell::Cell;
use std::ffi::CString;
use std::rc::Rc;
use std::sync::Arc;

use rusqlite::{ffi, Connection};

use crate::shared::{
    self, ConnectionIdentity, DbGuard, KeepLastInsertRowid, RegistryKey, SharedEngine,
};

const UNSEEN: i64 = i64::MIN;

/// The schema cookie of one database as of the last time SQLite verified
/// the connection's cached schema against it. Shared by a table and its
/// cursors; it holds one persistent `PRAGMA schema_version` statement.
pub(crate) struct SchemaWatch {
    stmt: *mut ffi::sqlite3_stmt,
    seen: Cell<i64>,
}

impl SchemaWatch {
    pub(crate) fn new(db: *mut ffi::sqlite3, database: &str) -> Rc<Self> {
        let mut stmt = std::ptr::null_mut();
        if let Ok(sql) = CString::new(format!(
            "PRAGMA {}.schema_version",
            crate::sql_ident::quote(database)
        )) {
            // SAFETY: `db` is the live connection of the callback running;
            // the statement is finalized in Drop, before the connection
            // closes (a vtab's xDisconnect runs before close checks for
            // unfinalized statements).
            let rc = unsafe {
                ffi::sqlite3_prepare_v3(
                    db,
                    sql.as_ptr(),
                    -1,
                    ffi::SQLITE_PREPARE_PERSISTENT,
                    &mut stmt,
                    std::ptr::null_mut(),
                )
            };
            if rc != ffi::SQLITE_OK && !stmt.is_null() {
                unsafe { ffi::sqlite3_finalize(stmt) };
                stmt = std::ptr::null_mut();
            }
        }
        Rc::new(Self {
            stmt,
            seen: Cell::new(UNSEEN),
        })
    }

    fn read(&self) -> Option<i64> {
        if self.stmt.is_null() {
            return None;
        }
        // SAFETY: the statement is live until Drop and used on its own
        // connection's thread, inside a callback of that connection.
        unsafe {
            let value = (ffi::sqlite3_step(self.stmt) == ffi::SQLITE_ROW)
                .then(|| ffi::sqlite3_column_int64(self.stmt, 0));
            ffi::sqlite3_reset(self.stmt);
            value
        }
    }

    /// Record the cookie. Call only where SQLite has just verified the
    /// cached schema against the file: in xBegin and xFilter, which run
    /// after their statement's transaction opened.
    pub(crate) fn note_verified(&self) {
        self.seen.set(self.read().unwrap_or(UNSEEN));
    }

    /// Whether the file's cookie is still the one last verified, so a
    /// statement run now cannot reset the schema.
    fn unchanged(&self) -> bool {
        let seen = self.seen.get();
        seen != UNSEEN && self.read() == Some(seen)
    }
}

impl Drop for SchemaWatch {
    fn drop(&mut self) {
        if !self.stmt.is_null() {
            // SAFETY: finalized once, on its connection.
            unsafe { ffi::sqlite3_finalize(self.stmt) };
        }
    }
}

/// What a close-time flush needs from a buffered engine.
pub(crate) trait BufferedEngine {
    fn buffered_count(&self) -> usize;
    fn txn_begin(&self);
    fn flush(&self) -> Result<usize, String>;
    fn txn_commit(&self);
    fn txn_rollback(&self);
}

macro_rules! buffered_engine {
    ($engine:ty) => {
        impl BufferedEngine for $engine {
            fn buffered_count(&self) -> usize {
                <$engine>::buffered_count(self)
            }
            fn txn_begin(&self) {
                <$engine>::txn_begin(self)
            }
            fn flush(&self) -> Result<usize, String> {
                <$engine>::flush(self)
            }
            fn txn_commit(&self) {
                <$engine>::txn_commit(self)
            }
            fn txn_rollback(&self) {
                <$engine>::txn_rollback(self)
            }
        }
    };
}

buffered_engine!(timeless_core::spans::SpanBlockEngine);
buffered_engine!(timeless_core::blocks::BlockEngine);

/// A disconnecting table's view of its engine.
pub(crate) struct Closing<'a, E> {
    pub db: *mut ffi::sqlite3,
    pub connection: ConnectionIdentity,
    pub table: &'a str,
    pub key: &'a RegistryKey,
    pub shared: &'a Arc<SharedEngine<E>>,
    pub watch: &'a SchemaWatch,
}

/// Flush the buffer if this disconnect is its last chance: nothing is
/// buffered elsewhere-reachable, no transaction is open, and the schema
/// is safe to run statements against. The caller has checked that the
/// table is not being dropped and holds no writer gate. Returns whether a
/// flush committed.
pub(crate) fn flush_on_close<E: BufferedEngine>(closing: Closing<'_, E>) -> bool {
    let Closing {
        db,
        connection,
        table,
        key,
        shared,
        watch,
    } = closing;
    // Inside one of this extension's own callbacks the engine may be
    // mid-operation and locked: never re-enter it.
    if shared::in_callback() || shared.engine.buffered_count() == 0 {
        return false;
    }
    // SAFETY: `db` is the live connection being disconnected.
    if unsafe { ffi::sqlite3_get_autocommit(db) } == 0 {
        return false;
    }
    let own = 1 + usize::from(shared::pinned_by(db, key));
    if Arc::strong_count(shared) > own || !watch.unchanged() {
        return false;
    }
    let _bind = DbGuard::bind(db);
    let _rowid = KeepLastInsertRowid::of(db);
    let Ok(host) = (unsafe { Connection::from_handle(db) }) else {
        return false;
    };
    if shared.write_gate.acquire(connection, table).is_err() {
        return false;
    }
    let committed = host.execute_batch("SAVEPOINT timeless_close_flush").is_ok() && {
        shared.engine.txn_begin();
        let committed = shared.engine.flush().is_ok()
            && host.execute_batch("RELEASE timeless_close_flush").is_ok();
        if committed {
            shared.engine.txn_commit();
        } else {
            let _ = host
                .execute_batch("ROLLBACK TO timeless_close_flush; RELEASE timeless_close_flush");
            shared.engine.txn_rollback();
        }
        committed
    };
    shared.write_gate.release(connection);
    committed
}

#[cfg(all(test, feature = "embedded"))]
mod tests {
    use rusqlite::Connection;

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "timeless-close-{name}-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn open(path: &std::path::Path) -> Connection {
        let db = Connection::open(path).unwrap();
        crate::register_telemetry(&db).unwrap();
        db
    }

    fn insert(db: &Connection, n: i64) {
        db.execute(
            "INSERT INTO traces (trace_id, span_id, name, service, kind, status, start_ts, duration_ns) \
             VALUES (?1, ?2, 'op', 'svc', 'server', 'ok', ?3, 1)",
            rusqlite::params![format!("{n:032x}"), format!("{n:016x}"), n],
        )
        .unwrap();
        db.execute(
            "INSERT INTO logs (ts, level, message) VALUES (?1, 'info', 'm')",
            [n],
        )
        .unwrap();
    }

    fn counts(path: &std::path::Path) -> (i64, i64) {
        let db = open(path);
        db.query_row(
            "SELECT (SELECT count(*) FROM traces), (SELECT count(*) FROM logs)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    }

    /// Stored blocks, read without the engine's buffer.
    fn blocks(path: &std::path::Path) -> (i64, i64) {
        let db = Connection::open(path).unwrap();
        let count = |table: &str| -> i64 {
            db.query_row(
                &format!(
                    "SELECT count(*) FROM {}",
                    crate::sql_ident::quoted_shadow(table, "blocks")
                ),
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        (count("traces"), count("logs"))
    }

    fn create(path: &std::path::Path) {
        open(path)
            .execute_batch(
                "CREATE VIRTUAL TABLE traces USING timeless_traces;
                 CREATE VIRTUAL TABLE logs USING timeless_logs;",
            )
            .unwrap();
    }

    /// A clean close flushes committed rows (#270).
    #[test]
    fn the_last_close_flushes_committed_rows() {
        let path = temp_path("last");
        create(&path);
        let db = open(&path);
        insert(&db, 1);
        drop(db);
        assert_eq!(blocks(&path), (1, 1));
        assert_eq!(counts(&path), (1, 1));
    }

    /// A close with a transaction open does not flush: the transaction
    /// rolls back after the vtabs disconnect, so its rows cannot be told
    /// apart from committed ones yet.
    #[test]
    fn a_close_inside_a_transaction_does_not_flush() {
        let path = temp_path("txn");
        create(&path);
        let db = open(&path);
        insert(&db, 1);
        db.execute_batch("BEGIN").unwrap();
        insert(&db, 2);
        drop(db);
        assert_eq!(counts(&path), (0, 0));
    }

    /// A close leaves the buffer to a connection still holding the engine;
    /// the last one out flushes it.
    #[test]
    fn only_the_last_connection_flushes() {
        let path = temp_path("two");
        create(&path);
        let first = open(&path);
        let second = open(&path);
        second
            .query_row("SELECT count(*) FROM traces", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        second
            .query_row("SELECT count(*) FROM logs", [], |row| row.get::<_, i64>(0))
            .unwrap();
        insert(&first, 1);
        drop(first);
        assert_eq!(
            blocks(&path),
            (0, 0),
            "the second connection still holds it"
        );
        drop(second);
        assert_eq!(blocks(&path), (1, 1));
        assert_eq!(counts(&path), (1, 1));
    }

    /// After another connection's DDL the cached schema may be stale, and a
    /// statement at close could reset it under SQLite's own loop: the flush
    /// is skipped. Reading the table again re-verifies the schema.
    #[test]
    fn a_schema_changed_elsewhere_skips_the_flush_until_verified() {
        let path = temp_path("schema");
        create(&path);
        let db = open(&path);
        insert(&db, 1);
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE elsewhere(x)")
            .unwrap();
        drop(db);
        assert_eq!(counts(&path), (0, 0));

        let db = open(&path);
        insert(&db, 2);
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE elsewhere_too(x)")
            .unwrap();
        db.query_row("SELECT count(*) FROM traces", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
        db.query_row("SELECT count(*) FROM logs", [], |row| row.get::<_, i64>(0))
            .unwrap();
        drop(db);
        assert_eq!(counts(&path), (1, 1));
    }

    /// DROP TABLE does not flush the dropped table's buffer.
    #[test]
    fn a_dropped_table_is_not_flushed() {
        let path = temp_path("drop");
        create(&path);
        let db = open(&path);
        insert(&db, 1);
        db.execute_batch("DROP TABLE traces; DROP TABLE logs;")
            .unwrap();
        drop(db);
        let db = Connection::open(&path).unwrap();
        let shadows: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name LIKE '%traces%' OR name LIKE '%logs%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(shadows, 0);
    }
}
