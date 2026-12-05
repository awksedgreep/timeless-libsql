//! ShadowBlockStore: a `timeless_core::blocks::BlockStore` backend that
//! persists log blocks + their inverted term index into shadow tables
//! on the HOST SQLite connection — the logs twin of shadow_store.rs
//! (read that file's header for the re-entrancy, no-transactions, and
//! thread-local connection-routing reasoning (R4); every word applies
//! here too: this store holds only SQL strings and fetches the CALLING
//! connection via shared::current_conn per operation).
//!
//! What is different from the metrics chunk store:
//!   - a `_terms` posting-list table rides along with `_blocks`, and the
//!     PLAN.md pruning rule is enforced HERE: any operation that removes
//!     a block row removes its term rows in the same operation, so
//!     posting lists can never dangle (the host transaction makes the
//!     pair atomic).
//!   - query_terms() answers the "which blocks can match?" question IN
//!     SQL: posting lists are intersected with INTERSECT and joined
//!     against the blocks' ts range — the whole point of keeping term
//!     storage on the store side of the seam.

use std::sync::Mutex;

use rusqlite::types::Value;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};
use timeless_core::{
    blocks::{is_raw_codec, BlockStorageStats},
    BlockLoc, BlockMeta, BlockStore, EncodedBlock,
};

use crate::{shared, sql_ident};

/// Shadow-table DDL for a logs vtab named `table` (executed by xCreate;
/// the store assumes the tables exist).
///
/// Schema notes:
/// - `id INTEGER PRIMARY KEY` is EXPLICIT for the same reason as the
///   metrics `_chunks` table: bare rowids can be renumbered by VACUUM,
///   and BlockLoc ids live in engine memory — a silent renumber would
///   corrupt the index.
/// - `_terms` is WITHOUT ROWID: it IS its own (term, block_id) primary
///   key — a covering index, no separate b-tree, exactly what a posting
///   list wants.
/// - the ts_min index serves both query_terms' range join and future
///   retention scans.
pub(crate) fn ddl(database: &str, table: &str) -> String {
    let blocks = sql_ident::qualified_shadow(database, table, "blocks");
    let blocks_local = sql_ident::quoted_shadow(table, "blocks");
    let blocks_index = sql_ident::qualified_shadow(database, table, "blocks_ts");
    let terms = sql_ident::qualified_shadow(database, table, "terms");
    let meta = sql_ident::qualified_shadow(database, table, "meta");
    let sizes = block_sizes_ddl(database, table);
    format!(
        r#"
CREATE TABLE IF NOT EXISTS {blocks} (
  id          INTEGER PRIMARY KEY,
  ts_min      INTEGER NOT NULL,
  ts_max      INTEGER NOT NULL,
  entry_count INTEGER NOT NULL,
  codec       INTEGER NOT NULL,
  data        BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS {blocks_index} ON {blocks_local}(ts_min);
CREATE TABLE IF NOT EXISTS {terms} (
  term     TEXT NOT NULL,
  block_id INTEGER NOT NULL,
  PRIMARY KEY(term, block_id)
) WITHOUT ROWID;
{sizes}
CREATE TABLE IF NOT EXISTS {meta} (k TEXT PRIMARY KEY, v BLOB);
INSERT OR IGNORE INTO {meta}(k, v) VALUES
  ('stats_disk_entries', 0),
  ('stats_block_bytes', 0),
  ('stats_raw_bytes', 0),
  ('stats_optimize_source_entries', 0),
  ('stats_optimize_source_bytes', 0),
  ('stats_term_rows', 0);
"#
    )
}

/// The per-block decoded-size side table both log and trace stores keep
/// (#312). A row exists only for a block whose size is known; a missing
/// row (a block written before the table existed) means unknown, planned
/// by entry count alone. It is separate from `_blocks` because a column
/// added there sits after the payload blob, and scan() would walk every
/// payload's overflow pages to read it at each connect.
pub(crate) fn block_sizes_ddl(database: &str, table: &str) -> String {
    let sizes = sql_ident::qualified_shadow(database, table, "block_sizes");
    format!(
        "CREATE TABLE IF NOT EXISTS {sizes} (\
           block_id INTEGER PRIMARY KEY,\
           raw_bytes INTEGER NOT NULL CHECK(raw_bytes > 0)\
         ) WITHOUT ROWID;"
    )
}

/// Add the block-size table to a table created by an older extension
/// (`timeless_upgrade`).
pub(crate) fn ensure_block_sizes_table(
    conn: &Connection,
    database: &str,
    table: &str,
) -> rusqlite::Result<()> {
    conn.execute_batch(&block_sizes_ddl(database, table))
}

/// Refuse a legacy table without the block-size table with upgrade
/// guidance; `blocks` keeps SQLite's own "no such table" for a name that
/// was never a timeless table.
pub(crate) fn require_block_sizes(
    conn: &Connection,
    database: &str,
    table: &str,
) -> rusqlite::Result<()> {
    let blocks = sql_ident::qualified_shadow(database, table, "blocks");
    let sizes = sql_ident::qualified_shadow(database, table, "block_sizes");
    conn.prepare(&format!("SELECT 1 FROM {blocks} LIMIT 0"))?;
    conn.prepare(&format!("SELECT block_id FROM {sizes} LIMIT 0"))
        .map_err(|_| {
            rusqlite::Error::ModuleError(format!(
                "{database}.{table} requires a legacy schema upgrade; run \
                 SELECT timeless_upgrade('{database}.{table}') on a writable connection"
            ))
        })?;
    Ok(())
}

/// Record a block's decoded size; 0 (unknown) writes no row.
pub(crate) fn insert_block_size(
    conn: &Connection,
    insert_size_sql: &str,
    id: i64,
    raw_bytes: u64,
) -> Result<(), String> {
    if raw_bytes == 0 {
        return Ok(());
    }
    let raw_bytes = i64::try_from(raw_bytes)
        .map_err(|_| format!("block {id} decoded size exceeds i64::MAX"))?;
    conn.prepare_cached(insert_size_sql)
        .map_err(|e| format!("prepare block-size insert failed: {e}"))?
        .execute(params![id, raw_bytes])
        .map_err(|e| format!("block-size insert for block {id} failed: {e}"))?;
    Ok(())
}

/// Statements to remove the shadow tables again (vtab xDestroy).
pub(crate) fn drop_ddl(database: &str, table: &str) -> String {
    let blocks = sql_ident::qualified_shadow(database, table, "blocks");
    let terms = sql_ident::qualified_shadow(database, table, "terms");
    let meta = sql_ident::qualified_shadow(database, table, "meta");
    let sizes = sql_ident::qualified_shadow(database, table, "block_sizes");
    format!(
        r#"DROP TABLE IF EXISTS {blocks}; DROP TABLE IF EXISTS {terms}; DROP TABLE IF EXISTS {sizes}; DROP TABLE IF EXISTS {meta};"#
    )
}

pub(crate) struct ShadowBlockStore {
    // Pre-formatted SQL, built once (table names cannot be parameters).
    insert_block_sql: String,
    /// Prefix of the multi-row term insert, completed per chunk with
    /// `(?,?)` groups (see `insert_terms`). OR IGNORE: the engine
    /// deduplicates terms per block, but a duplicate arriving anyway
    /// must not abort a flush.
    insert_term_prefix: String,
    read_sql: String,
    scan_sql: String,
    stats_counter_sql: String,
    stats_fallback_sql: String,
    initialize_stats_sql: String,
    /// Every block or posting change goes through `adjust_stats_sql`,
    /// which also advances `block_gen` in `_meta`: the generation other
    /// engines on this table compare to notice the change (#216).
    adjust_stats_sql: String,
    generation_sql: String,
    stats_fallback: Mutex<Option<BlockStorageStats>>,
    save_meta_sql: String,
    load_meta_sql: String,
    /// "DELETE FROM ... IN (" prefixes, completed per call with the id
    /// list (ids are i64s we produced ourselves — injection-safe).
    delete_blocks_prefix: String,
    delete_terms_prefix: String,
    /// The per-block decoded sizes optimize() plans by (#312).
    insert_size_sql: String,
    delete_sizes_prefix: String,
    sizes_table: String,
    purge_term_prefix_sql: String,
    blocks_table: String,
    terms_table: String,
    /// query_terms building blocks (the term count varies per query, so
    /// the final SQL is assembled per call; prepare_cached keyed by the
    /// SQL string means each distinct term-count is prepared once).
    query_base: String,
    term_select: String,
}

impl ShadowBlockStore {
    pub(crate) fn new(database: &str, table: &str) -> Self {
        let blocks = sql_ident::qualified_shadow(database, table, "blocks");
        let terms = sql_ident::qualified_shadow(database, table, "terms");
        let meta = sql_ident::qualified_shadow(database, table, "meta");
        let sizes = sql_ident::qualified_shadow(database, table, "block_sizes");
        ShadowBlockStore {
            insert_block_sql: format!(
                "INSERT INTO {blocks} (ts_min, ts_max, entry_count, codec, data) \
                 VALUES (?1, ?2, ?3, ?4, ?5)"
            ),
            // OR IGNORE: the engine deduplicates terms per block, but a
            // duplicate arriving anyway must not abort a flush.
            insert_term_prefix: format!(
                "INSERT OR IGNORE INTO {terms} (term, block_id) VALUES "
            ),
            read_sql: format!("SELECT data FROM {blocks} WHERE id = ?1"),
            // scan() runs at every xConnect and needs metadata only —
            // never the payload blobs.
            scan_sql: format!(
                "SELECT b.id, b.ts_min, b.ts_max, b.entry_count, b.codec, \
                        COALESCE(s.raw_bytes, 0) \
                 FROM {blocks} b LEFT JOIN {sizes} s ON s.block_id = b.id"
            ),
            insert_size_sql: format!("INSERT INTO {sizes} (block_id, raw_bytes) VALUES (?1, ?2)"),
            delete_sizes_prefix: format!("DELETE FROM {sizes} WHERE block_id IN ("),
            sizes_table: sizes.clone(),
            stats_counter_sql: format!(
                "SELECT (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_disk_entries'), \
                        (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_block_bytes'), \
                        (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_raw_bytes'), \
                        (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_optimize_source_entries'), \
                        (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_optimize_source_bytes'), \
                        (SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='stats_term_rows')"
            ),
            stats_fallback_sql: format!(
                "SELECT COALESCE(SUM(entry_count),0), \
                        COALESCE(SUM(length(data)),0), \
                        COALESCE(SUM(CASE WHEN codec IN (1,6) THEN length(data) ELSE 0 END),0), \
                        COALESCE(SUM(CASE WHEN codec IN (1,6) OR (entry_count < {target} AND COALESCE(s.raw_bytes,0) < {target_bytes}) \
                                          THEN entry_count ELSE 0 END),0), \
                        COALESCE(SUM(CASE WHEN codec IN (1,6) OR (entry_count < {target} AND COALESCE(s.raw_bytes,0) < {target_bytes}) \
                                          THEN length(data) ELSE 0 END),0), \
                        (SELECT COUNT(*) FROM {terms}) \
                 FROM {blocks} b LEFT JOIN {sizes} s ON s.block_id = b.id",
                target = crate::logs_vtab::MERGE_TARGET_ENTRIES,
                target_bytes = crate::logs_vtab::MERGE_TARGET_BYTES,
            ),
            initialize_stats_sql: format!(
                "INSERT OR IGNORE INTO {meta}(k,v) VALUES \
                 ('stats_disk_entries',?1),('stats_block_bytes',?2),('stats_raw_bytes',?3), \
                 ('stats_optimize_source_entries',?4),('stats_optimize_source_bytes',?5), \
                 ('stats_term_rows',?6)"
            ),
            adjust_stats_sql: format!(
                "INSERT INTO {meta}(k,v) VALUES \
                 ('stats_disk_entries',?1),('stats_block_bytes',?2),('stats_raw_bytes',?3), \
                 ('stats_optimize_source_entries',?4),('stats_optimize_source_bytes',?5), \
                 ('stats_term_rows',?6),('block_gen',1) \
                 ON CONFLICT(k) DO UPDATE SET v=CAST(v AS INTEGER)+excluded.v"
            ),
            generation_sql: format!(
                "SELECT COALESCE((SELECT CAST(v AS INTEGER) FROM {meta} WHERE k='block_gen'), 0)"
            ),
            stats_fallback: Mutex::new(None),
            save_meta_sql: format!("INSERT OR REPLACE INTO {meta} (k, v) VALUES (?1, ?2)"),
            load_meta_sql: format!("SELECT v FROM {meta} WHERE k = ?1"),
            delete_blocks_prefix: format!("DELETE FROM {blocks} WHERE id IN ("),
            delete_terms_prefix: format!("DELETE FROM {terms} WHERE block_id IN ("),
            purge_term_prefix_sql: format!("DELETE FROM {terms} WHERE term >= ?1 AND term < ?2"),
            blocks_table: blocks.clone(),
            terms_table: terms.clone(),
            // Selects the meta columns alongside the id: query_terms
            // returns (loc, meta) pairs so callers never re-read rows
            // this query already visited (Session 5 friction fix).
            query_base: format!(
                "SELECT b.id, b.ts_min, b.ts_max, b.entry_count, b.codec \
                 FROM {blocks} b WHERE b.ts_min <= ?1 AND b.ts_max >= ?2"
            ),
            term_select: format!("SELECT block_id FROM {terms} WHERE term = ?"),
        }
    }

    /// Borrow (never own) the CALLING connection — the thread-local
    /// binding set by the current vtab callback (see shadow_store.rs).
    fn conn() -> Result<Connection, String> {
        shared::current_conn()
    }

    fn stats_from_values(values: [i64; 6]) -> BlockStorageStats {
        BlockStorageStats {
            disk_entries: values[0].max(0) as u64,
            bytes_on_disk: values[1].max(0) as u64,
            raw_bytes: values[2].max(0) as u64,
            optimize_source_entries: values[3].max(0) as u64,
            optimize_source_bytes: values[4].max(0) as u64,
            term_rows: values[5].max(0) as u64,
        }
    }

    fn read_storage_counters(
        &self,
        conn: &Connection,
    ) -> Result<Option<BlockStorageStats>, String> {
        let values: [Option<i64>; 6] = conn
            .query_row(&self.stats_counter_sql, [], |row| {
                Ok([
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ])
            })
            .map_err(|error| format!("read log storage counters failed: {error}"))?;
        let Some(values) = values.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let values: [i64; 6] = values.try_into().map_err(|_| {
            "read log storage counters failed: unexpected counter width".to_string()
        })?;
        Ok(Some(Self::stats_from_values(values)))
    }

    fn scan_storage_stats(&self, conn: &Connection) -> Result<BlockStorageStats, String> {
        conn.query_row(&self.stats_fallback_sql, [], |row| {
            Ok(Self::stats_from_values([
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ]))
        })
        .map_err(|error| format!("scan log storage accounting failed: {error}"))
    }

    fn ensure_storage_stats(&self, conn: &Connection) -> Result<(), String> {
        if self.read_storage_counters(conn)?.is_some() {
            return Ok(());
        }
        let cached = *self
            .stats_fallback
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // This runs from a virtual-table xUpdate callback. Combining the
        // fallback scan and counter write as INSERT ... SELECT can self-lock
        // SQLite when the nested write reads this table's shadow tables.
        // Split it into a read-only scan and a VALUES insert instead.
        let stats = match cached {
            Some(stats) => stats,
            None => self.scan_storage_stats(conn)?,
        };
        conn.execute(
            &self.initialize_stats_sql,
            params![
                stats.disk_entries as i64,
                stats.bytes_on_disk as i64,
                stats.raw_bytes as i64,
                stats.optimize_source_entries as i64,
                stats.optimize_source_bytes as i64,
                stats.term_rows as i64,
            ],
        )
        .map_err(|error| format!("initialize log storage counters failed: {error}"))?;
        Ok(())
    }

    fn adjust_storage_stats(&self, conn: &Connection, delta: [i64; 6]) -> Result<(), String> {
        conn.execute(&self.adjust_stats_sql, params_from_iter(delta))
            .map_err(|error| format!("update log storage counters failed: {error}"))?;
        Ok(())
    }

    fn block_delta(block: &EncodedBlock) -> Result<[i64; 6], String> {
        let entries = i64::from(block.meta.entry_count);
        let bytes = i64::try_from(block.data.len())
            .map_err(|_| "log block bytes exceed i64::MAX".to_string())?;
        let raw = is_raw_codec(block.meta.codec);
        let optimize_source = raw
            || timeless_core::blocks::below_merge_target(
                &block.meta,
                crate::logs_vtab::MERGE_TARGET_ENTRIES,
                crate::logs_vtab::MERGE_TARGET_BYTES,
            );
        let terms = i64::try_from(block.terms.len())
            .map_err(|_| "log term count exceeds i64::MAX".to_string())?;
        Ok([
            entries,
            bytes,
            if raw { bytes } else { 0 },
            if optimize_source { entries } else { 0 },
            if optimize_source { bytes } else { 0 },
            terms,
        ])
    }

    fn selected_storage_stats(&self, conn: &Connection, ids: &str) -> Result<[i64; 6], String> {
        let sql = format!(
            "SELECT COALESCE(SUM(entry_count),0), COALESCE(SUM(length(data)),0), \
                    COALESCE(SUM(CASE WHEN codec IN (1,6) THEN length(data) ELSE 0 END),0), \
                    COALESCE(SUM(CASE WHEN codec IN (1,6) OR (entry_count < {target} AND COALESCE(s.raw_bytes,0) < {target_bytes}) \
                                      THEN entry_count ELSE 0 END),0), \
                    COALESCE(SUM(CASE WHEN codec IN (1,6) OR (entry_count < {target} AND COALESCE(s.raw_bytes,0) < {target_bytes}) \
                                      THEN length(data) ELSE 0 END),0), \
                    (SELECT COUNT(*) FROM {terms} WHERE block_id IN ({ids})) \
             FROM {blocks} b LEFT JOIN {sizes} s ON s.block_id = b.id \
             WHERE b.id IN ({ids})",
            target = crate::logs_vtab::MERGE_TARGET_ENTRIES,
            target_bytes = crate::logs_vtab::MERGE_TARGET_BYTES,
            sizes = self.sizes_table,
            terms = self.terms_table,
            blocks = self.blocks_table,
        );
        conn.query_row(&sql, [], |row| {
            Ok([
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ])
        })
        .map_err(|error| format!("read removed log accounting failed: {error}"))
    }

    /// INSERT one block row + its term rows. The caller's enclosing host
    /// transaction makes the pair atomic — a block is never visible
    /// without its posting-list entries.
    fn insert_block(&self, conn: &Connection, block: &EncodedBlock) -> Result<BlockLoc, String> {
        self.ensure_storage_stats(conn)?;
        let mut bstmt = conn
            .prepare_cached(&self.insert_block_sql)
            .map_err(|e| format!("prepare block insert failed: {e}"))?;
        bstmt
            .execute(params![
                block.meta.ts_min,
                block.meta.ts_max,
                block.meta.entry_count,
                block.meta.codec,
                &block.data,
            ])
            .map_err(|e| format!("block insert failed: {e}"))?;
        // `id INTEGER PRIMARY KEY` aliases the rowid, so
        // last_insert_rowid() IS the id we just wrote.
        let id = conn.last_insert_rowid();
        insert_block_size(conn, &self.insert_size_sql, id, block.meta.raw_bytes)?;

        let inserted_terms = self.insert_terms(conn, &block.terms, id)?;
        let mut delta = Self::block_delta(block)?;
        delta[5] = inserted_terms;
        self.adjust_storage_stats(conn, delta)?;
        Ok(BlockLoc { id })
    }

    /// Multi-row term insert, chunked so one statement never approaches
    /// SQLITE_MAX_VARIABLE_NUMBER (2 params/row, 400 rows = 800 params —
    /// safe even for the legacy 999 limit). Returns actual inserted rows
    /// for storage accounting; OR IGNORE keeps duplicate terms harmless.
    /// `prepare_cached` keys on the SQL string, so each distinct chunk
    /// fill prepares once and reuses. Terms borrow the block — no copy.
    fn insert_terms(&self, conn: &Connection, terms: &[String], id: i64) -> Result<i64, String> {
        const ROWS_PER_CHUNK: usize = 400;
        let mut inserted = 0_i64;
        for (c, chunk) in terms.chunks(ROWS_PER_CHUNK).enumerate() {
            let mut sql = String::with_capacity(self.insert_term_prefix.len() + chunk.len() * 5);
            sql.push_str(&self.insert_term_prefix);
            for i in 0..chunk.len() {
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str("(?,?)");
            }
            let params = params_from_iter(
                chunk
                    .iter()
                    .flat_map(|term| [term as &dyn rusqlite::ToSql, &id as &dyn rusqlite::ToSql]),
            );
            inserted += conn
                .prepare_cached(&sql)
                .map_err(|e| format!("prepare term insert failed: {e}"))?
                .execute(params)
                .map_err(|e| {
                    format!("term insert (chunk {c}, {} terms) failed: {e}", chunk.len())
                })? as i64;
        }
        Ok(inserted)
    }

    /// DELETE term rows then block rows for `ids` — one operation, so
    /// posting lists never outlive their blocks (or vice versa: order
    /// within the transaction is invisible to other connections).
    fn delete_ids(&self, conn: &Connection, ids: &[i64]) -> Result<(), String> {
        if ids.is_empty() {
            return Ok(());
        }
        let list = ids
            .iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",");
        self.ensure_storage_stats(conn)?;
        let removed = self.selected_storage_stats(conn, &list)?;
        conn.execute(&format!("{}{})", self.delete_terms_prefix, list), [])
            .map_err(|e| format!("term delete failed: {e}"))?;
        conn.execute(&format!("{}{})", self.delete_sizes_prefix, list), [])
            .map_err(|e| format!("block-size delete failed: {e}"))?;
        conn.execute(&format!("{}{})", self.delete_blocks_prefix, list), [])
            .map_err(|e| format!("block delete failed: {e}"))?;
        self.adjust_storage_stats(conn, removed.map(|value| -value))?;
        Ok(())
    }
}

impl BlockStore for ShadowBlockStore {
    fn query_snapshot_keeps_locations_readable(&self) -> bool {
        // Every engine query runs inside the host virtual-table SELECT on the
        // same connection used by read_block(). SQLite keeps that statement's
        // read snapshot stable across WAL commits; in rollback-journal mode
        // its shared lock likewise keeps deleted rows readable until the
        // statement finishes. The engine may therefore retain row ids and
        // stream one payload at a time after releasing publication guards.
        true
    }

    fn check_cancelled(&self) -> Result<(), String> {
        Self::conn()?
            .query_row("SELECT 1", [], |_| Ok(()))
            .map_err(|error| format!("log query cancellation checkpoint failed: {error}"))
    }

    fn storage_stats(&self) -> Result<BlockStorageStats, String> {
        let conn = Self::conn()?;
        if let Some(stats) = self.read_storage_counters(&conn)? {
            return Ok(stats);
        }
        let mut fallback = self
            .stats_fallback
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(stats) = *fallback {
            return Ok(stats);
        }
        let stats = self.scan_storage_stats(&conn)?;
        *fallback = Some(stats);
        Ok(stats)
    }

    fn put_block(&self, block: &EncodedBlock) -> Result<BlockLoc, String> {
        let conn = Self::conn()?;
        self.insert_block(&conn, block)
    }

    /// Batch insert for the level-partitioned flush (up to four blocks
    /// per flush — one per level present). Overrides the default
    /// loop-of-put_block so the whole batch shares ONE lock acquisition
    /// and one from_handle, and insert_block's prepare_cached statements
    /// are reused across the loop. Still no transaction opened here
    /// (store contract): the caller's enclosing host transaction makes
    /// the batch atomic, exactly as for a single put_block.
    fn put_blocks(&self, blocks: &[EncodedBlock]) -> Result<Vec<BlockLoc>, String> {
        let conn = Self::conn()?;
        blocks
            .iter()
            .map(|block| self.insert_block(&conn, block))
            .collect()
    }

    /// Compaction swap: inserts, index-swap callback, deletes — all
    /// riding the host's enclosing transaction (same free-atomicity
    /// argument as ShadowTableStore::replace_chunks).
    fn replace_blocks(
        &self,
        add: &[EncodedBlock],
        remove: &[BlockLoc],
        on_committed: &mut dyn FnMut(&[BlockLoc]),
    ) -> Result<Vec<BlockLoc>, String> {
        let conn = Self::conn()?;

        let mut locs = Vec::with_capacity(add.len());
        for block in add {
            locs.push(self.insert_block(&conn, block)?);
        }
        on_committed(&locs);

        let ids: Vec<i64> = remove.iter().map(|l| l.id).collect();
        self.delete_ids(&conn, &ids)?;
        Ok(locs)
    }

    fn read_block(&self, loc: &BlockLoc) -> Result<Vec<u8>, String> {
        let conn = Self::conn()?;
        let mut stmt = conn
            .prepare_cached(&self.read_sql)
            .map_err(|e| format!("prepare block read failed: {e}"))?;
        stmt.query_row([loc.id], |r| r.get::<_, Vec<u8>>(0))
            .map_err(|e| format!("block row {} read failed: {e}", loc.id))
    }

    fn delete_blocks(&self, locs: &[BlockLoc]) -> Vec<String> {
        let ids: Vec<i64> = locs.iter().map(|l| l.id).collect();
        let conn = match Self::conn() {
            Ok(c) => c,
            Err(e) => return vec![e],
        };
        match self.delete_ids(&conn, &ids) {
            Ok(()) => Vec::new(),
            Err(e) => vec![e],
        }
    }

    /// Recovery: metadata for every persisted block (payloads untouched)
    /// so BlockEngine::new can rebuild its index at xCreate/xConnect.
    fn scan(&self) -> Result<Vec<(BlockMeta, BlockLoc)>, String> {
        let conn = Self::conn()?;
        let mut stmt = conn
            .prepare_cached(&self.scan_sql)
            .map_err(|e| format!("prepare block scan failed: {e}"))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    BlockMeta {
                        ts_min: r.get(1)?,
                        ts_max: r.get(2)?,
                        entry_count: r.get::<_, i64>(3)? as u32,
                        codec: r.get::<_, i64>(4)? as u8,
                        raw_bytes: r.get::<_, i64>(5)?.max(0) as u64,
                    },
                    BlockLoc { id: r.get(0)? },
                ))
            })
            .map_err(|e| format!("block scan failed: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("block scan row failed: {e}"))?;
        Ok(rows)
    }

    /// The pushdown query: intersect the posting list of every term IN
    /// SQL (INTERSECT walks the (term, block_id) primary key — an index
    /// merge, no table scan) and join the survivors against the blocks'
    /// time range. No terms → a pure ts-overlap scan on the ts_min
    /// index. Ordered by ts_min so downstream merges stay near-sorted.
    fn query_terms(
        &self,
        terms: &[String],
        ts_min: i64,
        ts_max: i64,
    ) -> Result<Vec<(BlockLoc, BlockMeta)>, String> {
        let mut sql = self.query_base.clone();
        if !terms.is_empty() {
            sql.push_str(" AND b.id IN (");
            for (i, _) in terms.iter().enumerate() {
                if i > 0 {
                    sql.push_str(" INTERSECT ");
                }
                sql.push_str(&self.term_select);
            }
            sql.push(')');
        }
        sql.push_str(" ORDER BY b.ts_min");

        // Params: ?1 = query ts_max (vs ts_min column), ?2 = query
        // ts_min (vs ts_max column) — the classic interval-overlap
        // test — then one string per term, in order.
        let mut binds: Vec<Value> = Vec::with_capacity(2 + terms.len());
        binds.push(Value::Integer(ts_max));
        binds.push(Value::Integer(ts_min));
        for t in terms {
            binds.push(Value::Text(t.clone()));
        }

        let conn = Self::conn()?;
        let mut stmt = conn
            .prepare_cached(&sql)
            .map_err(|e| format!("prepare term query failed: {e}"))?;
        let rows = stmt
            .query_map(params_from_iter(binds), |r| {
                Ok((
                    BlockLoc { id: r.get(0)? },
                    BlockMeta {
                        ts_min: r.get(1)?,
                        ts_max: r.get(2)?,
                        entry_count: r.get::<_, i64>(3)? as u32,
                        codec: r.get::<_, i64>(4)? as u8,
                        // Queries never plan merges; only scan() feeds
                        // the optimize index.
                        raw_bytes: 0,
                    },
                ))
            })
            .map_err(|e| format!("term query failed: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("term query row failed: {e}"))?;
        Ok(rows)
    }

    /// Rewrite one block's postings without touching its payload.
    ///
    /// No transaction of its own: this runs inside the vtab's update hook, so
    /// a statement is already in progress and an explicit COMMIT here fails
    /// with "SQL statements in progress". Atomicity comes from the caller's
    /// enclosing host transaction, exactly as it does for put_block's
    /// block-plus-terms insert.
    fn purge_term_prefix(&self, prefix: &str) -> Result<u64, String> {
        if prefix.is_empty() {
            return Err("purge_term_prefix: empty prefix".into());
        }
        // Exact byte-range prefix match: [prefix, prefix-with-last-byte-
        // incremented). Precise and case-sensitive where LIKE is not, and
        // the WITHOUT ROWID (term, block_id) key makes it a range delete.
        let mut upper = prefix.as_bytes().to_vec();
        let Some(last) = upper.last_mut() else {
            return Err("purge_term_prefix: empty prefix".into());
        };
        if *last == u8::MAX {
            return Err("purge_term_prefix: prefix ends in 0xff".into());
        }
        *last += 1;
        let upper = String::from_utf8(upper)
            .map_err(|_| "purge_term_prefix: prefix bound is not UTF-8".to_string())?;
        let conn = Self::conn()?;
        self.ensure_storage_stats(&conn)?;
        let removed = conn
            .execute(&self.purge_term_prefix_sql, params![prefix, upper])
            .map_err(|e| format!("term purge ({prefix:?}) failed: {e}"))?;
        self.adjust_storage_stats(&conn, [0, 0, 0, 0, 0, -(removed as i64)])?;
        Ok(removed as u64)
    }

    fn replace_terms(&self, loc: &BlockLoc, terms: &[String]) -> Result<(), String> {
        let conn = Self::conn()?;
        self.ensure_storage_stats(&conn)?;
        let previous: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM {} WHERE block_id=?1",
                    self.terms_table
                ),
                [loc.id],
                |row| row.get(0),
            )
            .map_err(|error| format!("read reindex term accounting failed: {error}"))?;

        conn.execute(&format!("{}{})", self.delete_terms_prefix, loc.id), [])
            .map_err(|e| format!("reindex term delete failed: {e}"))?;

        let inserted = self.insert_terms(&conn, terms, loc.id)?;
        self.adjust_storage_stats(&conn, [0, 0, 0, 0, 0, inserted - previous])?;

        Ok(())
    }

    fn save_meta(&self, key: &str, value: &[u8]) -> Result<(), String> {
        let conn = Self::conn()?;
        let mut stmt = conn
            .prepare_cached(&self.save_meta_sql)
            .map_err(|e| format!("prepare meta save failed: {e}"))?;
        stmt.execute(params![key, value])
            .map_err(|e| format!("meta save ({key:?}) failed: {e}"))?;
        Ok(())
    }

    fn rolls_back_with_host(&self) -> bool {
        true
    }

    fn generation(&self) -> Result<Option<i64>, String> {
        let conn = Self::conn()?;
        let generation = conn
            .prepare_cached(&self.generation_sql)
            .map_err(|e| format!("prepare block generation read failed: {e}"))?
            .query_row([], |row| row.get(0))
            .map_err(|e| format!("block generation read failed: {e}"))?;
        Ok(Some(generation))
    }

    fn load_meta(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let conn = Self::conn()?;
        let mut stmt = conn
            .prepare_cached(&self.load_meta_sql)
            .map_err(|e| format!("prepare meta load failed: {e}"))?;
        stmt.query_row([key], |r| r.get::<_, Vec<u8>>(0))
            .optional()
            .map_err(|e| format!("meta load ({key:?}) failed: {e}"))
    }
}

#[cfg(all(test, feature = "embedded"))]
mod block_size_tests {
    use rusqlite::Connection;

    /// Both stores record each block's decoded size in `_block_sizes`,
    /// drop it with the block, and a table without it is refused until
    /// `timeless_upgrade` adds it (#312).
    #[test]
    fn block_sizes_follow_blocks_and_legacy_tables_upgrade() {
        let path = std::env::temp_dir().join(format!(
            "timeless-block-sizes-{}-{}.db",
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
        db.execute_batch(
            "CREATE VIRTUAL TABLE logs USING timeless_logs;
             CREATE VIRTUAL TABLE traces USING timeless_traces;",
        )
        .unwrap();
        for batch in 0..3 {
            db.execute_batch(&format!(
                "INSERT INTO logs(ts, level, message) VALUES ({b}, 'info', 'm{b}'), ({b}+1, 'info', 'n{b}');
                 INSERT INTO logs(logs) VALUES ('flush');
                 INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
                   VALUES (printf('%032x', {b}+1), printf('%016x', {b}+1), 'op', 'svc', {b}, 1);
                 INSERT INTO traces(traces) VALUES ('flush');",
                b = batch * 10
            ))
            .unwrap();
        }
        let count = |db: &Connection, sql: &str| -> i64 {
            db.query_row(sql, [], |row| row.get(0)).unwrap()
        };
        let sized = |db: &Connection, table: &str| {
            (
                count(db, &format!("SELECT count(*) FROM {table}_blocks")),
                count(
                    db,
                    &format!(
                        "SELECT count(*) FROM {table}_blocks b \
                         JOIN {table}_block_sizes s ON s.block_id = b.id"
                    ),
                ),
                count(db, &format!("SELECT count(*) FROM {table}_block_sizes")),
            )
        };
        for table in ["logs", "traces"] {
            let (blocks, matched, rows) = sized(&db, table);
            assert_eq!((blocks, matched, rows), (3, 3, 3), "{table}");
            db.execute_batch(&format!("INSERT INTO {table}({table}) VALUES ('optimize')"))
                .unwrap();
            let (blocks, matched, rows) = sized(&db, table);
            assert!(blocks >= 1, "{table}");
            assert_eq!((matched, rows), (blocks, blocks), "{table} after optimize");
        }
        assert_eq!(count(&db, "SELECT count(*) FROM logs"), 6);
        assert_eq!(count(&db, "SELECT count(*) FROM traces"), 3);

        // A table from before the size table: refused, then upgraded.
        db.execute_batch(
            "DROP TABLE logs_block_sizes;
             DROP TABLE traces_block_sizes;",
        )
        .unwrap();
        drop(db);
        let db = open();
        for table in ["logs", "traces"] {
            let error = db
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap_err()
                .to_string();
            assert!(error.contains("timeless_upgrade"), "{table}: {error}");
        }
        drop(db);
        let db = open();
        for table in ["logs", "traces"] {
            db.query_row(&format!("SELECT timeless_upgrade('{table}')"), [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap();
        }
        drop(db);
        let db = open();
        assert_eq!(count(&db, "SELECT count(*) FROM logs"), 6);
        assert_eq!(count(&db, "SELECT count(*) FROM traces"), 3);
        // Legacy blocks have no size row; new ones get one.
        db.execute_batch(
            "INSERT INTO logs(ts, level, message) VALUES (100, 'info', 'late');
             INSERT INTO logs(logs) VALUES ('flush');",
        )
        .unwrap();
        assert_eq!(count(&db, "SELECT count(*) FROM logs_block_sizes"), 1);
        assert_eq!(count(&db, "SELECT count(*) FROM logs"), 7);
        drop(db);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
