//! Resolve a user's `'<schema>.<table>'` against the database catalog.
//!
//! SQL resolves schema and table names case-insensitively, so the TVFs and
//! `timeless_upgrade` must too, and must then use the names as declared:
//! engines, shadow tables and reports key by them (#246, #277). A table's
//! module is read from its own `CREATE VIRTUAL TABLE ... USING` text, not
//! guessed from shadow-table names another table could own (#278).

use rusqlite::{Connection, OptionalExtension};

/// The schema name as `PRAGMA database_list` spells it, for a name in any
/// case; `None` when no attached database has it.
pub(crate) fn canonical_schema(conn: &Connection, schema: &str) -> Option<String> {
    conn.query_row(
        "SELECT name FROM pragma_database_list WHERE name = ?1 COLLATE NOCASE \
         ORDER BY name = ?1 DESC LIMIT 1",
        [schema],
        |row| row.get(0),
    )
    .optional()
    .ok()
    .flatten()
}

/// The table name as `schema` declares it, and its `CREATE` text.
pub(crate) fn declared_table(
    conn: &Connection,
    schema: &str,
    table: &str,
) -> Option<(String, Option<String>)> {
    conn.query_row(
        &format!(
            "SELECT name, sql FROM {} WHERE type = 'table' AND name = ?1 COLLATE NOCASE \
             ORDER BY name = ?1 DESC LIMIT 1",
            crate::sql_ident::qualified(schema, "sqlite_schema")
        ),
        [table],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
    .ok()
    .flatten()
}

/// The timeless engine family of the module a `CREATE VIRTUAL TABLE`
/// statement names after `USING`, if it is one of ours. The health modules
/// (`timeless_health`, `dbhealth`) keep metrics.
pub(crate) fn timeless_module(sql: &str) -> Option<&'static str> {
    let mut tokens = Tokens { rest: sql };
    let mut previous_was_using = false;
    // CREATE VIRTUAL TABLE [IF NOT EXISTS] [schema.]name USING module
    for _ in 0..12 {
        let token = tokens.next()?;
        if previous_was_using {
            let module = token.unquoted().to_ascii_lowercase();
            return match module.as_str() {
                "timeless_metrics" | "timeless_health" | "dbhealth" => Some("timeless_metrics"),
                "timeless_logs" => Some("timeless_logs"),
                "timeless_traces" => Some("timeless_traces"),
                _ => None,
            };
        }
        previous_was_using =
            matches!(token, Token::Word(word) if word.eq_ignore_ascii_case("using"));
    }
    None
}

enum Token<'a> {
    Word(&'a str),
    Quoted(&'a str),
    Punct,
}

impl Token<'_> {
    fn unquoted(&self) -> String {
        match self {
            Token::Word(word) => (*word).to_owned(),
            Token::Quoted(quoted) => {
                let close = quoted.chars().last().unwrap_or('"');
                let inner = &quoted[1..quoted.len() - close.len_utf8()];
                if close == ']' {
                    inner.to_owned()
                } else {
                    inner.replace(&format!("{close}{close}"), &close.to_string())
                }
            }
            Token::Punct => String::new(),
        }
    }
}

struct Tokens<'a> {
    rest: &'a str,
}

impl<'a> Tokens<'a> {
    fn next(&mut self) -> Option<Token<'a>> {
        loop {
            self.rest = self.rest.trim_start();
            if let Some(after) = self.rest.strip_prefix("--") {
                self.rest = after.split_once('\n').map_or("", |(_, rest)| rest);
            } else if let Some(after) = self.rest.strip_prefix("/*") {
                self.rest = after.split_once("*/").map_or("", |(_, rest)| rest);
            } else {
                break;
            }
        }
        let first = self.rest.chars().next()?;
        let close = match first {
            '"' | '\'' | '`' => Some(first),
            '[' => Some(']'),
            _ => None,
        };
        let end = if let Some(close) = close {
            // A doubled closing quote is an escaped one.
            let mut end = None;
            let mut chars = self.rest.char_indices().skip(1).peekable();
            while let Some((index, c)) = chars.next() {
                if c == close {
                    if close != ']' && chars.peek().is_some_and(|(_, next)| *next == close) {
                        chars.next();
                        continue;
                    }
                    end = Some(index + c.len_utf8());
                    break;
                }
            }
            end.unwrap_or(self.rest.len())
        } else if first.is_alphanumeric() || first == '_' || first == '$' {
            self.rest
                .char_indices()
                .find(|(_, c)| !(c.is_alphanumeric() || *c == '_' || *c == '$'))
                .map_or(self.rest.len(), |(index, _)| index)
        } else {
            first.len_utf8()
        };
        let (token, rest) = self.rest.split_at(end);
        self.rest = rest;
        Some(if close.is_some() && token.len() >= 2 {
            Token::Quoted(token)
        } else if close.is_some() {
            Token::Punct
        } else if first.is_alphanumeric() || first == '_' || first == '$' {
            Token::Word(token)
        } else {
            Token::Punct
        })
    }
}

#[cfg(test)]
mod tests {
    use super::timeless_module;

    /// A schema in another case reaches the same engine (#277), and the
    /// module comes from the table's declaration (#278).
    #[cfg(feature = "embedded")]
    #[test]
    fn schemas_resolve_in_any_case_and_modules_by_declaration() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        crate::register_telemetry(&db).unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE traces USING timeless_traces;
             CREATE VIRTUAL TABLE logs USING timeless_logs;
             CREATE VIRTUAL TABLE foo USING timeless_logs;
             CREATE VIRTUAL TABLE foo_trace USING timeless_logs;
             CREATE VIRTUAL TABLE bar USING timeless_logs;
             CREATE TABLE bar_chunks(x);
             BEGIN;
             INSERT INTO traces(trace_id, span_id, name, service, start_ts, duration_ns)
               VALUES (printf('%032x', 1), printf('%016x', 1), 'op', 'newsvc', 1, 1);
             INSERT INTO logs(ts, level, message) VALUES (1, 'info', 'm');
             INSERT INTO foo(ts, level, message) VALUES (1, 'info', 'm');
             INSERT INTO bar(ts, level, message) VALUES (1, 'info', 'm');",
        )
        .unwrap();
        let text = |sql: &str| -> String {
            db.query_row(sql, [], |row| row.get::<_, String>(0))
                .unwrap()
        };
        let count = |sql: &str| -> i64 { db.query_row(sql, [], |row| row.get(0)).unwrap() };
        for spec in ["traces", "MAIN.traces", "Main.Traces"] {
            assert_eq!(
                text(&format!(
                    "SELECT coalesce(group_concat(value), '') FROM timeless_trace_services('{spec}')"
                )),
                "newsvc",
                "{spec}"
            );
        }
        for spec in ["logs", "MAIN.logs", "foo", "bar"] {
            assert_eq!(
                count(&format!("SELECT n FROM timeless_log_count('{spec}')")),
                1,
                "{spec}"
            );
        }
        db.execute_batch("COMMIT").unwrap();
        // A logs table is not a traces table, whatever its neighbours.
        assert!(db
            .query_row(
                "SELECT count(*) FROM timeless_trace_services('foo')",
                [],
                |row| row.get::<_, i64>(0)
            )
            .is_err());
        assert_eq!(text("SELECT timeless_upgrade('main.foo')"), "timeless_logs");
        assert_eq!(
            text("SELECT timeless_upgrade('MAIN.Traces')"),
            "timeless_traces"
        );
        assert_eq!(
            count(
                "SELECT count(*) FROM sqlite_schema \
                 WHERE name IN ('foo_duration_bounds', 'foo_attribute_blooms')"
            ),
            0
        );
        assert_eq!(count("SELECT n FROM timeless_log_count('foo')"), 1);
    }

    #[test]
    fn reads_the_module_after_using() {
        for (sql, module) in [
            (
                "CREATE VIRTUAL TABLE logs USING timeless_logs",
                Some("timeless_logs"),
            ),
            (
                "CREATE VIRTUAL TABLE IF NOT EXISTS aux.t USING Timeless_Traces(retention='1d')",
                Some("timeless_traces"),
            ),
            (
                "CREATE VIRTUAL TABLE \"using x\" USING \"timeless_metrics\"",
                Some("timeless_metrics"),
            ),
            (
                "CREATE VIRTUAL TABLE [a]/* USING timeless_logs */ USING -- c\n timeless_traces",
                Some("timeless_traces"),
            ),
            ("CREATE VIRTUAL TABLE `using` USING fts5(x)", None),
            ("CREATE TABLE foo_trace_blocks(x)", None),
            (
                "CREATE VIRTUAL TABLE h USING dbhealth",
                Some("timeless_metrics"),
            ),
            ("CREATE VIRTUAL TABLE t USING timeless_logsx", None),
        ] {
            assert_eq!(timeless_module(sql), module, "{sql}");
        }
    }
}
