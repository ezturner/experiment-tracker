//! Decides whether a statement may run at all, before anything is planned.

use datafusion::sql::{
    parser::{DFParserBuilder, Statement},
    sqlparser::{
        ast::{
            Expr, ObjectName, ObjectNamePart, Query, Select, SetExpr, Statement as Sql, TableFactor, Visit, Visitor,
        },
        dialect::GenericDialect,
        tokenizer::{Token, Tokenizer},
    },
};
use std::{collections::BTreeSet, ops::ControlFlow};
use trk_core::{Error, Result};

/// Longest query text.
const MAX_SQL: usize = 64 << 10;
/// Nesting of parentheses and subqueries.
const MAX_DEPTH: usize = 64;
/// Operators in one chain. Planning time grows with the square of it: 500 take 0.2 s.
const MAX_CHAIN: usize = 500;

const WRITES: &str = "read-only SQL engine rejects write statements";

#[derive(Debug)]
pub struct Checked {
    pub statement: Statement,
    /// Lowercase names of the relations it reads, without common table expressions.
    pub tables: BTreeSet<String>,
}

fn forbidden<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::Forbidden(message.into()))
}

/// The first word that is not a parenthesis, in lower case.
fn first_word(sql: &str) -> Option<String> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().ok()?;
    let first = tokens.into_iter().find(|t| !matches!(t, Token::Whitespace(_) | Token::LParen | Token::SemiColon))?;
    Some(match first {
        Token::Word(w) => w.value.to_ascii_lowercase(),
        other => other.to_string(),
    })
}

/// Lets a single `SELECT` or `WITH` statement through that reads named relations and nothing else.
pub fn check(sql: &str) -> Result<Checked> {
    if sql.len() > MAX_SQL {
        return Err(Error::Invalid(format!("a query holds at most {} KiB of text", MAX_SQL >> 10)));
    }
    let word = first_word(sql);
    match word.as_deref() {
        None if sql.trim().is_empty() => return Err(Error::invalid("the query is empty")),
        // Unreadable even as words; the parser says why.
        None | Some("select" | "with") => {}
        Some("explain" | "show" | "describe" | "desc" | "set" | "reset" | "values" | "table") => {
            return forbidden("read-only SQL engine runs only SELECT and WITH statements");
        }
        // A misspelled SELECT is a mistake and not an attempt to write.
        Some(w) if !is_statement(w) => {
            return Err(Error::Invalid(format!("a query starts with SELECT or WITH, not '{w}'")));
        }
        Some(_) => return forbidden(WRITES),
    }
    let parsed = DFParserBuilder::new(sql)
        .with_dialect(&GenericDialect {})
        .with_recursion_limit(MAX_DEPTH)
        .build()
        .and_then(|mut p| p.parse_statements())
        .map_err(|e| crate::explain(&e))?;
    let mut statements = parsed.into_iter();
    let Some(statement) = statements.next() else { return Err(Error::invalid("the query is empty")) };
    if statements.next().is_some() {
        return forbidden("read-only SQL engine runs one statement at a time");
    }
    let Statement::Statement(inner) = &statement else { return forbidden(WRITES) };
    let Sql::Query(query) = &**inner else { return forbidden(WRITES) };
    let mut walk = Walk::default();
    if let ControlFlow::Break(why) = query.visit(&mut walk) {
        return Err(why);
    }
    let (tables, _) =
        datafusion::sql::resolve::resolve_table_references(&statement, true).map_err(|e| crate::explain(&e))?;
    let tables = tables.iter().map(|t| t.table().to_owned()).collect();
    Ok(Checked { statement, tables })
}

/// Words that begin a statement that could change something.
fn is_statement(word: &str) -> bool {
    const WORDS: [&str; 44] = [
        "alter",
        "analyze",
        "attach",
        "begin",
        "cache",
        "call",
        "checkpoint",
        "close",
        "comment",
        "commit",
        "copy",
        "create",
        "deallocate",
        "declare",
        "delete",
        "detach",
        "discard",
        "do",
        "drop",
        "execute",
        "export",
        "fetch",
        "flush",
        "grant",
        "import",
        "insert",
        "install",
        "kill",
        "load",
        "lock",
        "merge",
        "optimize",
        "pragma",
        "prepare",
        "refresh",
        "rename",
        "replace",
        "revoke",
        "rollback",
        "start",
        "truncate",
        "unload",
        "update",
        "vacuum",
    ];
    WORDS.contains(&word)
}

/// Looks inside a query for the places where dialects hide side effects.
#[derive(Default)]
struct Walk {
    depth: usize,
}

type Flow = ControlFlow<Error>;

fn stop(why: &str) -> Flow {
    ControlFlow::Break(Error::Forbidden(why.into()))
}

impl Walk {
    fn select(s: &Select) -> Flow {
        if s.into.is_some() { stop(WRITES) } else { ControlFlow::Continue(()) }
    }
    fn body(e: &SetExpr) -> Flow {
        match e {
            SetExpr::Select(s) => Self::select(s),
            SetExpr::SetOperation { left, right, .. } => {
                Self::body(left)?;
                Self::body(right)
            }
            // The visitor comes by for nested queries itself.
            SetExpr::Query(_) | SetExpr::Values(_) => ControlFlow::Continue(()),
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => stop(WRITES),
            SetExpr::Table(_) => stop("read-only SQL engine runs only SELECT and WITH statements"),
        }
    }
}

impl Visitor for Walk {
    type Break = Error;

    fn pre_visit_query(&mut self, q: &Query) -> Flow {
        if !q.locks.is_empty() {
            return stop("read-only SQL engine takes no locks");
        }
        if q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
            return stop("read-only SQL engine runs only SELECT and WITH statements");
        }
        Self::body(&q.body)
    }
    /// Anything a query can wrap that is not a query itself.
    fn pre_visit_statement(&mut self, s: &Sql) -> Flow {
        if matches!(s, Sql::Query(_)) { ControlFlow::Continue(()) } else { stop(WRITES) }
    }
    fn pre_visit_relation(&mut self, name: &ObjectName) -> Flow {
        let outside = |s: &str| s.contains(['/', '\\', ':', '*']) || s.starts_with(['~', '.']);
        let file = |s: &str| {
            let end = s.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase());
            end.is_some_and(|e| ["csv", "tsv", "json", "jsonl", "parquet", "arrow", "avro", "log"].contains(&&*e))
        };
        let part = |p: &ObjectNamePart| p.as_ident().is_none_or(|i| outside(&i.value) || file(&i.value));
        if name.0.iter().any(part) || (name.0.len() > 1 && file(&name.to_string())) {
            return stop("read-only SQL engine opens no files and no URLs");
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, _: &Expr) -> Flow {
        self.depth += 1;
        if self.depth > MAX_CHAIN {
            let why = format!("an expression chains more than {MAX_CHAIN} operators; use IN or VALUES for long lists");
            return ControlFlow::Break(Error::Invalid(why));
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, _: &Expr) -> Flow {
        self.depth -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> Flow {
        match t {
            TableFactor::Table { args: None, .. } | TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => {
                ControlFlow::Continue(())
            }
            TableFactor::Table { .. } | TableFactor::Function { .. } | TableFactor::TableFunction { .. } => {
                stop("read-only SQL engine has no table functions")
            }
            _ => stop("read-only SQL engine does not support this kind of relation"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(sql: &str) -> u16 {
        check(sql).err().map_or(200, |e| e.http_status())
    }

    #[test]
    fn queries_pass_and_name_their_tables() {
        for (sql, tables) in [
            ("SELECT 1", vec![]),
            ("select * from RUNS order by step", vec!["runs"]),
            ("  -- a comment\n (SELECT name FROM runs) UNION ALL SELECT name FROM metrics;", vec!["metrics", "runs"]),
            (
                "WITH r AS (SELECT * FROM runs) SELECT * FROM r JOIN anomalies a ON a.step = r.step",
                vec!["anomalies", "runs"],
            ),
            (
                "SELECT (SELECT max(step) FROM anomalies), 'DROP TABLE runs; COPY x' FROM routing",
                vec!["anomalies", "routing"],
            ),
            ("SELECT * FROM (VALUES (1), (2)) v(x)", vec![]),
        ] {
            let c = check(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(c.tables.iter().map(String::as_str).collect::<Vec<_>>(), tables, "{sql}");
        }
    }

    #[test]
    fn everything_that_could_write_is_forbidden() {
        for sql in [
            "DROP TABLE runs",
            "drop table if exists runs cascade",
            "/* SELECT */ DROP TABLE runs",
            "INSERT INTO runs VALUES (1)",
            "UPDATE runs SET loss = 0",
            "DELETE FROM runs",
            "MERGE INTO runs USING x ON 1=1 WHEN MATCHED THEN DELETE",
            "TRUNCATE runs",
            "CREATE TABLE t AS SELECT * FROM runs",
            "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '/etc/passwd'",
            "CREATE VIEW v AS SELECT 1",
            "ALTER TABLE runs ADD COLUMN x INT",
            "COPY runs TO '/tmp/x.csv'",
            "COPY (SELECT * FROM runs) TO 's3://bucket/x.parquet'",
            "SET datafusion.execution.batch_size = 1",
            "RESET datafusion.execution.batch_size",
            "SHOW TABLES",
            "EXPLAIN ANALYZE SELECT * FROM runs",
            "DESCRIBE runs",
            "BEGIN",
            "GRANT ALL ON runs TO me",
            "PREPARE q AS SELECT 1",
            "VACUUM",
            "CALL f()",
            "ATTACH 'x.db'",
            "PRAGMA x",
            "LOAD 'httpfs'",
            "VALUES (1)",
            "TABLE runs",
            // More than one statement, whatever they are.
            "SELECT 1; DROP TABLE runs",
            "SELECT 1; SELECT 2",
            // Side effects inside a query.
            "WITH x AS (DELETE FROM runs RETURNING *) SELECT * FROM x",
            "WITH x AS (INSERT INTO runs VALUES (1) RETURNING *) SELECT * FROM x",
            "WITH x AS (SELECT 1) INSERT INTO runs SELECT * FROM x",
            "SELECT * INTO other FROM runs",
            "SELECT * FROM runs FOR UPDATE",
        ] {
            assert_eq!(status(sql), 403, "{sql}: {:?}", check(sql).err());
        }
    }

    #[test]
    fn files_urls_and_table_functions_are_out_of_reach() {
        for sql in [
            "SELECT * FROM '/etc/passwd'",
            "SELECT * FROM \"/etc/passwd\"",
            "SELECT * FROM 'file:///etc/passwd'",
            "SELECT * FROM 'https://example.com/a.csv'",
            "SELECT * FROM 's3://bucket/a.parquet'",
            "SELECT * FROM 'data.parquet'",
            "SELECT * FROM data.parquet",
            "SELECT * FROM '../x'",
            "SELECT * FROM runs WHERE step IN (SELECT step FROM '/etc/passwd')",
            "SELECT * FROM read_csv('/etc/passwd')",
            "SELECT * FROM parquet_metadata('x')",
            "SELECT * FROM generate_series(1, 1000000000)",
            "SELECT * FROM unnest([1, 2])",
        ] {
            assert_eq!(status(sql), 403, "{sql}: {:?}", check(sql).err());
        }
    }

    #[test]
    fn mistakes_are_the_callers_and_not_forbidden() {
        for sql in ["", "   ", ";", "SELEKT 1", "SELECT * FROM", "SELECT 'open", "WITH x AS", "42", "FROM runs"] {
            assert_eq!(status(sql), 400, "{sql}: {:?}", check(sql).err());
        }
        assert_eq!(status(&format!("SELECT '{}'", "x".repeat(MAX_SQL))), 400);
        assert_eq!(status(&format!("SELECT {}1{}", "(".repeat(5000), ")".repeat(5000))), 400);
        assert_eq!(status(&format!("SELECT {}", vec!["1"; 20_000].join("+"))), 400);
        assert_eq!(status(&format!("SELECT {}", vec!["1"; 400].join("+"))), 200);
    }
}
