//! What a local read or a subscription runs: a [`Plan`] over one table, or
//! any read-only SQL ([`SqlRead`]) over the client's cache.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, params_from_iter};
use serde_json::Value as Json;

use super::{Plan, RawRow};
use crate::Result;

/// A read a subscription can re-run: it knows which tables it reads, so
/// it re-runs only when one of them changes.
#[derive(Clone, Debug)]
pub enum Read {
    Plan(Plan),
    Sql(SqlRead),
}

impl Read {
    pub fn run(&self, db: &Connection) -> Result<Vec<RawRow>> {
        match self {
            Read::Plan(p) => p.run(db),
            Read::Sql(s) => s.run(db),
        }
    }

    /// Whether a change to `table` can change what this reads.
    pub fn reads(&self, table: &str) -> bool {
        match self {
            Read::Plan(p) => p.table.name == table,
            Read::Sql(s) => s.tables.iter().any(|t| t.eq_ignore_ascii_case(table)),
        }
    }

    /// The plan, for a read over one table (views fetch and reconcile these).
    pub fn plan(&self) -> Option<&Plan> {
        match self {
            Read::Plan(p) => Some(p),
            Read::Sql(_) => None,
        }
    }
}

impl From<Plan> for Read {
    fn from(p: Plan) -> Self {
        Read::Plan(p)
    }
}

impl From<SqlRead> for Read {
    fn from(s: SqlRead) -> Self {
        Read::Sql(s)
    }
}

/// One read-only SQL statement and its parameters, checked by SQLite as it
/// was prepared: nothing but reads, of the tables in `tables`.
#[derive(Clone, Debug)]
pub struct SqlRead {
    pub sql: String,
    pub params: Vec<Json>,
    /// Every table the statement reads, views and subqueries included.
    pub tables: BTreeSet<String>,
}

impl SqlRead {
    /// Prepare `sql` to learn what it reads, refusing anything that isn't a
    /// single read-only statement: no writes, pragmas, `ATTACH`, or
    /// transaction control. Parameters (`?`, `?1`) bind `params` in order:
    /// JSON `true`/`false` as 1/0, arrays and objects as JSON text.
    pub fn new(db: &mut Connection, sql: impl Into<String>, params: Vec<Json>) -> Result<Self> {
        let sql = sql.into();
        let tables = Arc::new(Mutex::new(BTreeSet::new()));
        let denied = Arc::new(Mutex::new(None::<String>));
        {
            let (tables, denied) = (tables.clone(), denied.clone());
            db.authorizer(Some(move |cx: AuthContext<'_>| match cx.action {
                AuthAction::Read { table_name, .. } => {
                    tables.lock().unwrap().insert(table_name.to_string());
                    Authorization::Allow
                }
                AuthAction::Select | AuthAction::Function { .. } | AuthAction::Recursive => {
                    Authorization::Allow
                }
                other => {
                    denied
                        .lock()
                        .unwrap()
                        .get_or_insert_with(|| format!("{other:?}"));
                    Authorization::Deny
                }
            }))?;
        }
        let prepared = db.prepare(&sql).map(|stmt| stmt.readonly());
        db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
        if let Some(action) = denied.lock().unwrap().take() {
            anyhow::bail!("sql: only reads are allowed here, not {action}");
        }
        anyhow::ensure!(prepared?, "sql: only reads are allowed here");
        let tables = std::mem::take(&mut *tables.lock().unwrap());
        Ok(Self {
            sql,
            params,
            tables,
        })
    }

    /// The rows, as objects keyed by column name (alias duplicates: the last
    /// one wins). Values come back as SQLite holds them: booleans as 0/1,
    /// JSON columns as text, blobs as arrays of bytes.
    pub fn run(&self, db: &Connection) -> Result<Vec<RawRow>> {
        let mut stmt = db.prepare_cached(&self.sql)?;
        let names: Vec<String> = stmt.column_names().map(String::from).collect();
        let rows = stmt.query_map(params_from_iter(self.params.iter().map(bind)), |r| {
            let mut row = RawRow::new();
            for (i, name) in names.iter().enumerate() {
                row.insert(name.clone(), to_json(r.get_ref(i)?));
            }
            Ok(row)
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

fn bind(v: &Json) -> Value {
    match v {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Integer(*b as i64),
        Json::Number(n) => n
            .as_i64()
            .map(Value::Integer)
            .unwrap_or_else(|| Value::Real(n.as_f64().unwrap_or_default())),
        Json::String(s) => Value::Text(s.clone()),
        v => Value::Text(v.to_string()),
    }
}

fn to_json(v: ValueRef) -> Json {
    match v {
        ValueRef::Null => Json::Null,
        ValueRef::Integer(i) => i.into(),
        ValueRef::Real(f) => f.into(),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into(),
        ValueRef::Blob(b) => b.to_vec().into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE media (id TEXT PRIMARY KEY, title TEXT, kind INTEGER);
             CREATE TABLE plays (id INTEGER PRIMARY KEY, media_id TEXT);
             CREATE VIEW titles AS SELECT title FROM media;
             INSERT INTO media VALUES ('m1', 'Alien', 0), ('m2', 'Heat', 1);
             INSERT INTO plays (media_id) VALUES ('m1'), ('m1');",
        )
        .unwrap();
        db
    }

    #[test]
    fn reads_and_knows_its_tables() {
        let mut db = db();
        let r = SqlRead::new(
            &mut db,
            "SELECT m.title, count(p.id) AS n FROM media m
             LEFT JOIN plays p ON p.media_id = m.id
             WHERE m.kind = ?1 GROUP BY m.id",
            vec![json!(0)],
        )
        .unwrap();
        assert_eq!(r.tables, ["media", "plays"].map(String::from).into());
        assert_eq!(
            Json::from(r.run(&db).unwrap()[0].clone()),
            json!({ "title": "Alien", "n": 2 })
        );
        let read = Read::from(r);
        assert!(read.reads("plays") && read.reads("MEDIA") && !read.reads("docs"));

        // Through a view, a CTE, and a table-valued function.
        let r = SqlRead::new(
            &mut db,
            "WITH t AS (SELECT * FROM titles) SELECT t.title, j.value FROM t, json_each(?) j",
            vec![json!([1, 2])],
        )
        .unwrap();
        assert!(r.tables.contains("media"), "{:?}", r.tables);
        assert_eq!(r.run(&db).unwrap().len(), 4);
    }

    #[test]
    fn refuses_anything_but_a_read() {
        let mut db = db();
        for sql in [
            "DELETE FROM media",
            "UPDATE media SET title = 'x'",
            "INSERT INTO plays (media_id) VALUES ('m2')",
            "DROP TABLE media",
            "PRAGMA foreign_keys = ON",
            "ATTACH ':memory:' AS other",
            "BEGIN",
            "SELECT 1; DELETE FROM media",
        ] {
            assert!(SqlRead::new(&mut db, sql, vec![]).is_err(), "{sql}");
        }
        let n: i64 = db
            .query_row("SELECT count(*) FROM media", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 2);
        // The check is gone afterwards: the connection writes as before.
        db.execute("DELETE FROM plays", []).unwrap();
    }
}
