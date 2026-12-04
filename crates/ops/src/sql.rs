//! Rows as JSON, and the SQL that moves them in and out of a table. Used by
//! collections and the client; public for bundles that write to the cache.

use std::collections::HashSet;

use rusqlite::types::Value as Sql;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, params_from_iter};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value as Json};
use tandem_schema::{Table, Ty};

use crate::Result;

/// A row on the wire: column name -> value. Typed (`C::Row`) only at the edges.
pub type RawRow = Map<String, Json>;

/// A trusted SQL predicate, written by the app (never sent over the wire).
#[derive(Clone, Debug)]
pub struct Filter {
    pub sql: String,
    pub params: Vec<Sql>,
}

impl Filter {
    pub fn new(sql: impl Into<String>, params: impl IntoIterator<Item = impl Into<Sql>>) -> Self {
        Self {
            sql: sql.into(),
            params: params.into_iter().map(Into::into).collect(),
        }
    }

    /// `(self) AND (other)`.
    pub fn and(mut self, other: Filter) -> Self {
        self.sql = format!("({}) AND ({})", self.sql, other.sql);
        self.params.extend(other.params);
        self
    }
}

/// Make the cached rows matching `f` equal `fresh`. Change detection is the
/// caller's job (the client re-runs every subscription on the table).
pub(crate) fn reconcile(db: &Connection, t: &Table, f: &Filter, fresh: &[RawRow]) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    let before = select(&tx, t, f)?;

    // New / changed rows.
    upsert(&tx, t, fresh)?;

    // Missing rows: cached as matching, but the server no longer returns them.
    let keep: HashSet<String> = fresh
        .iter()
        .map(|r| Json::from(key(t, r)).to_string())
        .collect();
    let gone: Vec<Vec<Json>> = before
        .iter()
        .map(|r| key(t, r))
        .filter(|k| !keep.contains(&Json::from(k.clone()).to_string()))
        .collect();
    delete_keys(&tx, t, &gone)?;

    tx.commit()?;
    Ok(())
}

/// Insert or replace whole rows (by primary key).
pub fn upsert(db: &Connection, t: &Table, rows: &[RawRow]) -> Result<()> {
    let cols = join(t.columns.iter().map(|c| quote(&c.name)));
    let marks = join(t.columns.iter().map(|_| "?".to_string()));
    let mut stmt = db.prepare(&format!(
        "INSERT OR REPLACE INTO {} ({cols}) VALUES ({marks})",
        quote(&t.name)
    ))?;
    for row in rows {
        stmt.execute(params_from_iter(
            t.columns
                .iter()
                .map(|c| to_sql(row.get(&c.name).unwrap_or(&Json::Null), c.ty)),
        ))?;
    }
    Ok(())
}

/// `SELECT <t's columns> FROM <t> WHERE (<f>) ORDER BY <pk>`, as JSON rows.
pub fn select(db: &Connection, t: &Table, f: &Filter) -> Result<Vec<RawRow>> {
    let cols = join(t.columns.iter().map(|c| quote(&c.name)));
    let mut sql = format!("SELECT {cols} FROM {} WHERE ({})", quote(&t.name), f.sql);
    if !t.pk.0.is_empty() {
        sql += &format!(" ORDER BY {}", join(t.pk.0.iter().map(|c| quote(c))));
    }

    let mut stmt = db.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(&f.params), |r| {
        let mut row = RawRow::new();
        for (i, c) in t.columns.iter().enumerate() {
            row.insert(c.name.clone(), to_json(r.get_ref(i)?));
        }
        Ok(row)
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Delete rows by primary key values (in `t.pk` order).
pub fn delete_keys(db: &Connection, t: &Table, keys: &[Vec<Json>]) -> Result<()> {
    let where_pk = t.pk.0.iter().map(|c| format!("{} = ?", quote(c)));
    let mut stmt = db.prepare(&format!(
        "DELETE FROM {} WHERE {}",
        quote(&t.name),
        where_pk.collect::<Vec<_>>().join(" AND ")
    ))?;
    for k in keys {
        let tys =
            t.pk.0
                .iter()
                .map(|c| t.col(c).map(|x| x.ty).unwrap_or_default());
        stmt.execute(params_from_iter(
            k.iter().zip(tys).map(|(v, ty)| to_sql(v, ty)),
        ))?;
    }
    Ok(())
}

/// A row's primary key values, in `t.pk` order.
pub fn key(t: &Table, row: &RawRow) -> Vec<Json> {
    t.pk.0
        .iter()
        .map(|c| row.get(c).cloned().unwrap_or(Json::Null))
        .collect()
}

pub(crate) fn rows_as<R: DeserializeOwned>(rows: Vec<RawRow>) -> Result<Vec<R>> {
    rows.into_iter()
        .map(|r| Ok(serde_json::from_value(Json::Object(r))?))
        .collect()
}

// ---- helpers ----------------------------------------------------------------

fn to_json(v: ValueRef) -> Json {
    match v {
        ValueRef::Null => Json::Null,
        ValueRef::Integer(i) => i.into(),
        ValueRef::Real(f) => f.into(),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into(),
        ValueRef::Blob(b) => b.to_vec().into(),
    }
}

fn to_sql(v: &Json, ty: Ty) -> Sql {
    match (v, ty) {
        (Json::Null, _) => Sql::Null,
        (Json::Bool(b), _) => Sql::Integer(*b as i64),
        (Json::Number(n), _) => n
            .as_i64()
            .map(Sql::Integer)
            .unwrap_or_else(|| Sql::Real(n.as_f64().unwrap_or_default())),
        (Json::String(s), _) => Sql::Text(s.clone()),
        (Json::Array(a), Ty::Blob(_)) => {
            Sql::Blob(a.iter().filter_map(Json::as_u64).map(|b| b as u8).collect())
        }
        (other, _) => Sql::Text(other.to_string()),
    }
}

/// Quote an SQL identifier.
pub fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn join(parts: impl Iterator<Item = String>) -> String {
    parts.collect::<Vec<_>>().join(", ")
}
