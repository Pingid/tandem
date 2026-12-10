//! Rows as JSON, and the SQL that moves them in and out of a table. Used by
//! views and the client; public for parts that write to the cache.
//!
//! Values convert by column: a `Bool` column reads as `true`/`false`, a `Json`
//! column as the parsed value, so JSON rows match the generated TS types.

use std::collections::HashSet;

use rusqlite::types::Value as Sql;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, params_from_iter};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use tandem_schema::{Column, Logical, Table, Ty};

use crate::Result;

pub use tandem_schema::Filter;

mod plan;
pub use plan::{Dir, Plan};

mod read;
pub use read::{Read, SqlRead};

pub mod table_query;
pub use table_query::TableQuery;

pub mod table_write;
pub use table_write::{TableWrite, Written};

/// A transaction for something that writes: `BEGIN IMMEDIATE`, which takes the
/// write lock up front. A deferred one that reads first fails outright (not
/// after `busy_timeout`) if another connection commits before it writes, which
/// a pool of connections makes common.
pub fn write_tx(db: &Connection) -> rusqlite::Result<rusqlite::Transaction<'_>> {
    rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)
}

/// A row on the wire: column name -> value. Typed (`C::Row`) only at the edges.
pub type RawRow = Map<String, Json>;

/// Make the cached rows matching `f` equal `fresh`. Change detection is the
/// caller's job (the client re-runs every subscription on the table). Never
/// called on a table a part claimed (sync), so no sync trigger sees it.
pub(crate) fn reconcile(db: &Connection, t: &Table, f: &Filter, fresh: &[RawRow]) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    reconcile_in(&tx, t, f, fresh)?;
    tx.commit()?;
    Ok(())
}

fn reconcile_in(tx: &Connection, t: &Table, f: &Filter, fresh: &[RawRow]) -> Result<()> {
    let before = select(tx, t, f)?;

    // New / changed rows.
    upsert(tx, t, fresh)?;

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
    delete_keys(tx, t, &gone)?;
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
                .map(|c| to_sql(row.get(&c.name).unwrap_or(&Json::Null), c)),
        ))?;
    }
    Ok(())
}

/// `SELECT <t's columns> FROM <t> WHERE (<f>) ORDER BY <pk>`, as JSON rows.
pub fn select(db: &Connection, t: &Table, f: &Filter) -> Result<Vec<RawRow>> {
    Plan::all(t.clone(), f.clone()).run(db)
}

/// Delete rows by primary key values (in `t.pk` order).
pub fn delete_keys(db: &Connection, t: &Table, keys: &[Vec<Json>]) -> Result<()> {
    let where_pk = t.pk.0.iter().map(|c| format!("{} IS ?", quote(c)));
    let mut stmt = db.prepare(&format!(
        "DELETE FROM {} WHERE {}",
        quote(&t.name),
        where_pk.collect::<Vec<_>>().join(" AND ")
    ))?;
    let cols =
        t.pk.0
            .iter()
            .map(|c| {
                t.col(c)
                    .ok_or_else(|| anyhow::anyhow!("no pk column {c:?} in {:?}", t.name))
            })
            .collect::<Result<Vec<_>>>()?;
    for k in keys {
        stmt.execute(params_from_iter(
            k.iter().zip(&cols).map(|(v, c)| to_sql(v, c)),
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

/// A stored value as JSON, as column `c` means it.
pub fn to_json(v: ValueRef, c: &Column) -> Json {
    match (v, c.logical) {
        (ValueRef::Null, _) => Json::Null,
        (ValueRef::Integer(i), Logical::Bool) => Json::Bool(i != 0),
        (ValueRef::Text(t), Logical::Json) => {
            serde_json::from_slice(t).unwrap_or_else(|_| String::from_utf8_lossy(t).into())
        }
        (ValueRef::Integer(i), _) => i.into(),
        (ValueRef::Real(f), _) => f.into(),
        (ValueRef::Text(t), _) => String::from_utf8_lossy(t).into(),
        (ValueRef::Blob(b), _) => b.to_vec().into(),
    }
}

/// A JSON value to store in column `c`: the inverse of [`to_json`].
pub fn to_sql(v: &Json, c: &Column) -> Sql {
    match (v, c.logical, c.ty) {
        // JSON `null` in a NOT NULL json column is the text "null".
        (Json::Null, Logical::Json, _) if !c.nullable => Sql::Text("null".into()),
        (Json::Null, _, _) => Sql::Null,
        (v, Logical::Json, _) => Sql::Text(v.to_string()),
        (Json::Bool(b), _, _) => Sql::Integer(*b as i64),
        (Json::Number(n), _, _) => n
            .as_i64()
            .map(Sql::Integer)
            .unwrap_or_else(|| Sql::Real(n.as_f64().unwrap_or_default())),
        (Json::String(s), _, _) => Sql::Text(s.clone()),
        (Json::Array(a), _, Ty::Blob(_)) => {
            Sql::Blob(a.iter().filter_map(Json::as_u64).map(|b| b as u8).collect())
        }
        (other, _, _) => Sql::Text(other.to_string()),
    }
}

/// Quote an SQL identifier.
pub fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn join(parts: impl Iterator<Item = String>) -> String {
    parts.collect::<Vec<_>>().join(", ")
}
