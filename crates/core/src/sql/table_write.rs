//! Writes to one table, written as data: what `store.insert("media", ...)` and
//! friends send from JS. They run on the client's own SQLite, like any other
//! local write; for a synced table the sync triggers record them and the next
//! sync pushes them.
//!
//! ```json
//! { "insert": [{ "id": "m9", "kind": 0, "title": "Heat" }] }
//! { "upsert": [{ "id": "m9", "title": "Heat 2" }] }
//! { "update": { "where": { "kind": 0 }, "set": { "title": "Untitled" } } }
//! { "delete": { "where": { "id": { "in": ["m1", "m2"] } } } }
//! ```
//!
//! As with queries, the write is untrusted input: columns are checked against
//! the table and every value is bound as a parameter.

use anyhow::{bail, ensure};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use tandem_schema::Table;

use crate::Result;
use crate::sql::table_query::{column, where_filter};
use crate::sql::{Filter, Plan, RawRow, key, quote, to_sql};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableWrite {
    /// New rows. Fails if any key exists.
    Insert(Vec<RawRow>),
    /// New rows, or changes to the given columns of existing ones.
    Upsert(Vec<RawRow>),
    /// Set columns (not the primary key or scope) on every row matching `where`.
    Update {
        #[serde(rename = "where")]
        filter: Map<String, Json>,
        set: RawRow,
    },
    /// Delete every row matching `where`.
    Delete {
        #[serde(rename = "where")]
        filter: Map<String, Json>,
    },
}

/// What a write did: whole rows as they now are, and keys it removed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Written {
    pub rows: Vec<RawRow>,
    pub removed: Vec<Vec<Json>>,
}

/// A column every touched row must hold this value in: the writer's scope.
/// New rows get it filled in; it can't be set to anything else.
pub struct Scope<'a> {
    pub column: &'a str,
    pub value: &'a str,
}

impl TableWrite {
    /// Run against `db`, inside the caller's transaction.
    pub fn run(&self, db: &Connection, t: &Table, scope: Option<&Scope>) -> Result<Written> {
        let mut written: Vec<Vec<Json>> = vec![];
        let mut removed = vec![];
        let own =
            scope.map(|s| Filter::new(format!("{} = ?", quote(s.column)), [s.value.to_string()]));
        let mine = |f: Filter| match &own {
            Some(o) => f.and(o.clone()),
            None => f,
        };

        match self {
            TableWrite::Insert(rows) | TableWrite::Upsert(rows) => {
                let upsert = matches!(self, TableWrite::Upsert(_));
                for row in rows {
                    let mut row = row.clone();
                    if let Some(s) = scope {
                        match row.get(s.column) {
                            None | Some(Json::Null) => {
                                row.insert(s.column.into(), s.value.into());
                            }
                            Some(v) if v.as_str() == Some(s.value) => {}
                            Some(v) => bail!("{}: {} = {v} is not your scope", t.name, s.column),
                        }
                    }
                    let pk = check_row(t, &row)?;
                    // An upsert's new rows go in whole; its existing ones change only the given columns.
                    match (by_key(db, t, &pk)?, upsert) {
                        (None, _) => insert(db, t, &row)?,
                        (Some(_), false) => bail!("{}: {} already exists", t.name, Json::from(pk)),
                        (Some(_), true) if by_key_in(db, t, &pk, own.as_ref())?.is_none() => {
                            bail!("{}: {} is not yours to change", t.name, Json::from(pk))
                        }
                        (Some(_), true) => update_row(db, t, &pk, &row)?,
                    }
                    written.push(pk);
                }
            }
            TableWrite::Update { filter, set } => {
                ensure!(!set.is_empty(), "{}: update sets no columns", t.name);
                for name in set.keys() {
                    column(t, name)?;
                    ensure!(
                        !t.pk.0.contains(name) && scope.is_none_or(|s| s.column != name),
                        "{}: can't update key or scope column {name:?}",
                        t.name
                    );
                }
                let f = mine(where_filter(t, filter)?);
                let keys: Vec<_> = Plan::all(t.clone(), f.clone())
                    .run(db)?
                    .iter()
                    .map(|r| key(t, r))
                    .collect();
                let assigns: Vec<String> =
                    set.keys().map(|c| format!("{} = ?", quote(c))).collect();
                let params = set
                    .iter()
                    .map(|(c, v)| to_sql(v, t.col(c).expect("checked")))
                    .chain(f.params.iter().cloned());
                db.execute(
                    &format!(
                        "UPDATE {} SET {} WHERE ({})",
                        quote(&t.name),
                        assigns.join(", "),
                        f.sql
                    ),
                    params_from_iter(params),
                )?;
                written.extend(keys);
            }
            TableWrite::Delete { filter } => {
                let f = mine(where_filter(t, filter)?);
                let rows = Plan::all(t.clone(), f.clone()).run(db)?;
                db.execute(
                    &format!("DELETE FROM {} WHERE ({})", quote(&t.name), f.sql),
                    params_from_iter(&f.params),
                )?;
                removed.extend(rows.iter().map(|r| key(t, r)));
            }
        }

        let mut rows = vec![];
        for pk in &written {
            rows.extend(by_key(db, t, pk)?);
        }
        Ok(Written { rows, removed })
    }
}

/// Every key a column; the whole primary key present. Returns the key.
fn check_row(t: &Table, row: &RawRow) -> Result<Vec<Json>> {
    for name in row.keys() {
        column(t, name)?;
    }
    let pk = key(t, row);
    ensure!(
        !pk.iter().any(Json::is_null),
        "{}: a row needs its whole primary key ({})",
        t.name,
        t.pk.0.join(", ")
    );
    Ok(pk)
}

/// `"a" IS ? AND "b" IS ?` for a primary key's values: `IS`, not `=`, so a NULL
/// in the key (a nullable scope column, for shared rows) matches itself.
pub fn key_filter(t: &Table, pk: &[Json]) -> Filter {
    let sql =
        t.pk.0
            .iter()
            .map(|c| format!("{} IS ?", quote(c)))
            .collect::<Vec<_>>()
            .join(" AND ");
    let params =
        t.pk.0
            .iter()
            .zip(pk)
            .map(|(c, v)| to_sql(v, t.col(c).expect("pk column")));
    Filter {
        sql,
        params: params.collect(),
    }
}

/// The row at `pk`, if it exists.
pub fn by_key(db: &Connection, t: &Table, pk: &[Json]) -> Result<Option<RawRow>> {
    by_key_in(db, t, pk, None)
}

fn by_key_in(
    db: &Connection,
    t: &Table,
    pk: &[Json],
    within: Option<&Filter>,
) -> Result<Option<RawRow>> {
    let mut f = key_filter(t, pk);
    if let Some(w) = within {
        f = f.and(w.clone());
    }
    Ok(Plan::all(t.clone(), f).run(db)?.into_iter().next())
}

/// `INSERT` the row's columns; the rest take their defaults.
pub fn insert(db: &Connection, t: &Table, row: &RawRow) -> Result<()> {
    let cols: Vec<&String> = row.keys().collect();
    let names = cols.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
    let marks = vec!["?"; cols.len()].join(", ");
    let params = cols
        .iter()
        .map(|c| to_sql(&row[*c], t.col(c).expect("checked")));
    db.execute(
        &format!("INSERT INTO {} ({names}) VALUES ({marks})", quote(&t.name)),
        params_from_iter(params),
    )?;
    Ok(())
}

/// Set the row's non-key columns on the existing row at `pk`. (Not `INSERT
/// ... ON CONFLICT`: SQLite checks the insert half's NOT NULLs first, which a
/// partial row fails.)
pub fn update_row(db: &Connection, t: &Table, pk: &[Json], row: &RawRow) -> Result<()> {
    let cols: Vec<&String> = row.keys().filter(|c| !t.pk.0.contains(c)).collect();
    if cols.is_empty() {
        return Ok(());
    }
    let sets = cols
        .iter()
        .map(|c| format!("{} = ?", quote(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let f = key_filter(t, pk);
    let params = cols
        .iter()
        .map(|c| to_sql(&row[*c], t.col(c).expect("checked")))
        .chain(f.params.iter().cloned());
    db.execute(
        &format!("UPDATE {} SET {sets} WHERE {}", quote(&t.name), f.sql),
        params_from_iter(params),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use serde_json::json;
    use tandem_schema::{Column, Sql as Ddl};

    use super::*;

    fn table() -> Table {
        Table::new("notes")
            .column::<i64>("id")
            .column::<String>("owner")
            .column::<String>("body")
            .with(Column::of::<bool>("done").default("0"))
            .primary_key("id")
    }

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Ddl::create_table(&table())).unwrap();
        db.execute_batch(
            "INSERT INTO notes VALUES (1, 'ann', 'a', 0), (2, 'ann', 'b', 1), (3, 'bob', 'c', 0);",
        )
        .unwrap();
        db
    }

    const ANN: Scope = Scope {
        column: "owner",
        value: "ann",
    };

    fn run(db: &Connection, w: Json) -> Result<Written> {
        serde_json::from_value::<TableWrite>(w)
            .unwrap()
            .run(db, &table(), Some(&ANN))
    }

    fn all(db: &Connection) -> Json {
        let rows = Plan::all(table(), Filter::new("1", Vec::<i64>::new()))
            .run(db)
            .unwrap();
        Json::from(rows.into_iter().map(Json::Object).collect::<Vec<_>>())
    }

    #[test]
    fn insert_fills_scope_and_defaults() {
        let db = db();
        let w = run(&db, json!({ "insert": [{ "id": 4, "body": "d" }] })).unwrap();
        assert_eq!(
            Json::Object(w.rows[0].clone()),
            json!({ "id": 4, "owner": "ann", "body": "d", "done": false })
        );
        let err = run(&db, json!({ "insert": [{ "id": 1, "body": "x" }] })).unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");
        let err = run(
            &db,
            json!({ "insert": [{ "id": 9, "owner": "bob", "body": "x" }] }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("not your scope"), "{err}");
    }

    #[test]
    fn update_and_delete_touch_only_your_rows() {
        let db = db();
        let w = run(
            &db,
            json!({ "update": { "where": {}, "set": { "body": "z" } } }),
        )
        .unwrap();
        assert_eq!(w.rows.len(), 2, "bob's row is not ann's to change");
        let w = run(&db, json!({ "delete": { "where": { "done": false } } })).unwrap();
        assert_eq!(w.removed, [vec![json!(1)]]);
        assert_eq!(
            all(&db)[1],
            json!({ "id": 3, "owner": "bob", "body": "c", "done": false })
        );
        for set in [json!({ "id": 7 }), json!({ "owner": "bob" })] {
            let err = run(&db, json!({ "update": { "where": {}, "set": set } })).unwrap_err();
            assert!(
                err.to_string().contains("can't update key or scope"),
                "{err}"
            );
        }
    }

    #[test]
    fn upsert_changes_only_given_columns() {
        let db = db();
        let w = run(
            &db,
            json!({ "upsert": [{ "id": 2, "body": "B" }, { "id": 5, "body": "e" }] }),
        )
        .unwrap();
        assert_eq!(
            Json::Object(w.rows[0].clone()),
            json!({ "id": 2, "owner": "ann", "body": "B", "done": true })
        );
        assert_eq!(w.rows[1]["owner"], "ann");
        let err = run(&db, json!({ "upsert": [{ "id": 3, "body": "mine" }] })).unwrap_err();
        assert!(err.to_string().contains("not yours"), "{err}");
    }
}
