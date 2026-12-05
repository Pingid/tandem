//! Queries over one table, written as data: what `store.query("media", ...)`
//! sends from JS. Compiled to a [`Plan`] against the table's definition.
//!
//! ```json
//! {
//!   "select": ["email", "role"],
//!   "where": { "role": { "in": ["admin", "member"] }, "id": { "gt": 10 } },
//!   "orderBy": { "created_at": "desc" },
//!   "limit": 25
//! }
//! ```
//!
//! - `where`: every key is a column (all must hold) or `AND` / `OR` (arrays of
//!   wheres) or `NOT` (a where). A column takes a value (equality; `null` is
//!   `IS NULL`) or an object of operators: `eq`, `ne`, `gt`, `gte`, `lt`,
//!   `lte`, `in`, `notIn`, `like`, `isNull`.
//! - `orderBy`: `{ column: "asc" | "desc" }`, or an array of those for several
//!   keys (an object's key order doesn't survive the trip). The primary key
//!   always breaks ties.
//!
//! The query is untrusted input. It never becomes SQL text: column names must
//! be the table's, operators come from a fixed set, and every value is bound
//! as a parameter, converted as its column would store it. Even so these run
//! only against the client's cache (see `SyncEngine::queries`), never on the
//! server, where a `Filter` comes from the app alone.

use anyhow::{Context, anyhow, bail, ensure};
use rusqlite::types::Value as Sql;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use tandem_schema::{Column, Logical, Table};

use crate::Result;
use crate::sql::{Dir, Filter, Plan, quote, to_sql};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct TableQuery {
    /// Columns to return; all of them when absent.
    pub select: Option<Vec<String>>,
    #[serde(rename = "where")]
    pub filter: Option<Map<String, Json>>,
    pub order_by: Option<Json>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

impl TableQuery {
    /// Parse and compile in one step: what the op does with its JSON args.
    pub fn plan(table: Table, args: Json) -> Result<Plan> {
        let q: TableQuery = serde_json::from_value(args).context("bad table query")?;
        q.compile(table)
    }

    pub fn compile(self, table: Table) -> Result<Plan> {
        let columns = match self.select {
            None => table.columns.iter().map(|c| c.name.clone()).collect(),
            Some(cols) => {
                ensure!(!cols.is_empty(), "select: name at least one column");
                for c in &cols {
                    column(&table, c)?;
                }
                cols
            }
        };
        let mut params = vec![];
        let sql = match &self.filter {
            Some(w) => where_(&table, w, &mut params)?,
            None => "1".into(),
        };
        let order = match &self.order_by {
            Some(o) => order_by(&table, o)?,
            None => vec![],
        };
        Ok(Plan {
            columns,
            filter: Filter { sql, params },
            order,
            limit: self.limit,
            offset: self.offset,
            table,
        })
    }
}

/// A where object (`TableQuery`'s `where`) as a [`Filter`] on `table`.
pub fn where_filter(table: &Table, w: &Map<String, Json>) -> Result<Filter> {
    let mut params = vec![];
    let sql = where_(table, w, &mut params)?;
    Ok(Filter { sql, params })
}

pub(crate) fn column<'t>(t: &'t Table, name: &str) -> Result<&'t Column> {
    t.col(name)
        .ok_or_else(|| anyhow!("{:?} has no column {name:?}", t.name))
}

fn object<'a>(v: &'a Json, what: &str) -> Result<&'a Map<String, Json>> {
    v.as_object()
        .ok_or_else(|| anyhow!("{what}: expected an object, got {v}"))
}

/// A where object as SQL; its values pushed onto `params` in order.
fn where_(t: &Table, w: &Map<String, Json>, params: &mut Vec<Sql>) -> Result<String> {
    let mut parts = vec![];
    for (key, v) in w {
        parts.push(match key.as_str() {
            "AND" | "OR" => {
                let items = v
                    .as_array()
                    .ok_or_else(|| anyhow!("{key}: expected an array of wheres"))?;
                let subs = items
                    .iter()
                    .map(|item| where_(t, object(item, key)?, params))
                    .collect::<Result<Vec<_>>>()?;
                match (key.as_str(), subs.is_empty()) {
                    ("AND", true) => "1".into(),
                    ("OR", true) => "0".into(),
                    (op, false) => format!("(({}))", subs.join(&format!(") {op} ("))),
                    _ => unreachable!(),
                }
            }
            "NOT" => format!("NOT ({})", where_(t, object(v, "NOT")?, params)?),
            col => condition(column(t, col)?, v, params)?,
        });
    }
    Ok(if parts.is_empty() {
        "1".into()
    } else {
        parts.join(" AND ")
    })
}

const OPERATORS: &[&str] = &[
    "eq", "ne", "gt", "gte", "lt", "lte", "in", "notIn", "like", "isNull",
];

/// One column's condition: a value (equality) or an object of operators.
fn condition(c: &Column, v: &Json, params: &mut Vec<Sql>) -> Result<String> {
    let q = quote(&c.name);
    let ops = match v {
        // A json column can hold objects: there, only all-operator objects are operators.
        Json::Object(m)
            if c.logical != Logical::Json || m.keys().all(|k| OPERATORS.contains(&k.as_str())) =>
        {
            m
        }
        v => return Ok(equals(&q, c, v, false, params)),
    };
    let mut parts = vec![];
    for (op, x) in ops {
        parts.push(match op.as_str() {
            "eq" => equals(&q, c, x, false, params),
            "ne" => equals(&q, c, x, true, params),
            "gt" | "gte" | "lt" | "lte" => {
                ensure!(!x.is_null(), "{}: {op} needs a value, not null", c.name);
                let sym = match op.as_str() {
                    "gt" => ">",
                    "gte" => ">=",
                    "lt" => "<",
                    _ => "<=",
                };
                params.push(to_sql(x, c));
                format!("{q} {sym} ?")
            }
            "in" | "notIn" => {
                let items = x
                    .as_array()
                    .ok_or_else(|| anyhow!("{}: {op} needs an array", c.name))?;
                let not = op == "notIn";
                if items.is_empty() {
                    (if not { "1" } else { "0" }).into()
                } else {
                    params.extend(items.iter().map(|i| to_sql(i, c)));
                    let marks = vec!["?"; items.len()].join(", ");
                    format!("{q} {}IN ({marks})", if not { "NOT " } else { "" })
                }
            }
            "like" => {
                let pattern = x
                    .as_str()
                    .ok_or_else(|| anyhow!("{}: like needs a string", c.name))?;
                params.push(Sql::Text(pattern.into()));
                format!("{q} LIKE ?")
            }
            "isNull" => match x.as_bool() {
                Some(true) => format!("{q} IS NULL"),
                Some(false) => format!("{q} IS NOT NULL"),
                None => bail!("{}: isNull needs true or false", c.name),
            },
            op => bail!(
                "{}: unknown operator {op:?} (one of {})",
                c.name,
                OPERATORS.join(", ")
            ),
        });
    }
    Ok(if parts.is_empty() {
        "1".into()
    } else {
        format!("({})", parts.join(" AND "))
    })
}

/// `=` / `IS NOT`: `ne` keeps rows where the column is null, as `!==` would.
fn equals(q: &str, c: &Column, v: &Json, not: bool, params: &mut Vec<Sql>) -> String {
    if v.is_null() {
        return format!("{q} IS {}NULL", if not { "NOT " } else { "" });
    }
    params.push(to_sql(v, c));
    format!("{q} {} ?", if not { "IS NOT" } else { "=" })
}

fn order_by(t: &Table, v: &Json) -> Result<Vec<(String, Dir)>> {
    let items = match v {
        Json::Array(items) => items.iter().collect(),
        v => vec![v],
    };
    items
        .into_iter()
        .map(|item| {
            let m = object(item, "orderBy")?;
            ensure!(
                m.len() == 1,
                "orderBy: one column per object; use an array for several"
            );
            let (col, dir) = m.iter().next().expect("one entry");
            column(t, col)?;
            let dir: Dir = serde_json::from_value(dir.clone())
                .map_err(|_| anyhow!("orderBy {col:?}: expected \"asc\" or \"desc\", got {dir}"))?;
            Ok((col.clone(), dir))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use serde_json::json;
    use tandem_schema::{Bool, Integer, Json as JsonCol, Nullable, Sql as Ddl, Text};

    use super::*;
    use crate::sql::upsert;

    fn table() -> Table {
        Table::new("people")
            .column::<Integer>("id")
            .column::<Text>("email")
            .column::<Text>("role")
            .column::<Bool>("active")
            .column::<Nullable<Text>>("nick")
            .column::<JsonCol>("tags")
            .primary_key("id")
    }

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Ddl::create_table(&table())).unwrap();
        let rows = [
            json!({ "id": 1, "email": "a@x", "role": "admin", "active": true, "nick": "al", "tags": ["x"] }),
            json!({ "id": 2, "email": "b@x", "role": "member", "active": false, "nick": null, "tags": [] }),
            json!({ "id": 3, "email": "c@y", "role": "guest", "active": true, "nick": "cy", "tags": { "k": 1 } }),
            json!({ "id": 11, "email": "d@x", "role": "member", "active": true, "nick": null, "tags": null }),
            json!({ "id": 12, "email": "e@y", "role": "admin", "active": false, "nick": "ee", "tags": [1, 2] }),
        ];
        let rows: Vec<_> = rows
            .into_iter()
            .map(|r| r.as_object().unwrap().clone())
            .collect();
        upsert(&db, &table(), &rows).unwrap();
        db
    }

    fn run(q: Json) -> Vec<Json> {
        let rows = TableQuery::plan(table(), q).unwrap().run(&db()).unwrap();
        rows.into_iter().map(Json::Object).collect()
    }

    fn ids(q: Json) -> Vec<i64> {
        let mut q = q;
        q["select"] = json!(["id"]);
        run(q).iter().map(|r| r["id"].as_i64().unwrap()).collect()
    }

    fn err(q: Json) -> String {
        TableQuery::plan(table(), q).unwrap_err().to_string()
    }

    #[test]
    fn the_example_query() {
        let rows = run(json!({
            "select": ["email", "role"],
            "where": { "role": { "in": ["admin", "member"] }, "id": { "gt": 10 } },
            "orderBy": { "email": "desc" },
            "limit": 25,
        }));
        assert_eq!(
            rows,
            [
                json!({ "email": "e@y", "role": "admin" }),
                json!({ "email": "d@x", "role": "member" }),
            ]
        );
    }

    #[test]
    fn values_convert_by_column() {
        let rows = run(json!({ "where": { "id": 1 } }));
        assert_eq!(
            rows,
            [
                json!({ "id": 1, "email": "a@x", "role": "admin", "active": true, "nick": "al", "tags": ["x"] })
            ]
        );
        assert_eq!(ids(json!({ "where": { "active": false } })), [2, 12]);
        assert_eq!(run(json!({ "where": { "id": 11 } }))[0]["tags"], Json::Null);
    }

    #[test]
    fn operators() {
        assert_eq!(
            ids(json!({ "where": { "id": { "gte": 3, "lt": 12 } } })),
            [3, 11]
        );
        assert_eq!(
            ids(json!({ "where": { "role": { "notIn": ["admin", "member"] } } })),
            [3]
        );
        assert_eq!(
            ids(json!({ "where": { "email": { "like": "%@y" } } })),
            [3, 12]
        );
        assert_eq!(
            ids(json!({ "where": { "nick": { "isNull": true } } })),
            [2, 11]
        );
        assert_eq!(ids(json!({ "where": { "nick": null } })), [2, 11]);
        // `ne` keeps nulls, like `!==`.
        assert_eq!(
            ids(json!({ "where": { "nick": { "ne": "al" } } })),
            [2, 3, 11, 12]
        );
        assert_eq!(
            ids(json!({ "where": { "role": { "in": [] } } })),
            Vec::<i64>::new()
        );
        assert_eq!(
            ids(json!({ "where": { "role": { "notIn": [] } } })),
            [1, 2, 3, 11, 12]
        );
    }

    #[test]
    fn and_or_not() {
        let q = json!({ "where": {
            "OR": [{ "role": "guest" }, { "role": "admin", "active": true }],
        } });
        assert_eq!(ids(q), [1, 3]);
        assert_eq!(
            ids(json!({ "where": { "NOT": { "role": "member" }, "active": true } })),
            [1, 3]
        );
        assert_eq!(ids(json!({ "where": { "OR": [] } })), Vec::<i64>::new());
        assert_eq!(ids(json!({ "where": { "AND": [] } })), [1, 2, 3, 11, 12]);
    }

    #[test]
    fn order_limit_offset() {
        let q = json!({ "orderBy": [{ "role": "asc" }, { "id": "desc" }] });
        assert_eq!(ids(q), [12, 1, 3, 11, 2]);
        // The primary key breaks ties.
        assert_eq!(
            ids(json!({ "orderBy": { "active": "desc" } })),
            [1, 3, 11, 2, 12]
        );
        assert_eq!(ids(json!({ "limit": 2, "offset": 1 })), [2, 3]);
        assert_eq!(ids(json!({ "offset": 3 })), [11, 12]);
    }

    #[test]
    fn rejects_what_it_cant_check() {
        assert!(err(json!({ "select": ["id\" FROM x --"] })).contains("has no column"));
        assert!(err(json!({ "where": { "nope": 1 } })).contains("has no column"));
        assert!(err(json!({ "where": { "id": { "gt": null } } })).contains("needs a value"));
        assert!(err(json!({ "orderBy": { "id": "up" } })).contains("\"asc\" or \"desc\""));
        assert!(err(json!({ "orderBy": { "id": "asc", "role": "asc" } })).contains("use an array"));
        assert!(err(json!({ "select": [] })).contains("at least one"));
        assert!(err(json!({ "limt": 3 })).contains("bad table query"));
        assert!(err(json!({ "where": { "id": { "gtt": 3 } } })).contains("unknown operator"));
        // On a json column, an object that isn't all operators is a value.
        assert_eq!(ids(json!({ "where": { "tags": { "k": 1 } } })), [3]);
    }
}
