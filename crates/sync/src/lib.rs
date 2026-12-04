//! Table sync on top of `tandem`'s ops: the server records every change with
//! triggers, the client pulls what changed since its cursor.
//!
//! ```ignore
//! let engine = SyncEngine::new();
//! let ops = Router::new().bundle(engine.sync::<Media>());
//! ops.install(&server_db)?;  // server only: clock, tombstones, triggers
//! sync::pull(&mut client)?;  // or `client.refetch_all()`, which every mutation does
//! ```
//!
//! Server tables (made by `install`):
//! - `_sync_clock(epoch, v)`: one counter for every synced table, so a pull is
//!   one cursor and one consistent snapshot. `epoch` changes if the db is
//!   recreated, which tells clients to start over.
//! - `_sync_rows(_tbl, _pk, _v)`: the version each live row last changed at.
//! - `_dead_<table>`: old images of deleted and updated rows, same columns as
//!   the table. The scope filter runs on them as it does on live rows, so a
//!   client only learns about removals of rows it was allowed to see, and a row
//!   that moves out of its scope (an update) arrives as a removal.
//!
//! TODO: compact `_dead_*` (drop rows older than a horizon; clients behind it reset).
//! TODO: page large pulls; push (`ServerMsg::Notify`) instead of polling.
//! TODO: index-friendly change lookup (join from `_sync_rows` instead of `IN`).

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use tandem_ops::op::{Custom, Op};
use tandem_ops::rusqlite::types::Value as Sql;
use tandem_ops::rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use tandem_ops::sql::{RawRow, delete_keys, key, quote, select, upsert};
use tandem_ops::wire::ReqId;
use tandem_ops::{Bundle, Client, Ctx, Filter, Result, Router};
use tandem_schema::{Table, TableDef};

/// A table the engine syncs. Implemented by the app, once per table.
pub trait SyncTable: TableDef + 'static {
    /// Which rows `cx` may see. Plain column predicates only: it also runs on
    /// the tombstone table, which has the same columns and nothing else.
    fn scope(cx: &Ctx) -> Result<Filter>;
}

/// The op every client calls. Args are filled in by the client from its cache.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Pull {
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub since: Option<i64>,
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub epoch: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Pulled {
    pub epoch: String,
    pub cursor: i64,
    /// The client's cursor was from another epoch (or it had none): `tables`
    /// is everything in scope, and the client clears its synced tables first.
    pub reset: bool,
    /// Only tables with changes.
    pub tables: BTreeMap<String, Changes>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Changes {
    /// Whole rows, new or changed.
    pub rows: Vec<RawRow>,
    /// Primary keys (in pk column order) to delete: deleted, or out of scope now.
    pub removed: Vec<Vec<Json>>,
}

impl Op for Pull {
    const NAME: &'static str = "sync.pull";
    type Output = Pulled;
}

/// Ask the server for changes. The reply is applied to the cache when it lands
/// (`Changed` for every subscription or watch on a table it touched).
pub fn pull(client: &mut Client) -> Result<ReqId> {
    client.call_raw(Pull::NAME, serde_json::json!({}))
}

#[derive(Clone)]
struct Synced {
    table: Table,
    scope: fn(&Ctx) -> Result<Filter>,
}

/// The shared side of sync: one clock, one pull op, any number of tables.
/// Cheap to clone; clones share the table list.
#[derive(Clone, Default)]
pub struct SyncEngine {
    tables: Arc<Mutex<Vec<Synced>>>,
}

impl SyncEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// A bundle that adds `T` to this engine. The first one registered on a
    /// router also brings the engine's op, `install` step and refetch hook.
    pub fn sync<T: SyncTable>(&self) -> impl Bundle + use<T> {
        let engine = self.clone();
        move |router: Router| {
            let table = T::table_def();
            {
                let mut tables = engine.tables.lock().unwrap();
                assert!(
                    tables.iter().all(|s| s.table.name != table.name),
                    "table {:?} synced twice",
                    table.name
                );
                tables.push(Synced {
                    table,
                    scope: T::scope,
                });
            }
            if router.has(Pull::NAME) {
                router
            } else {
                engine.register(router)
            }
        }
    }

    fn register(&self, router: Router) -> Router {
        let (serve, prepare, apply, install) =
            (self.clone(), self.clone(), self.clone(), self.clone());
        router
            .bundle(
                Custom::new(move |cx, db, p: Pull| serve.serve(cx, db, p))
                    .prepare(move |_, db, _| prepare.prepare(db))
                    .apply(move |_, db, out| apply.apply(db, out))
                    .on_refetch(),
            )
            .on_install(move |db| install.install(db))
    }

    fn tables(&self) -> Vec<Synced> {
        self.tables.lock().unwrap().clone()
    }

    // ---- server ---------------------------------------------------------------

    /// Create the clock, tombstone tables and triggers, and start tracking rows
    /// that already exist. Idempotent.
    ///
    /// Sets `recursive_triggers` on `db`, so `INSERT OR REPLACE` records the row
    /// it replaces. That pragma is per connection: set it on any other
    /// connection that writes synced tables.
    fn install(&self, db: &Connection) -> Result<()> {
        db.pragma_update(None, "recursive_triggers", true)?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS _sync_clock (epoch TEXT NOT NULL, v INTEGER NOT NULL);
             INSERT INTO _sync_clock SELECT lower(hex(randomblob(8))), 0
                 WHERE NOT EXISTS (SELECT 1 FROM _sync_clock);
             CREATE TABLE IF NOT EXISTS _sync_rows (
                 _tbl TEXT NOT NULL, _pk TEXT NOT NULL, _v INTEGER NOT NULL,
                 PRIMARY KEY (_tbl, _pk)
             ) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS _sync_rows_v ON _sync_rows (_tbl, _v);",
        )?;
        for s in self.tables() {
            db.execute_batch(&triggers(&s.table))?;
        }
        Ok(())
    }

    /// Everything in `cx`'s scope that changed after `p.since`. Runs in one
    /// transaction (the router's), so all tables come from the same snapshot.
    fn serve(&self, cx: &Ctx, db: &Connection, p: Pull) -> Result<Pulled> {
        let (epoch, cursor): (String, i64) =
            db.query_row("SELECT epoch, v FROM _sync_clock", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
        let reset = p.epoch.as_deref() != Some(epoch.as_str());
        let since = if reset { 0 } else { p.since.unwrap_or(0) };

        let mut tables = BTreeMap::new();
        for s in self.tables() {
            let t = &s.table;
            let scope = (s.scope)(cx)?;

            if since == 0 {
                let rows = select(db, t, &scope)?;
                if !rows.is_empty() {
                    tables.insert(
                        t.name.clone(),
                        Changes {
                            rows,
                            removed: vec![],
                        },
                    );
                }
                continue;
            }

            let changed = scope.clone().and(Filter::new(
                format!(
                    "{} IN (SELECT _pk FROM _sync_rows WHERE _tbl = ? AND _v > ?)",
                    pk_json(t, "")
                ),
                [Sql::from(t.name.clone()), Sql::from(since)],
            ));
            let rows = select(db, t, &changed)?;

            // Old images in scope, minus keys that are (still or again) live in
            // scope: an in-scope update leaves a tombstone too.
            let live: HashSet<String> = rows
                .iter()
                .map(|r| Json::from(key(t, r)).to_string())
                .collect();
            let mut stmt = db.prepare(&format!(
                "SELECT DISTINCT {} FROM {} WHERE ({}) AND _v > ?",
                pk_json(t, ""),
                quote(&dead(t)),
                scope.sql
            ))?;
            let params = scope.params.iter().cloned().chain([Sql::from(since)]);
            let mut removed = vec![];
            for k in stmt.query_map(params_from_iter(params), |r| r.get::<_, String>(0))? {
                let k: Vec<Json> = serde_json::from_str(&k?)?;
                if !live.contains(&Json::from(k.clone()).to_string()) {
                    removed.push(k);
                }
            }

            if !rows.is_empty() || !removed.is_empty() {
                tables.insert(t.name.clone(), Changes { rows, removed });
            }
        }
        Ok(Pulled {
            epoch,
            cursor,
            reset,
            tables,
        })
    }

    // ---- client ---------------------------------------------------------------

    fn prepare(&self, db: &Connection) -> Result<Pull> {
        Ok(match cursor(db)? {
            Some((epoch, since)) => Pull {
                since: Some(since),
                epoch: Some(epoch),
            },
            None => Pull::default(),
        })
    }

    /// Write a reply into the cache. Replies can land out of order (a pull
    /// from `refetch_all` racing one from a mutation): older ones are dropped.
    fn apply(&self, db: &Connection, out: Pulled) -> Result<Vec<String>> {
        let stored = cursor(db)?;
        let same_epoch = stored.as_ref().is_some_and(|(e, _)| *e == out.epoch);
        let stale = match &stored {
            Some((_, v)) if same_epoch => out.cursor <= *v,
            // A delta against an epoch we no longer hold.
            _ => !out.reset,
        };
        if stale {
            return Ok(vec![]);
        }

        let synced = self.tables();
        let mut touched = vec![];
        if out.reset {
            for s in &synced {
                db.execute(&format!("DELETE FROM {}", quote(&s.table.name)), [])?;
                touched.push(s.table.name.clone());
            }
        }
        for (name, changes) in out.tables {
            let Some(s) = synced.iter().find(|s| s.table.name == name) else {
                anyhow::bail!("pull returned unknown table {name:?}");
            };
            delete_keys(db, &s.table, &changes.removed)?;
            upsert(db, &s.table, &changes.rows)?;
            touched.push(name);
        }

        db.execute("DELETE FROM _sync_cursor", [])?;
        db.execute(
            "INSERT INTO _sync_cursor (epoch, v) VALUES (?, ?)",
            params![out.epoch, out.cursor],
        )?;
        touched.sort();
        touched.dedup();
        Ok(touched)
    }
}

/// The client's position: `(epoch, cursor)` of the last applied pull.
fn cursor(db: &Connection) -> Result<Option<(String, i64)>> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS _sync_cursor (epoch TEXT NOT NULL, v INTEGER NOT NULL)",
    )?;
    Ok(db
        .query_row("SELECT epoch, v FROM _sync_cursor", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?)
}

fn dead(t: &Table) -> String {
    format!("_dead_{}", t.name)
}

/// `json_array(<prefix>"a", <prefix>"b")`: a pk as one comparable text value.
fn pk_json(t: &Table, prefix: &str) -> String {
    let cols: Vec<_> =
        t.pk.0
            .iter()
            .map(|c| format!("{prefix}{}", quote(c)))
            .collect();
    format!("json_array({})", cols.join(", "))
}

fn triggers(t: &Table) -> String {
    let name = &t.name;
    let table = quote(name);
    let dead = quote(&dead(t));
    let lit = format!("'{}'", name.replace('\'', "''"));
    let cols = t
        .columns
        .iter()
        .map(|c| quote(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let old = t
        .columns
        .iter()
        .map(|c| format!("OLD.{}", quote(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let (new_pk, old_pk, pk) = (pk_json(t, "NEW."), pk_json(t, "OLD."), pk_json(t, ""));
    let trigger = |event: &str| quote(&format!("_sync_{name}_{event}"));
    let (ins, upd, del) = (trigger("ins"), trigger("upd"), trigger("del"));
    let index = quote(&format!("_dead_{name}_v"));
    let bump = "UPDATE _sync_clock SET v = v + 1";
    let now = "(SELECT v FROM _sync_clock)";

    format!(
        "CREATE TABLE IF NOT EXISTS {dead} ({cols}, _v INTEGER NOT NULL);
         CREATE INDEX IF NOT EXISTS {index} ON {dead} (_v);

         CREATE TRIGGER IF NOT EXISTS {ins} AFTER INSERT ON {table} BEGIN
             {bump};
             INSERT OR REPLACE INTO _sync_rows VALUES ({lit}, {new_pk}, {now});
         END;

         CREATE TRIGGER IF NOT EXISTS {upd} AFTER UPDATE ON {table} BEGIN
             {bump};
             INSERT INTO {dead} ({cols}, _v) VALUES ({old}, {now});
             DELETE FROM _sync_rows WHERE _tbl = {lit} AND _pk = {old_pk};
             INSERT OR REPLACE INTO _sync_rows VALUES ({lit}, {new_pk}, {now});
         END;

         CREATE TRIGGER IF NOT EXISTS {del} AFTER DELETE ON {table} BEGIN
             {bump};
             INSERT INTO {dead} ({cols}, _v) VALUES ({old}, {now});
             DELETE FROM _sync_rows WHERE _tbl = {lit} AND _pk = {old_pk};
         END;

         -- Rows that predate the triggers.
         {bump};
         INSERT OR IGNORE INTO _sync_rows SELECT {lit}, {pk}, {now} FROM {table};"
    )
}
