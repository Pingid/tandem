//! The engine: the tables it syncs, and the one op that syncs them.
//!
//! ```text
//! client                                         server (scope from auth)
//!   sync { site, server?, since, push }   ──▶    merge push (checked), then
//!                                         ◀──    synced { site, acked, pull }
//! ```
//!
//! - `push`: the client's changes since the server last acknowledged
//!   (`acked`), minus what it got from the server.
//! - `pull`: the server's changes since `since`, minus what came from this
//!   client (no echo). `since` counts only if `server` is the server's site:
//!   a server whose database was replaced sends everything.
//! - The server keeps no per-client state; the client keeps its cursors in
//!   `_sync_meta`.

use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tandem_schema::Table;

use crate::op::{Custom, Op, Query, query};
use crate::rusqlite::Connection;
use crate::sql::RawRow;
use crate::{Bundle, Ctx, Result, Router};

use super::SyncTable;
use super::changes::{self, ChangeSet, Scoped};
use super::clock;

/// The sync op's args. The client fills them in (`prepare`); call it with `{}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Sync {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub site: Option<String>,
    /// The server the client last synced with: `since` and `push` are relative to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub since: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub push: Option<ChangeSet>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Synced {
    /// The server's site.
    pub site: String,
    /// The push's `until`: the client's changes up to here are on the server.
    pub acked: i64,
    /// Pushed cells the server took.
    pub applied: usize,
    /// Pushed rows the server refused; `pull` carries its version of them.
    pub rejected: usize,
    /// The client was behind the server's compaction: `pull` is everything,
    /// and the client drops rows it doesn't mention (deleted meanwhile).
    #[serde(default)]
    pub reset: bool,
    pub pull: ChangeSet,
}

impl Op for Sync {
    const NAME: &'static str = "sync";
    type Output = Synced;
}

/// Where this replica's sync stands: `store.status()` in JS. Runs locally.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SyncStatus {}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Status {
    /// Changed cells the server hasn't acknowledged yet (0: all saved).
    pub unsynced: i64,
    /// Whether this replica has synced with a server at all.
    pub synced: bool,
}

impl Op for SyncStatus {
    const NAME: &'static str = "sync.status";
    type Output = Status;
}

impl Query for SyncStatus {
    fn run(&self, _: &Ctx, db: &Connection) -> Result<Status> {
        if clock::get::<String>(db, "site")?.is_none() {
            return Ok(Status::default());
        }
        let server: Option<String> = clock::get(db, "server")?;
        let acked: i64 = clock::get(db, "acked")?.unwrap_or(0);
        let unsynced = db.query_row(
            "SELECT count(*) FROM _sync_clock WHERE via IS NULL AND ver > ?",
            [acked],
            |r| r.get(0),
        )?;
        Ok(Status {
            unsynced,
            synced: server.is_some(),
        })
    }
}

/// A table registered with the engine.
#[derive(Clone)]
pub(crate) struct SyncedTable {
    pub table: Table,
    pub scope_col: &'static str,
    pub scope: fn(&Ctx) -> Result<String>,
    pub validate: fn(&Ctx, &RawRow) -> Result<()>,
}

/// The shared side of sync: one op, any number of tables. Cheap to clone;
/// clones share the table list.
#[derive(Clone, Default)]
pub struct SyncEngine {
    tables: Arc<Mutex<Vec<SyncedTable>>>,
}

impl SyncEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// A bundle that syncs `T`. The first one on a router also brings the
    /// `sync` op. `Router::install` creates the clocks and triggers: run it on
    /// both the server's database and each client's.
    pub fn sync<T: SyncTable>(&self) -> impl Bundle + use<T> {
        let engine = self.clone();
        move |mut router: Router| {
            let table = T::table_def();
            #[cfg(feature = "ts")]
            router.ts.sync::<T>();
            router.mark_synced(&table.name);
            {
                let mut tables = engine.tables.lock().unwrap();
                assert!(
                    tables.iter().all(|s| s.table.name != table.name),
                    "table {:?} synced twice",
                    table.name
                );
                tables.push(SyncedTable {
                    table,
                    scope_col: T::SCOPE,
                    scope: T::scope,
                    validate: T::validate,
                });
            }
            let router = router.on_install(|db| clock::install(db, &T::table_def(), T::SCOPE));
            if router.has(Sync::NAME) {
                router
            } else {
                engine.register(router)
            }
        }
    }

    pub(crate) fn assert_synced<T: SyncTable>(&self, what: &str) {
        let name = T::table_def().name;
        assert!(
            self.tables
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.table.name == name),
            "engine.{what}::<{0}>(): bundle engine.sync::<{0}>() first",
            std::any::type_name::<T>()
        );
    }

    fn register(&self, router: Router) -> Router {
        let (serve, prepare, apply) = (self.clone(), self.clone(), self.clone());
        router
            .bundle(
                Custom::new(move |cx, db, s: Sync| serve.serve(cx, db, s))
                    .prepare(move |cx, db, _| prepare.prepare(cx, db))
                    .apply(move |cx, db, out| apply.apply(cx, db, out))
                    .on_refetch(),
            )
            .bundle(query::<SyncStatus>())
    }

    /// Every table, with `cx`'s scope for it.
    fn scoped(&self, cx: &Ctx) -> Result<Vec<Scoped>> {
        self.tables
            .lock()
            .unwrap()
            .iter()
            .map(|t| {
                Ok(Scoped {
                    scope: (t.scope)(cx)?,
                    table: t.clone(),
                })
            })
            .collect()
    }

    // ---- server ---------------------------------------------------------------

    /// Merge the push (checked against `cx`), then answer with what the client
    /// hasn't seen. Runs in the router's transaction.
    fn serve(&self, cx: &Ctx, db: &Connection, s: Sync) -> Result<Synced> {
        let tables = self.scoped(cx)?;
        let (from, push) = (s.site.unwrap_or_default(), s.push.unwrap_or_default());
        anyhow::ensure!(
            push.changes.is_empty() || push.site == from,
            "sync: push from {:?} in a request from {:?}",
            push.site,
            from
        );
        let merged = changes::apply(db, &tables, &push, Some(cx))?;
        changes::restamp(db, &tables, &merged.rejected)?;
        let site = clock::site(db)?;
        let since = match s.server {
            Some(server) if server == site => s.since.unwrap_or(0),
            _ => 0,
        };
        // Tombstones up to `compacted` are gone: a client that hasn't seen
        // them can't learn of those deletes, so it starts over.
        let compacted: i64 = clock::get(db, "compacted")?.unwrap_or(0);
        let reset = since > 0 && since < compacted;
        let since = if reset { 0 } else { since };
        // A pull from the start (first sync, a replaced server, a reset) lists
        // everything, the client's own cells too: a reset drops whatever the
        // list leaves out, and a client that lost rows gets them back. Echoes
        // cost nothing: the merge skips cells it already has.
        let skip_echo = (since > 0).then_some(from.as_str());
        let pull = changes::collect(db, &tables, since, skip_echo)?;
        Ok(Synced {
            site,
            acked: push.until,
            applied: merged.applied,
            rejected: merged.rejected.len(),
            reset,
            pull,
        })
    }

    /// The server's write counter: take it before handling a request, then
    /// ask [`SyncEngine::changed_scopes`] whom the request's writes concern.
    pub fn version(db: &Connection) -> Result<i64> {
        Ok(clock::get(db, "ver")?.unwrap_or(0))
    }

    /// The scopes with changes after `since` (a [`SyncEngine::version`]):
    /// tell their other connections `ServerMsg::Changed`.
    ///
    /// ```ignore
    /// let before = SyncEngine::version(&db)?;
    /// let reply = ops.dispatch(&cx, &db, msg);
    /// for scope in SyncEngine::changed_scopes(&db, before)? { notify(&scope) }
    /// ```
    pub fn changed_scopes(db: &Connection, since: i64) -> Result<Vec<String>> {
        if clock::get::<String>(db, "site")?.is_none() {
            return Ok(vec![]);
        }
        let mut stmt = db.prepare("SELECT DISTINCT scope FROM _sync_clock WHERE ver > ?")?;
        let scopes = stmt.query_map([since], |r| r.get(0))?;
        Ok(scopes.collect::<rusqlite::Result<_>>()?)
    }

    /// Forget rows deleted more than `max_age_ms` ago: their tombstones and
    /// cell clocks, which otherwise stay forever. Run it now and then, on the
    /// server (a client behind the horizon then resyncs from scratch, so it
    /// can't keep a deleted row alive) and, if you like, on clients (they
    /// keep tombstones they haven't pushed yet). Returns the rows forgotten.
    pub fn compact(&self, db: &Connection, max_age_ms: i64) -> Result<usize> {
        let tables: Vec<_> = self
            .tables
            .lock()
            .unwrap()
            .iter()
            .map(|t| t.table.clone())
            .collect();
        let tx = crate::sql::write_tx(db)?;
        let n = clock::compact(&tx, &tables, max_age_ms)?;
        tx.commit()?;
        Ok(n)
    }

    // ---- client ---------------------------------------------------------------

    /// Which scopes this client syncs, as one string: if it changes (a
    /// different user on the same database), the cursors start over.
    fn scopes_key(tables: &[Scoped]) -> String {
        let mut pairs: Vec<_> = tables
            .iter()
            .map(|s| (s.table.table.name.clone(), s.scope.clone()))
            .collect();
        pairs.sort();
        serde_json::to_string(&pairs).expect("strings serialize")
    }

    /// The server we're synced with, if the cursors are for these scopes.
    fn server(db: &Connection, key: &str) -> Result<Option<String>> {
        Ok(match clock::get::<String>(db, "scopes")? {
            Some(k) if k == key => clock::get(db, "server")?,
            _ => None,
        })
    }

    fn prepare(&self, cx: &Ctx, db: &Connection) -> Result<Sync> {
        let tables = self.scoped(cx)?;
        let server = Self::server(db, &Self::scopes_key(&tables))?;
        let (since, acked) = match &server {
            Some(_) => (
                clock::get(db, "pulled")?.unwrap_or(0),
                clock::get(db, "acked")?.unwrap_or(0),
            ),
            None => (0, 0),
        };
        Ok(Sync {
            site: Some(clock::site(db)?),
            push: Some(changes::collect(db, &tables, acked, server.as_deref())?),
            server,
            since: Some(since),
        })
    }

    /// Merge the pull and move the cursors. Replies can land out of order (two
    /// syncs in flight): cursors only move forward.
    fn apply(&self, cx: &Ctx, db: &Connection, out: Synced) -> Result<Vec<String>> {
        let tables = self.scoped(cx)?;
        let key = Self::scopes_key(&tables);
        let mut merged = changes::apply(db, &tables, &out.pull, None)?;
        if out.reset {
            merged
                .touched
                .extend(changes::prune(db, &tables, &out.pull, out.acked)?);
        }
        let (pulled, acked) = match Self::server(db, &key)? {
            Some(s) if s == out.site => (
                clock::get::<i64>(db, "pulled")?
                    .unwrap_or(0)
                    .max(out.pull.until),
                clock::get::<i64>(db, "acked")?.unwrap_or(0).max(out.acked),
            ),
            // First sync with this server (for these scopes): the push went
            // from the start, and so did the pull.
            None => (out.pull.until, out.acked),
            // The server changed under us: it may lack our earlier changes.
            Some(_) => (out.pull.until, 0),
        };
        clock::set(db, "server", &out.site)?;
        clock::set(db, "scopes", &key)?;
        clock::set(db, "pulled", pulled)?;
        clock::set(db, "acked", acked)?;
        Ok(merged.touched)
    }
}
