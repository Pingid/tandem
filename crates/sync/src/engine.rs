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

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tandem_schema::{Table, TableDef};

use serde_json::Value as Json;

use tandem_core::op::{HookedOp, Op, Query, query};
use tandem_core::rusqlite::Connection;
use tandem_core::sql::table_write::key_filter;
use tandem_core::sql::{Filter, Plan, RawRow};
use tandem_core::{Api, Ctx, Part, Result, Side, Watch};

use super::changes::{self, ChangeSet, Scoped};
use super::clock::SHARED_SCOPE;
use super::{OnDemandTable, SyncTable, clock, interest};

/// Keys of an on-demand table, each as its primary key values.
pub type Keys = Vec<Vec<Json>>;

/// What a client wants of one on-demand table.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Interest {
    /// Rows new to it: send them whole.
    #[serde(default)]
    pub fetch: Keys,
    /// Rows it holds: send what changed since its cursor.
    #[serde(default)]
    pub watch: Keys,
}

/// The sync op's args. The client fills them in (`prepare`); call it with `{}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SyncRequest {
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
    /// On-demand tables: which rows the client wants, by table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub interest: Option<BTreeMap<String, Interest>>,
}

impl SyncRequest {
    /// The rows a sync request's `interest` names, as `(table, key)`, key as
    /// JSON text (what [`SyncEngine::changed_rows`] returns). For a server
    /// routing `changed` pushes: remember each connection's latest.
    pub fn interest_of(args: &Json) -> Vec<(String, String)> {
        let Ok(s) = serde_json::from_value::<SyncRequest>(args.clone()) else {
            return vec![];
        };
        let mut out = vec![];
        for (table, i) in s.interest.unwrap_or_default() {
            for pk in i.fetch.into_iter().chain(i.watch) {
                out.push((table.clone(), Json::from(pk).to_string()));
            }
        }
        out
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SyncReply {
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
    /// On-demand rows the client asked to `fetch`, now sent whole.
    #[serde(default)]
    pub fetched: BTreeMap<String, Keys>,
    /// On-demand rows the client must drop: not there, or not its to read.
    #[serde(default)]
    pub gone: BTreeMap<String, Keys>,
}

impl Op for SyncRequest {
    const NAME: &'static str = "sync";
    type Output = SyncReply;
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
    /// The scope column; `None` for an on-demand table (clock scope `''`).
    pub scope_col: Option<&'static str>,
    /// The scope column is nullable: rows with NULL in it are every scope's
    /// (clock scope [`SHARED_SCOPE`]), and read-only to clients.
    pub shared: bool,
    pub scope: fn(&Ctx) -> Result<String>,
    pub validate: fn(&Ctx, &RawRow) -> Result<()>,
    /// On-demand tables: the rows `cx` may read, and write.
    pub readable: Option<fn(&Ctx) -> Result<Filter>>,
    pub writable: Option<fn(&Ctx) -> Result<Filter>>,
}

impl SyncedTable {
    pub fn on_demand(&self) -> bool {
        self.scope_col.is_none()
    }
}

/// A `get`'s args (`{ <key columns> }`) as the row's key: a JSON array of
/// its primary key values, in `pk` order.
fn key_of<T: TableDef>(args: &Json) -> Result<Json> {
    let t = T::table_def();
    let pk =
        t.pk.0
            .iter()
            .map(|c| {
                args.get(c)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("{}.get: no {c:?}", t.name))
            })
            .collect::<Result<Vec<Json>>>()?;
    Ok(Json::from(pk))
}

/// The name of an on-demand table's get op: `"<table>.get"`.
pub fn get_op(table: &str) -> String {
    format!("{table}.get")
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

    pub(crate) fn assert_synced(&self, name: &str, what: &str) {
        assert!(
            self.tables
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.table.name == name),
            "{what}::<{name}>(&engine): add `sync` or `on_demand` for it first",
        );
    }

    /// A registered table, by name.
    pub(crate) fn table(&self, name: &str) -> Result<SyncedTable> {
        self.tables
            .lock()
            .unwrap()
            .iter()
            .find(|s| s.table.name == name)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("sync: {name:?} isn't synced"))
    }

    fn register(&self, api: Api) -> Api {
        let (serve, prepare, apply) = (self.clone(), self.clone(), self.clone());
        api.add(
            HookedOp::new(move |cx, db, s: SyncRequest| serve.serve(cx, db, s))
                .prepare(move |cx, db, _| prepare.prepare(cx, db))
                .apply(move |cx, db, out| apply.apply(cx, db, out))
                .on_refresh(),
        )
        .add(query::<SyncStatus>())
    }

    /// Every table, with `cx`'s scope for it.
    fn scoped(&self, cx: &Ctx) -> Result<Vec<Scoped>> {
        self.tables
            .lock()
            .unwrap()
            .iter()
            .map(|t| {
                let scope = (t.scope)(cx)?;
                anyhow::ensure!(
                    !(t.shared && scope == SHARED_SCOPE),
                    "sync: {:?}: scope {SHARED_SCOPE:?} is the shared rows'",
                    t.table.name
                );
                Ok(Scoped {
                    scope,
                    table: t.clone(),
                })
            })
            .collect()
    }

    // ---- server ---------------------------------------------------------------

    /// Merge the push (checked against `cx`), then answer with what the client
    /// hasn't seen. Runs in the api's transaction.
    fn serve(&self, cx: &Ctx, db: &Connection, s: SyncRequest) -> Result<SyncReply> {
        let tables = self.scoped(cx)?;
        let (from, push) = (s.site.unwrap_or_default(), s.push.unwrap_or_default());
        anyhow::ensure!(
            push.changes.is_empty() || push.site == from,
            "sync: push from {:?} in a request from {:?}",
            push.site,
            from
        );
        let merged = changes::apply(db, &tables, &push, Some(cx))?;
        let mut gone = changes::restamp(db, &tables, &merged.rejected, cx)?;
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
        // On-demand tables go by interest (`collect_interest`), not by scope.
        let mut pull = changes::collect(db, &tables, since, skip_echo, false)?;
        let wanted = changes::collect_interest(
            db,
            &tables,
            &s.interest.unwrap_or_default(),
            since,
            pull.until,
            skip_echo,
            cx,
        )?;
        pull.changes.extend(wanted.changes);
        for (table, keys) in wanted.gone {
            gone.entry(table).or_default().extend(keys);
        }
        Ok(SyncReply {
            site,
            acked: push.until,
            applied: merged.applied,
            rejected: merged.rejected.len(),
            reset,
            pull,
            fetched: wanted.fetched,
            gone,
        })
    }

    /// The server's write counter: take it before handling a request, then
    /// ask [`SyncEngine::changed_scopes`] whom the request's writes concern.
    pub fn version(db: &Connection) -> Result<i64> {
        Ok(clock::get(db, "ver")?.unwrap_or(0))
    }

    /// The scopes with changes after `since` (a [`SyncEngine::version`]):
    /// tell their other connections `ServerMsg::Changed`. [`SHARED_SCOPE`]
    /// among them: a shared row changed, so tell everyone.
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

    /// On-demand rows changed after `since` (a [`SyncEngine::version`]), as
    /// `(table, key)` with the key as JSON text: tell the connections whose
    /// interest ([`SyncRequest::interest_of`]) includes one.
    pub fn changed_rows(db: &Connection, since: i64) -> Result<Vec<(String, String)>> {
        if clock::get::<String>(db, "site")?.is_none() {
            return Ok(vec![]);
        }
        let mut stmt =
            db.prepare("SELECT DISTINCT tbl, pk FROM _sync_clock WHERE scope = '' AND ver > ?")?;
        let rows = stmt.query_map([since], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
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
        let tx = tandem_core::sql::write_tx(db)?;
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

    fn prepare(&self, cx: &Ctx, db: &Connection) -> Result<SyncRequest> {
        let tables = self.scoped(cx)?;
        let server = Self::server(db, &Self::scopes_key(&tables))?;
        let (since, acked) = match &server {
            Some(_) => (
                clock::get(db, "pulled")?.unwrap_or(0),
                clock::get(db, "acked")?.unwrap_or(0),
            ),
            None => (0, 0),
        };
        let interest = interest::wanted(db, &tables)?;
        Ok(SyncRequest {
            site: Some(clock::site(db)?),
            push: Some(changes::collect(
                db,
                &tables,
                acked,
                server.as_deref(),
                true,
            )?),
            server,
            since: Some(since),
            interest: (!interest.is_empty()).then_some(interest),
        })
    }

    /// Merge the pull and move the cursors. Replies can land out of order (two
    /// syncs in flight): cursors only move forward.
    fn apply(&self, cx: &Ctx, db: &Connection, out: SyncReply) -> Result<Vec<String>> {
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
        // On-demand rows: mark what arrived whole, drop what's gone, and
        // evict rows nobody has watched for a while (unless unsynced).
        merged.touched.extend(interest::settle(
            db,
            &tables,
            &out.fetched,
            &out.gone,
            acked,
        )?);
        merged.touched.sort();
        merged.touched.dedup();
        Ok(merged.touched)
    }
}

/// A part that syncs `T`. The first one on an api also brings the
/// `sync` op. `Api::install` creates the clocks and triggers: run it on
/// both the server's database and each client's.
pub fn sync<T: SyncTable>(engine: &SyncEngine) -> impl Part + use<T> {
    let engine = engine.clone();
    move |mut api: Api| {
        let table = T::table_def();
        api.register_table::<T>(Side::Both);
        api.claim_table(&table.name);
        {
            let mut tables = engine.tables.lock().unwrap();
            assert!(
                tables.iter().all(|s| s.table.name != table.name),
                "table {:?} synced twice",
                table.name
            );
            let shared = table.col(T::SCOPE).is_some_and(|c| c.nullable);
            tables.push(SyncedTable {
                table,
                scope_col: Some(T::SCOPE),
                shared,
                scope: T::scope,
                validate: T::validate,
                readable: None,
                writable: None,
            });
        }
        let api = api.on_install(|db| clock::install(db, &T::table_def(), Some(T::SCOPE)));
        if api.has(SyncRequest::NAME) {
            api
        } else {
            engine.register(api)
        }
    }
}

/// A part that syncs `T` on demand: a client holds only the rows it
/// asks for (`"<table>.get"`, `db.<table>.get(key)` in JS), kept current
/// while it watches them, and evicted a while after it stops. Reads and
/// writes are checked per row against `T::readable` / `T::writable`.
pub fn on_demand<T: OnDemandTable>(engine: &SyncEngine) -> impl Part + use<T> {
    let engine = engine.clone();
    move |mut api: Api| {
        let table = T::table_def();
        api.register_table::<T>(Side::Both);
        #[cfg(feature = "ts")]
        api.ts_types().table_get(&table);
        api.claim_table(&table.name);
        {
            let mut tables = engine.tables.lock().unwrap();
            assert!(
                tables.iter().all(|s| s.table.name != table.name),
                "table {:?} synced twice",
                table.name
            );
            tables.push(SyncedTable {
                table: table.clone(),
                scope_col: None,
                shared: false,
                scope: |_| Ok(String::new()),
                validate: T::validate,
                readable: Some(T::readable),
                writable: Some(T::writable),
            });
        }
        // `{ <key columns> }` -> that row, from the cache. Watching it
        // tells sync to fetch the row and keep it current.
        let name = table.name.clone();
        let (open, close) = (name.clone(), name);
        let watch = Watch::new(
            move |_, db, args| interest::retain(db, &open, &key_of::<T>(args)?.to_string()),
            move |_, db, args| interest::release(db, &close, &key_of::<T>(args)?.to_string()),
        );
        let api = api
            .on_install(|db| clock::install(db, &T::table_def(), None))
            .on_install_client(clock::install_interest)
            .local_read(
                get_op(&table.name),
                |_, args| {
                    let t = T::table_def();
                    let f = key_filter(&t, key_of::<T>(&args)?.as_array().expect("array"));
                    Ok(Plan::all(t, f))
                },
                Some(watch),
            );
        if api.has(SyncRequest::NAME) {
            api
        } else {
            engine.register(api)
        }
    }
}
