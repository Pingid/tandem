//! The op registry: every op by name. The server dispatches messages through it;
//! the client uses it to subscribe/call by name (from JS) and to run queries
//! against its local cache. Built once, by the app's `api()`, for both sides.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rusqlite::Connection;
use tandem_schema::{Migrate, Migration, Table, TableDef};

use crate::Ctx;
use crate::Result;
use crate::sql::{Filter, Plan, Read, SqlRead};
use crate::wire::{ClientMsg, ServerMsg};

/// Something that registers ops: `api.add(sync::<Media>(&engine))`.
/// Closures `FnOnce(Api) -> Api` are parts too.
pub trait Part {
    fn add_to(self, api: Api) -> Api;

    fn and<P>(self, p: P) -> Parts<Self, P>
    where
        Self: Sized,
    {
        Parts(self, p)
    }
}

impl<F: FnOnce(Api) -> Api> Part for F {
    fn add_to(self, api: Api) -> Api {
        self(api)
    }
}

pub struct Parts<A = (), B = ()>(A, B);

impl<A, B> Parts<A, B> {
    pub fn and<C>(self, p: C) -> Parts<Parts<A, B>, C> {
        Parts(self, p)
    }
}

impl Part for Parts<(), ()> {
    fn add_to(self, api: Api) -> Api {
        api
    }
}

impl<A: Part, B: Part> Part for Parts<A, B> {
    fn add_to(self, api: Api) -> Api {
        self.1.add_to(self.0.add_to(api))
    }
}

pub(crate) enum Kind {
    Query,
    Mutation,
    View(Locate),
    /// Runs only against the client's cache, from untrusted args (a table
    /// query, an on-demand row): `dispatch` refuses it; the client can also
    /// watch it, running `watch`'s hooks as watches open and close.
    Local {
        compile: Compile,
        watch: Option<Watch>,
    },
    /// A write to the client's cache from untrusted args (a table write);
    /// the table it writes. `dispatch` refuses it; the client runs it in place.
    LocalWrite(String),
    HookedOp {
        prepare: Option<Prepare>,
        apply: Option<Apply>,
        /// Also called by `Client::refresh`.
        refresh: bool,
    },
}

pub(crate) struct Entry {
    pub kind: Kind,
    pub handler: Handler,
}

type Json = serde_json::Value;

type Handler = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync>;

type Install = Box<dyn Fn(&Connection) -> Result<()> + Send + Sync>;

/// Which installs run a setup hook.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Runs {
    Both,
    Server,
    Client,
}

/// Args -> the view's table and filter, for the client's cache.
pub(crate) type Locate = fn(&Ctx, Json) -> Result<(Table, Filter)>;

/// A local read's args to what it runs, against the cache it runs on.
/// Mutable because compiling may install hooks on the connection for a
/// moment (an SQL read's authorizer); only the client calls it.
pub(crate) type Compile = Arc<dyn Fn(&Ctx, &mut Connection, Json) -> Result<Read> + Send + Sync>;

/// Client side: fill in args from the local db before sending (a cursor, say).
pub(crate) type Prepare = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync>;
/// Client side: write a reply into the local db; returns the tables it touched.
pub(crate) type Apply = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Vec<String>> + Send + Sync>;

type WatchOpen = Box<dyn Fn(&Ctx, &Connection, &Json) -> Result<bool> + Send + Sync>;
type WatchClose = Box<dyn Fn(&Ctx, &Connection, &Json) -> Result<()> + Send + Sync>;

/// Client hooks for a watched [`Api::local_read`]: how a part learns
/// what the client is looking at (sync's on-demand rows, say).
pub struct Watch {
    pub(crate) open: WatchOpen,
    pub(crate) close: WatchClose,
}

impl Watch {
    /// `open(cx, db, args)` runs as a watch starts, after its cached rows are
    /// read: return true to run the background ops (`HookedOp::on_refresh`)
    /// soon, to fetch what's missing. `close` runs as it ends, best effort.
    pub fn new(
        open: impl Fn(&Ctx, &Connection, &Json) -> Result<bool> + Send + Sync + 'static,
        close: impl Fn(&Ctx, &Connection, &Json) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            open: Box::new(open),
            close: Box::new(close),
        }
    }
}

/// Every op by name. Built from parts: everything in [`op`](crate::op)
/// (`query::<Q>()`, `mutation::<M>()`, `view::<C>()`, `HookedOp`), or
/// anything else that implements [`Part`].
#[derive(Default)]
pub struct Api {
    ops: HashMap<String, Entry>,
    /// The app's tables, in registration order: what `install` migrates.
    tables: Vec<(Table, Side)>,
    /// In registration order, whichever side each is for.
    installs: Vec<(Runs, Install)>,
    /// Tables a part keeps current itself (sync): the client never
    /// overwrites them from a view fetch, which could clobber local
    /// writes, and views over them read the cache without fetching.
    claimed: HashSet<String>,
    /// Parts record their TS types here as they register.
    #[cfg(feature = "ts")]
    pub(crate) ts: crate::ts::TsOps,
}

/// Which databases a registered table lives in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// The server's and every client's: what parts register (a synced
    /// table's rows, a view's cache), and what queries and mutations, which
    /// run on either side, read.
    Both,
    /// The server's only: never created in a client's cache, nor typed in TS.
    Server,
}

impl Api {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register table `T` on both sides: `install` creates and migrates it.
    /// Parts register the tables they use (`sync::<T>`, `view::<C>`), so
    /// this is for tables only your own SQL touches.
    pub fn table<T: TableDef + 'static>(mut self) -> Self {
        self.register_table::<T>(Side::Both);
        self
    }

    /// Register table `T` on the server only (sessions, an audit log).
    pub fn server_table<T: TableDef + 'static>(mut self) -> Self {
        self.register_table::<T>(Side::Server);
        self
    }

    /// For parts: register the table they use. Again is fine, so parts over
    /// one table (`sync` and `writes`) needn't coordinate; `Both` wins over
    /// `Server`. Panics if a table of that name was registered differently.
    pub fn register_table<T: TableDef + 'static>(&mut self, side: Side) {
        let table = T::table_def();
        let both = match self.tables.iter_mut().find(|(t, _)| t.name == table.name) {
            Some((have, have_side)) => {
                assert!(
                    *have == table,
                    "table {:?} registered twice, differently:\n{have:?}\n{table:?}",
                    table.name
                );
                if side == Side::Both {
                    *have_side = Side::Both;
                }
                *have_side == Side::Both
            }
            None => {
                self.tables.push((table.clone(), side));
                side == Side::Both
            }
        };
        // Clients see `Both` tables: give each its named row type.
        #[cfg(feature = "ts")]
        if both {
            self.ts.table_row(crate::ts::short_name::<T>(), &table);
        }
        #[cfg(not(feature = "ts"))]
        let _ = both;
    }

    /// The registered tables, in registration order.
    pub fn tables(&self) -> impl Iterator<Item = (&Table, Side)> {
        self.tables.iter().map(|(t, s)| (t, *s))
    }

    /// Register everything a [`Part`] provides.
    #[allow(clippy::should_implement_trait)] // `api.add(part)`, not arithmetic
    pub fn add(self, part: impl Part) -> Self {
        part.add_to(self)
    }

    /// Whether a part keeps `table` current itself (see [`Api::claim_table`]).
    pub fn is_claimed(&self, table: &str) -> bool {
        self.claimed.contains(table)
    }

    /// For parts that keep a table current themselves, as sync does:
    /// view fetches then never write to it, and views over it
    /// read the cache without asking the server.
    pub fn claim_table(&mut self, table: &str) {
        self.claimed.insert(table.to_string());
    }

    /// A read that runs only against the client's cache: `compile` turns
    /// its (untrusted) args into the plan it runs. `dispatch` refuses it.
    /// The client can watch it (`watch_raw`, `live` in JS); `watch` hooks
    /// run as watches open and close.
    pub fn local_read(
        self,
        name: impl Into<String>,
        compile: impl Fn(&Ctx, Json) -> Result<Plan> + Send + Sync + 'static,
        watch: Option<Watch>,
    ) -> Self {
        let compile: Compile = Arc::new(move |cx, _, args| compile(cx, args).map(Read::from));
        self.local(name, compile, watch)
    }

    fn local(self, name: impl Into<String>, compile: Compile, watch: Option<Watch>) -> Self {
        // `dispatch` refuses it, and the client runs it from `compile`.
        let name = name.into();
        let refuse = format!("{name:?} runs only against the client's cache");
        self.insert_op(name, Kind::Local { compile, watch }, move |_, _, _| {
            anyhow::bail!("{refuse}")
        })
    }

    /// A write that runs only against the client's cache, from untrusted
    /// args: in a transaction, after which the client re-runs what reads
    /// `table` and runs the background ops (`HookedOp::on_refresh`) soon.
    /// `dispatch` refuses it.
    pub fn local_write(
        self,
        name: impl Into<String>,
        table: impl Into<String>,
        handler: impl Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync + 'static,
    ) -> Self {
        self.insert_op(name, Kind::LocalWrite(table.into()), handler)
    }

    /// Where parts record their TypeScript types as they register.
    #[cfg(feature = "ts")]
    pub fn ts_types(&mut self) -> &mut crate::ts::TsOps {
        &mut self.ts
    }

    pub fn has(&self, op: &str) -> bool {
        self.ops.contains_key(op)
    }

    /// Database setup for both sides (sync's clocks and triggers), run by
    /// [`Api::install`] and [`Api::install_client`] after the tables are
    /// migrated, in the same transaction. Every install runs it, so make it
    /// idempotent: `CREATE .. IF NOT EXISTS`.
    ///
    /// Hooks run in the order they were added, whichever side they're for,
    /// so a side's hook can build on a shared one added before it.
    pub fn on_install(self, f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static) -> Self {
        self.hook(Runs::Both, f)
    }

    /// [`Api::on_install`], on the server only: for what hangs off a
    /// [`server_table`] (which a client's cache doesn't have), or setup only
    /// the server needs (indexes for its queries, its own triggers).
    ///
    /// ```
    /// # use tandem_core::Api;
    /// # use rusqlite::Connection;
    /// let api = Api::new().on_install_server(|db| {
    ///     db.execute_batch("CREATE TABLE IF NOT EXISTS audit (at INTEGER NOT NULL, what TEXT NOT NULL)")?;
    ///     Ok(())
    /// });
    /// let (server, client) = (Connection::open_in_memory()?, Connection::open_in_memory()?);
    /// api.install(&server)?;
    /// api.install_client(&client)?;
    /// let has = |db: &Connection| -> rusqlite::Result<bool> {
    ///     db.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 'audit')", [], |r| r.get(0))
    /// };
    /// assert!(has(&server)? && !has(&client)?);
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub fn on_install_server(
        self,
        f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hook(Runs::Server, f)
    }

    /// [`Api::on_install`], in each client's cache only: for state only a
    /// client keeps (which on-demand rows it wants, drafts, UI state).
    pub fn on_install_client(
        self,
        f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hook(Runs::Client, f)
    }

    fn hook(
        mut self,
        runs: Runs,
        f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.installs.push((runs, Box::new(f)));
        self
    }

    /// Set up the server's database: create or migrate every registered
    /// table, then run every part's setup for the server ([`Api::on_install`]
    /// and [`Api::on_install_server`] hooks: sync's clocks and triggers), all
    /// in one transaction. Other connections never see half of it, such as
    /// a rebuilt table whose sync triggers aren't back yet, missing their
    /// writes. Not inside a transaction (see [`Migrate::migrate`]).
    pub fn install(&self, db: &Connection) -> Result<Migration> {
        self.install_on(db, true)
    }

    /// [`Api::install`] for a client's cache: only [`Side::Both`] tables, and
    /// the [`Api::on_install`] and [`Api::on_install_client`] hooks.
    /// [`Client::new`](crate::Client::new) runs it.
    pub fn install_client(&self, db: &Connection) -> Result<Migration> {
        self.install_on(db, false)
    }

    fn install_on(&self, db: &Connection, server: bool) -> Result<Migration> {
        let mut m = Migrate::new();
        for (t, side) in &self.tables {
            if server || *side == Side::Both {
                m.with_table(t.clone());
            }
        }
        let side = if server { Runs::Server } else { Runs::Client };
        Ok(m.migrate_with(db, |tx| {
            self.installs
                .iter()
                .filter(|(runs, _)| *runs == Runs::Both || *runs == side)
                .try_for_each(|(_, f)| f(tx))
        })?)
    }

    /// Every op's types plus an `Ops` map, as one TS module.
    #[cfg(feature = "ts")]
    pub fn ts(&self) -> String {
        self.ts.render()
    }

    /// Pure: no transport, no state beyond the db. Errors become `ServerMsg::Error`.
    pub fn dispatch(&self, cx: &Ctx, db: &Connection, msg: ClientMsg) -> ServerMsg {
        let id = msg.id;
        if let Ok((_, e)) = self.entry(&msg.op)
            && matches!(e.kind, Kind::Local { .. } | Kind::LocalWrite(_))
        {
            return ServerMsg::Error {
                id,
                message: format!("{:?} runs only against the client's cache", msg.op),
            };
        }
        match self.run(cx, db, &msg.op, msg.args) {
            Ok(output) => ServerMsg::Reply { id, output },
            Err(e) => ServerMsg::Error {
                id,
                message: e.to_string(),
            },
        }
    }

    pub(crate) fn run(&self, cx: &Ctx, db: &Connection, op: &str, args: Json) -> Result<Json> {
        (self.entry(op)?.1.handler)(cx, db, args)
    }

    /// HookedOp ops marked `on_refresh`, in name order.
    pub(crate) fn refresh_ops(&self) -> Vec<String> {
        let mut ops: Vec<_> = self
            .ops
            .iter()
            .filter(|(_, e)| matches!(e.kind, Kind::HookedOp { refresh: true, .. }))
            .map(|(name, _)| name.clone())
            .collect();
        ops.sort();
        ops
    }

    pub(crate) fn entry(&self, op: &str) -> Result<(String, &Entry)> {
        self.ops
            .get_key_value(op)
            .map(|(name, entry)| (name.clone(), entry))
            .ok_or_else(|| anyhow::anyhow!("unknown op {op:?}"))
    }

    /// The one registration primitive; the built-in parts all end here.
    pub(crate) fn insert_op(
        mut self,
        name: impl Into<String>,
        kind: Kind,
        handler: impl Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync + 'static,
    ) -> Self {
        let name = name.into();
        let prev = self.ops.insert(
            name.clone(),
            Entry {
                kind,
                handler: Box::new(handler),
            },
        );
        assert!(prev.is_none(), "op {name:?} registered twice");
        self
    }
}

/// Register table `T` on both sides: `install` creates and migrates it.
/// Parts register the tables they use (`sync::<T>`, `view::<C>`), so
/// this is for tables only your own SQL touches.
pub fn table<T: TableDef + 'static>() -> impl Part {
    |api: Api| api.table::<T>()
}

/// The name of [`sql`]'s op.
pub const SQL_OP: &str = "sql";

/// Any read-only SQL against the client's cache, from JS:
///
/// ```ts
/// const rows = await db.sql<{ title: string; n: number }>`
///   SELECT m.title, count(*) AS n FROM media m JOIN plays p ON p.media_id = m.id
///   WHERE m.kind = ${kind} GROUP BY m.id`;
/// using live = db.sql.live`SELECT title FROM media ORDER BY title`;
/// ```
///
/// A live one re-runs when any table it reads changes (joins, views and
/// subqueries included). Only a single read-only statement is accepted (see
/// [`SqlRead::new`]). The op is local-only: the server refuses it, and the
/// cache holds only rows sync lets this user see.
pub fn sql() -> impl Part {
    #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
    |mut api: Api| {
        #[cfg(feature = "ts")]
        {
            api.ts.sql = true;
        }
        #[derive(serde::Deserialize)]
        struct Args {
            sql: String,
            #[serde(default)]
            params: Vec<Json>,
        }
        let compile: Compile = Arc::new(|_, db, args| {
            let a: Args = serde_json::from_value(args)?;
            Ok(SqlRead::new(db, a.sql, a.params)?.into())
        });
        api.local(SQL_OP, compile, None)
    }
}

/// Register table `T` on the server only (sessions, an audit log).
pub fn server_table<T: TableDef + 'static>() -> impl Part {
    |mut api: Api| {
        api.register_table::<T>(Side::Server);
        api
    }
}
