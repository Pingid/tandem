//! The op registry: every op by name. The server dispatches messages through it;
//! the client uses it to subscribe/call by name (from JS) and to run queries
//! against its local cache. Built once, by the app's `api()`, for both sides.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rusqlite::Connection;
use tandem_schema::Table;

use crate::Ctx;
use crate::Result;
use crate::sql::{Filter, Plan};
use crate::wire::{ClientMsg, ServerMsg};

/// Something that registers ops: `api.add(engine.sync::<Media>())`.
/// Closures `FnOnce(Api) -> Api` are parts too.
pub trait Part {
    fn add_to(self, api: Api) -> Api;
}

impl<F: FnOnce(Api) -> Api> Part for F {
    fn add_to(self, api: Api) -> Api {
        self(api)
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

/// Args -> the view's table and filter, for the client's cache.
pub(crate) type Locate = fn(&Ctx, Json) -> Result<(Table, Filter)>;

/// Args -> the plan a local read runs, for running and watching it.
pub(crate) type Compile = Arc<dyn Fn(&Ctx, Json) -> Result<Plan> + Send + Sync>;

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
    installs: Vec<Install>,
    /// Tables a part keeps current itself (sync): the client never
    /// overwrites them from a view fetch, which could clobber local
    /// writes, and views over them read the cache without fetching.
    claimed: HashSet<String>,
    /// Parts record their TS types here as they register.
    #[cfg(feature = "ts")]
    pub(crate) ts: crate::ts::TsOps,
}

impl Api {
    pub fn new() -> Self {
        Self::default()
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
        let compile: Compile = Arc::new(compile);
        let run = compile.clone();
        self.insert_op(name, Kind::Local { compile, watch }, move |cx, db, args| {
            Ok(serde_json::to_value(run(cx, args)?.run(db)?)?)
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

    /// Server-side db setup (tables, triggers), run by [`Api::install`].
    pub fn on_install(
        mut self,
        f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.installs.push(Box::new(f));
        self
    }

    /// Run every part's setup (sync's tables and triggers), in one
    /// transaction: other connections never see half of it (say, a trigger
    /// dropped and not yet recreated, missing their writes). After the app's
    /// own migrations.
    pub fn install(&self, db: &Connection) -> Result<()> {
        let tx = crate::sql::write_tx(db)?;
        self.installs.iter().try_for_each(|f| f(&tx))?;
        tx.commit()?;
        Ok(())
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
