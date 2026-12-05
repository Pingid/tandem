//! The op registry: every op by name. The server dispatches messages through it;
//! the client uses it to subscribe/call by name (from JS) and to run queries
//! against its local cache. Built once, by the app's `ops()`, for both sides.

use std::collections::HashMap;

use rusqlite::Connection;
use tandem_schema::Table;

use crate::Ctx;
use crate::Result;
use crate::sql::{Filter, Plan};
use crate::wire::{ClientMsg, ServerMsg};

/// Something that registers ops: `router.bundle(engine.sync::<Media>())`.
/// Closures `FnOnce(Router) -> Router` are bundles too.
pub trait Bundle {
    fn register(self, router: Router) -> Router;
}

impl<F: FnOnce(Router) -> Router> Bundle for F {
    fn register(self, router: Router) -> Router {
        self(router)
    }
}

pub(crate) enum Kind {
    Query,
    Mutation,
    Collection(Locate),
    /// Runs only against the client's cache, from untrusted args: a table
    /// query. `dispatch` refuses it; the client can also watch it.
    Local(Compile),
    /// A write to the client's cache from untrusted args (a table write);
    /// the table it writes. `dispatch` refuses it; the client runs it in place.
    LocalWrite(String),
    /// One on-demand row from the client's cache (`"<table>.get"`): the table,
    /// and args -> its plan and key. Watching it tells sync to fetch the row
    /// and keep it current; `dispatch` refuses it.
    Interest(String, Interest),
    Custom {
        prepare: Option<Prepare>,
        apply: Option<Apply>,
        /// Also called by `Client::refetch_all`.
        refetch: bool,
    },
}

pub(crate) struct Entry {
    pub kind: Kind,
    pub handler: Handler,
}

type Json = serde_json::Value;

type Handler = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync>;

type Install = Box<dyn Fn(&Connection) -> Result<()> + Send + Sync>;

/// Args -> the collection's table and filter, for the client's cache.
pub(crate) type Locate = fn(&Ctx, Json) -> Result<(Table, Filter)>;

/// Args -> the plan a local op reads with, for watching it.
pub(crate) type Compile = fn(&Ctx, Json) -> Result<Plan>;

/// Args -> the plan for one on-demand row, and its key.
pub(crate) type Interest = fn(&Ctx, Json) -> Result<(Plan, Vec<Json>)>;

/// Client side: fill in args from the local db before sending (a cursor, say).
pub(crate) type Prepare = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Json> + Send + Sync>;
/// Client side: write a reply into the local db; returns the tables it touched.
pub(crate) type Apply = Box<dyn Fn(&Ctx, &Connection, Json) -> Result<Vec<String>> + Send + Sync>;

/// Every op by name. Built from bundles: everything in [`op`](crate::op)
/// (`query::<Q>()`, `mutation::<M>()`, `collection::<C>()`, `Custom`), or
/// anything else that implements [`Bundle`].
#[derive(Default)]
pub struct Router {
    ops: HashMap<String, Entry>,
    installs: Vec<Install>,
    /// Tables a sync engine owns: the client never overwrites them from a
    /// collection fetch (sync merges them; a fetch would clobber local writes).
    synced: std::collections::HashSet<String>,
    /// Bundles record their TS types here as they register.
    #[cfg(feature = "ts")]
    pub(crate) ts: crate::ts::TsOps,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register everything a [`Bundle`] provides.
    pub fn bundle(self, b: impl Bundle) -> Self {
        b.register(self)
    }

    /// Whether a sync engine owns `table` (see `SyncEngine::sync`).
    pub fn is_synced(&self, table: &str) -> bool {
        self.synced.contains(table)
    }

    pub(crate) fn mark_synced(&mut self, table: &str) {
        self.synced.insert(table.to_string());
    }

    pub fn has(&self, op: &str) -> bool {
        self.ops.contains_key(op)
    }

    /// Server-side db setup (tables, triggers), run by [`Router::install`].
    pub fn on_install(
        mut self,
        f: impl Fn(&Connection) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.installs.push(Box::new(f));
        self
    }

    /// Run every bundle's setup (sync's tables and triggers), in one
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
            && matches!(
                e.kind,
                Kind::Local(_) | Kind::LocalWrite(_) | Kind::Interest(..)
            )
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

    /// Custom ops marked `on_refetch`, in name order.
    pub(crate) fn refetch_ops(&self) -> Vec<String> {
        let mut ops: Vec<_> = self
            .ops
            .iter()
            .filter(|(_, e)| matches!(e.kind, Kind::Custom { refetch: true, .. }))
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

    /// The one registration primitive; the built-in bundles all end here.
    pub(crate) fn add(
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
