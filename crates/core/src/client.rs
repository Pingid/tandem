//! Client side, sans-IO: a synchronous state machine. The app subscribes and
//! reads snapshots; the transport feeds `receive` and drains `poll_outgoing`;
//! the UI drains `poll_event`. No async, no runtime, no transport in here.
//!
//! TODO: dedup identical subscriptions (same NAME + args) with a refcount.
//! TODO: an optional async adapter (`Map<ReqId, resolve>`) for awaiting calls.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::marker::PhantomData;

use rusqlite::Connection;
use tandem_schema::TableDef;

use crate::api::{Api, Kind};
use crate::op::{Mutation, Op, Query, View};
use crate::sql::{self, Plan, RawRow, Read};
use crate::wire::{ClientMsg, ReqId, ServerMsg};
use crate::{Ctx, Result};

pub type SubId = u64;

/// What the UI is told. Carries ids only: read the data with `get` / `take`.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A subscription's rows changed; `get` returns the new snapshot.
    Changed(SubId),
    /// A call or mutation finished; `take` returns its result.
    Done(ReqId),
    /// The server refused a subscription's fetch. The cached rows still stand.
    Error { sub: SubId, message: String },
    /// A call nobody awaits failed: an `on_refresh` op (a background sync pull).
    Failed { op: String, message: String },
}

/// Typed handle to a subscription.
pub struct Sub<C> {
    pub id: SubId,
    _c: PhantomData<fn() -> C>,
}

/// Typed handle to an in-flight call or mutation.
pub struct Req<O> {
    pub id: ReqId,
    _o: PhantomData<fn() -> O>,
}

type Decode = fn(Vec<RawRow>) -> Result<Box<dyn Any>>;

struct SubState {
    op: String,
    args: serde_json::Value,
    /// What it reads: a view's table and filter, a table query, or SQL.
    read: Read,
    /// Last rows seen, for change detection.
    raw: Vec<RawRow>,
    /// The same rows as `Vec<C::Row>`, so `get` can hand out a stable `&[Row]`.
    snapshot: Box<dyn Any>,
    decode: Decode,
    /// False for `watch`: local only, never fetched.
    remote: bool,
    /// A local read with [`Watch`](crate::api::Watch) hooks: close them on unsubscribe.
    hooked: bool,
}

enum Pending {
    Sub(SubId),
    Call,
    Mutation,
    /// A [`HookedOp`](crate::op::HookedOp) op: its reply goes through the op's `apply` first.
    /// `quiet` ones (from `refresh`) leave no result to `take`.
    HookedOp {
        op: String,
        quiet: bool,
    },
}

pub struct Client {
    pub cx: Ctx,
    /// The local cache.
    pub db: Connection,
    /// The same registry the server uses: for by-name calls and local queries.
    ops: Api,
    next_id: u64,
    subs: BTreeMap<SubId, SubState>,
    inflight: HashMap<ReqId, Pending>,
    done: HashMap<ReqId, std::result::Result<serde_json::Value, String>>,
    outbox: VecDeque<ClientMsg>,
    events: VecDeque<Event>,
    /// Background ops were wanted while one was in flight: run them again after it.
    refresh_again: bool,
}

impl Client {
    /// Sets up the cache first ([`Api::install_client`]): the app's tables
    /// for this side, created or migrated, and sync's clocks and triggers.
    pub fn new(cx: Ctx, db: Connection, ops: Api) -> Result<Self> {
        ops.install_client(&db)?;
        Ok(Self {
            cx,
            db,
            ops,
            next_id: 0,
            subs: Default::default(),
            inflight: Default::default(),
            done: Default::default(),
            outbox: Default::default(),
            events: Default::default(),
            refresh_again: false,
        })
    }

    // ---- app -> client --------------------------------------------------------

    /// Start watching a view. `get` works immediately (cached rows, maybe
    /// empty); a fetch is queued and `Changed` fires if the server differs.
    pub fn subscribe<C: View>(&mut self, c: &C) -> Result<Sub<C>> {
        let decode: Decode = |raw| Ok(Box::new(sql::rows_as::<C::Row>(raw)?) as Box<dyn Any>);
        let args = serde_json::to_value(c)?;
        let id = self.add_sub(
            C::NAME,
            args,
            Plan::all(C::Row::table_def(), c.filter(&self.cx)?).into(),
            decode,
            true,
        )?;
        Ok(Sub {
            id,
            _c: PhantomData,
        })
    }

    /// Like `subscribe`, but never asks the server: for tables something else
    /// fills (sync). `Changed` fires whenever a reply writes to the table.
    pub fn watch<C: View>(&mut self, c: &C) -> Result<Sub<C>> {
        let decode: Decode = |raw| Ok(Box::new(sql::rows_as::<C::Row>(raw)?) as Box<dyn Any>);
        let args = serde_json::to_value(c)?;
        let id = self.add_sub(
            C::NAME,
            args,
            Plan::all(C::Row::table_def(), c.filter(&self.cx)?).into(),
            decode,
            false,
        )?;
        Ok(Sub {
            id,
            _c: PhantomData,
        })
    }

    /// Replies still in flight for it are ignored when they arrive.
    pub fn unsubscribe<C>(&mut self, h: Sub<C>) {
        self.unsubscribe_raw(h.id);
    }

    /// Current snapshot. Same slice until the next `Changed(h.id)`.
    pub fn get<C: View>(&self, h: &Sub<C>) -> &[C::Row] {
        self.subs
            .get(&h.id)
            .and_then(|s| s.snapshot.downcast_ref::<Vec<C::Row>>())
            .map_or(&[], Vec::as_slice)
    }

    /// Run a query against the local cache, right now.
    pub fn query_local<Q: Query>(&self, q: &Q) -> Result<Q::Output> {
        q.run(&self.cx, &self.db)
    }

    /// Run a registered op on the server. Result arrives as `Done(id)`; read it
    /// with `take`. Mutations refresh everything when they land (see `refresh`);
    /// custom ops write their reply into the cache first.
    /// TODO: refresh only subscriptions on tables the mutation touched,
    /// or have the reply carry the changed rows directly.
    pub fn call<O: Op>(&mut self, op: &O) -> Result<Req<O>> {
        let id = self.call_raw(O::NAME, serde_json::to_value(op)?)?;
        Ok(Req {
            id,
            _o: PhantomData,
        })
    }

    /// `call`, for mutations (reads better at the call site).
    pub fn mutate<M: Mutation>(&mut self, m: &M) -> Result<Req<M>> {
        self.call(m)
    }

    /// The result of a finished call, once.
    pub fn take<O: Op>(&mut self, req: &Req<O>) -> Option<Result<O::Output>> {
        Some(match self.done.remove(&req.id)? {
            Ok(v) => serde_json::from_value(v).map_err(Into::into),
            Err(message) => Err(anyhow::anyhow!(message)),
        })
    }

    // ---- the same, by name (for JS) ---------------------------------------------

    /// `subscribe`, for a view registered in `ops`. A local op (a table
    /// query) has nothing to fetch, so it's watched instead.
    pub fn subscribe_raw(&mut self, op: &str, args: serde_json::Value) -> Result<SubId> {
        self.sub_raw(op, args, true)
    }

    /// `watch`, for a view or a local read registered in `ops`
    /// (a table query, an on-demand row): re-run whenever a reply or a local
    /// write changes its table.
    pub fn watch_raw(&mut self, op: &str, args: serde_json::Value) -> Result<SubId> {
        self.sub_raw(op, args, false)
    }

    fn sub_raw(&mut self, op: &str, args: serde_json::Value, fetch: bool) -> Result<SubId> {
        let (name, entry) = self.ops.entry(op)?;
        let (read, remote, hooked) = match &entry.kind {
            Kind::View(locate) => {
                let (table, filter) = locate(&self.cx, args.clone())?;
                (Plan::all(table, filter).into(), fetch, false)
            }
            Kind::Local { compile, watch } => (
                compile(&self.cx, &mut self.db, args.clone())?,
                false,
                watch.is_some(),
            ),
            _ => anyhow::bail!("{op:?} is not a view or a local read"),
        };
        let decode: Decode = |raw| Ok(Box::new(raw) as Box<dyn Any>);
        let id = self.add_sub(name, args.clone(), read, decode, remote)?;
        // Tell the part what's watched (cached rows show at once), and
        // fetch soon if it asks.
        if hooked {
            let wants = match &self.ops.entry(op)?.1.kind {
                Kind::Local { watch: Some(w), .. } => (w.open)(&self.cx, &self.db, &args),
                _ => Ok(false),
            };
            let wants = match wants {
                Ok(wants) => wants,
                Err(e) => {
                    self.subs.remove(&id);
                    return Err(e);
                }
            };
            if let Some(s) = self.subs.get_mut(&id) {
                s.hooked = true;
            }
            if wants {
                self.refresh_soon()?;
            }
        }
        Ok(id)
    }

    pub fn unsubscribe_raw(&mut self, sub: SubId) {
        let Some(s) = self.subs.remove(&sub) else {
            return;
        };
        if s.hooked
            && let Ok((_, entry)) = self.ops.entry(&s.op)
            && let Kind::Local { watch: Some(w), .. } = &entry.kind
        {
            // Best effort: a failure only means the part cleans up later.
            let _ = (w.close)(&self.cx, &self.db, &s.args);
        }
    }

    /// Current rows as JSON objects, for any subscription.
    pub fn get_raw(&self, sub: SubId) -> &[RawRow] {
        self.subs.get(&sub).map_or(&[], |s| s.raw.as_slice())
    }

    /// `call`, by name.
    pub fn call_raw(&mut self, op: &str, args: serde_json::Value) -> Result<ReqId> {
        self.call_as(op, args, false)
    }

    pub fn take_raw(
        &mut self,
        req: ReqId,
    ) -> Option<std::result::Result<serde_json::Value, String>> {
        self.done.remove(&req)
    }

    /// Run a registered query (or view) against the local cache.
    pub fn query_local_raw(
        &mut self,
        op: &str,
        args: serde_json::Value,
    ) -> Result<serde_json::Value> {
        match &self.ops.entry(op)?.1.kind {
            Kind::Query | Kind::View(_) => self.ops.run(&self.cx, &self.db, op, args),
            Kind::Local { compile, .. } => {
                let read = compile(&self.cx, &mut self.db, args)?;
                Ok(serde_json::to_value(read.run(&self.db)?)?)
            }
            _ => anyhow::bail!("{op:?} only runs on the server"),
        }
    }

    /// Re-request every subscription, and call every `HookedOp::on_refresh` op
    /// (sync pulls): after a reconnect, on window focus, after a mutation.
    pub fn refresh(&mut self) -> Result<()> {
        let subs: Vec<_> = self
            .subs
            .iter()
            .filter(|(_, s)| s.remote)
            .map(|(id, s)| (*id, s.op.clone(), s.args.clone()))
            .collect();
        for (id, op, args) in subs {
            self.send(Pending::Sub(id), &op, args);
        }
        for op in self.ops.refresh_ops() {
            self.call_as(&op, serde_json::json!({}), true)?;
        }
        Ok(())
    }

    // ---- transport <-> client -------------------------------------------------

    pub fn poll_outgoing(&mut self) -> Option<ClientMsg> {
        self.outbox.pop_front()
    }

    pub fn receive(&mut self, msg: ServerMsg) -> Result<()> {
        let (id, result) = match msg {
            ServerMsg::Reply { id, output } => (id, Ok(output)),
            ServerMsg::Error { id, message } => (id, Err(message)),
            ServerMsg::Changed => return self.refresh_soon(),
        };
        let Some(pending) = self.inflight.remove(&id) else {
            return Ok(()); // unknown or stale
        };

        match pending {
            Pending::Sub(sub) => {
                let Some(s) = self.subs.get(&sub) else {
                    return Ok(()); // unsubscribed while in flight
                };
                match result {
                    Err(message) => self.events.push_back(Event::Error { sub, message }),
                    Ok(output) => {
                        let rows: Vec<RawRow> = serde_json::from_value(output)?;
                        // Only views fetch: they read one table.
                        let plan = s.read.plan().expect("a fetched subscription is a view");
                        // A claimed table is its part's (sync): a fetch's rows
                        // could be older than local writes, and its deletes untracked.
                        if !self.ops.is_claimed(&plan.table.name) {
                            sql::reconcile(&self.db, &plan.table, &plan.filter, &rows)?;
                        }
                        let table = plan.table.name.clone();
                        self.refresh_local(&table)?;
                    }
                }
            }
            Pending::Call => {
                self.done.insert(id, result);
                self.events.push_back(Event::Done(id));
            }
            Pending::Mutation => {
                self.done.insert(id, result);
                self.events.push_back(Event::Done(id));
                self.refresh()?;
            }
            Pending::HookedOp { op, quiet } => {
                let result = match result {
                    Ok(output) => match self.apply(&op, output.clone()) {
                        Ok(()) => Ok(output),
                        Err(e) => Err(e.to_string()),
                    },
                    err => err,
                };
                if !quiet {
                    self.done.insert(id, result);
                    self.events.push_back(Event::Done(id));
                } else if let Err(message) = result {
                    self.events.push_back(Event::Failed {
                        op: op.clone(),
                        message,
                    });
                }
                if std::mem::take(&mut self.refresh_again) {
                    self.refresh_soon()?;
                }
            }
        }
        Ok(())
    }

    // ---- client -> UI -----------------------------------------------------------

    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    // ---- internals ------------------------------------------------------------

    fn add_sub(
        &mut self,
        op: impl Into<String>,
        args: serde_json::Value,
        read: Read,
        decode: Decode,
        remote: bool,
    ) -> Result<SubId> {
        // Views over a claimed table read the cache: its part keeps it current.
        let remote = remote
            && read
                .plan()
                .is_some_and(|p| !self.ops.is_claimed(&p.table.name));
        let op = op.into();
        let id = self.next();
        let raw = read.run(&self.db)?;
        let snapshot = decode(raw.clone())?;
        self.subs.insert(
            id,
            SubState {
                op: op.clone(),
                args: args.clone(),
                read,
                raw,
                snapshot,
                decode,
                remote,
                hooked: false,
            },
        );
        if remote {
            self.send(Pending::Sub(id), &op, args);
        }
        Ok(id)
    }

    /// Send `op`, handled per how it was registered.
    fn call_as(&mut self, op: &str, args: serde_json::Value, quiet: bool) -> Result<ReqId> {
        let (name, entry) = self.ops.entry(op)?;
        if let Kind::LocalWrite(table) = &entry.kind {
            let table = table.clone();
            return self.write_local(&name, args, &table);
        }
        let (pending, args) = match &entry.kind {
            Kind::Mutation => (Pending::Mutation, args),
            Kind::HookedOp { prepare, .. } => {
                let args = match prepare {
                    Some(prepare) => prepare(&self.cx, &self.db, args)?,
                    None => args,
                };
                (
                    Pending::HookedOp {
                        op: name.clone(),
                        quiet,
                    },
                    args,
                )
            }
            _ => (Pending::Call, args),
        };
        Ok(self.send(pending, &name, args))
    }

    /// A local write (`"<table>.write"`): run it on the cache now, finish the
    /// call at once, and run the background ops (sync) soon. A write that
    /// fails (bad column, `validate`) fails the call and changes nothing.
    fn write_local(&mut self, op: &str, args: serde_json::Value, table: &str) -> Result<ReqId> {
        let tx = self.db.unchecked_transaction()?;
        let out = self.ops.run(&self.cx, &tx, op, args)?;
        tx.commit()?;
        let id = self.next();
        self.done.insert(id, Ok(out));
        self.events.push_back(Event::Done(id));
        self.refresh_local(table)?;
        self.refresh_soon()?;
        Ok(id)
    }

    /// Send the `on_refresh` ops (sync) now, or right after the one in flight.
    fn refresh_soon(&mut self) -> Result<()> {
        for op in self.ops.refresh_ops() {
            let busy = self
                .inflight
                .values()
                .any(|p| matches!(p, Pending::HookedOp { op: o, .. } if *o == op));
            if busy {
                self.refresh_again = true;
            } else {
                self.call_as(&op, serde_json::json!({}), true)?;
            }
        }
        Ok(())
    }

    /// Run a custom op's `apply` in a transaction, then re-run what it touched.
    fn apply(&mut self, op: &str, output: serde_json::Value) -> Result<()> {
        let Kind::HookedOp {
            apply: Some(apply), ..
        } = &self.ops.entry(op)?.1.kind
        else {
            return Ok(());
        };
        let tx = self.db.unchecked_transaction()?;
        let touched = apply(&self.cx, &tx, output)?;
        tx.commit()?;
        for table in touched {
            self.refresh_local(&table)?;
        }
        Ok(())
    }

    /// Re-run every subscription on `table` against the cache; notify the changed ones.
    /// This is what makes one fetch update every view of the same rows.
    fn refresh_local(&mut self, table: &str) -> Result<()> {
        for (id, s) in self.subs.iter_mut().filter(|(_, s)| s.read.reads(table)) {
            let raw = s.read.run(&self.db)?;
            if raw != s.raw {
                s.snapshot = (s.decode)(raw.clone())?;
                s.raw = raw;
                self.events.push_back(Event::Changed(*id));
            }
        }
        Ok(())
    }

    fn send(&mut self, pending: Pending, op: &str, args: serde_json::Value) -> ReqId {
        let id = self.next();
        self.inflight.insert(id, pending);
        self.outbox.push_back(ClientMsg {
            id,
            op: op.into(),
            args,
        });
        id
    }

    fn next(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}
