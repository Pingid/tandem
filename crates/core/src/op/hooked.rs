//! Ops with client hooks: the building block for parts like sync.

use std::marker::PhantomData;

use crate::api::{Api, Apply, Kind, Part, Prepare};
use crate::op::Op;
use crate::rusqlite::Connection;
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// An op with a server handler and optional client hooks, for abstractions
/// built on the core (sync, ...) rather than app code. A [`Part`]:
/// `api.add(HookedOp::new(..).apply(..))`.
pub struct HookedOp<O: Op> {
    handler: Box<dyn Fn(&Ctx, &Connection, O) -> Result<O::Output> + Send + Sync>,
    refresh: bool,
    prepare: Option<Box<dyn Fn(&Ctx, &Connection, O) -> Result<O> + Send + Sync>>,
    apply: Option<Box<dyn Fn(&Ctx, &Connection, O::Output) -> Result<Vec<String>> + Send + Sync>>,
    _o: PhantomData<fn() -> O>,
}

impl<O: Op> HookedOp<O> {
    /// `handler` runs on the server, in a transaction.
    pub fn new(
        handler: impl Fn(&Ctx, &Connection, O) -> Result<O::Output> + Send + Sync + 'static,
    ) -> Self {
        Self {
            handler: Box::new(handler),
            refresh: false,
            prepare: None,
            apply: None,
            _o: PhantomData,
        }
    }

    /// Runs on the client before sending: rewrite the args from local state.
    pub fn prepare(
        mut self,
        f: impl Fn(&Ctx, &Connection, O) -> Result<O> + Send + Sync + 'static,
    ) -> Self {
        self.prepare = Some(Box::new(f));
        self
    }

    /// Runs on the client when the reply lands, in a transaction on the cache.
    /// Return the tables written: their subscriptions and watches re-run.
    pub fn apply(
        mut self,
        f: impl Fn(&Ctx, &Connection, O::Output) -> Result<Vec<String>> + Send + Sync + 'static,
    ) -> Self {
        self.apply = Some(Box::new(f));
        self
    }

    /// Also call this op (args `{}`, then `prepare`) from `Client::refresh`,
    /// which runs after every mutation, on reconnect, on focus.
    pub fn on_refresh(mut self) -> Self {
        self.refresh = true;
        self
    }
}

impl<O: Op + MaybeTs> Part for HookedOp<O>
where
    O::Output: MaybeTs,
{
    #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
    fn add_to(self, mut api: Api) -> Api {
        #[cfg(feature = "ts")]
        api.ts.call::<O, O::Output>(O::NAME, false);
        let HookedOp {
            handler,
            refresh,
            prepare,
            apply,
            ..
        } = self;
        let prepare = prepare.map(|f| -> Prepare {
            Box::new(move |cx, db, args| {
                Ok(serde_json::to_value(f(
                    cx,
                    db,
                    serde_json::from_value(args)?,
                )?)?)
            })
        });
        let apply = apply.map(|f| -> Apply {
            Box::new(move |cx, db, out| f(cx, db, serde_json::from_value(out)?))
        });
        api.insert_op(
            O::NAME,
            Kind::HookedOp {
                prepare,
                apply,
                refresh,
            },
            move |cx, db, args| {
                let tx = crate::sql::write_tx(db)?;
                let out = handler(cx, &tx, serde_json::from_value(args)?)?;
                tx.commit()?;
                Ok(serde_json::to_value(out)?)
            },
        )
    }
}
