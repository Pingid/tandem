//! Ops with client hooks: the building block for bundles like sync.

use std::marker::PhantomData;

use crate::op::Op;
use crate::router::{Apply, Bundle, Kind, Prepare, Router};
use crate::rusqlite::Connection;
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// An op with a server handler and optional client hooks, for abstractions
/// built on the core (sync, ...) rather than app code. A [`Bundle`]:
/// `router.bundle(Custom::new(..).apply(..))`.
pub struct Custom<O: Op> {
    handler: Box<dyn Fn(&Ctx, &Connection, O) -> Result<O::Output> + Send + Sync>,
    refetch: bool,
    prepare: Option<Box<dyn Fn(&Ctx, &Connection, O) -> Result<O> + Send + Sync>>,
    apply: Option<Box<dyn Fn(&Ctx, &Connection, O::Output) -> Result<Vec<String>> + Send + Sync>>,
    _o: PhantomData<fn() -> O>,
}

impl<O: Op> Custom<O> {
    /// `handler` runs on the server, in a transaction.
    pub fn new(
        handler: impl Fn(&Ctx, &Connection, O) -> Result<O::Output> + Send + Sync + 'static,
    ) -> Self {
        Self {
            handler: Box::new(handler),
            refetch: false,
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

    /// Also call this op (args `{}`, then `prepare`) from `Client::refetch_all`,
    /// which runs after every mutation, on reconnect, on focus.
    pub fn on_refetch(mut self) -> Self {
        self.refetch = true;
        self
    }
}

impl<O: Op + MaybeTs> Bundle for Custom<O>
where
    O::Output: MaybeTs,
{
    #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
    fn register(self, mut router: Router) -> Router {
        #[cfg(feature = "ts")]
        router.ts.call::<O, O::Output>(O::NAME, false);
        let Custom {
            handler,
            refetch,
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
        router.add(
            O::NAME,
            Kind::Custom {
                prepare,
                apply,
                refetch,
            },
            move |cx, db, args| {
                let tx = db.unchecked_transaction()?;
                let out = handler(cx, &tx, serde_json::from_value(args)?)?;
                tx.commit()?;
                Ok(serde_json::to_value(out)?)
            },
        )
    }
}
