use rusqlite::Transaction;

use crate::op::Op;
use crate::router::{Bundle, Kind, Router};
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// Server-authoritative write, run in a transaction.
pub trait Mutation: Op {
    fn apply(&self, cx: &Ctx, tx: &Transaction) -> Result<Self::Output>;
    // TODO: fn predict(&self, cx, overlay) for optimistic local writes.
}

/// Register `M`: `router.bundle(mutation::<AddMedia>())`.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
pub fn mutation<M: Mutation + MaybeTs>() -> impl Bundle
where
    M::Output: MaybeTs,
{
    |mut router: Router| {
        #[cfg(feature = "ts")]
        router.ts.call::<M, M::Output>(M::NAME, true);
        router.add(M::NAME, Kind::Mutation, |cx, db, args| {
            let m: M = serde_json::from_value(args)?;
            let tx = db.unchecked_transaction()?;
            let out = m.apply(cx, &tx)?;
            tx.commit()?;
            // TODO: also return the rows/tables touched so clients refetch less.
            Ok(serde_json::to_value(out)?)
        })
    }
}
