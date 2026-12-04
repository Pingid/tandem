use rusqlite::Transaction;

use crate::api::{Api, Kind, Part};
use crate::op::Op;
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// Server-authoritative write, run in a transaction.
pub trait Mutation: Op {
    fn apply(&self, cx: &Ctx, tx: &Transaction) -> Result<Self::Output>;
    // TODO: fn predict(&self, cx, overlay) for optimistic local writes.
}

/// Register `M`: `api.add(mutation::<AddMedia>())`.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
pub fn mutation<M: Mutation + MaybeTs>() -> impl Part
where
    M::Output: MaybeTs,
{
    |mut api: Api| {
        #[cfg(feature = "ts")]
        api.ts.call::<M, M::Output>(M::NAME, true);
        api.insert_op(M::NAME, Kind::Mutation, |cx, db, args| {
            let m: M = serde_json::from_value(args)?;
            let tx = crate::sql::write_tx(db)?;
            let out = m.apply(cx, &tx)?;
            tx.commit()?;
            // TODO: also return the rows/tables touched so clients refresh less.
            Ok(serde_json::to_value(out)?)
        })
    }
}
