use rusqlite::Connection;

use crate::api::{Api, Kind, Part};
use crate::op::Op;
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// Read-only. Same body on server and client: it's just SQL against tables
/// that exist on both sides (synced, or cached by views).
pub trait Query: Op {
    fn run(&self, cx: &Ctx, db: &Connection) -> Result<Self::Output>;
}

/// Register `Q`: `api.add(query::<Movies>())`.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
pub fn query<Q: Query + MaybeTs>() -> impl Part
where
    Q::Output: MaybeTs,
{
    |mut api: Api| {
        #[cfg(feature = "ts")]
        api.ts.call::<Q, Q::Output>(Q::NAME, false);
        api.insert_op(Q::NAME, Kind::Query, |cx, db, args| {
            let q: Q = serde_json::from_value(args)?;
            Ok(serde_json::to_value(q.run(cx, db)?)?)
        })
    }
}
