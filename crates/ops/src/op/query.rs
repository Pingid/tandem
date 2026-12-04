use rusqlite::Connection;

use crate::op::Op;
use crate::router::{Bundle, Kind, Router};
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// Read-only. Same body on server and client: it's just SQL against tables
/// that exist on both sides (synced, or cached by collections).
pub trait Query: Op {
    fn run(&self, cx: &Ctx, db: &Connection) -> Result<Self::Output>;
}

/// Register `Q`: `router.bundle(query::<Movies>())`.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
pub fn query<Q: Query + MaybeTs>() -> impl Bundle
where
    Q::Output: MaybeTs,
{
    |mut router: Router| {
        #[cfg(feature = "ts")]
        router.ts.call::<Q, Q::Output>(Q::NAME, false);
        router.add(Q::NAME, Kind::Query, |cx, db, args| {
            let q: Q = serde_json::from_value(args)?;
            Ok(serde_json::to_value(q.run(cx, db)?)?)
        })
    }
}
