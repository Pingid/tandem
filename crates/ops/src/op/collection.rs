//! Collections: a table + a filter. Read from the local cache, revalidated
//! against the server, and reconciled by full refetch + diff.
//!
//! TODO: incremental revalidation (`since` cursor per collection, server returns
//! changed rows that match + pks of rows that left the set or were deleted).
//! TODO: eviction via a `_collections(key, fetched_at)` table.

use serde::{Serialize, de::DeserializeOwned};
use tandem_schema::TableDef;

use crate::op::Op;
use crate::router::{Bundle, Kind, Locate, Router};
use crate::sql::{Filter, select};
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// The set of `Row`s matching `filter`. Same predicate on server and client.
/// An op like any other: `client.call(&MyMovies {})` is a one-shot fetch.
pub trait Collection: Op<Output = Vec<Self::Row>> {
    type Row: TableDef + Serialize + DeserializeOwned + 'static;

    /// Built from `cx`, so on the server it's scoped to whoever authenticated.
    /// Fails (with `cx.require`) when what it scopes by is missing.
    fn filter(&self, cx: &Ctx) -> Result<Filter>;
}

/// Register `C`: `router.bundle(collection::<MyMovies>())`. The server returns
/// every row matching the filter, built from the *authenticated* ctx.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
pub fn collection<C: Collection + MaybeTs>() -> impl Bundle
where
    C::Row: MaybeTs,
{
    |mut router: Router| {
        #[cfg(feature = "ts")]
        router.ts.collection::<C, C::Row>(C::NAME);

        let locate: Locate = |cx, args| {
            let c: C = serde_json::from_value(args)?;
            Ok((C::Row::table_def(), c.filter(cx)?))
        };

        router.add(C::NAME, Kind::Collection(locate), |cx, db, args| {
            let c: C = serde_json::from_value(args)?;
            let rows = select(db, &C::Row::table_def(), &c.filter(cx)?)?;
            Ok(serde_json::to_value(rows)?)
        })
    }
}
