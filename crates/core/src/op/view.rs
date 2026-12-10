//! Views: a table + a filter. Read from the local cache, revalidated
//! against the server, and reconciled by full refresh + diff.
//!
//! TODO: incremental revalidation (`since` cursor per view, server returns
//! changed rows that match + pks of rows that left the set or were deleted).
//! TODO: eviction via a `_views(key, fetched_at)` table.

use serde::{Serialize, de::DeserializeOwned};
use tandem_schema::TableDef;

use crate::api::{Api, Kind, Locate, Part, Side};
use crate::op::Op;
use crate::sql::{Filter, select};
use crate::ts::MaybeTs;
use crate::{Ctx, Result};

/// The set of `Row`s matching `filter`. Same predicate on server and client.
/// An op like any other: `client.call(&MyMovies {})` is a one-shot fetch.
pub trait View: Op<Output = Vec<Self::Row>> {
    type Row: TableDef + Serialize + DeserializeOwned + 'static;

    /// Built from `cx`, so on the server it's scoped to whoever authenticated.
    /// Fails (with `cx.require`) when what it scopes by is missing.
    fn filter(&self, cx: &Ctx) -> Result<Filter>;
}

/// Register `C`: `api.add(view::<MyMovies>())`. The server returns
/// every row matching the filter, built from the *authenticated* ctx.
#[cfg_attr(not(feature = "ts"), allow(unused_mut))]
///
/// The row needs no `TS` derive: its TS type comes from its table definition.
pub fn view<C: View + MaybeTs>() -> impl Part {
    |mut api: Api| {
        // The server reads it, the client caches it.
        api.register_table::<C::Row>(Side::Both);
        #[cfg(feature = "ts")]
        api.ts.view::<C>(C::NAME, &C::Row::table_def());

        let locate: Locate = |cx, args| {
            let c: C = serde_json::from_value(args)?;
            Ok((C::Row::table_def(), c.filter(cx)?))
        };

        api.insert_op(C::NAME, Kind::View(locate), |cx, db, args| {
            let c: C = serde_json::from_value(args)?;
            let rows = select(db, &C::Row::table_def(), &c.filter(cx)?)?;
            Ok(serde_json::to_value(rows)?)
        })
    }
}
