//! Typed queries over a synced table, run against the client's cache. A synced
//! table holds every row the user may see, so a query never needs the server,
//! and a live one re-runs whenever a pull writes to the table.
//!
//! ```ignore
//! Router::new()
//!     .bundle(engine.sync::<Media>())
//!     .bundle(engine.queries::<Media>()) // the local-only op "media.query"
//! ```
//!
//! From JS: `store.query("media", { where: { kind: 0 }, orderBy: { title: "asc" } })`
//! once, or `store.live(...)` for a subscription. The query format is
//! [`TableQuery`].
//!
//! Writes: [`SyncEngine::writes`].

use crate::router::{Compile, Kind};
use crate::{Bundle, Router, TableQuery};

use tandem_schema::TableDef;

use super::SyncEngine;

/// The name of `table`'s query op: `"<table>.query"`.
pub fn query_op(table: &str) -> String {
    format!("{table}.query")
}

impl SyncEngine {
    /// A bundle with `T`'s table query: the op `"<table>.query"`, which takes a
    /// [`TableQuery`] and returns the matching rows. It runs only against the
    /// client's cache (`dispatch` refuses it), so it can't reach rows outside
    /// the user's scope (or, for an on-demand table, beyond the rows it holds).
    /// Bundle `self.sync::<T>()` or `self.on_demand::<T>()` first.
    pub fn queries<T: TableDef + 'static>(&self) -> impl Bundle + use<T> {
        let engine = self.clone();
        #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
        move |mut router: Router| {
            let table = T::table_def();
            engine.assert_synced(&table.name, "queries");

            #[cfg(feature = "ts")]
            router
                .ts
                .table_query(&table, engine.table(&table.name).expect("synced").scope_col);

            let compile: Compile = |_, args| TableQuery::plan(T::table_def(), args);
            router.add(
                query_op(&table.name),
                Kind::Local(compile),
                |_, db, args| {
                    let rows = TableQuery::plan(T::table_def(), args)?.run(db)?;
                    Ok(serde_json::to_value(rows)?)
                },
            )
        }
    }
}
