//! Typed queries over a synced table, run against the client's cache. A synced
//! table holds every row the user may see, so a query never needs the server,
//! and a live one re-runs whenever a pull writes to the table.
//!
//! ```ignore
//! Api::new()
//!     .add(sync::<Media>(&engine))
//!     .add(queries::<Media>(&engine)) // the local-only op "media.query"
//! ```
//!
//! From JS: `store.query("media", { where: { kind: 0 }, orderBy: { title: "asc" } })`
//! once, or `store.live(...)` for a subscription. The query format is
//! [`TableQuery`].
//!
//! Writes: [`SyncEngine::writes`].

use tandem_core::{Api, Part, TableQuery};

use tandem_schema::TableDef;

use super::SyncEngine;

/// The name of `table`'s query op: `"<table>.query"`.
pub fn query_op(table: &str) -> String {
    format!("{table}.query")
}

pub fn queries<T: TableDef + 'static>(engine: &SyncEngine) -> impl Part + use<T> {
    let engine = engine.clone();
    #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
    move |mut api: Api| {
        let table = T::table_def();
        engine.assert_synced(&table.name, "queries");

        #[cfg(feature = "ts")]
        api.ts_types()
            .table_query(&table, engine.table(&table.name).expect("synced").scope_col);

        api.local_read(
            query_op(&table.name),
            |_, args| TableQuery::plan(T::table_def(), args),
            None,
        )
    }
}
