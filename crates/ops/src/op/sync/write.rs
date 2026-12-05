//! Typed writes to a synced table from JS: `store.insert("media", row)` and
//! friends. They run on the client's own SQLite, so they show at once
//! everywhere the table is read; the triggers record them and the client
//! syncs right after.
//!
//! ```ignore
//! Router::new()
//!     .bundle(engine.sync::<Media>())
//!     .bundle(engine.writes::<Media>()) // the local-only op "media.write"
//! ```

use crate::router::Kind;
use crate::table_write::Scope;
use crate::{Bundle, Router, TableWrite};

use tandem_schema::TableDef;

use super::{SyncEngine, interest};

/// The name of `table`'s write op: `"<table>.write"`.
pub fn write_op(table: &str) -> String {
    format!("{table}.write")
}

impl SyncEngine {
    /// A bundle with `T`'s write op, `"<table>.write"`: a [`TableWrite`] on the
    /// client's cache, limited to the client's scope (new rows get it filled
    /// in) and checked with the table's `validate`. Returns
    /// [`crate::Written`]. The server refuses the op itself: writes reach it
    /// through sync. On an on-demand table, written rows stay watched (and
    /// cached) until evicted, like a just-closed `get`.
    pub fn writes<T: TableDef + 'static>(&self) -> impl Bundle + use<T> {
        let engine = self.clone();
        #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
        move |mut router: Router| {
            let table = T::table_def();
            engine.assert_synced(&table.name, "writes");
            let synced = engine.table(&table.name).expect("synced");

            #[cfg(feature = "ts")]
            router.ts.table_write(&table, synced.scope_col);

            router.add(
                write_op(&table.name),
                Kind::LocalWrite(table.name.clone()),
                move |cx, db, args| {
                    let w: TableWrite = serde_json::from_value(args)?;
                    let t = &synced.table;
                    let scope = (synced.scope)(cx)?;
                    let limit = synced.scope_col.map(|column| Scope {
                        column,
                        value: &scope,
                    });
                    let written = w.run(db, t, limit.as_ref())?;
                    for row in &written.rows {
                        (synced.validate)(cx, row)?;
                        if synced.on_demand() {
                            let pk = crate::sql::key(t, row);
                            interest::touch(db, &t.name, &serde_json::Value::from(pk).to_string())?;
                        }
                    }
                    Ok(serde_json::to_value(written)?)
                },
            )
        }
    }
}
