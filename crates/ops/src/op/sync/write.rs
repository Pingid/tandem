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

use super::{SyncEngine, SyncTable};

/// The name of `table`'s write op: `"<table>.write"`.
pub fn write_op(table: &str) -> String {
    format!("{table}.write")
}

impl SyncEngine {
    /// A bundle with `T`'s write op, `"<table>.write"`: a [`TableWrite`] on the
    /// client's cache, limited to the client's scope (new rows get it filled
    /// in) and checked with `T::validate`. Returns [`crate::Written`]. The
    /// server refuses the op itself: writes reach it through sync.
    pub fn writes<T: SyncTable>(&self) -> impl Bundle + use<T> {
        let engine = self.clone();
        #[cfg_attr(not(feature = "ts"), allow(unused_mut))]
        move |mut router: Router| {
            let table = T::table_def();
            engine.assert_synced::<T>("writes");

            #[cfg(feature = "ts")]
            router.ts.table_write(&table, T::SCOPE);

            router.add(
                write_op(&table.name),
                Kind::LocalWrite(table.name.clone()),
                |cx, db, args| {
                    let w: TableWrite = serde_json::from_value(args)?;
                    let scope = T::scope(cx)?;
                    let written = w.run(
                        db,
                        &T::table_def(),
                        Some(&Scope {
                            column: T::SCOPE,
                            value: &scope,
                        }),
                    )?;
                    for row in &written.rows {
                        T::validate(cx, row)?;
                    }
                    Ok(serde_json::to_value(written)?)
                },
            )
        }
    }
}
