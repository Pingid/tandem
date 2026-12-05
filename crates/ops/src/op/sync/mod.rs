//! Table sync on top of `tandem`'s ops: the server records every change with
//! triggers, the client pulls what changed since its cursor.
//!
//! ```ignore
//! let engine = SyncEngine::new();
//! let ops = Router::new().bundle(engine.sync::<Media>());
//! ops.install(&server_db)?;  // server only: clock, tombstones, triggers
//! sync::pull(&mut client)?;  // or `client.refetch_all()`, which every mutation does
//! ```
//!
//! Server tables (made by `install`):
//! - `_sync_clock(epoch, v)`: one counter for every synced table, so a pull is
//!   one cursor and one consistent snapshot. `epoch` changes if the db is
//!   recreated, which tells clients to start over.
//! - `_sync_rows(_tbl, _pk, _v)`: the version each live row last changed at.
//! - `_dead_<table>`: old images of deleted and updated rows, same columns as
//!   the table. The scope filter runs on them as it does on live rows, so a
//!   client only learns about removals of rows it was allowed to see, and a row
//!   that moves out of its scope (an update) arrives as a removal.
//!
//! TODO: compact `_dead_*` (drop rows older than a horizon; clients behind it reset).
//! TODO: page large pulls; push (`ServerMsg::Notify`) instead of polling.
//! TODO: index-friendly change lookup (join from `_sync_rows` instead of `IN`).

use tandem_schema::TableDef;

use crate::{Ctx, Filter, Result};

mod engine;
pub use engine::*;

mod query;
pub use query::query_op;

/// A table the engine syncs. Implemented by the app, once per table.
pub trait SyncTable: TableDef + 'static {
    /// Which rows `cx` may see. Plain column predicates only: it also runs on
    /// the tombstone table, which has the same columns and nothing else.
    fn scope(cx: &Ctx) -> Result<Filter>;
}
