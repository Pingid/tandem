//! Local-first table sync, after sqlite_sync: every replica (each client's
//! SQLite and the server's) holds the rows and writes them directly; sync
//! exchanges the changed cells and merges them per column, last writer wins.
//!
//! ```ignore
//! impl SyncTable for Media {
//!     const SCOPE: &'static str = "user_id";
//!     fn scope(cx: &Ctx) -> Result<String> { Ok(cx.require::<User>()?.0.clone()) }
//! }
//!
//! let engine = SyncEngine::new();
//! let ops = Api::new()
//!     .add(sync::<Media>(&engine))     // the op "sync": push + pull
//!     .add(queries::<Media>(&engine))  // "media.query": typed reads, local
//!     .add(writes::<Media>(&engine));  // "media.write": typed writes, local
//! ops.install(&db)?; // the server: its tables, clock tables and triggers
//! ```
//!
//! - **Any write syncs.** Triggers stamp every changed column with a hybrid
//!   logical clock ([`clock`]), whatever made the write: a tandem op, a
//!   `store.update` from JS, raw SQL.
//! - **One round trip.** The client pushes its changes since the server last
//!   acknowledged it and pulls the server's since its cursor, in one `sync`
//!   call. It runs on `refresh` (after mutations, on reconnect), and after
//!   every local write through `"<table>.write"`.
//! - **Merging is per cell** ([`changes`]): concurrent edits to different
//!   columns both survive, and every replica ends with the same rows whatever
//!   order changes arrive in. Deletes are real deletes, racing edits by clock.
//! - **The server checks pushes.** A row must be in the user's scope and pass
//!   [`SyncTable::validate`]. A refused row is answered with the server's own
//!   version, re-stamped, so the client converges instead of retrying.
//! - **Scope is a column**: each row belongs to one scope (usually its owner),
//!   which never changes. A client syncs the rows of its scope only.
//!
//! TODO: push `changed` notifications (WebSocket) instead of polling.
//! TODO: compact clocks of long-deleted rows.

use tandem_schema::TableDef;

use tandem_core::sql::RawRow;
use tandem_core::{Ctx, Result};

pub(crate) mod changes;
pub(crate) mod clock;
pub(crate) mod interest;

mod engine;
pub use engine::*;

pub use changes::{Change, ChangeSet};
pub use clock::SHARED_SCOPE;

mod query;
pub use query::{queries, query_op};

mod write;
pub use write::{write_op, writes};

/// A table synced on demand: each client holds only the rows it asks for
/// (`db.<table>.get(key)`), not a whole scope. For rows fetched one at a time
/// and shared between users, so permissions are per row.
///
/// ```ignore
/// impl OnDemandTable for Doc {
///     fn readable(cx: &Ctx) -> Result<Filter> {
///         let User(me) = cx.require()?;
///         Ok(Filter::new("owner = ? OR shared = 1", [me.clone()]))
///     }
/// }
/// Api::new().add(on_demand::<Doc>(&engine))
/// ```
pub trait OnDemandTable: TableDef + 'static {
    /// The rows `cx` may read: asked-for rows outside it are `gone` to the client.
    fn readable(_cx: &Ctx) -> Result<tandem_core::Filter> {
        Ok(Default::default())
    }

    /// The rows `cx` may write, before and after a write. Default: readable.
    fn writable(cx: &Ctx) -> Result<tandem_core::Filter> {
        Self::readable(cx)
    }

    /// As [`SyncTable::validate`]: a row as a write would leave it.
    fn validate(_cx: &Ctx, _row: &RawRow) -> Result<()> {
        Ok(())
    }
}

/// A table the engine syncs. Implemented by the app, once per table.
pub trait SyncTable: TableDef + 'static {
    /// The column holding each row's scope: who it belongs to (a user id,
    /// say). Set when the row is created; never changes.
    ///
    /// If the column is nullable, a row with NULL in it is shared: every
    /// client pulls it, and only the server writes it (with its own SQL;
    /// clients' changes to it are refused). Its changes show in
    /// [`SyncEngine::changed_scopes`] as [`SHARED_SCOPE`], which no
    /// scope may then be.
    const SCOPE: &'static str;

    /// Whose rows `cx` syncs. On the server `cx` comes from authentication,
    /// so a client can't name another scope.
    fn scope(cx: &Ctx) -> Result<String>;

    /// A row as a write would leave it: refuse it with an error. Runs on the
    /// client for `"<table>.write"` (fast feedback) and on the server for every
    /// pushed row (the check that counts). Default: accept.
    fn validate(_cx: &Ctx, _row: &RawRow) -> Result<()> {
        Ok(())
    }
}
