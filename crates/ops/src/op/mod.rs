//! Ops: defined once, in a crate both the server and the (wasm) client compile.

use serde::{Serialize, de::DeserializeOwned};

mod query;
pub use query::{Query, query};

mod mutation;
pub use mutation::{Mutation, mutation};

mod collection;
pub use collection::{Collection, collection};

mod custom;
pub use custom::Custom;

pub(crate) mod sync;
pub use sync::{
    Change, ChangeSet, Interest, OnDemandTable, Sync, SyncEngine, SyncTable, Synced, get_op,
    query_op, write_op,
};

/// Anything callable by name. The args struct *is* the op.
pub trait Op: Serialize + DeserializeOwned + 'static {
    /// Route key. Must be unique within a `Router`.
    const NAME: &'static str;
    type Output: Serialize + DeserializeOwned;
}
