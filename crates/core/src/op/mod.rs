//! Ops: defined once, in a crate both the server and the (wasm) client compile.

use serde::{Serialize, de::DeserializeOwned};

mod query;
pub use query::{Query, query};

mod mutation;
pub use mutation::{Mutation, mutation};

mod view;
pub use view::{View, view};

mod hooked;
pub use hooked::HookedOp;

/// Anything callable by name. The args struct *is* the op.
pub trait Op: Serialize + DeserializeOwned + 'static {
    /// Route key. Must be unique within a `Api`.
    const NAME: &'static str;
    type Output: Serialize + DeserializeOwned;
}
