//! tandem: ops defined once, in a crate both sides compile. The server
//! dispatches them; the client runs them against its local SQLite cache or
//! sends them, and keeps subscriptions current.
//!
//! This crate is the one dependency an app needs. It re-exports:
//! - the core ([`tandem_core`]) at the root: [`Api`], [`Client`], [`Ctx`],
//!   [`op`] for defining ops, [`sql`], [`wire`], [`ts`];
//! - [`schema`] ([`tandem_schema`]): table definitions;
//! - [`sync`] ([`tandem_sync`], feature `sync`, on by default): table sync,
//!   a part built on the core's public hooks;
//! - [`wasm`] ([`tandem_wasm`], feature `wasm`): the JS-facing client.
//!
//! ```ignore
//! use tandem::op::{query, mutation, view};
//! use tandem::sync::{SyncEngine, sync};
//!
//! let engine = SyncEngine::new();
//! let ops = tandem::Api::new()
//!     .add(query::<Movies>())
//!     .add(view::<MyMovies>())
//!     .add(sync::<Media>(&engine));
//! ```

pub use tandem_core::*;

pub use tandem_schema as schema;

#[cfg(feature = "sync")]
pub use tandem_sync as sync;

#[cfg(feature = "wasm")]
pub use tandem_wasm as wasm;
