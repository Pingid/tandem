//! tandem: ops defined once, in a crate both sides compile. The server
//! dispatches them; the client runs them against its local SQLite cache or
//! sends them, and keeps subscriptions current.
//!
//! This crate is the one dependency an app needs. It re-exports:
//! - the core ([`tandem_ops`]) at the root: [`Router`], [`Client`], [`Ctx`],
//!   [`op`] for defining ops, [`sql`], [`wire`], [`ts`];
//! - [`schema`] ([`tandem_schema`]): table definitions;
//! - [`sync`] ([`tandem_sync`], feature `sync`, on by default): table sync;
//! - [`wasm`] ([`tandem_wasm`], feature `wasm`): the JS-facing client.
//!
//! ```ignore
//! use tandem::op::{query, mutation, collection};
//! use tandem::sync::SyncEngine;
//!
//! let engine = SyncEngine::new();
//! let ops = tandem::Router::new()
//!     .bundle(query::<Movies>())
//!     .bundle(collection::<MyMovies>())
//!     .bundle(engine.sync::<Media>());
//! ```

pub use tandem_ops::*;

pub use tandem_schema as schema;

#[cfg(feature = "sync")]
pub use tandem_sync as sync;

#[cfg(feature = "wasm")]
pub use tandem_wasm as wasm;
