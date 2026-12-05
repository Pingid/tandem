//! Ops defined once, run on the server or against a client's local cache.
//!
//! The root has what an app runs: a [`Router`] of ops and a [`Client`].
//! Defining ops is [`op`]; building bundles on the core uses [`op::Custom`]
//! and [`sql`]; transports speak [`wire`]; TypeScript generation is [`ts`].

pub mod client;
mod ctx;
pub mod op;
mod router;
pub mod sql;
pub mod table_query;
pub mod table_write;
pub mod ts;
pub mod wire;

pub use client::{Client, Event};
pub use ctx::Ctx;
pub use router::{Bundle, Router};
pub use sql::{Filter, Plan};
pub use table_query::TableQuery;
pub use table_write::{TableWrite, Written};

pub type Result<T> = anyhow::Result<T>;

/// Re-exported so apps use the exact version ops are written against.
pub use rusqlite;

/// Re-exported for the errors ops return (`anyhow::ensure!` in a `validate`).
pub use anyhow;

// The example app (shared ops crate, server, tests) lives in `tandem/example`.
