//! Ops defined once, run on the server or against a client's local cache.
//!
//! The root has what an app runs: a [`Api`] of ops and a [`Client`].
//! Defining ops is [`op`]; building parts on the core uses [`op::HookedOp`]
//! and [`sql`]; transports speak [`wire`]; TypeScript generation is [`ts`].

mod api;
pub mod client;
mod ctx;
pub mod op;
pub mod sql;
pub mod ts;
pub mod wire;

pub use api::{Api, Part, SQL_OP, Side, Watch, server_table, sql, table};
pub use client::{Client, Event};
pub use ctx::Ctx;
pub use sql::{Filter, Plan, TableQuery, TableWrite, Written};

pub type Result<T> = anyhow::Result<T>;

/// Re-exported so apps use the exact version ops are written against.
pub use rusqlite;

/// Re-exported for the errors ops return (`anyhow::ensure!` in a `validate`).
pub use anyhow;

// The example app (shared ops crate, server, tests) lives in `tandem/example`.
