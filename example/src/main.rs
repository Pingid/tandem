//! The example backend. Run from the repo root with `just example`, or:
//!
//!   example/web/wasm/build.sh          # the wasm pkg
//!   cargo run -p tandem-example        # this: web/tandem/*.ts, then :3001
//!   bun run --cwd example/web dev:client   # the Solid demo, :5181

use tandem::rusqlite::{Connection, params};
use tandem::sync::SyncEngine;
use tandem::ts::Adapter;
use tandem_example::{api_with, start_server};

/// The web demo's copy of the JS client plus its `api.gen.ts`. Committed, so
/// a fresh checkout type-checks; a test keeps it current.
const TS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/web/tandem");
const TS_ADAPTERS: &[Adapter] = &[Adapter::Solid];

#[tokio::main]
async fn main() {
    let engine = SyncEngine::new();
    let api = api_with(&engine);
    tandem::ts::write(TS_DIR, &api, TS_ADAPTERS).unwrap();

    let db = Connection::open_in_memory().unwrap();
    // Creates or migrates `media` and `docs` (registered by their parts),
    // then sync's clocks and triggers.
    api.install(&db).unwrap();
    seed(&db);

    start_server(api, engine, db).await
}

#[test]
fn generated_ts_is_current() {
    for (name, want) in tandem::ts::files(&tandem_example::api(), TS_ADAPTERS) {
        let have = std::fs::read_to_string(format!("{TS_DIR}/{name}")).unwrap_or_default();
        assert!(
            have == want,
            "web/tandem/{name} is stale: run `cargo run -p tandem-example`"
        );
    }
}

fn seed(db: &Connection) {
    for (id, user, kind, title) in [
        ("m1", "alice", 0, "Alien"),
        ("m2", "alice", 0, "Heat"),
        ("s1", "alice", 1, "Dark"),
        ("m3", "bob", 0, "Arrival"),
    ] {
        db.execute(
            "INSERT INTO media VALUES (?, ?, ?, ?)",
            params![id, user, kind, title],
        )
        .unwrap();
    }
    db.execute_batch(
        "INSERT INTO docs VALUES
           ('welcome', 'alice', 'Welcome', 'Open me in two tabs, or as bob too.', 1),
           ('bob-notes', 'bob', 'Bob''s notes', 'Only bob can open this.', 0),
           ('team-plan', 'bob', 'Team plan', 'Shared by bob.', 1);",
    )
    .unwrap();
}
