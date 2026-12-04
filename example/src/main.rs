//! The example backend. Run from the repo root with `just example`, or:
//!
//!   example/web/wasm/build.sh          # the wasm pkg
//!   cargo run -p tandem-example        # this: ops.gen.ts, then :3001
//!   bun run --cwd example/web dev:client   # the Solid demo, :5181

use tandem::rusqlite::{Connection, params};
use tandem_example::{migrate, ops, start_server};

#[tokio::main]
async fn main() {
    let router = ops();
    write_if_changed(
        concat!(env!("CARGO_MANIFEST_DIR"), "/web/wasm/ops.gen.ts"),
        &router.ts().to_string(),
    );

    let db = Connection::open_in_memory().unwrap();
    migrate(&db).unwrap();
    router.install(&db).unwrap();
    seed(&db);

    start_server(router, db).await
}

/// Rewriting an identical file would make Vite reload the page for nothing.
fn write_if_changed(path: &str, contents: &str) {
    if std::fs::read_to_string(path).ok().as_deref() != Some(contents) {
        std::fs::write(path, contents).unwrap();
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
}
