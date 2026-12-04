//! One server db, one client per user, messages pumped by hand.

use serde::{Deserialize, Serialize};
use serde_json::json;
use tandem_ops::op::{Collection, Op, collection};
use tandem_ops::rusqlite::Connection;
use tandem_ops::{Client, Router, client::Event, wire::ClientMsg};
use tandem_ops::{Ctx, Filter, Result};
use tandem_schema::{Sql, Table, TableDef, Text};
use tandem_sync::{SyncEngine, SyncTable, pull};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
struct Note {
    id: String,
    owner: String,
    body: String,
}

impl TableDef for Note {
    fn table_def() -> Table {
        Table::new("notes")
            .column::<Text>("id")
            .column::<Text>("owner")
            .column::<Text>("body")
            .primary_key("id")
    }
}

/// The test app's identity.
struct Owner(String);

impl SyncTable for Note {
    fn scope(cx: &Ctx) -> Result<Filter> {
        Ok(Filter::new("owner = ?", [cx.require::<Owner>()?.0.clone()]))
    }
}

/// A local view over the synced table, for `watch`.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
struct MyNotes {}

impl Op for MyNotes {
    const NAME: &'static str = "notes.mine";
    type Output = Vec<Note>;
}

impl Collection for MyNotes {
    type Row = Note;
    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        Ok(Filter::new("owner = ?", [cx.require::<Owner>()?.0.clone()]))
    }
}

fn ops() -> Router {
    let engine = SyncEngine::new();
    Router::new()
        .bundle(collection::<MyNotes>())
        .bundle(engine.sync::<Note>())
}

fn migrate(db: &Connection) {
    db.execute_batch(&Sql::create_table(&Note::table_def())).unwrap();
}

struct World {
    ops: Router,
    db: Connection,
}

impl World {
    fn new() -> Self {
        let db = Connection::open_in_memory().unwrap();
        migrate(&db);
        let ops = ops();
        ops.install(&db).unwrap();
        Self { ops, db }
    }

    fn client(&self, user: &str) -> Client {
        let db = Connection::open_in_memory().unwrap();
        migrate(&db);
        Client::new(Ctx::new().with(Owner(user.into())), db, ops())
    }

    fn exec(&self, sql: &str, p: impl tandem_ops::rusqlite::Params) {
        self.db.execute(sql, p).unwrap();
    }

    /// Deliver everything `c` has queued, in order, and return the events.
    fn pump(&self, c: &mut Client) -> Vec<Event> {
        while let Some(msg) = c.poll_outgoing() {
            let reply = self.ops.dispatch(&c.cx, &self.db, msg);
            c.receive(reply).unwrap();
        }
        std::iter::from_fn(|| c.poll_event()).collect()
    }

    /// Like `pump`, but hand back the outgoing messages instead of replying.
    fn take_outgoing(c: &mut Client) -> Vec<ClientMsg> {
        std::iter::from_fn(|| c.poll_outgoing()).collect()
    }

    fn pull(&self, c: &mut Client) -> serde_json::Value {
        let id = pull(c).unwrap();
        self.pump(c);
        c.take_raw(id).unwrap().unwrap()
    }
}

fn local(c: &Client) -> Vec<(String, String, String)> {
    let mut stmt =
        c.db.prepare("SELECT id, owner, body FROM notes ORDER BY id")
            .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap()
}

fn row(id: &str, owner: &str, body: &str) -> (String, String, String) {
    (id.into(), owner.into(), body.into())
}

#[test]
fn first_pull_then_incremental() {
    let w = World::new();
    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);
    w.exec("INSERT INTO notes VALUES ('b1', 'bob', 'bob one')", []);

    let mut alice = w.client("alice");
    let first = w.pull(&mut alice);
    assert_eq!(first["reset"], json!(true));
    assert_eq!(local(&alice), [row("a1", "alice", "one")]);

    // Nothing new: an empty delta, and the cache is untouched.
    let again = w.pull(&mut alice);
    assert_eq!(again["reset"], json!(false));
    assert_eq!(again["tables"], json!({}));

    // One change: only that row comes back.
    w.exec("INSERT INTO notes VALUES ('a2', 'alice', 'two')", []);
    w.exec("UPDATE notes SET body = 'one!' WHERE id = 'a1'", []);
    w.exec("INSERT INTO notes VALUES ('b2', 'bob', 'bob two')", []);
    let delta = w.pull(&mut alice);
    let rows = delta["tables"]["notes"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    // The in-scope update left a tombstone, but a live row wins: no removal.
    assert_eq!(delta["tables"]["notes"]["removed"], json!([]));
    assert_eq!(
        local(&alice),
        [row("a1", "alice", "one!"), row("a2", "alice", "two")]
    );
}

#[test]
fn backfill_existing_rows() {
    let db = Connection::open_in_memory().unwrap();
    migrate(&db);
    db.execute("INSERT INTO notes VALUES ('a0', 'alice', 'old')", [])
        .unwrap();
    let w = World { ops: ops(), db };
    w.ops.install(&w.db).unwrap();

    let mut alice = w.client("alice");
    w.pull(&mut alice);
    // An update to a backfilled row is tracked like any other.
    w.exec("UPDATE notes SET body = 'new' WHERE id = 'a0'", []);
    w.pull(&mut alice);
    assert_eq!(local(&alice), [row("a0", "alice", "new")]);
}

#[test]
fn deletes_arrive_as_removed() {
    let w = World::new();
    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);
    w.exec("INSERT INTO notes VALUES ('a2', 'alice', 'two')", []);
    let mut alice = w.client("alice");
    w.pull(&mut alice);

    w.exec("DELETE FROM notes WHERE id = 'a1'", []);
    let delta = w.pull(&mut alice);
    assert_eq!(delta["tables"]["notes"]["removed"], json!([["a1"]]));
    assert_eq!(local(&alice), [row("a2", "alice", "two")]);

    // INSERT OR REPLACE is a delete + insert: it must not leave the old row behind.
    w.exec(
        "INSERT OR REPLACE INTO notes VALUES ('a2', 'bob', 'given away')",
        [],
    );
    w.pull(&mut alice);
    assert_eq!(local(&alice), []);
}

#[test]
fn row_moves_between_scopes() {
    let w = World::new();
    w.exec("INSERT INTO notes VALUES ('n1', 'alice', 'shared')", []);
    let mut alice = w.client("alice");
    let mut bob = w.client("bob");
    w.pull(&mut alice);
    w.pull(&mut bob);
    assert_eq!(local(&alice), [row("n1", "alice", "shared")]);
    assert_eq!(local(&bob), []);

    w.exec("UPDATE notes SET owner = 'bob' WHERE id = 'n1'", []);

    let a = w.pull(&mut alice);
    assert_eq!(a["tables"]["notes"]["removed"], json!([["n1"]]));
    assert_eq!(a["tables"]["notes"]["rows"], json!([]));
    assert_eq!(local(&alice), []);

    let b = w.pull(&mut bob);
    assert_eq!(b["tables"]["notes"]["removed"], json!([]));
    assert_eq!(local(&bob), [row("n1", "bob", "shared")]);
}

#[test]
fn other_scopes_never_leak() {
    let w = World::new();
    let mut alice = w.client("alice");
    w.pull(&mut alice);

    w.exec("INSERT INTO notes VALUES ('bob-note', 'bob', 'secret')", []);
    w.exec(
        "UPDATE notes SET body = 'still secret' WHERE id = 'bob-note'",
        [],
    );
    w.exec("DELETE FROM notes WHERE id = 'bob-note'", []);

    // Not the row, and not even its key in `removed`.
    let delta = w.pull(&mut alice);
    assert_eq!(delta["tables"], json!({}));
    assert!(!delta.to_string().contains("bob"));
}

#[test]
fn watch_sees_pulled_rows() {
    let w = World::new();
    let mut alice = w.client("alice");
    let h = alice.watch(&MyNotes {}).unwrap();
    // Local only: nothing was sent.
    assert!(World::take_outgoing(&mut alice).is_empty());
    assert!(alice.get(&h).is_empty());

    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);
    let id = pull(&mut alice).unwrap();
    let events = w.pump(&mut alice);
    assert_eq!(events, [Event::Changed(h.id), Event::Done(id)]);
    assert_eq!(alice.get(&h)[0].body, "one");

    // A pull that changes nothing notifies nothing (beyond `Done`).
    let id = pull(&mut alice).unwrap();
    assert_eq!(w.pump(&mut alice), [Event::Done(id)]);
}

#[test]
fn refetch_all_pulls_quietly() {
    let w = World::new();
    let mut alice = w.client("alice");
    let h = alice.watch(&MyNotes {}).unwrap();
    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);

    // This is also what every mutation does when it lands.
    alice.refetch_all().unwrap();
    assert_eq!(w.pump(&mut alice), [Event::Changed(h.id)]);
    assert_eq!(alice.get(&h).len(), 1);
}

#[test]
fn stale_replies_are_ignored() {
    let w = World::new();
    let mut alice = w.client("alice");
    w.pull(&mut alice);

    // Two pulls in flight; the server changes between them.
    pull(&mut alice).unwrap();
    let older = World::take_outgoing(&mut alice);
    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);
    let older = w
        .ops
        .dispatch(&alice.cx, &w.db, older.into_iter().next().unwrap());

    w.exec("UPDATE notes SET body = 'two' WHERE id = 'a1'", []);
    pull(&mut alice).unwrap();
    w.pump(&mut alice);
    assert_eq!(local(&alice), [row("a1", "alice", "two")]);

    // The older reply lands last: it must not roll `a1` back to "one".
    alice.receive(older).unwrap();
    assert_eq!(local(&alice), [row("a1", "alice", "two")]);
}

#[test]
fn new_server_epoch_resets_the_client() {
    let w = World::new();
    w.exec("INSERT INTO notes VALUES ('a1', 'alice', 'one')", []);
    let mut alice = w.client("alice");
    w.pull(&mut alice);
    for _ in 0..5 {
        w.exec("UPDATE notes SET body = body || '!' WHERE id = 'a1'", []);
    }
    w.pull(&mut alice);

    // The server db is recreated: its clock restarts below alice's cursor.
    let w = World::new();
    w.exec("INSERT INTO notes VALUES ('a9', 'alice', 'fresh')", []);
    let first = w.pull(&mut alice);
    assert_eq!(first["reset"], json!(true));
    assert_eq!(local(&alice), [row("a9", "alice", "fresh")]);
}

#[test]
fn pull_args_come_from_the_cache() {
    let w = World::new();
    let mut alice = w.client("alice");
    pull(&mut alice).unwrap();
    let msg = World::take_outgoing(&mut alice).remove(0);
    assert_eq!(msg.args, json!({ "since": null, "epoch": null }));

    // Whatever JS sends is replaced by the client's own cursor.
    let mut alice = w.client("alice");
    w.pull(&mut alice);
    alice.call_raw("sync.pull", json!({ "since": 0 })).unwrap();
    let msg = World::take_outgoing(&mut alice).remove(0);
    assert!(msg.args["since"].as_i64().unwrap() > 0);
}
