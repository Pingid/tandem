//! Local-first sync end to end: clients write their own SQLite (through
//! `notes.write` or plain SQL), sync in the background, and converge.

use serde_json::{Value as Json, json};
use tandem_ops::op::{SyncEngine, SyncTable};
use tandem_ops::rusqlite::Connection;
use tandem_ops::sql::RawRow;
use tandem_ops::wire::ServerMsg;
use tandem_ops::{Client, Ctx, Event, Result, Router};
use tandem_schema::{Bool, Sql, Table, TableDef, Text};

#[derive(Clone)]
struct Owner(String);

struct Notes;

impl TableDef for Notes {
    fn table_def() -> Table {
        let mut t = Table::new("notes")
            .column::<Text>("id")
            .column::<Text>("owner")
            .column::<Text>("body")
            .column::<Bool>("done")
            .primary_key("id");
        t.columns[3].default = Some("0".into());
        t
    }
}

impl SyncTable for Notes {
    const SCOPE: &'static str = "owner";

    fn scope(cx: &Ctx) -> Result<String> {
        let Owner(o) = cx.require()?;
        Ok(o.clone())
    }

    fn validate(_: &Ctx, row: &RawRow) -> Result<()> {
        anyhow::ensure!(row["body"] != "forbidden", "body: not allowed");
        Ok(())
    }
}

fn ops() -> Router {
    ops_for(&SyncEngine::new())
}

fn ops_for(engine: &SyncEngine) -> Router {
    Router::new()
        .bundle(engine.sync::<Notes>())
        .bundle(engine.queries::<Notes>())
        .bundle(engine.writes::<Notes>())
}

fn table(db: Connection) -> Connection {
    db.execute_batch(&Sql::create_table(&Notes::table_def()))
        .unwrap();
    db
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Pin a replica's wall clock (ms), so "later" means later.
fn at(db: &Connection, ms: i64) {
    db.execute(
        "INSERT OR REPLACE INTO _sync_meta VALUES ('clock_ms', ?)",
        [ms],
    )
    .unwrap();
}

struct World {
    engine: SyncEngine,
    ops: Router,
    server: Connection,
    clients: Vec<(Owner, Client)>,
}

impl World {
    fn new(owners: &[&str]) -> Self {
        let engine = SyncEngine::new();
        let ops = ops_for(&engine);
        let server = table(Connection::open_in_memory().unwrap());
        ops.install(&server).unwrap();
        let clients = owners
            .iter()
            .map(|o| client(o, Connection::open_in_memory().unwrap()))
            .collect();
        World {
            engine,
            ops,
            server,
            clients,
        }
    }

    fn c(&mut self, i: usize) -> &mut Client {
        &mut self.clients[i].1
    }

    /// Deliver client `i`'s messages to the server and its replies back.
    fn online(&mut self, i: usize) -> Vec<Event> {
        let (owner, client) = &mut self.clients[i];
        while let Some(msg) = client.poll_outgoing() {
            let reply = self
                .ops
                .dispatch(&Ctx::new().with(owner.clone()), &self.server, msg);
            client.receive(reply).unwrap();
        }
        std::iter::from_fn(|| client.poll_event()).collect()
    }

    /// Client `i`'s messages fail, as a dropped connection's would.
    fn offline(&mut self, i: usize) {
        let client = self.c(i);
        while let Some(msg) = client.poll_outgoing() {
            client
                .receive(ServerMsg::Error {
                    id: msg.id,
                    message: "offline".into(),
                })
                .unwrap();
        }
        while client.poll_event().is_some() {}
    }

    fn sync(&mut self, i: usize) -> Vec<Event> {
        self.c(i).refetch_all().unwrap();
        self.online(i)
    }

    fn write(&mut self, i: usize, w: Json) -> u64 {
        self.c(i).call_raw("notes.write", w).unwrap()
    }

    fn notes(&self, i: usize) -> Json {
        rows(&self.clients[i].1.db)
    }
}

fn client(owner: &str, db: Connection) -> (Owner, Client) {
    let owner = Owner(owner.into());
    let c = Client::new(Ctx::new().with(owner.clone()), table(db), ops()).unwrap();
    (owner, c)
}

fn rows(db: &Connection) -> Json {
    let mut stmt = db
        .prepare("SELECT id, owner, body, done FROM notes ORDER BY id")
        .unwrap();
    let rows = stmt
        .query_map([], |r| {
            Ok(
                json!({ "id": r.get::<_, String>(0)?, "owner": r.get::<_, String>(1)?,
                       "body": r.get::<_, String>(2)?, "done": r.get::<_, bool>(3)? }),
            )
        })
        .unwrap();
    Json::from(rows.map(|r| r.unwrap()).collect::<Vec<_>>())
}

fn note(id: &str, owner: &str, body: &str, done: bool) -> Json {
    json!({ "id": id, "owner": owner, "body": body, "done": done })
}

#[test]
fn local_writes_show_at_once_and_reach_other_devices() {
    let mut w = World::new(&["ann", "ann"]);
    let live = w
        .c(0)
        .watch_raw("notes.query", json!({ "select": ["body"] }))
        .unwrap();

    let req = w.write(0, json!({ "insert": [{ "id": "n1", "body": "hello" }] }));
    // Done and visible before any network: the write is local.
    let events: Vec<_> = std::iter::from_fn(|| w.c(0).poll_event()).collect();
    assert!(
        events.contains(&Event::Done(req)) && events.contains(&Event::Changed(live)),
        "{events:?}"
    );
    assert_eq!(
        w.c(0).take_raw(req).unwrap().unwrap()["rows"][0]["owner"],
        "ann",
        "scope filled in"
    );

    // ...and a sync is already queued.
    w.online(0);
    assert_eq!(rows(&w.server), json!([note("n1", "ann", "hello", false)]));
    w.sync(1);
    assert_eq!(w.notes(1), json!([note("n1", "ann", "hello", false)]));
}

#[test]
fn plain_sql_writes_sync_too() {
    let mut w = World::new(&["ann"]);
    w.c(0)
        .db
        .execute(
            "INSERT INTO notes (id, owner, body) VALUES ('n1', 'ann', 'raw')",
            [],
        )
        .unwrap();
    w.c(0)
        .db
        .execute("UPDATE notes SET done = 1 WHERE id = 'n1'", [])
        .unwrap();
    w.sync(0);
    assert_eq!(rows(&w.server), json!([note("n1", "ann", "raw", true)]));

    // And the server's own writes reach the client.
    w.server
        .execute("UPDATE notes SET body = 'server' WHERE id = 'n1'", [])
        .unwrap();
    w.sync(0);
    assert_eq!(w.notes(0), json!([note("n1", "ann", "server", true)]));
}

#[test]
fn concurrent_edits_to_different_columns_both_survive() {
    let mut w = World::new(&["ann", "ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "v1" }] }));
    w.online(0);
    w.sync(1);

    // Both offline: one edits the body, the other ticks it off.
    w.write(
        0,
        json!({ "update": { "where": { "id": "n1" }, "set": { "body": "v2" } } }),
    );
    w.offline(0);
    w.write(
        1,
        json!({ "update": { "where": { "id": "n1" }, "set": { "done": true } } }),
    );
    w.offline(1);

    w.sync(0);
    w.sync(1);
    w.sync(0);
    let both = json!([note("n1", "ann", "v2", true)]);
    assert_eq!(
        (w.notes(0), w.notes(1), rows(&w.server)),
        (both.clone(), both.clone(), both)
    );
}

#[test]
fn same_column_later_write_wins_whatever_the_order() {
    let mut w = World::new(&["ann", "ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "v1" }] }));
    w.online(0);
    w.sync(1);

    let t = now_ms();
    at(&w.clients[0].1.db, t + 2000);
    w.write(
        0,
        json!({ "update": { "where": {}, "set": { "body": "later" } } }),
    );
    w.offline(0);
    at(&w.clients[1].1.db, t + 1000);
    w.write(
        1,
        json!({ "update": { "where": {}, "set": { "body": "earlier" } } }),
    );
    w.offline(1);

    // The later write syncs first; the earlier one arrives after and loses.
    w.sync(0);
    w.sync(1);
    w.sync(0);
    for db in [&w.server, &w.clients[0].1.db, &w.clients[1].1.db] {
        assert_eq!(rows(db)[0]["body"], "later");
    }
}

#[test]
fn deletes_beat_concurrent_edits_and_an_insert_brings_back() {
    let mut w = World::new(&["ann", "ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "v1" }] }));
    w.online(0);
    w.sync(1);

    w.write(0, json!({ "delete": { "where": { "id": "n1" } } }));
    w.offline(0);
    w.write(
        1,
        json!({ "update": { "where": { "id": "n1" }, "set": { "body": "edited" } } }),
    );
    w.offline(1);
    w.sync(1);
    w.sync(0);
    w.sync(1);
    assert_eq!(
        (w.notes(0), w.notes(1), rows(&w.server)),
        (json!([]), json!([]), json!([]))
    );

    // Re-creating the key is a newer insert: it wins over the delete.
    w.write(1, json!({ "insert": [{ "id": "n1", "body": "again" }] }));
    w.online(1);
    w.sync(0);
    assert_eq!(w.notes(0), json!([note("n1", "ann", "again", false)]));
}

#[test]
fn scopes_stay_apart() {
    let mut w = World::new(&["ann", "bob"]);
    w.write(0, json!({ "insert": [{ "id": "a1", "body": "ann's" }] }));
    w.online(0);
    w.write(1, json!({ "insert": [{ "id": "b1", "body": "bob's" }] }));
    w.online(1);
    w.sync(0);
    assert_eq!(w.notes(0), json!([note("a1", "ann", "ann's", false)]));
    assert_eq!(w.notes(1), json!([note("b1", "bob", "bob's", false)]));
    assert_eq!(rows(&w.server).as_array().unwrap().len(), 2);

    // Bob can't write into ann's scope, even with SQL on his own cache...
    let err = w.c(1).call_raw(
        "notes.write",
        json!({ "insert": [{ "id": "x", "owner": "ann", "body": "?" }] }),
    );
    assert!(err.unwrap_err().to_string().contains("not your scope"));
    // ...and a row he forges with ann's key is refused and taken off his cache.
    w.c(1)
        .db
        .execute(
            "INSERT INTO notes (id, owner, body) VALUES ('a1', 'bob', 'mine now')",
            [],
        )
        .unwrap();
    let events = w.sync(1);
    assert!(
        events.iter().all(|e| !matches!(e, Event::Failed { .. })),
        "{events:?}"
    );
    assert_eq!(w.notes(1), json!([note("b1", "bob", "bob's", false)]));
    assert_eq!(rows(&w.server)[0], note("a1", "ann", "ann's", false));
}

#[test]
fn refused_changes_converge_to_the_servers_version() {
    let mut w = World::new(&["ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "fine" }] }));
    w.online(0);

    // Validation runs on the client for table writes...
    let err = w.c(0).call_raw(
        "notes.write",
        json!({ "update": { "where": {}, "set": { "body": "forbidden" } } }),
    );
    assert!(err.unwrap_err().to_string().contains("not allowed"));
    // ...and on the server for everything else. Its version comes back.
    w.c(0)
        .db
        .execute("UPDATE notes SET body = 'forbidden'", [])
        .unwrap();
    w.sync(0);
    assert_eq!(w.notes(0), json!([note("n1", "ann", "fine", false)]));
    // Settled: another sync changes nothing.
    w.sync(0);
    assert_eq!(rows(&w.server), json!([note("n1", "ann", "fine", false)]));
}

#[test]
fn clocks_far_ahead_are_refused() {
    let mut w = World::new(&["ann"]);
    at(&w.clients[0].1.db, now_ms() + 60 * 60 * 1000);
    w.write(
        0,
        json!({ "insert": [{ "id": "n1", "body": "from the future" }] }),
    );
    let events = w.online(0);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Failed { message, .. } if message.contains("ahead"))),
        "{events:?}"
    );
    assert_eq!(rows(&w.server), json!([]));
}

#[test]
fn offline_writes_survive_a_restart() {
    let path = std::env::temp_dir().join(format!(
        "tandem-sync-{}-{}.db",
        std::process::id(),
        now_ms()
    ));
    let mut w = World::new(&[]);
    w.clients
        .push(client("ann", Connection::open(&path).unwrap()));
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "offline" }] }));
    w.offline(0);
    w.clients.clear(); // the tab closes

    let db = Connection::open(&path).unwrap();
    let owner = Owner("ann".into());
    let c = Client::new(Ctx::new().with(owner.clone()), db, ops()).unwrap();
    w.clients.push((owner, c));
    w.sync(0);
    assert_eq!(
        rows(&w.server),
        json!([note("n1", "ann", "offline", false)])
    );
    let _ = std::fs::remove_file(&path);
}

#[test]
fn writes_during_a_sync_go_in_the_next_one() {
    let mut w = World::new(&["ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "one" }] }));
    w.write(0, json!({ "insert": [{ "id": "n2", "body": "two" }] }));
    // One sync in flight; the second write waits for it rather than racing it.
    let first: Vec<_> = std::iter::from_fn(|| w.c(0).poll_outgoing()).collect();
    assert_eq!(first.len(), 1);
    let (owner, ops) = (w.clients[0].0.clone(), &w.ops);
    let reply = ops.dispatch(
        &Ctx::new().with(owner),
        &w.server,
        first.into_iter().next().unwrap(),
    );
    w.c(0).receive(reply).unwrap();
    w.online(0); // the follow-up sync
    assert_eq!(rows(&w.server).as_array().unwrap().len(), 2);
}

#[test]
fn the_server_refuses_local_ops() {
    let w = World::new(&[]);
    let cx = Ctx::new().with(Owner("ann".into()));
    for op in ["notes.write", "notes.query"] {
        let msg = tandem_ops::wire::ClientMsg {
            id: 1,
            op: op.into(),
            args: json!({}),
        };
        assert!(
            matches!(w.ops.dispatch(&cx, &w.server, msg), ServerMsg::Error { .. }),
            "{op}"
        );
    }
}

#[test]
fn install_clears_the_old_engine_and_is_repeatable() {
    let ops = ops();
    let db = table(Connection::open_in_memory().unwrap());
    db.execute_batch(
        "CREATE TABLE _sync_clock (epoch TEXT NOT NULL, v INTEGER NOT NULL);
         CREATE TABLE _dead_notes (id TEXT, _v INTEGER);
         CREATE TRIGGER _sync_notes_ins AFTER INSERT ON notes BEGIN SELECT 1; END;
         INSERT INTO notes (id, owner, body) VALUES ('old', 'ann', 'kept');",
    )
    .unwrap();
    ops.install(&db).unwrap();
    ops.install(&db).unwrap();
    let dead: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = '_dead_notes'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(dead, 0);

    // The old row was stamped, and new writes are recorded by the new triggers.
    let mut w = World::new(&[]);
    let owner = Owner("ann".into());
    w.clients.push((
        owner.clone(),
        Client::new(Ctx::new().with(owner), db, ops).unwrap(),
    ));
    w.c(0)
        .db
        .execute(
            "INSERT INTO notes (id, owner, body) VALUES ('new', 'ann', 'x')",
            [],
        )
        .unwrap();
    w.sync(0);
    assert_eq!(
        rows(&w.server),
        json!([
            note("new", "ann", "x", false),
            note("old", "ann", "kept", false)
        ])
    );
}

const DAY: i64 = 24 * 60 * 60 * 1000;

#[test]
fn compaction_forgets_old_deletes_and_resets_clients_behind_it() {
    let mut w = World::new(&["ann", "ann"]);
    w.write(
        0,
        json!({ "insert": [{ "id": "n1", "body": "keep" }, { "id": "n2", "body": "gone" }] }),
    );
    w.online(0);
    w.sync(1);

    // Device 0 deletes n2; device 1 is away for a long time.
    w.write(0, json!({ "delete": { "where": { "id": "n2" } } }));
    w.online(0);
    w.write(
        1,
        json!({ "insert": [{ "id": "n3", "body": "written offline" }] }),
    );
    w.offline(1);

    // Forty days on, the server forgets deletes older than thirty.
    at(&w.server, now_ms() + 40 * DAY);
    assert_eq!(w.engine.compact(&w.server, 30 * DAY).unwrap(), 1);
    w.server
        .execute("DELETE FROM _sync_meta WHERE k = 'clock_ms'", [])
        .unwrap();
    let left: i64 = w
        .server
        .query_row(
            "SELECT count(*) FROM _sync_clock WHERE pk = '[\"n2\"]'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);

    // Device 1 never saw that delete, so it starts over: n2 goes, its own new note stays.
    w.sync(1);
    let want = json!([
        note("n1", "ann", "keep", false),
        note("n3", "ann", "written offline", false)
    ]);
    assert_eq!(w.notes(1), want);
    assert_eq!(rows(&w.server), want);
    // Up-to-date clients aren't reset.
    w.sync(0);
    assert_eq!(w.notes(0), want);
}

#[test]
fn clients_keep_tombstones_they_havent_pushed() {
    let mut w = World::new(&["ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "x" }] }));
    w.online(0);
    w.write(0, json!({ "delete": { "where": {} } }));
    w.offline(0);
    at(&w.clients[0].1.db, now_ms() + 40 * DAY);
    assert_eq!(
        w.engine.compact(&w.clients[0].1.db, 30 * DAY).unwrap(),
        0,
        "not pushed yet"
    );
    w.clients[0]
        .1
        .db
        .execute("DELETE FROM _sync_meta WHERE k = 'clock_ms'", [])
        .unwrap();
    w.sync(0);
    assert_eq!(rows(&w.server), json!([]));
}

#[test]
fn changed_pushes_name_the_scopes_written() {
    let mut w = World::new(&["ann", "bob", "ann"]);
    let before = SyncEngine::version(&w.server).unwrap();
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "x" }] }));
    w.online(0);
    assert_eq!(
        SyncEngine::changed_scopes(&w.server, before).unwrap(),
        ["ann"]
    );

    // A `changed` push makes a client sync at once.
    w.c(2).receive(ServerMsg::Changed).unwrap();
    w.online(2);
    assert_eq!(w.notes(2), json!([note("n1", "ann", "x", false)]));
    let _ = w.c(1);
}

/// A pool's worth of connections on one WAL file: a sync must wait for another
/// connection's write, not fail because that write committed under it.
#[test]
fn syncs_wait_for_other_writers() {
    let path =
        std::env::temp_dir().join(format!("tandem-wal-{}-{}.db", std::process::id(), now_ms()));
    let open = || {
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "journal_mode", "wal").unwrap();
        db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
        db
    };
    let ops = ops();
    let server = table(open());
    ops.install(&server).unwrap();

    // Another connection holds the write lock for a while, then commits.
    let other = open();
    other
        .execute_batch(
            "BEGIN IMMEDIATE; INSERT INTO notes (id, owner, body) VALUES ('s1', 'ann', 'server');",
        )
        .unwrap();
    let writer = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        other.execute_batch("COMMIT").unwrap();
    });

    // Meanwhile a client pushes: its sync waits for the lock, then succeeds.
    let (owner, mut c) = client("ann", Connection::open_in_memory().unwrap());
    c.call_raw(
        "notes.write",
        json!({ "insert": [{ "id": "c1", "body": "client" }] }),
    )
    .unwrap();
    while let Some(msg) = c.poll_outgoing() {
        let reply = ops.dispatch(&Ctx::new().with(owner.clone()), &server, msg);
        assert!(matches!(reply, ServerMsg::Reply { .. }), "{reply:?}");
        c.receive(reply).unwrap();
    }
    writer.join().unwrap();
    assert_eq!(rows(&server).as_array().unwrap().len(), 2);
    assert_eq!(
        rows(&c.db).as_array().unwrap().len(),
        2,
        "and pulled the other write"
    );
    drop(server);
    for ext in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{ext}", path.display()));
    }
}

#[test]
fn status_counts_unsynced_changes() {
    let mut w = World::new(&["ann"]);
    let status = |w: &World| {
        w.clients[0]
            .1
            .query_local_raw("sync.status", json!({}))
            .unwrap()
    };
    assert_eq!(status(&w), json!({ "unsynced": 0, "synced": false }));
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "x" }] }));
    w.offline(0);
    assert_eq!(
        status(&w)["unsynced"],
        3,
        "the row, body and done (key and scope aren't cells)"
    );
    w.sync(0);
    assert_eq!(status(&w), json!({ "unsynced": 0, "synced": true }));
}

/// A row type for a collection over `notes`.
#[derive(serde::Serialize, serde::Deserialize)]
struct Note {
    id: String,
    owner: String,
    body: String,
    done: bool,
}

impl TableDef for Note {
    fn table_def() -> Table {
        Notes::table_def()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct MyNotes {}

impl tandem_ops::op::Op for MyNotes {
    const NAME: &'static str = "notes.mine";
    type Output = Vec<Note>;
}

impl tandem_ops::op::Collection for MyNotes {
    type Row = Note;
    fn filter(&self, cx: &Ctx) -> Result<tandem_ops::Filter> {
        let Owner(o) = cx.require()?;
        Ok(tandem_ops::Filter::new("owner = ?", [o.clone()]))
    }
}

/// A collection fetch racing a sync used to delete local writes the server
/// hadn't merged yet (and the server never echoes them back). Collections over
/// a synced table now just read the cache.
#[test]
fn collections_over_synced_tables_never_clobber_local_writes() {
    let mut w = World::new(&["ann"]);
    w.write(0, json!({ "insert": [{ "id": "n1", "body": "local" }] }));
    w.offline(0);
    let sub = w.c(0).subscribe(&MyNotes {}).unwrap();
    assert!(w.c(0).poll_outgoing().is_none(), "no fetch: sync owns the table");
    assert_eq!(w.c(0).get(&sub).len(), 1);
    w.sync(0);
    assert_eq!(w.notes(0), json!([note("n1", "ann", "local", false)]));
    assert_eq!(rows(&w.server), json!([note("n1", "ann", "local", false)]));
}
