//! On-demand sync: clients hold only the rows they ask for, kept current
//! while watched, checked per row against `readable` / `writable`.

use serde_json::{Value as Json, json};
use tandem_ops::op::{OnDemandTable, Sync, SyncEngine};
use tandem_ops::rusqlite::Connection;
use tandem_ops::sql::RawRow;
use tandem_ops::wire::{ClientMsg, ServerMsg};
use tandem_ops::{Client, Ctx, Filter, Result, Router};
use tandem_schema::{Bool, Sql, Table, TableDef, Text};

#[derive(Clone)]
struct Me(String);

struct Docs;

impl TableDef for Docs {
    fn table_def() -> Table {
        let mut t = Table::new("docs")
            .column::<Text>("id")
            .column::<Text>("owner")
            .column::<Text>("title")
            .column::<Bool>("shared")
            .primary_key("id");
        t.columns[3].default = Some("0".into());
        t
    }
}

impl OnDemandTable for Docs {
    fn readable(cx: &Ctx) -> Result<Filter> {
        let Me(me) = cx.require()?;
        Ok(Filter::new("owner = ? OR shared = 1", [me.clone()]))
    }
    fn writable(cx: &Ctx) -> Result<Filter> {
        let Me(me) = cx.require()?;
        Ok(Filter::new("owner = ?", [me.clone()]))
    }
    fn validate(_: &Ctx, row: &RawRow) -> Result<()> {
        anyhow::ensure!(row["title"] != "", "title: can't be empty");
        Ok(())
    }
}

fn ops() -> Router {
    let engine = SyncEngine::new();
    Router::new()
        .bundle(engine.on_demand::<Docs>())
        .bundle(engine.queries::<Docs>())
        .bundle(engine.writes::<Docs>())
}

fn table(db: Connection) -> Connection {
    db.execute_batch(&Sql::create_table(&Docs::table_def()))
        .unwrap();
    db
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

struct World {
    ops: Router,
    server: Connection,
    clients: Vec<(Me, Client)>,
}

impl World {
    fn new(users: &[&str]) -> Self {
        let ops = ops();
        let server = table(Connection::open_in_memory().unwrap());
        ops.install(&server).unwrap();
        server
            .execute_batch(
                "INSERT INTO docs VALUES ('a1', 'ann', 'Ann''s plan', 0), ('a2', 'ann', 'Ann''s other', 0),
                                         ('b1', 'bob', 'Bob''s shared', 1), ('b2', 'bob', 'Bob''s secret', 0);",
            )
            .unwrap();
        let clients = users
            .iter()
            .map(|u| {
                let me = Me(u.to_string());
                let db = table(Connection::open_in_memory().unwrap());
                (
                    me.clone(),
                    Client::new(Ctx::new().with(me), db, self::ops()).unwrap(),
                )
            })
            .collect();
        World {
            ops,
            server,
            clients,
        }
    }

    fn c(&mut self, i: usize) -> &mut Client {
        &mut self.clients[i].1
    }

    fn online(&mut self, i: usize) {
        let (me, client) = &mut self.clients[i];
        while let Some(msg) = client.poll_outgoing() {
            let reply = self
                .ops
                .dispatch(&Ctx::new().with(me.clone()), &self.server, msg);
            client.receive(reply).unwrap();
        }
        while client.poll_event().is_some() {}
    }

    fn sync(&mut self, i: usize) {
        self.c(i).refetch_all().unwrap();
        self.online(i);
    }

    fn get(&mut self, i: usize, id: &str) -> u64 {
        self.c(i)
            .watch_raw("docs.get", json!({ "id": id }))
            .unwrap()
    }

    fn rows(&self, i: usize, sub: u64) -> Vec<Json> {
        self.clients[i]
            .1
            .get_raw(sub)
            .iter()
            .cloned()
            .map(Json::Object)
            .collect()
    }

    /// Every doc in client `i`'s cache, by id.
    fn cached(&self, i: usize) -> Vec<String> {
        let db = &self.clients[i].1.db;
        let mut stmt = db.prepare("SELECT id FROM docs ORDER BY id").unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    fn server_title(&self, id: &str) -> String {
        self.server
            .query_row("SELECT title FROM docs WHERE id = ?", [id], |r| r.get(0))
            .unwrap()
    }
}

#[test]
fn a_client_holds_only_what_it_asks_for() {
    let mut w = World::new(&["ann"]);
    let a1 = w.get(0, "a1");
    // Opening a get queued a sync on its own.
    w.online(0);
    assert_eq!(
        w.rows(0, a1),
        [json!({ "id": "a1", "owner": "ann", "title": "Ann's plan", "shared": false })]
    );
    assert_eq!(w.cached(0), ["a1"], "not a2, though it's ann's too");

    let b1 = w.get(0, "b1"); // bob's, but shared
    w.online(0);
    assert_eq!(w.rows(0, b1)[0]["title"], "Bob's shared");
    assert_eq!(w.cached(0), ["a1", "b1"]);
}

#[test]
fn watched_rows_stay_current() {
    let mut w = World::new(&["ann", "ann"]); // two devices
    let a1 = w.get(0, "a1");
    w.online(0);
    w.get(1, "a1");
    w.online(1);

    w.c(1)
        .call_raw(
            "docs.write",
            json!({ "update": { "where": { "id": "a1" }, "set": { "title": "Edited" } } }),
        )
        .unwrap();
    w.online(1);
    assert_eq!(w.server_title("a1"), "Edited");
    w.sync(0);
    assert_eq!(w.rows(0, a1)[0]["title"], "Edited");
    assert_eq!(w.cached(0), ["a1"]);
}

#[test]
fn rows_you_may_not_read_never_arrive() {
    let mut w = World::new(&["ann"]);
    let b2 = w.get(0, "b2"); // bob's secret
    let nope = w.get(0, "nope"); // no such doc
    w.online(0);
    assert!(w.rows(0, b2).is_empty() && w.rows(0, nope).is_empty());
    assert!(w.cached(0).is_empty());
}

#[test]
fn losing_access_drops_the_row() {
    let mut w = World::new(&["ann"]);
    let b1 = w.get(0, "b1");
    w.online(0);
    assert_eq!(w.rows(0, b1).len(), 1);
    w.server
        .execute("UPDATE docs SET shared = 0 WHERE id = 'b1'", [])
        .unwrap();
    w.sync(0);
    assert!(w.rows(0, b1).is_empty());
    assert!(w.cached(0).is_empty());
}

#[test]
fn read_only_rows_converge_back() {
    let mut w = World::new(&["ann"]);
    let b1 = w.get(0, "b1");
    w.online(0);
    // Ann can read bob's shared doc, not write it: her edit is refused.
    w.c(0)
        .call_raw(
            "docs.write",
            json!({ "update": { "where": { "id": "b1" }, "set": { "title": "Mine now" } } }),
        )
        .unwrap();
    assert_eq!(w.rows(0, b1)[0]["title"], "Mine now", "local first");
    w.online(0);
    w.sync(0);
    assert_eq!(w.rows(0, b1)[0]["title"], "Bob's shared");
    assert_eq!(w.server_title("b1"), "Bob's shared");
}

#[test]
fn closed_rows_are_evicted_after_a_while() {
    let mut w = World::new(&["ann"]);
    let a1 = w.get(0, "a1");
    w.online(0);
    w.c(0).unsubscribe_raw(a1);
    w.sync(0);
    assert_eq!(w.cached(0), ["a1"], "kept for a grace period");

    let later = now_ms() + 2 * 60_000;
    w.c(0)
        .db
        .execute(
            "INSERT OR REPLACE INTO _sync_meta VALUES ('clock_ms', ?)",
            [later],
        )
        .unwrap();
    w.sync(0);
    assert!(w.cached(0).is_empty(), "evicted");
    let clocks: i64 = w
        .c(0)
        .db
        .query_row("SELECT count(*) FROM _sync_clock", [], |r| r.get(0))
        .unwrap();
    assert_eq!(clocks, 0);

    // Reopening fetches it again.
    w.c(0)
        .db
        .execute("DELETE FROM _sync_meta WHERE k = 'clock_ms'", [])
        .unwrap();
    let again = w.get(0, "a1");
    w.online(0);
    assert_eq!(w.rows(0, again)[0]["title"], "Ann's plan");
}

#[test]
fn created_rows_sync_and_stay_watched() {
    let mut w = World::new(&["ann", "bob"]);
    w.c(0)
        .call_raw(
            "docs.write",
            json!({ "insert": [{ "id": "a9", "owner": "ann", "title": "New", "shared": true }] }),
        )
        .unwrap();
    w.online(0);
    assert_eq!(w.server_title("a9"), "New");

    // Bob opens it and edits... no: it's ann's. He reads it.
    let a9 = w.get(1, "a9");
    w.online(1);
    assert_eq!(w.rows(1, a9)[0]["title"], "New");

    // Ann's later edit reaches bob; ann never opened a get, her write keeps it watched.
    w.server
        .execute("UPDATE docs SET title = 'Server edit' WHERE id = 'a9'", [])
        .unwrap();
    w.sync(0);
    assert_eq!(w.cached(0), ["a9"]);
    let title: String = w
        .c(0)
        .db
        .query_row("SELECT title FROM docs WHERE id = 'a9'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(title, "Server edit");

    // Validation runs locally first.
    let err = w.c(0).call_raw(
        "docs.write",
        json!({ "update": { "where": { "id": "a9" }, "set": { "title": "" } } }),
    );
    assert!(err.unwrap_err().to_string().contains("can't be empty"));
}

#[test]
fn push_routing_helpers() {
    let mut w = World::new(&["ann"]);
    w.get(0, "a1");
    let msg = w.c(0).poll_outgoing().unwrap();
    assert_eq!(msg.op, "sync");
    assert_eq!(
        Sync::interest_of(&msg.args),
        [("docs".to_string(), r#"["a1"]"#.to_string())]
    );

    let before = SyncEngine::version(&w.server).unwrap();
    w.server
        .execute("UPDATE docs SET title = 'x' WHERE id = 'a2'", [])
        .unwrap();
    assert_eq!(
        SyncEngine::changed_rows(&w.server, before).unwrap(),
        [("docs".to_string(), r#"["a2"]"#.to_string())]
    );
}

#[test]
fn the_server_refuses_gets() {
    let w = World::new(&[]);
    let msg = ClientMsg {
        id: 1,
        op: "docs.get".into(),
        args: json!({ "id": "a1" }),
    };
    let reply = w
        .ops
        .dispatch(&Ctx::new().with(Me("ann".into())), &w.server, msg);
    assert!(matches!(reply, ServerMsg::Error { .. }), "{reply:?}");
}
