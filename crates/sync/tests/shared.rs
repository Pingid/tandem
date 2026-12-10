//! Shared rows: in a table whose scope column is nullable, a row with a NULL
//! scope is every scope's. Every client pulls it; only the server writes it.

use serde_json::{Value as Json, json};
use tandem_core::rusqlite::Connection;
use tandem_core::wire::ServerMsg;
use tandem_core::{Api, Client, Ctx, Result};
use tandem_schema::{Table, TableDef};
use tandem_sync::{SHARED_SCOPE, SyncEngine, SyncTable, sync, writes};

#[derive(Clone)]
struct Owner(String);

/// Tips: a user's own, and NULL-owner ones for everyone.
struct Tips;

impl TableDef for Tips {
    fn table_def() -> Table {
        Table::new("tips")
            .column::<String>("id")
            .column::<Option<String>>("owner")
            .column::<String>("body")
            .primary_key("id")
    }
}

impl SyncTable for Tips {
    const SCOPE: &'static str = "owner";

    fn scope(cx: &Ctx) -> Result<String> {
        let Owner(o) = cx.require()?;
        Ok(o.clone())
    }
}

fn api(engine: &SyncEngine) -> Api {
    Api::new()
        .add(sync::<Tips>(engine))
        .add(writes::<Tips>(engine))
}

struct World {
    engine: SyncEngine,
    ops: Api,
    server: Connection,
    clients: Vec<(Owner, Client)>,
}

impl World {
    fn new(owners: &[&str]) -> Self {
        let engine = SyncEngine::new();
        let ops = api(&engine);
        let server = Connection::open_in_memory().unwrap();
        ops.install(&server).unwrap();
        let clients = owners
            .iter()
            .map(|o| {
                let owner = Owner(o.to_string());
                let db = Connection::open_in_memory().unwrap();
                let cx = Ctx::new().with(owner.clone());
                (owner, Client::new(cx, db, api(&SyncEngine::new())).unwrap())
            })
            .collect();
        World {
            engine,
            ops,
            server,
            clients,
        }
    }

    fn sync(&mut self, i: usize) {
        let (owner, client) = &mut self.clients[i];
        client.refresh().unwrap();
        while let Some(msg) = client.poll_outgoing() {
            let reply = self
                .ops
                .dispatch(&Ctx::new().with(owner.clone()), &self.server, msg);
            client.receive(reply).unwrap();
        }
        while client.poll_event().is_some() {}
    }

    fn db(&self, i: usize) -> &Connection {
        &self.clients[i].1.db
    }

    fn write(&mut self, i: usize, w: Json) -> Result<u64> {
        self.clients[i].1.call_raw("tips.write", w)
    }

    /// Run SQL on the server, as the app's own code would.
    fn server_sql(&self, sql: &str) {
        self.server.execute_batch(sql).unwrap();
    }
}

fn tips(db: &Connection) -> Json {
    let mut stmt = db
        .prepare("SELECT id, owner, body FROM tips ORDER BY id")
        .unwrap();
    let rows = stmt
        .query_map([], |r| {
            Ok(json!([
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?
            ]))
        })
        .unwrap();
    Json::from(rows.map(|r| r.unwrap()).collect::<Vec<_>>())
}

#[test]
fn shared_rows_reach_every_scope_and_follow_the_server() {
    let mut w = World::new(&["ann", "bob"]);
    w.server_sql("INSERT INTO tips VALUES ('t0', NULL, 'for all'), ('a1', 'ann', 'ann only');");
    w.sync(0);
    w.sync(1);
    assert_eq!(
        tips(w.db(0)),
        json!([["a1", "ann", "ann only"], ["t0", null, "for all"]])
    );
    assert_eq!(tips(w.db(1)), json!([["t0", null, "for all"]]));

    // An edit to a shared row concerns everyone.
    let before = SyncEngine::version(&w.server).unwrap();
    w.server_sql("UPDATE tips SET body = 'edited' WHERE id = 't0';");
    assert_eq!(
        SyncEngine::changed_scopes(&w.server, before).unwrap(),
        [SHARED_SCOPE]
    );
    w.sync(0);
    w.sync(1);
    assert_eq!(tips(w.db(1)), json!([["t0", null, "edited"]]));

    // Bob's own rows sync as before, beside the shared ones.
    w.write(1, json!({ "insert": [{ "id": "b1", "body": "bob's" }] }))
        .unwrap();
    w.sync(1);
    w.sync(0);
    assert_eq!(
        tips(&w.server),
        json!([
            ["a1", "ann", "ann only"],
            ["b1", "bob", "bob's"],
            ["t0", null, "edited"]
        ])
    );
    assert_eq!(
        tips(w.db(0)),
        json!([["a1", "ann", "ann only"], ["t0", null, "edited"]])
    );

    w.server_sql("DELETE FROM tips WHERE id = 't0';");
    w.sync(0);
    w.sync(1);
    assert_eq!(tips(w.db(0)), json!([["a1", "ann", "ann only"]]));
    assert_eq!(tips(w.db(1)), json!([["b1", "bob", "bob's"]]));
}

#[test]
fn clients_cant_write_shared_rows() {
    let mut w = World::new(&["ann", "bob"]);
    w.server_sql("INSERT INTO tips VALUES ('t0', NULL, 'for all');");
    w.sync(0);
    w.sync(1);

    // The write op only touches the writer's own rows, and fills in its scope.
    w.write(
        1,
        json!({ "update": { "where": { "id": "t0" }, "set": { "body": "mine now" } } }),
    )
    .unwrap();
    w.write(1, json!({ "delete": { "where": { "id": "t0" } } }))
        .unwrap();
    w.write(
        1,
        json!({ "insert": [{ "id": "b1", "owner": null, "body": "bob's" }] }),
    )
    .unwrap();
    assert_eq!(
        tips(w.db(1)),
        json!([["b1", "bob", "bob's"], ["t0", null, "for all"]])
    );

    // Plain SQL on his own cache gets past that, but not past the server:
    // it refuses, and his cache goes back to the server's rows.
    w.db(1)
        .execute_batch(
            "UPDATE tips SET body = 'hacked' WHERE id = 't0';
             INSERT INTO tips VALUES ('x', NULL, 'for all, says bob');",
        )
        .unwrap();
    w.sync(1);
    assert_eq!(
        tips(&w.server),
        json!([["b1", "bob", "bob's"], ["t0", null, "for all"]])
    );
    w.sync(1);
    assert_eq!(
        tips(w.db(1)),
        json!([["b1", "bob", "bob's"], ["t0", null, "for all"]])
    );
    w.sync(0);
    assert_eq!(tips(w.db(0)), json!([["t0", null, "for all"]]));
}

#[test]
fn a_reset_drops_shared_rows_deleted_meanwhile() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let mut w = World::new(&["ann"]);
    w.server_sql("INSERT INTO tips VALUES ('t0', NULL, 'old'), ('t1', NULL, 'kept');");
    w.sync(0);
    w.server_sql("DELETE FROM tips WHERE id = 't0';");

    // Long after, the server forgets that delete: ann, who never saw it,
    // starts over, and the reset drops t0.
    let now: i64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    w.server
        .execute(
            "INSERT OR REPLACE INTO _sync_meta VALUES ('clock_ms', ?)",
            [now + 40 * DAY],
        )
        .unwrap();
    assert_eq!(w.engine.compact(&w.server, 30 * DAY).unwrap(), 1);
    w.server_sql("DELETE FROM _sync_meta WHERE k = 'clock_ms';");
    w.sync(0);
    assert_eq!(tips(w.db(0)), json!([["t1", null, "kept"]]));
}

#[test]
fn the_shared_scope_is_reserved() {
    let mut w = World::new(&["ann"]);
    let (_, client) = &mut w.clients[0];
    client.refresh().unwrap();
    let msg = client.poll_outgoing().unwrap();
    let reply = w
        .ops
        .dispatch(&Ctx::new().with(Owner(SHARED_SCOPE.into())), &w.server, msg);
    match reply {
        ServerMsg::Error { message, .. } => assert!(message.contains("shared rows"), "{message}"),
        other => panic!("synced as {SHARED_SCOPE:?}: {other:?}"),
    }
}

/// Like `Tips`, but keyed on `(owner, id)`: the scope column is in the key,
/// so a shared row's key holds a NULL.
struct Keyed;

impl TableDef for Keyed {
    fn table_def() -> Table {
        Table::new("keyed")
            .column::<Option<String>>("owner")
            .column::<String>("id")
            .column::<String>("body")
            .primary_key(tandem_schema::Key(vec!["owner".into(), "id".into()]))
    }
}

impl SyncTable for Keyed {
    const SCOPE: &'static str = "owner";

    fn scope(cx: &Ctx) -> Result<String> {
        let Owner(o) = cx.require()?;
        Ok(o.clone())
    }
}

#[test]
fn shared_rows_keyed_on_the_scope_column_arrive_alive() {
    let api = |e: &SyncEngine| Api::new().add(sync::<Keyed>(e));
    let engine = SyncEngine::new();
    let ops = api(&engine);
    let server = Connection::open_in_memory().unwrap();
    ops.install(&server).unwrap();
    server
        .execute_batch("INSERT INTO keyed VALUES (NULL, 'p', 'for all'), ('ann', 'p', 'ann');")
        .unwrap();

    let ann = Owner("ann".into());
    let db = Connection::open_in_memory().unwrap();
    let mut client =
        Client::new(Ctx::new().with(ann.clone()), db, api(&SyncEngine::new())).unwrap();
    // A second round proves the shared row isn't re-inserted each pull.
    for _ in 0..3 {
        client.refresh().unwrap();
        while let Some(msg) = client.poll_outgoing() {
            let reply = ops.dispatch(&Ctx::new().with(ann.clone()), &server, msg);
            client.receive(reply).unwrap();
        }
        while client.poll_event().is_some() {}
    }

    let mut stmt = client
        .db
        .prepare("SELECT owner, id, body FROM keyed ORDER BY owner")
        .unwrap();
    let rows: Vec<(Option<String>, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        rows,
        [
            (None, "p".into(), "for all".into()),
            (Some("ann".into()), "p".into(), "ann".into())
        ]
    );
}
