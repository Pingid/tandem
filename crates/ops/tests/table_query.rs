//! Table queries end to end: a server and a client, sync pulls in between,
//! and live queries that follow them.

use serde_json::{Value as Json, json};
use tandem_ops::op::{SyncEngine, SyncTable};
use tandem_ops::rusqlite::{Connection, params};
use tandem_ops::wire::{ClientMsg, ServerMsg};
use tandem_ops::{Client, Ctx, Event, Result, Router};
use tandem_schema::{Bool, Integer, Sql, Table, TableDef, Text};

struct Owner(String);

struct People;

impl TableDef for People {
    fn table_def() -> Table {
        Table::new("people")
            .column::<Integer>("id")
            .column::<Text>("owner")
            .column::<Text>("name")
            .column::<Text>("role")
            .column::<Bool>("active")
            .primary_key("id")
    }
}

impl SyncTable for People {
    const SCOPE: &'static str = "owner";

    fn scope(cx: &Ctx) -> Result<String> {
        let Owner(o) = cx.require()?;
        Ok(o.clone())
    }
}

fn ops() -> Router {
    let engine = SyncEngine::new();
    Router::new()
        .bundle(engine.sync::<People>())
        .bundle(engine.queries::<People>())
}

struct World {
    ops: Router,
    server: Connection,
    client: Client,
}

impl World {
    fn new() -> Self {
        let ops = ops();
        let server = Connection::open_in_memory().unwrap();
        server
            .execute_batch(&Sql::create_table(&People::table_def()))
            .unwrap();
        ops.install(&server).unwrap();
        let local = Connection::open_in_memory().unwrap();
        local
            .execute_batch(&Sql::create_table(&People::table_def()))
            .unwrap();
        let cx = || Ctx::new().with(Owner("ann".into()));
        World {
            client: Client::new(cx(), local, self::ops()).unwrap(),
            ops,
            server,
        }
    }

    fn insert(&self, id: i64, owner: &str, name: &str, role: &str, active: bool) {
        self.server
            .execute(
                "INSERT INTO people VALUES (?, ?, ?, ?, ?)",
                params![id, owner, name, role, active],
            )
            .unwrap();
    }

    /// Pull, deliver every message, and return the events that came out.
    fn pull(&mut self) -> Vec<Event> {
        self.client.call_raw("sync", json!({})).unwrap();
        while let Some(msg) = self.client.poll_outgoing() {
            let reply = self
                .ops
                .dispatch(&Ctx::new().with(Owner("ann".into())), &self.server, msg);
            self.client.receive(reply).unwrap();
        }
        std::iter::from_fn(|| self.client.poll_event()).collect()
    }

    fn rows(&self, sub: u64) -> Vec<Json> {
        self.client
            .get_raw(sub)
            .iter()
            .cloned()
            .map(Json::Object)
            .collect()
    }
}

#[test]
fn live_queries_follow_pulls() {
    let mut w = World::new();
    w.insert(1, "ann", "Ada", "admin", true);
    w.insert(2, "ann", "Bob", "member", false);
    w.insert(3, "zed", "Cy", "admin", true); // out of scope: never synced

    let admins = w
        .client
        .watch_raw(
            "people.query",
            json!({ "select": ["name", "active"], "where": { "role": "admin" }, "orderBy": { "name": "desc" } }),
        )
        .unwrap();
    assert_eq!(w.rows(admins), Vec::<Json>::new(), "nothing synced yet");

    let events = w.pull();
    assert!(events.contains(&Event::Changed(admins)), "{events:?}");
    assert_eq!(w.rows(admins), [json!({ "name": "Ada", "active": true })]);

    // A change the query matches re-runs it; one it doesn't, doesn't notify.
    w.insert(4, "ann", "Dee", "admin", false);
    assert!(w.pull().contains(&Event::Changed(admins)));
    assert_eq!(
        w.rows(admins),
        [
            json!({ "name": "Dee", "active": false }),
            json!({ "name": "Ada", "active": true })
        ]
    );
    w.insert(5, "ann", "Eve", "member", true);
    assert!(!w.pull().contains(&Event::Changed(admins)));

    // Removals arrive through the same pull.
    w.server
        .execute("DELETE FROM people WHERE id = 1", [])
        .unwrap();
    assert!(w.pull().contains(&Event::Changed(admins)));
    assert_eq!(w.rows(admins), [json!({ "name": "Dee", "active": false })]);
}

#[test]
fn one_off_queries_read_the_cache() {
    let mut w = World::new();
    w.insert(1, "ann", "Ada", "admin", true);
    w.insert(2, "ann", "Bob", "member", false);
    w.pull();
    let out = w
        .client
        .query_local_raw(
            "people.query",
            json!({ "select": ["id"], "where": { "active": true } }),
        )
        .unwrap();
    assert_eq!(out, json!([{ "id": 1 }]));

    // `subscribe` on a table query has nothing to fetch: it watches, sends nothing.
    w.client.subscribe_raw("people.query", json!({})).unwrap();
    assert!(w.client.poll_outgoing().is_none());

    let bad = w
        .client
        .query_local_raw("people.query", json!({ "where": { "salary": 1 } }));
    assert!(
        bad.unwrap_err()
            .to_string()
            .contains("no column \"salary\"")
    );
}

#[test]
fn the_server_refuses_table_queries() {
    let w = World::new();
    let reply = w.ops.dispatch(
        &Ctx::new().with(Owner("ann".into())),
        &w.server,
        ClientMsg {
            id: 7,
            op: "people.query".into(),
            args: json!({}),
        },
    );
    let ServerMsg::Error { id: 7, message } = reply else {
        panic!("{reply:?}")
    };
    assert!(
        message.contains("only against the client's cache"),
        "{message}"
    );
}

#[test]
#[should_panic(expected = "bundle engine.sync")]
fn queries_need_the_table_synced() {
    let engine = SyncEngine::new();
    let _ = Router::new().bundle(engine.queries::<People>());
}
