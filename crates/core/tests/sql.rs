//! `sql()`: any read-only SQL against the client's cache, once or live.

use serde_json::{Value as Json, json};
use tandem_core::rusqlite::Connection;
use tandem_core::wire::{ClientMsg, ServerMsg};
use tandem_core::{Api, Client, Ctx, Event, SQL_OP, sql, table};
use tandem_schema::{Table, TableDef};

struct Media;

impl TableDef for Media {
    fn table_def() -> Table {
        Table::new("media")
            .column::<String>("id")
            .column::<String>("title")
            .column::<i64>("kind")
            .primary_key("id")
    }
}

struct Plays;

impl TableDef for Plays {
    fn table_def() -> Table {
        Table::new("plays")
            .column::<i64>("id")
            .column::<String>("media_id")
            .primary_key("id")
    }
}

struct Notes;

impl TableDef for Notes {
    fn table_def() -> Table {
        Table::new("notes").column::<String>("id").primary_key("id")
    }
}

/// `"<table>.exec"`: a local write running the SQL it's given, as a stand-in
/// for sync's typed writes.
fn exec(api: Api, t: &str) -> Api {
    api.local_write(format!("{t}.exec"), t, |_, db, args| {
        db.execute_batch(args.as_str().unwrap())?;
        Ok(Json::Null)
    })
}

fn api() -> Api {
    let api = Api::new()
        .add(table::<Media>())
        .add(table::<Plays>())
        .add(table::<Notes>())
        .add(sql());
    ["media", "plays", "notes"].into_iter().fold(api, exec)
}

fn client() -> Client {
    let mut c = Client::new(Ctx::new(), Connection::open_in_memory().unwrap(), api()).unwrap();
    c.call_raw(
        "media.exec",
        json!("INSERT INTO media VALUES ('m1', 'Alien', 0), ('m2', 'Heat', 1)"),
    )
    .unwrap();
    while c.poll_event().is_some() {}
    c
}

fn changed(c: &mut Client) -> Vec<u64> {
    std::iter::from_fn(|| c.poll_event())
        .filter_map(|e| match e {
            Event::Changed(sub) => Some(sub),
            _ => None,
        })
        .collect()
}

const PLAYED: &str = "SELECT m.title, count(p.id) AS n FROM media m
    LEFT JOIN plays p ON p.media_id = m.id WHERE m.kind = ? GROUP BY m.id";

#[test]
fn runs_once_with_params() {
    let mut c = client();
    let rows = c
        .query_local_raw(
            SQL_OP,
            json!({ "sql": "SELECT id, title FROM media WHERE kind = ?", "params": [1] }),
        )
        .unwrap();
    assert_eq!(rows, json!([{ "id": "m2", "title": "Heat" }]));
}

#[test]
fn live_reruns_when_any_table_it_reads_changes() {
    let mut c = client();
    let sub = c
        .watch_raw(SQL_OP, json!({ "sql": PLAYED, "params": [0] }))
        .unwrap();
    assert_eq!(
        Json::from(c.get_raw(sub).to_vec()),
        json!([{ "title": "Alien", "n": 0 }])
    );

    // The joined table...
    c.call_raw(
        "plays.exec",
        json!("INSERT INTO plays (media_id) VALUES ('m1')"),
    )
    .unwrap();
    assert_eq!(changed(&mut c), [sub]);
    assert_eq!(
        Json::from(c.get_raw(sub).to_vec()),
        json!([{ "title": "Alien", "n": 1 }])
    );

    // ...and the main one.
    c.call_raw(
        "media.exec",
        json!("UPDATE media SET title = 'Alien³' WHERE id = 'm1'"),
    )
    .unwrap();
    assert_eq!(changed(&mut c), [sub]);

    // A table it doesn't read leaves it alone.
    c.call_raw("notes.exec", json!("INSERT INTO notes VALUES ('n1')"))
        .unwrap();
    assert_eq!(changed(&mut c), Vec::<u64>::new());
}

#[test]
fn only_reads() {
    let mut c = client();
    for sql in [
        "DELETE FROM media",
        "UPDATE media SET kind = 2",
        "PRAGMA writable_schema = ON",
        "SELECT 1; DELETE FROM media",
    ] {
        let args = json!({ "sql": sql });
        assert!(c.query_local_raw(SQL_OP, args.clone()).is_err(), "{sql}");
        assert!(c.watch_raw(SQL_OP, args).is_err(), "{sql}");
    }
    let n = c
        .query_local_raw(SQL_OP, json!({ "sql": "SELECT count(*) AS n FROM media" }))
        .unwrap();
    assert_eq!(n, json!([{ "n": 2 }]));
}

#[test]
fn the_server_refuses_it() {
    let api = api();
    let db = Connection::open_in_memory().unwrap();
    api.install(&db).unwrap();
    let msg = ClientMsg {
        id: 1,
        op: SQL_OP.into(),
        args: json!({ "sql": "SELECT * FROM media" }),
    };
    assert!(matches!(
        api.dispatch(&Ctx::new(), &db, msg),
        ServerMsg::Error { .. }
    ));
}
