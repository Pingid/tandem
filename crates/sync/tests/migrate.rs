//! Tables an api registers, migrated by `install`: on the server all of
//! them, in a client only those on both sides; and sync's triggers, which a
//! rebuild drops, put back in the same transaction.

use tandem_core::rusqlite::Connection;
use tandem_core::{Api, Ctx, Result};
use tandem_schema::{Change, Table, TableDef};
use tandem_sync::{SyncEngine, SyncTable, sync};

struct Owner(String);

/// `notes` as first shipped.
struct V1;

impl TableDef for V1 {
    fn table_def() -> Table {
        Table::new("notes")
            .column::<String>("id")
            .column::<String>("owner")
            .column::<String>("body")
            .column::<i64>("rank")
            .primary_key("id")
    }
}

/// `notes` without `rank`: a rebuild.
struct V2;

impl TableDef for V2 {
    fn table_def() -> Table {
        Table::new("notes")
            .column::<String>("id")
            .column::<String>("owner")
            .column::<String>("body")
            .primary_key("id")
    }
}

impl SyncTable for V1 {
    const SCOPE: &'static str = "owner";
    fn scope(cx: &Ctx) -> Result<String> {
        Ok(cx.require::<Owner>()?.0.clone())
    }
}

impl SyncTable for V2 {
    const SCOPE: &'static str = "owner";
    fn scope(cx: &Ctx) -> Result<String> {
        Ok(cx.require::<Owner>()?.0.clone())
    }
}

fn triggers(db: &Connection) -> i64 {
    db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'notes'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn clocks(db: &Connection) -> i64 {
    db.query_row("SELECT count(*) FROM _sync_clock", [], |r| r.get(0))
        .unwrap()
}

fn exists(db: &Connection, table: &str) -> bool {
    db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name = ?",
        [table],
        |r| r.get::<_, i64>(0),
    )
    .unwrap()
        == 1
}

#[test]
fn install_migrates_and_keeps_sync_working() {
    let db = Connection::open_in_memory().unwrap();

    // The app as first shipped: `sync::<V1>` registers `notes`.
    let m = Api::new()
        .add(sync::<V1>(&SyncEngine::new()))
        .install(&db)
        .unwrap();
    assert_eq!(m.changes, [("notes".to_string(), Change::Created)]);
    db.execute("INSERT INTO notes VALUES ('n1', 'ann', 'hi', 1)", [])
        .unwrap();
    let before = clocks(&db);
    assert!(before > 0, "the insert was stamped");

    // The next version: dropping `rank` rebuilds `notes`, which drops its
    // triggers; install puts them back before anyone else can write.
    let m = Api::new()
        .add(sync::<V2>(&SyncEngine::new()))
        .install(&db)
        .unwrap();
    assert_eq!(
        m.changes,
        [(
            "notes".to_string(),
            Change::Rebuilt {
                dropped: vec!["rank".into()]
            }
        )]
    );
    assert!(triggers(&db) > 0);
    db.execute("INSERT INTO notes VALUES ('n2', 'ann', 'again')", [])
        .unwrap();
    assert!(clocks(&db) > before, "writes are stamped again");

    // Nothing to do the next time.
    let m = Api::new()
        .add(sync::<V2>(&SyncEngine::new()))
        .install(&db)
        .unwrap();
    assert!(m.is_empty());
}

/// Server-only: never in a client.
struct Sessions;

impl TableDef for Sessions {
    fn table_def() -> Table {
        Table::new("sessions")
            .column::<String>("token")
            .primary_key("token")
    }
}

/// Only the app's own SQL touches it.
struct Tags;

impl TableDef for Tags {
    fn table_def() -> Table {
        Table::new("tags")
            .column::<String>("tag")
            .primary_key("tag")
    }
}

fn api() -> Api {
    Api::new()
        .server_table::<Sessions>()
        .table::<Tags>()
        .add(sync::<V2>(&SyncEngine::new()))
}

#[test]
fn server_tables_stay_on_the_server() {
    let server = Connection::open_in_memory().unwrap();
    api().install(&server).unwrap();
    assert!(exists(&server, "sessions") && exists(&server, "tags") && exists(&server, "notes"));

    let client = Connection::open_in_memory().unwrap();
    api().install_client(&client).unwrap();
    assert!(!exists(&client, "sessions"));
    assert!(exists(&client, "tags") && exists(&client, "notes"));
}

#[test]
fn registering_a_table_again_is_fine_and_both_wins() {
    let api = Api::new()
        .server_table::<Tags>()
        .table::<Tags>()
        .add(sync::<V2>(&SyncEngine::new()))
        .table::<V2>();
    let tables: Vec<_> = api
        .tables()
        .map(|(t, side)| (t.name.as_str(), side))
        .collect();
    assert_eq!(
        tables,
        [
            ("tags", tandem_core::Side::Both),
            ("notes", tandem_core::Side::Both)
        ]
    );
}

#[test]
#[should_panic(expected = "registered twice, differently")]
fn registering_a_table_differently_panics() {
    let _ = Api::new().table::<V1>().table::<V2>();
}
