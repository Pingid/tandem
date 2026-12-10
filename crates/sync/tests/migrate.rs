//! Migrations and sync: a rebuild drops a table's sync triggers, and
//! `api.install` after it puts them back. The order the README asks for.

use tandem_core::rusqlite::Connection;
use tandem_core::{Api, Ctx, Result};
use tandem_schema::{Change, Migrate, Table, TableDef};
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

#[test]
fn install_after_a_rebuild_restores_sync() {
    let db = Connection::open_in_memory().unwrap();

    // The app as first shipped.
    Migrate::new().with::<V1>().migrate(&db).unwrap();
    Api::new()
        .add(sync::<V1>(&SyncEngine::new()))
        .install(&db)
        .unwrap();
    assert!(triggers(&db) > 0);
    db.execute("INSERT INTO notes VALUES ('n1', 'ann', 'hi', 1)", [])
        .unwrap();
    let before = clocks(&db);
    assert!(before > 0, "the insert was stamped");

    // The next version starts: migrate, then install.
    let m = Migrate::new().with::<V2>().migrate(&db).unwrap();
    assert_eq!(
        m.changes,
        [(
            "notes".to_string(),
            Change::Rebuilt {
                dropped: vec!["rank".into()]
            }
        )]
    );
    assert_eq!(
        triggers(&db),
        0,
        "the rebuild took the triggers with the old table"
    );

    Api::new()
        .add(sync::<V2>(&SyncEngine::new()))
        .install(&db)
        .unwrap();
    assert!(triggers(&db) > 0);
    db.execute("INSERT INTO notes VALUES ('n2', 'ann', 'again')", [])
        .unwrap();
    assert!(clocks(&db) > before, "writes are stamped again");
}
