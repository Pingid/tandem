//! Install hooks: `on_install` runs on both sides, `on_install_server` and
//! `on_install_client` on one, all in the order they were added.

use std::sync::{Arc, Mutex};

use tandem_core::rusqlite::Connection;
use tandem_core::{Api, server_table, table};
use tandem_schema::{Table, TableDef};

struct Media;

impl TableDef for Media {
    fn table_def() -> Table {
        Table::new("media")
            .column::<String>("id")
            .column::<String>("title")
            .primary_key("id")
    }
}

struct Audit;

impl TableDef for Audit {
    fn table_def() -> Table {
        Table::new("audit")
            .column::<i64>("at")
            .column::<String>("what")
    }
}

fn exists(db: &Connection, name: &str) -> bool {
    db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = ?)",
        [name],
        |r| r.get(0),
    )
    .unwrap()
}

/// An api whose hooks log their names as they run.
fn api(log: &Arc<Mutex<Vec<&'static str>>>) -> Api {
    let hook = |name: &'static str| {
        let log = log.clone();
        move |_: &Connection| {
            log.lock().unwrap().push(name);
            Ok(())
        }
    };
    Api::new()
        .add(table::<Media>())
        .add(server_table::<Audit>())
        .on_install(hook("both 1"))
        // Hangs off a server-only table: on a client it would fail.
        .on_install_server(|db| {
            db.execute_batch("CREATE INDEX IF NOT EXISTS audit_at ON audit (at)")?;
            Ok(())
        })
        .on_install_server(hook("server"))
        .on_install_client(|db| {
            db.execute_batch("CREATE TABLE IF NOT EXISTS drafts (body TEXT)")?;
            Ok(())
        })
        .on_install_client(hook("client"))
        .on_install(hook("both 2"))
}

#[test]
fn each_side_runs_its_own_hooks_and_the_shared_ones_in_order() {
    let log = Arc::new(Mutex::new(vec![]));
    let api = api(&log);

    let server = Connection::open_in_memory().unwrap();
    api.install(&server).unwrap();
    assert_eq!(*log.lock().unwrap(), ["both 1", "server", "both 2"]);
    assert!(exists(&server, "audit_at"));
    assert!(!exists(&server, "drafts"));

    log.lock().unwrap().clear();
    let client = Connection::open_in_memory().unwrap();
    api.install_client(&client).unwrap();
    assert_eq!(*log.lock().unwrap(), ["both 1", "client", "both 2"]);
    assert!(exists(&client, "drafts"));
    assert!(!exists(&client, "audit") && !exists(&client, "audit_at"));
}

#[test]
fn a_failing_hook_rolls_its_side_back_and_leaves_the_other_alone() {
    let api = Api::new()
        .add(table::<Media>())
        .on_install_client(|_| anyhow::bail!("no"));

    let client = Connection::open_in_memory().unwrap();
    assert!(api.install_client(&client).is_err());
    assert!(!exists(&client, "media"));

    let server = Connection::open_in_memory().unwrap();
    api.install(&server).unwrap();
    assert!(exists(&server, "media"));
}
