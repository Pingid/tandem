//! What an app writes: tables, ops, and one `ops()` registry. The server
//! dispatches through it; the client (native or wasm) is built with it too.

use serde::{Deserialize, Serialize};

use tandem::op::{
    Collection, Mutation, OnDemandTable, Op, Query, SyncEngine, SyncTable, collection, mutation,
    query,
};
use tandem::rusqlite::{Connection, Transaction, params};
use tandem::schema::{Bool, Integer, Sql, Table, TableDef, Text};
use tandem::{Ctx, Filter, Result, Router};

#[cfg(not(target_family = "wasm"))]
mod server;
#[cfg(not(target_family = "wasm"))]
pub use server::start_server;

/// Every op, for both sides: the server dispatches through it, the wasm
/// client runs collections locally with it. One definition, so they agree.
pub fn ops() -> Router {
    ops_with(&SyncEngine::new())
}

/// `ops()` on a given engine: the server keeps the engine, to compact it.
pub fn ops_with(engine: &SyncEngine) -> Router {
    Router::new()
        .bundle(query::<Movies>())
        .bundle(mutation::<AddMedia>())
        .bundle(mutation::<RemoveMedia>())
        .bundle(collection::<MyMovies>())
        .bundle(collection::<MyMedia>())
        // `sync.pull`: every row of `media` the user may see, kept current.
        .bundle(engine.sync::<Media>())
        // `media.query`: typed queries over those rows, run on the client.
        .bundle(engine.queries::<Media>())
        // `media.write`: insert/upsert/update/delete on the client's own
        // SQLite; synced to the server in the background.
        .bundle(engine.writes::<Media>())
        // `docs`: shared documents, synced on demand: a client holds only
        // the ones it opens (`db.docs.get({ id })`), checked per row.
        .bundle(engine.on_demand::<Doc>())
        .bundle(engine.writes::<Doc>())
}

/// The app's own tables, on both sides. The server then runs `ops().install(db)`.
pub fn migrate(db: &Connection) -> Result<()> {
    db.execute_batch(&Sql::create_table(&Media::table_def()))?;
    db.execute_batch(&Sql::create_table(&Doc::table_def()))?;
    Ok(())
}

/// A shared document: its owner, and anyone if `shared`, may read and edit it.
pub struct Doc;

impl TableDef for Doc {
    fn table_def() -> Table {
        let mut t = Table::new("docs")
            .column::<Text>("id")
            .column::<Text>("owner")
            .column::<Text>("title")
            .column::<Text>("body")
            .column::<Bool>("shared")
            .primary_key("id");
        t.columns[4].default = Some("0".into());
        t
    }
}

impl OnDemandTable for Doc {
    fn readable(cx: &Ctx) -> Result<Filter> {
        let User(me) = cx.require()?;
        Ok(Filter::new("owner = ? OR shared = 1", [me.clone()]))
    }
}

/// Who is asking: set by the server from auth, by the client from `open`.
#[derive(Clone, Debug)]
pub struct User(pub String);

// ---- tables -----------------------------------------------------------------

/// A full row: what collections cache.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct Media {
    pub id: String,
    pub user_id: String,
    pub kind: i64,
    pub title: String,
}

impl TableDef for Media {
    fn table_def() -> Table {
        Table::new("media")
            .column::<Text>("id")
            .column::<Text>("user_id")
            .column::<Integer>("kind")
            .column::<Text>("title")
            .primary_key("id")
    }
}

impl SyncTable for Media {
    /// Each row belongs to one user, by `user_id`.
    const SCOPE: &'static str = "user_id";

    fn scope(cx: &Ctx) -> Result<String> {
        let User(id) = cx.require()?;
        Ok(id.clone())
    }

    /// Runs on the client for `store.insert`/`update`, and on the server for
    /// every pushed row.
    fn validate(_: &Ctx, row: &tandem::sql::RawRow) -> Result<()> {
        let title = row.get("title").and_then(|t| t.as_str()).unwrap_or("");
        tandem::anyhow::ensure!(!title.trim().is_empty(), "title: can't be empty");
        tandem::anyhow::ensure!(title.len() <= 200, "title: at most 200 characters");
        Ok(())
    }
}

// ---- collections --------------------------------------------------------------

/// The user's movies.
#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct MyMovies {}

impl Op for MyMovies {
    const NAME: &'static str = "media.my_movies";
    type Output = Vec<Media>;
}

impl Collection for MyMovies {
    type Row = Media;

    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?;
        Ok(Filter::new("user_id = ? AND kind = 0", [id.clone()]))
    }
}

/// All the user's media: overlaps `MyMovies`.
#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct MyMedia {}

impl Op for MyMedia {
    const NAME: &'static str = "media.mine";
    type Output = Vec<Media>;
}

impl Collection for MyMedia {
    type Row = Media;

    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?;
        Ok(Filter::new("user_id = ?", [id.clone()]))
    }
}

// ---- queries ----------------------------------------------------------------

/// A plain query: a projection, runnable locally or remotely.
#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct Movies {}

#[derive(Debug, PartialEq, Serialize, Deserialize, ts_rs::TS)]
pub struct Movie {
    pub id: String,
    pub title: String,
}

impl Op for Movies {
    const NAME: &'static str = "media.movies";
    type Output = Vec<Movie>;
}

impl Query for Movies {
    fn run(&self, cx: &Ctx, db: &Connection) -> Result<Vec<Movie>> {
        let mut stmt = db.prepare("SELECT id, title FROM media WHERE user_id = ? AND kind = 0")?;
        let User(id) = cx.require()?;
        let rows = stmt.query_map(params![id], |r| {
            Ok(Movie {
                id: r.get(0)?,
                title: r.get(1)?,
            })
        })?;
        Ok(rows.collect::<tandem::rusqlite::Result<_>>()?)
    }
}

// ---- mutations ----------------------------------------------------------------

#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct AddMedia {
    pub id: String,
    pub kind: i64,
    pub title: String,
}

impl Op for AddMedia {
    const NAME: &'static str = "media.add";
    type Output = ();
}

impl Mutation for AddMedia {
    fn apply(&self, cx: &Ctx, tx: &Transaction) -> Result<()> {
        tx.execute(
            "INSERT INTO media (id, user_id, kind, title) VALUES (?, ?, ?, ?)",
            params![self.id, cx.require::<User>()?.0, self.kind, self.title],
        )?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct RemoveMedia {
    pub id: String,
}

impl Op for RemoveMedia {
    const NAME: &'static str = "media.remove";
    type Output = bool;
}

impl Mutation for RemoveMedia {
    fn apply(&self, cx: &Ctx, tx: &Transaction) -> Result<bool> {
        // Scoped: you can only remove your own.
        let n = tx.execute(
            "DELETE FROM media WHERE id = ? AND user_id = ?",
            params![self.id, cx.require::<User>()?.0],
        )?;
        Ok(n > 0)
    }
}
