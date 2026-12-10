//! What an app writes: tables, ops, and one `api()` registry. The server
//! dispatches through it; the client (native or wasm) is built with it too.

use serde::{Deserialize, Serialize};

use tandem::op::{Mutation, Op, Query, View, mutation, query, view};
use tandem::rusqlite::{Connection, Transaction};
use tandem::schema::{Sql, TableDef, table};
use tandem::sync::{OnDemandTable, SyncEngine, SyncTable, on_demand, queries, sync, writes};
use tandem::{Api, Ctx, Filter, Result};

#[cfg(not(target_family = "wasm"))]
mod server;
#[cfg(not(target_family = "wasm"))]
pub use server::start_server;

/// Every op, for both sides: the server dispatches through it, the wasm
/// client runs views locally with it. One definition, so they agree.
pub fn api() -> Api {
    api_with(&SyncEngine::new())
}

/// `api()` on a given engine: the server keeps the engine, to compact it.
pub fn api_with(engine: &SyncEngine) -> Api {
    Api::new()
        .add(query::<Movies>())
        .add(mutation::<AddMedia>())
        .add(mutation::<RemoveMedia>())
        .add(view::<MyMovies>())
        .add(view::<MyMedia>())
        // `sync`: every row of `media` the user may see, kept current.
        .add(sync::<Media>(engine))
        // `media.query`: typed queries over those rows, run on the client.
        .add(queries::<Media>(engine))
        // `media.write`: insert/upsert/update/delete on the client's own
        // SQLite; synced to the server in the background.
        .add(writes::<Media>(engine))
        // `docs`: shared documents, synced on demand: a client holds only
        // the ones it opens (`db.docs.get({ id })`), checked per row.
        .add(on_demand::<Doc>(engine))
        .add(writes::<Doc>(engine))
}

/// The app's own tables, on both sides. The server then runs `api().install(db)`.
pub fn migrate(db: &Connection) -> Result<()> {
    db.execute_batch(&Sql::create_table(&Media::table_def()))?;
    db.execute_batch(&Sql::create_table(&Doc::table_def()))?;
    Ok(())
}

table! {
    /// A shared document: its owner, and anyone if `shared`, may read and edit it.
    pub struct Doc("docs", key(id)) {
        pub id: String,
        pub owner: String,
        pub title: String,
        pub body: String,
        pub shared: bool = false,
    }
}

impl OnDemandTable for Doc {
    fn readable(cx: &Ctx) -> Result<Filter> {
        let User(me) = cx.require()?;
        Ok(Doc::OWNER.eq(me).or(Doc::SHARED.eq(true)))
    }
}

/// Who is asking: set by the server from auth, by the client from `open`.
#[derive(Clone, Debug)]
pub struct User(pub String);

// ---- tables -----------------------------------------------------------------

// The row views return is the table's own declaration, so the two can't drift.
table! {
    /// A full row: what views cache. Its TS type comes from the table.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub struct Media("media", key(id)) {
        pub id: String,
        pub user_id: String,
        pub kind: i64,
        pub title: String,
    }
}

impl SyncTable for Media {
    /// Each row belongs to one user, by `user_id`.
    const SCOPE: &'static str = Media::USER_ID.name;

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

// ---- views --------------------------------------------------------------

/// The user's movies.
#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct MyMovies {}

impl Op for MyMovies {
    const NAME: &'static str = "media.my_movies";
    type Output = Vec<Media>;
}

impl View for MyMovies {
    type Row = Media;

    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?;
        Ok(Media::USER_ID.eq(id).and(Media::KIND.eq(0)))
    }
}

/// All the user's media: overlaps `MyMovies`.
#[derive(Serialize, Deserialize, ts_rs::TS)]
pub struct MyMedia {}

impl Op for MyMedia {
    const NAME: &'static str = "media.mine";
    type Output = Vec<Media>;
}

impl View for MyMedia {
    type Row = Media;

    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?;
        Ok(Media::USER_ID.eq(id))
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
        let User(id) = cx.require()?;
        let rows = Media::select((Media::ID, Media::TITLE))
            .filter(Media::USER_ID.eq(id).and(Media::KIND.eq(0)))
            .all(db)?;
        Ok(rows
            .into_iter()
            .map(|(id, title)| Movie { id, title })
            .collect())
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
        let User(me) = cx.require()?;
        Media::insert(
            tx,
            [
                Media::ID.set(&self.id),
                Media::USER_ID.set(me),
                Media::KIND.set(self.kind),
                Media::TITLE.set(&self.title),
            ],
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
        let User(me) = cx.require()?;
        let n = Media::delete(tx, Media::ID.eq(&self.id).and(Media::USER_ID.eq(me)))?;
        Ok(n > 0)
    }
}
