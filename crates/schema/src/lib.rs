mod col;
pub use col::{Col, Order, Set};

mod filter;
pub use filter::Filter;

#[cfg(feature = "json")]
mod migrate;
#[cfg(feature = "json")]
pub use migrate::{Change, Migrate, MigrateError, Migration};

mod query;
pub use query::{As, Columns, ConnExt, FromRow, Select};

mod sql;
pub use sql::{Sql, quote_ident};

mod table;
pub use table::*;

mod types;
pub use types::*;

#[cfg(feature = "macros")]
mod macros;

/// What `table!` expands to needs; not API.
#[cfg(feature = "macros")]
#[doc(hidden)]
pub mod __private {
    pub use pastey::paste;
    pub use serde;
    #[cfg(feature = "ts")]
    pub use ts_rs;
}

pub use rusqlite;

/// A table: its definition, built from its columns, and typed access to it.
///
/// ```
/// use tandem_schema::rusqlite::Connection;
/// use tandem_schema::{Col, Sql, Table, TableDef};
///
/// pub struct Media;
///
/// impl Media {
///     pub const ID: Col<Media, String> = Col::new("id");
///     pub const KIND: Col<Media, i64> = Col::new("kind");
///     pub const TITLE: Col<Media, String> = Col::new("title");
/// }
///
/// impl TableDef for Media {
///     fn table_def() -> Table {
///         Table::new("media")
///             .with(Media::ID)
///             .with(Media::KIND)
///             .with(Media::TITLE)
///             .primary_key(Media::ID)
///     }
/// }
///
/// let db = Connection::open_in_memory()?;
/// db.execute_batch(&Sql::create_table(&Media::table_def()))?;
///
/// Media::insert(&db, [Media::ID.set("m1"), Media::KIND.set(0), Media::TITLE.set("Alien")])?;
/// Media::insert(&db, [Media::ID.set("m2"), Media::KIND.set(1), Media::TITLE.set("Blade")])?;
///
/// let ids: Vec<String> = Media::select(Media::ID).filter(Media::KIND.eq(0)).all(&db)?;
/// assert_eq!(ids, ["m1"]);
///
/// // Writes say how many rows they touched.
/// assert_eq!(Media::update(&db, [Media::TITLE.set("Aliens")], Media::ID.eq("m1"))?, 1);
/// assert_eq!(Media::delete(&db, Media::KIND.eq(1))?, 1);
///
/// // Two columns read as a tuple of their types.
/// let (id, title) = Media::select((Media::ID, Media::TITLE)).one(&db)?;
/// assert_eq!((id.as_str(), title.as_str()), ("m1", "Aliens"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// The `table!` macro (feature `macros`) writes all of this from a struct.
pub trait TableDef {
    fn table_def() -> Table;

    fn table_name() -> String {
        Self::table_def().name
    }

    /// Read `cols` (one column, or a tuple of them) from this table.
    fn select<C: Columns<Self>>(cols: C) -> Select<Self, C>
    where
        Self: Sized,
    {
        Select::new(cols)
    }

    /// Read whole rows (`SELECT *`) as `T`, through its [`FromRow`]: the
    /// table's own row struct, or any struct that reads the columns it needs by
    /// name. Filters, ordering and limits chain as on [`TableDef::select`].
    ///
    /// ```
    /// use tandem_schema::rusqlite::{Connection, Row};
    /// use tandem_schema::{Col, FromRow, Sql, Table, TableDef};
    ///
    /// struct Media;
    /// impl Media {
    ///     const ID: Col<Media, String> = Col::new("id");
    ///     const KIND: Col<Media, i64> = Col::new("kind");
    ///     const TITLE: Col<Media, String> = Col::new("title");
    /// }
    /// impl TableDef for Media {
    ///     fn table_def() -> Table {
    ///         let t = Table::new("media").with(Media::ID).with(Media::KIND);
    ///         t.with(Media::TITLE).primary_key(Media::ID)
    ///     }
    /// }
    ///
    /// /// Only what a list needs: read by name, so the other columns are ignored.
    /// #[derive(Debug, PartialEq)]
    /// struct Item {
    ///     id: String,
    ///     title: String,
    /// }
    /// impl FromRow for Item {
    ///     fn from_row(r: &Row<'_>) -> tandem_schema::rusqlite::Result<Self> {
    ///         Ok(Item { id: r.get("id")?, title: r.get("title")? })
    ///     }
    /// }
    ///
    /// let db = Connection::open_in_memory()?;
    /// db.execute_batch(&Sql::create_table(&Media::table_def()))?;
    /// for (id, kind, title) in [("m1", 0, "Alien"), ("m2", 1, "Blade"), ("m3", 0, "Cube")] {
    ///     Media::insert(&db, [Media::ID.set(id), Media::KIND.set(kind), Media::TITLE.set(title)])?;
    /// }
    ///
    /// let movies = Media::select_as::<Item>()
    ///     .filter(Media::KIND.eq(0))
    ///     .order_by(Media::TITLE.desc())
    ///     .all(&db)?;
    /// assert_eq!(
    ///     movies,
    ///     [
    ///         Item { id: "m3".into(), title: "Cube".into() },
    ///         Item { id: "m1".into(), title: "Alien".into() },
    ///     ]
    /// );
    /// assert_eq!(
    ///     Media::select_as::<Item>().filter(Media::ID.eq("m2")).sql().0,
    ///     r#"SELECT * FROM "media" WHERE "id" = ?"#
    /// );
    /// # Ok::<(), tandem_schema::rusqlite::Error>(())
    /// ```
    ///
    /// With `table!`, the struct is its own row type: `Media::select_as::<Media>()`.
    fn select_as<T: FromRow>() -> Select<Self, As<T>>
    where
        Self: Sized,
    {
        Select::new(As::new())
    }

    /// `INSERT` one row: `Media::insert(&tx, [Media::ID.set(id), ...])`.
    fn insert(
        db: &rusqlite::Connection,
        sets: impl IntoIterator<Item = Set<Self>>,
    ) -> rusqlite::Result<usize>
    where
        Self: Sized,
    {
        query::insert::<Self>(db, sets)
    }

    /// `UPDATE` the rows matching `filter`; returns how many. Every row is
    /// [`Filter::all`].
    fn update(
        db: &rusqlite::Connection,
        sets: impl IntoIterator<Item = Set<Self>>,
        filter: Filter,
    ) -> rusqlite::Result<usize>
    where
        Self: Sized,
    {
        query::update::<Self>(db, sets, filter)
    }

    /// `DELETE` the rows matching `filter`; returns how many.
    fn delete(db: &rusqlite::Connection, filter: Filter) -> rusqlite::Result<usize>
    where
        Self: Sized,
    {
        query::delete::<Self>(db, filter)
    }
}
