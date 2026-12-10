mod col;
mod filter;
#[cfg(feature = "json")]
mod migrate;
mod query;
mod sql;
mod table;
mod types;

pub use col::{Col, Order, Set};
pub use filter::Filter;
#[cfg(feature = "json")]
pub use migrate::{Change, Migrate, MigrateError, Migration};
pub use query::{Columns, ConnExt, FromRow, Select};
pub use sql::{Sql, quote_ident};
pub use table::*;
pub use types::*;

mod feat;
#[cfg(feature = "json")]
pub use feat::*;

#[cfg(feature = "macros")]
mod macros;

/// What `table!` expands to needs; not API.
#[cfg(feature = "macros")]
#[doc(hidden)]
pub mod __private {
    pub use pastey::paste;
}

pub use rusqlite;

/// A table: its definition, built from its columns, and typed access to it.
///
/// ```ignore
/// pub struct Media;
///
/// impl Media {
///     pub const ID: Col<Media, String> = Col::new("id");
///     pub const KIND: Col<Media, i64> = Col::new("kind");
/// }
///
/// impl TableDef for Media {
///     fn table_def() -> Table {
///         Table::new("media").with(Media::ID).with(Media::KIND).primary_key(Media::ID)
///     }
/// }
///
/// let ids: Vec<String> = Media::select(Media::ID).filter(Media::KIND.eq(0)).all(&db)?;
/// ```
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

    /// `UPDATE` the rows matching `filter`; returns how many.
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
