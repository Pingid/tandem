mod from;
mod macros;
mod select;
mod sql;
mod table;
mod types;

pub use from::{Col, Param};
pub use select::{select, Field, Selection};
pub use sql::Sql;
pub use table::*;
pub use types::*;

/// Re-exported so `table!` expands in crates without a direct rusqlite dependency.
pub use rusqlite;

pub trait TableDef {
    fn table_def() -> Table;

    fn table_name() -> String {
        Self::table_def().name
    }
}
