//! Bridges [`SqlType`] markers to rusqlite.
//!
//! `impl<T: SqlType> FromSql for T::Rust` is not allowed (orphan rule: neither
//! the trait nor `T::Rust` is local), so the conversions go through local
//! wrapper types, which the blanket impls are allowed to cover.

use rusqlite::types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, ValueRef};

use crate::SqlType;

/// A column value read through marker `T`: `row.get::<_, Col<Bool>>("archived")?.0`.
pub struct Col<T: SqlType>(pub T::Rust);

impl<T: SqlType> FromSql for Col<T> {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        T::from_sql(value).map(Col)
    }
}

/// A bind parameter written through marker `T`: `Param::<Bool>(&true)`.
pub struct Param<'a, T: SqlType>(pub &'a T::Rust);

impl<T: SqlType> ToSql for Param<'_, T> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        T::to_sql(self.0)
    }
}
