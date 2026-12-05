use std::marker::PhantomData;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ty {
    Integer(Integer),
    Real(Real),
    Text(Text),
    Blob(Blob),
}

impl Default for Ty {
    fn default() -> Self {
        Ty::TEXT
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Integer;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Real;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Text;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Blob;

impl Ty {
    pub const INTEGER: Ty = Ty::Integer(Integer);
    pub const REAL: Ty = Ty::Real(Real);
    pub const TEXT: Ty = Ty::Text(Text);
    pub const BLOB: Ty = Ty::Blob(Blob);
}

pub trait SqlType {
    /// The Rust value a column of this type reads into / writes from.
    type Rust;

    /// SQLite storage type used in `CREATE TABLE`.
    fn ty() -> Ty;
    fn nullable() -> bool {
        false
    }
    fn default() -> Option<String> {
        None
    }

    fn from_sql(value: ValueRef<'_>) -> FromSqlResult<Self::Rust>;
    fn to_sql<'a>(value: &'a Self::Rust) -> rusqlite::Result<ToSqlOutput<'a>>;
}

/// Markers whose Rust type already implements rusqlite's `FromSql`/`ToSql`.
macro_rules! sql_type {
    ($($marker:ident => $rust:ty),* $(,)?) => {
        $(impl SqlType for $marker {
            type Rust = $rust;

            fn ty() -> Ty {
                Ty::$marker($marker)
            }
            fn from_sql(value: ValueRef<'_>) -> FromSqlResult<$rust> {
                <$rust as FromSql>::column_result(value)
            }
            fn to_sql(value: &$rust) -> rusqlite::Result<ToSqlOutput<'_>> {
                ToSql::to_sql(value)
            }
        })*
    };
}

sql_type! {
    Integer => i64,
    Real => f64,
    Text => String,
    Blob => Vec<u8>,
}

// ============================================================================
// Nullable
// ============================================================================

/// Nullable column of `T`; reads `NULL` as `None`.
pub struct Nullable<T>(PhantomData<T>);

impl<T: SqlType> SqlType for Nullable<T> {
    type Rust = Option<T::Rust>;

    fn ty() -> Ty {
        T::ty()
    }
    fn nullable() -> bool {
        true
    }
    fn default() -> Option<String> {
        T::default()
    }
    fn from_sql(value: ValueRef<'_>) -> FromSqlResult<Self::Rust> {
        match value {
            ValueRef::Null => Ok(None),
            v => T::from_sql(v).map(Some),
        }
    }
    fn to_sql(value: &Self::Rust) -> rusqlite::Result<ToSqlOutput<'_>> {
        match value {
            None => Ok(ToSqlOutput::from(rusqlite::types::Null)),
            Some(v) => T::to_sql(v),
        }
    }
}

// ============================================================================
// Bool
// ============================================================================
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Bool;

/// `bool` stored as INTEGER; only 0 and 1 are accepted on read.
impl SqlType for Bool {
    type Rust = bool;

    fn ty() -> Ty {
        Ty::Integer(Integer)
    }
    fn from_sql(value: ValueRef<'_>) -> FromSqlResult<bool> {
        match value.as_i64()? {
            0 => Ok(false),
            1 => Ok(true),
            n => Err(FromSqlError::OutOfRange(n)),
        }
    }
    fn to_sql(value: &bool) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(*value as i64))
    }
}
