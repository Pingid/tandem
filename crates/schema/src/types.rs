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

/// What a column's values mean, beyond how SQLite stores them: decides how
/// they cross into JSON (`Bool` as `true`, not `1`; `Json` parsed, not text).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Logical {
    /// As stored: INTEGER/REAL as numbers, TEXT as strings, BLOB as byte arrays.
    #[default]
    Plain,
    /// INTEGER 0/1 as `false`/`true`.
    Bool,
    /// TEXT holding JSON, as the parsed value.
    Json,
}

pub trait TypeSpec {
    /// SQLite storage type used in `CREATE TABLE`.
    fn ty() -> Ty;
    fn logical() -> Logical {
        Logical::Plain
    }
    fn nullable() -> bool {
        false
    }
    fn default() -> Option<String> {
        None
    }
}

#[cfg(feature = "ts")]
pub trait TsSpec {
    type Ts: ts_rs::TS;
}

#[cfg(not(feature = "ts"))]
pub trait TsSpec {}
#[cfg(not(feature = "ts"))]
impl<T> TsSpec for T {}

pub trait SqlType {
    /// The Rust value a column of this type reads into / writes from.
    type Rust;

    fn from_sql(value: ValueRef<'_>) -> FromSqlResult<Self::Rust>;
    fn to_sql<'a>(value: &'a Self::Rust) -> rusqlite::Result<ToSqlOutput<'a>>;
}

/// Markers whose Rust type already implements rusqlite's `FromSql`/`ToSql`.
macro_rules! sql_type {
    ($($marker:ident => $rust:ty),* $(,)?) => {
        $(impl TypeSpec for $marker {
            fn ty() -> Ty {
                Ty::$marker($marker)
            }
        })*
         $(impl SqlType for $marker {
            type Rust = $rust;

            fn from_sql(value: ValueRef<'_>) -> FromSqlResult<$rust> {
                <$rust as FromSql>::column_result(value)
            }
            fn to_sql(value: &$rust) -> rusqlite::Result<ToSqlOutput<'_>> {
                ToSql::to_sql(value)
            }
        })*
        #[cfg(feature = "ts")]
        $(impl TsSpec for $marker {
            type Ts = $rust;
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
pub struct Nullable<T>(pub T);

impl<T: TypeSpec> TypeSpec for Nullable<T> {
    fn ty() -> Ty {
        T::ty()
    }
    fn logical() -> Logical {
        T::logical()
    }
    fn nullable() -> bool {
        true
    }
    fn default() -> Option<String> {
        T::default()
    }
}

impl<T: SqlType> SqlType for Nullable<T> {
    type Rust = Option<T::Rust>;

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

#[cfg(feature = "ts")]
impl<T: TsSpec> TsSpec for Nullable<T> {
    type Ts = Option<T::Ts>;
}

// ============================================================================
// Bool
// ============================================================================
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Bool;

impl TypeSpec for Bool {
    fn ty() -> Ty {
        Ty::Integer(Integer)
    }
    fn logical() -> Logical {
        Logical::Bool
    }
}

/// `bool` stored as INTEGER; only 0 and 1 are accepted on read.
impl SqlType for Bool {
    type Rust = bool;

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

#[cfg(feature = "ts")]
impl TsSpec for Bool {
    type Ts = bool;
}
