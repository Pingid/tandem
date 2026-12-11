use rusqlite::types::{FromSql, ToSql};

#[cfg(feature = "json")]
mod json;
#[cfg(feature = "json")]
pub use json::Json;

mod as_str;
pub use as_str::*;

/// A column's SQLite storage class, as written in `CREATE TABLE`.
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

// Payloads of `Ty`'s variants, kept so `Ty` serializes as it always has.
// Columns are typed by Rust types (`ColumnType`), not by these.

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

/// `ts_rs::TS` when this crate's `ts` feature is on, anything otherwise.
#[cfg(feature = "ts")]
pub trait MaybeTs: ts_rs::TS {}
#[cfg(feature = "ts")]
impl<T: ts_rs::TS> MaybeTs for T {}

#[cfg(not(feature = "ts"))]
pub trait MaybeTs {}
#[cfg(not(feature = "ts"))]
impl<T> MaybeTs for T {}

/// A Rust type a column can hold: `String`, `i64`, `bool`, `Option<T>`,
/// `Json<T>`... It reads and binds through rusqlite as itself, so a column of
/// `T` is read with `row.get::<_, T>(..)` and bound as `&T`.
///
/// Your own types can be columns too: implement rusqlite's `FromSql` and
/// `ToSql`, then this. `Option<YourType>` then works as a nullable column.
/// (For a plain enum stored as an integer, `int_enum!` writes all of it.)
///
/// ```
/// use tandem_schema::rusqlite::types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
/// use tandem_schema::{Col, ColumnType, Table, Ty};
///
/// /// Seconds since the epoch.
/// #[derive(Clone, Copy, Debug, PartialEq)]
/// struct Secs(i64);
///
/// impl FromSql for Secs {
///     fn column_result(v: ValueRef<'_>) -> FromSqlResult<Self> {
///         i64::column_result(v).map(Secs)
///     }
/// }
/// impl ToSql for Secs {
///     fn to_sql(&self) -> tandem_schema::rusqlite::Result<ToSqlOutput<'_>> {
///         self.0.to_sql()
///     }
/// }
/// impl ColumnType for Secs {
///     const TY: Ty = Ty::INTEGER;
///     type Ts = i64; // a `number` in TypeScript
/// }
///
/// struct Play;
/// const AT: Col<Play, Secs> = Col::new("at");
/// const ENDED: Col<Play, Option<Secs>> = Col::new("ended");
///
/// let t = Table::new("plays").with(AT).with(ENDED);
/// assert_eq!(t.col("ended").map(|c| (c.ty, c.nullable)), Some((Ty::INTEGER, true)));
/// let since = AT.gte(Secs(1_700_000_000));
/// assert_eq!(since.sql, r#""at" >= ?"#);
/// ```
pub trait ColumnType: FromSql + ToSql {
    /// Storage class in `CREATE TABLE`.
    const TY: Ty;
    const LOGICAL: Logical = Logical::Plain;
    const NULLABLE: bool = false;

    /// The values' TypeScript type: usually `Self`.
    type Ts: MaybeTs;
}

macro_rules! column_type {
    ($($rust:ty => $ty:ident $(, $logical:ident)?;)*) => {
        $(impl ColumnType for $rust {
            const TY: Ty = Ty::$ty($ty);
            $(const LOGICAL: Logical = Logical::$logical;)?
            type Ts = $rust;
        })*
    };
}

column_type! {
    i64 => Integer;
    i32 => Integer;
    f64 => Real;
    String => Text;
    Vec<u8> => Blob;
    bool => Integer, Bool;
}

/// Nullable column of `T`; reads `NULL` as `None`.
impl<T: ColumnType> ColumnType for Option<T> {
    const TY: Ty = T::TY;
    const LOGICAL: Logical = T::LOGICAL;
    const NULLABLE: bool = true;
    type Ts = Option<T::Ts>;
}
