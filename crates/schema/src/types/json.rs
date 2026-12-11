use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::{Serialize, de::DeserializeOwned};

use crate::{ColumnType, Logical, MaybeTs, Ty, rusqlite};

/// A TEXT column holding `T` as JSON: `Col<Doc, Json<Vec<String>>>`.
/// Crosses into JS as the parsed value, not the text. `T` is any serde type;
/// `Json` alone holds any JSON value.
///
/// ```
/// use tandem_schema::rusqlite::Connection;
/// use tandem_schema::{Col, Json, Sql, Table, TableDef};
///
/// #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
/// #[cfg_attr(feature = "ts", derive(ts_rs::TS))] // a JSON column's TS type is `T`'s
/// struct Size {
///     w: i64,
///     h: i64,
/// }
///
/// struct Doc;
/// impl Doc {
///     const ID: Col<Doc, String> = Col::new("id");
///     const TAGS: Col<Doc, Json<Vec<String>>> = Col::new("tags");
///     const SIZE: Col<Doc, Option<Json<Size>>> = Col::new("size");
/// }
/// impl TableDef for Doc {
///     fn table_def() -> Table {
///         Table::new("docs")
///             .with(Doc::ID)
///             .with(Doc::TAGS.default(Json(vec![])))
///             .with(Doc::SIZE)
///             .primary_key(Doc::ID)
///     }
/// }
///
/// let db = Connection::open_in_memory()?;
/// db.execute_batch(&Sql::create_table(&Doc::table_def()))?;
/// // `set` takes the inner value too: `T` converts into `Json<T>`.
/// Doc::insert(&db, [Doc::ID.set("d1"), Doc::TAGS.set(vec!["a".to_string()])])?;
///
/// let (tags, size) = Doc::select((Doc::TAGS, Doc::SIZE)).one(&db)?;
/// assert_eq!((tags.0, size), (vec!["a".to_string()], None));
///
/// // Stored as text, so SQLite's JSON functions read it.
/// let n: i64 = db.query_row("SELECT json_array_length(tags) FROM docs", [], |r| r.get(0))?;
/// assert_eq!(n, 1);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Json<T = serde_json::Value>(pub T);

impl<T> From<T> for Json<T> {
    fn from(value: T) -> Self {
        Json(value)
    }
}

impl<T: DeserializeOwned> FromSql for Json<T> {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        serde_json::from_str(value.as_str()?)
            .map(Json)
            .map_err(|e| FromSqlError::Other(e.into()))
    }
}

impl<T: Serialize> ToSql for Json<T> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        let s = serde_json::to_string(&self.0)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?;
        Ok(ToSqlOutput::from(s))
    }
}

impl<T: Serialize + DeserializeOwned + MaybeTs> ColumnType for Json<T> {
    const TY: Ty = Ty::TEXT;
    const LOGICAL: Logical = Logical::Json;
    type Ts = T;
}
