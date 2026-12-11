use std::{error::Error, fmt::Display, str::FromStr};

use rusqlite::{
    ToSql,
    types::{Assign, FromSql, FromSqlError, FromSqlResult, ValueRef},
};

use crate::{ColumnType, Logical, MaybeTs, Ty};

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct AsStr<T>(pub T);

impl<T> From<T> for AsStr<T> {
    fn from(value: T) -> Self {
        AsStr(value)
    }
}

impl<T: FromStr> FromSql for AsStr<T>
where
    <T as FromStr>::Err: Error + Send + Sync + 'static,
{
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let s = value.as_str()?;
        let t = T::from_str(s).map_err(FromSqlError::other)?;
        FromSqlResult::Ok(AsStr(t))
    }
}

impl<T: Display> ToSql for AsStr<T> {
    fn to_sql(&self, a: Assign) -> rusqlite::Result<()> {
        a.assign_transient_text(self.0.to_string())
    }
}

impl<T: Display + MaybeTs + FromStr> ColumnType for AsStr<T>
where
    <T as FromStr>::Err: Error + Send + Sync + 'static,
{
    const TY: Ty = Ty::TEXT;
    const LOGICAL: Logical = Logical::Plain;
    type Ts = T;
}
