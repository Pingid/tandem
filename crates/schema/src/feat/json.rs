use std::marker::PhantomData;

use serde::{Serialize, de::DeserializeOwned};

#[cfg(feature = "ts")]
use crate::TsSpec;
use crate::{Logical, SqlType, Ty, TypeSpec, rusqlite};

// ============================================================================
// Json
// ============================================================================
pub struct Json<T = serde_json::Value>(PhantomData<T>);

impl<T> TypeSpec for Json<T> {
    fn ty() -> Ty {
        Ty::TEXT
    }
    fn logical() -> Logical {
        Logical::Json
    }
}

impl<T: Serialize + DeserializeOwned> SqlType for Json<T> {
    type Rust = T;

    fn from_sql(
        value: rusqlite::types::ValueRef<'_>,
    ) -> rusqlite::types::FromSqlResult<Self::Rust> {
        let text = value.as_str()?;
        serde_json::from_str(text).map_err(|e| rusqlite::types::FromSqlError::Other(e.into()))
    }

    fn to_sql<'a>(value: &'a Self::Rust) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'a>> {
        let s = serde_json::to_string(value)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?;
        Ok(rusqlite::types::ToSqlOutput::from(s))
    }
}

#[cfg(feature = "ts")]
impl<T: ts_rs::TS> TsSpec for Json<T> {
    type Ts = T;
}
