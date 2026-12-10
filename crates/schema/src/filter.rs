use rusqlite::types::{ToSql, ToSqlOutput, Value, ValueRef};

/// A trusted SQL predicate, written by the app (never sent over the wire).
///
/// Built from columns (`Media::USER_ID.eq(id).and(Media::KIND.eq(0))`) or,
/// for what those can't say, from SQL: `Filter::new("kind IN (0, 1)", [])`.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub sql: String,
    pub params: Vec<Value>,
}

impl Filter {
    pub fn new(sql: impl Into<String>, params: impl IntoIterator<Item = impl Into<Value>>) -> Self {
        Self {
            sql: sql.into(),
            params: params.into_iter().map(Into::into).collect(),
        }
    }

    /// Every row.
    pub fn all() -> Self {
        Self::new("1", [] as [Value; 0])
    }

    /// `(self) AND (other)`.
    pub fn and(self, other: Filter) -> Self {
        self.join("AND", other)
    }

    /// `(self) OR (other)`.
    pub fn or(self, other: Filter) -> Self {
        self.join("OR", other)
    }

    fn join(mut self, op: &str, other: Filter) -> Self {
        self.sql = format!("({}) {op} ({})", self.sql, other.sql);
        self.params.extend(other.params);
        self
    }
}

/// `NOT (self)`: `!Media::ID.is_in(ids)`.
impl std::ops::Not for Filter {
    type Output = Filter;

    fn not(mut self) -> Filter {
        self.sql = format!("NOT ({})", self.sql);
        self
    }
}

/// A value as rusqlite would bind it, owned.
///
/// Panics if `v` can't be converted, which for the column types here means a
/// `Json<T>` whose `T` fails to serialize: a bug in `T`, not bad input.
pub(crate) fn value<T: ToSql + ?Sized>(v: &T) -> Value {
    match v.to_sql().expect("column value converts to SQL") {
        ToSqlOutput::Borrowed(r) => match r {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(i) => Value::Integer(i),
            ValueRef::Real(f) => Value::Real(f),
            ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
            ValueRef::Blob(b) => Value::Blob(b.to_vec()),
        },
        ToSqlOutput::Owned(v) => v,
        other => panic!("unsupported SQL value: {other:?}"),
    }
}
