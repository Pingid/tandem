use rusqlite::types::{ToSql, ToSqlOutput, Value, ValueRef};

/// A trusted SQL predicate, written by the app (never sent over the wire).
///
/// Built from columns (`Media::USER_ID.eq(id).and(Media::KIND.eq(0))`) or,
/// for what those can't say, from SQL with `?` placeholders. The two mix:
///
/// ```
/// use tandem_schema::{Col, Filter};
/// # struct Media;
/// const KIND: Col<Media, i64> = Col::new("kind");
/// const TITLE: Col<Media, String> = Col::new("title");
///
/// let recent = Filter::new("added > unixepoch() - ?", [86_400]);
/// let f = KIND.eq(0).and(recent).and(!TITLE.like("The %"));
/// assert_eq!(
///     f.sql,
///     r#"(("kind" = ?) AND (added > unixepoch() - ?)) AND (NOT ("title" LIKE ?))"#
/// );
/// assert_eq!(f.params.len(), 3);
/// ```
///
/// Each side is parenthesized as it's joined, so `a.or(b).and(c)` means
/// `(a OR b) AND c`, whatever the SQL inside.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub sql: String,
    pub params: Vec<Value>,
}

impl Filter {
    /// SQL with a `?` per value in `params`, bound in order. Never format
    /// values into `sql`: bind them.
    ///
    /// ```
    /// # use tandem_schema::{Filter, rusqlite::types::Value};
    /// let f = Filter::new("kind IN (?, ?)", [0, 1]);
    /// assert_eq!(f.params, [Value::Integer(0), Value::Integer(1)]);
    ///
    /// let none = Filter::new("archived", [] as [Value; 0]); // no values
    /// assert!(none.params.is_empty());
    /// ```
    pub fn new(sql: impl Into<String>, params: impl IntoIterator<Item = impl Into<Value>>) -> Self {
        Self {
            sql: sql.into(),
            params: params.into_iter().map(Into::into).collect(),
        }
    }

    /// Every row: `Media::update(&db, sets, Filter::all())`.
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
