use rusqlite::types::Value as Sql;

/// A trusted SQL predicate, written by the app (never sent over the wire).
#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub sql: String,
    pub params: Vec<Sql>,
}

impl Filter {
    pub fn new(sql: impl Into<String>, params: impl IntoIterator<Item = impl Into<Sql>>) -> Self {
        Self {
            sql: sql.into(),
            params: params.into_iter().map(Into::into).collect(),
        }
    }

    /// `(self) AND (other)`.
    pub fn and(mut self, other: Filter) -> Self {
        self.sql = format!("({}) AND ({})", self.sql, other.sql);
        self.params.extend(other.params);
        self
    }
}
