use super::*;

/// A read: which columns of which rows, in what order. Views use
/// [`Plan::all`]; table queries ([`crate::table_query`]) build richer ones.
#[derive(Clone, Debug)]
pub struct Plan {
    pub table: Table,
    /// Returned columns, in order; each must be one of `table`'s.
    pub columns: Vec<String>,
    pub filter: Filter,
    /// Then the primary key, so the order is total and `limit` stable.
    pub order: Vec<(String, Dir)>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Dir {
    Asc,
    Desc,
}

impl Plan {
    /// Every column of the rows matching `filter`, in primary key order.
    pub fn all(table: Table, filter: Filter) -> Self {
        let columns = table.columns.iter().map(|c| c.name.clone()).collect();
        Self {
            table,
            columns,
            filter,
            order: vec![],
            limit: None,
            offset: None,
        }
    }

    pub fn sql(&self) -> String {
        let t = &self.table;
        let mut sql = format!(
            "SELECT {} FROM {} WHERE ({})",
            join(self.columns.iter().map(|c| quote(c))),
            quote(&t.name),
            self.filter.sql
        );
        let mut order: Vec<String> = self
            .order
            .iter()
            .map(|(c, d)| {
                format!(
                    "{} {}",
                    quote(c),
                    if *d == Dir::Desc { "DESC" } else { "ASC" }
                )
            })
            .collect();
        order.extend(
            t.pk.0
                .iter()
                .filter(|pk| !self.order.iter().any(|(c, _)| c == *pk))
                .map(|pk| quote(pk)),
        );
        if !order.is_empty() {
            sql += &format!(" ORDER BY {}", order.join(", "));
        }
        match (self.limit, self.offset) {
            (Some(l), Some(o)) => sql += &format!(" LIMIT {l} OFFSET {o}"),
            (Some(l), None) => sql += &format!(" LIMIT {l}"),
            (None, Some(o)) => sql += &format!(" LIMIT -1 OFFSET {o}"),
            (None, None) => {}
        }
        sql
    }

    /// The rows, as JSON objects with `columns` as keys.
    pub fn run(&self, db: &Connection) -> Result<Vec<RawRow>> {
        let cols = self
            .columns
            .iter()
            .map(|name| {
                self.table
                    .col(name)
                    .ok_or_else(|| anyhow::anyhow!("no column {name:?} in {:?}", self.table.name))
            })
            .collect::<Result<Vec<&Column>>>()?;
        let mut stmt = db.prepare(&self.sql())?;
        let rows = stmt.query_map(params_from_iter(&self.filter.params), |r| {
            let mut row = RawRow::new();
            for (i, c) in cols.iter().enumerate() {
                row.insert(c.name.clone(), to_json(r.get_ref(i)?, c));
            }
            Ok(row)
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}
