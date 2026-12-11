use super::{Column, Table, Ty};

use std::fmt::Write as _;

impl Table {
    /// The column named `name`.
    ///
    /// ```
    /// # use tandem_schema::{Table, Ty};
    /// let t = Table::new("media").column::<i64>("kind");
    /// assert_eq!(t.col("kind").map(|c| c.ty), Some(Ty::INTEGER));
    /// assert!(t.col("nope").is_none());
    /// ```
    pub fn col(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Whether `self` and `other` have the same `CREATE TABLE`. Ignores what
    /// SQLite never sees (`logical`, `ts`), so changing a column's JSON or
    /// TypeScript type doesn't rebuild its table.
    ///
    /// ```
    /// # use tandem_schema::Table;
    /// let flag = Table::new("t").column::<i64>("flag");
    /// let as_bool = Table::new("t").column::<bool>("flag"); // still INTEGER NOT NULL
    /// assert!(flag.same_ddl(&as_bool));
    /// assert_ne!(flag, as_bool); // but no longer equal: `logical` changed
    /// ```
    pub fn same_ddl(&self, other: &Table) -> bool {
        self.name == other.name
            && self.pk == other.pk
            && self.columns.len() == other.columns.len()
            && self
                .columns
                .iter()
                .zip(&other.columns)
                .all(|(a, b)| a.same_ddl(b))
    }
}

impl Column {
    /// Whether the two columns are declared the same (name, type, NULL, default).
    pub fn same_ddl(&self, other: &Column) -> bool {
        self.name == other.name
            && self.ty == other.ty
            && self.nullable == other.nullable
            && self.default == other.default
    }

    /// Whether `ALTER TABLE ADD COLUMN` can add it: SQLite refuses a
    /// `NOT NULL` column without a default.
    pub fn addable(&self) -> bool {
        self.nullable || self.default.is_some()
    }
}

/// SQL text from table definitions: `CREATE`, `DROP`, and the statements
/// that turn one definition of a table into another.
pub struct Sql;

impl Sql {
    /// `CREATE TABLE IF NOT EXISTS`, with the primary key, `NOT NULL`s and
    /// defaults. See [`Table`] for an example.
    pub fn create_table(table: &Table) -> String {
        let mut defs: Vec<String> = table.columns.iter().map(Sql::column_definition).collect();

        if !table.pk.0.is_empty() {
            let pk_cols: Vec<String> = table.pk.0.iter().map(|c| quote_ident(c)).collect();
            defs.push(format!("PRIMARY KEY ({})", pk_cols.join(", ")));
        }

        format!(
            "CREATE TABLE IF NOT EXISTS {} (\n  {}\n);",
            quote_ident(&table.name),
            defs.join(",\n  ")
        )
    }

    pub fn drop_table(table: &Table) -> String {
        format!("DROP TABLE IF EXISTS {};", quote_ident(&table.name))
    }

    /// Whether `target` only appends columns to `from` that `ADD COLUMN` can
    /// add, so migrating keeps the table instead of rebuilding it.
    pub fn adds_only(from: &Table, target: &Table) -> bool {
        from.pk == target.pk
            && target.columns.len() > from.columns.len()
            && from
                .columns
                .iter()
                .zip(&target.columns)
                .all(|(old, new)| old.same_ddl(new))
            && target.columns[from.columns.len()..]
                .iter()
                .all(Column::addable)
    }

    /// The statements that turn table `from` into `target`: `ADD COLUMN`s when
    /// [`Sql::adds_only`], else a rebuild (create a copy, move the shared
    /// columns over, drop the old table, rename the copy).
    ///
    /// Run them in one transaction, with foreign keys off: SQLite ignores
    /// `PRAGMA foreign_keys` inside a transaction, and with them on, dropping
    /// the old table deletes (or cascades) into rows that reference it.
    /// `Migrate::migrate` does both. A rebuild also drops the table's
    /// indexes and triggers; recreate them after (sync's `api.install` does).
    ///
    /// ```
    /// # use tandem_schema::{Sql, Table};
    /// let v1 = Table::new("media").column::<String>("id").primary_key("id");
    ///
    /// // Appending a nullable column (or one with a default): ADD COLUMN.
    /// let v2 = v1.clone().column::<Option<String>>("note");
    /// assert_eq!(
    ///     Sql::migrate_table(&v1, &v2),
    ///     [r#"ALTER TABLE "media" ADD COLUMN "note" TEXT;"#]
    /// );
    ///
    /// // Anything else, like dropping it again: a rebuild that keeps `id`.
    /// let back = Sql::migrate_table(&v2, &v1);
    /// assert!(back[0].starts_with(r#"CREATE TABLE IF NOT EXISTS "_migrate_new_media""#));
    /// assert_eq!(
    ///     back[1..],
    ///     [
    ///         r#"INSERT INTO "_migrate_new_media" ("id") SELECT "id" FROM "media";"#,
    ///         r#"DROP TABLE IF EXISTS "media";"#,
    ///         r#"ALTER TABLE "_migrate_new_media" RENAME TO "media";"#,
    ///     ]
    /// );
    ///
    /// // The same table: nothing.
    /// assert!(Sql::migrate_table(&v1, &v1).is_empty());
    /// ```
    pub fn migrate_table(from: &Table, target: &Table) -> Vec<String> {
        if from.same_ddl(target) {
            return Vec::new();
        }

        if Sql::adds_only(from, target) {
            return target.columns[from.columns.len()..]
                .iter()
                .map(|col| Sql::add_column(col, &target.name, None))
                .collect();
        }

        // Fallback: SQLite table rebuild for drops, retypes, nullability, default, or PK changes
        let shared_cols: Vec<String> = target
            .columns
            .iter()
            .filter(|t_col| from.columns.iter().any(|s_col| s_col.name == t_col.name))
            .map(|c| quote_ident(&c.name))
            .collect();

        let staging_name = format!("_migrate_new_{}", target.name);
        let mut staged_target = target.clone();
        staged_target.name = staging_name.clone();

        let mut stmts = vec![Sql::create_table(&staged_target)];

        if !shared_cols.is_empty() {
            let cols_list = shared_cols.join(", ");
            stmts.push(format!(
                "INSERT INTO {} ({cols_list}) SELECT {cols_list} FROM {};",
                quote_ident(&staging_name),
                quote_ident(&from.name)
            ));
        }

        stmts.push(Sql::drop_table(from));
        stmts.push(format!(
            "ALTER TABLE {} RENAME TO {};",
            quote_ident(&staging_name),
            quote_ident(&target.name)
        ));

        stmts
    }
}
impl Sql {
    fn column_type(column: &Column) -> &'static str {
        match column.ty {
            Ty::Integer(_) => "INTEGER",
            Ty::Real(_) => "REAL",
            Ty::Text(_) => "TEXT",
            Ty::Blob(_) => "BLOB",
        }
    }

    fn column_definition(column: &Column) -> String {
        let mut def = format!("{} {}", quote_ident(&column.name), Sql::column_type(column));
        if !column.nullable {
            def.push_str(" NOT NULL");
        }
        if let Some(default) = &column.default {
            let _ = write!(def, " DEFAULT {default}");
        }
        def
    }

    fn add_column(column: &Column, table_name: &str, default_override: Option<&str>) -> String {
        let mut sql = format!(
            "ALTER TABLE {} ADD COLUMN {} {}",
            quote_ident(table_name),
            quote_ident(&column.name),
            Sql::column_type(column)
        );

        if !column.nullable {
            sql.push_str(" NOT NULL");
        }

        let effective_default = default_override.or(column.default.as_deref());
        if let Some(default) = effective_default {
            let _ = write!(sql, " DEFAULT {default}");
        }

        sql.push(';');
        sql
    }
}

/// Quote an SQL identifier: `"name"`. Safe for any name, keywords and
/// quotes included.
///
/// ```
/// # use tandem_schema::quote_ident;
/// assert_eq!(quote_ident("order"), r#""order""#);
/// assert_eq!(quote_ident(r#"say "hi""#), r#""say ""hi""""#);
/// ```
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}
