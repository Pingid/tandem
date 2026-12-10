use super::{Column, Table, Ty};

use std::fmt::Write as _;

impl Table {
    pub fn col(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Whether `self` and `other` have the same `CREATE TABLE`. Ignores what
    /// SQLite never sees (`logical`, `ts`), so changing a column's JSON or
    /// TypeScript type doesn't rebuild its table.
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

pub struct Sql;

impl Sql {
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
    /// [`crate::Schema::migrate`] does both. A rebuild also drops the table's
    /// indexes and triggers; recreate them after (sync's `api.install` does).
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

/// Quote an SQL identifier: `"name"`.
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}
