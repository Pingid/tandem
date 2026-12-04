use super::{Column, Table, Ty};

use std::fmt::Write as _;

impl Table {
    pub fn col(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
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

    pub fn migrate_table(from: &Table, target: &Table) -> Vec<String> {
        if from == target {
            return Vec::new();
        }

        let can_add_only = from.pk == target.pk
            && target.columns.len() > from.columns.len()
            && from.columns.iter().enumerate().all(|(idx, old_col)| {
                target
                    .columns
                    .get(idx)
                    .is_some_and(|new_col| new_col == old_col)
            });

        if can_add_only {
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

        let mut stmts = vec![
            "PRAGMA foreign_keys = OFF;".to_string(),
            Sql::create_table(&staged_target),
        ];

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
        stmts.push("PRAGMA foreign_keys = ON;".to_string());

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

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}
