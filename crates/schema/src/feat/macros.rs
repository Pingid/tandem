/// Declares a table: a module with its schema, column names and a typed row.
///
/// Column types are [`SqlType`] markers, which must be in scope where the macro is invoked.
///
/// ```ignore
/// table!(pub media (id, kind) {
///     id -> Integer,
///     user_id -> Blob,
///     kind -> Integer,
///     archived -> Bool,
///     title -> Nullable<Text>,
/// });
///
/// let row = db.query_row("SELECT * FROM media", [], media::Select::from_row)?;
/// db.execute("INSERT INTO media VALUES (?, ?, ?, ?, ?)", params_from_iter(row.params()))?;
/// ```
#[macro_export]
macro_rules! table {
    ($v:vis $name:ident ($($key:ident),*) { $($col:ident -> $ty:ty),* $(,)? }) => {
        $v mod $name {
            use super::*;

            pub fn table() -> $crate::Table {
                let mut t = $crate::Table::new(stringify!($name));
                $(t = t.column::<$ty>(stringify!($col)); )*
                t = t.primary_key([$(stringify!($key)),*]);
                t
            }

            /// Column names, in declaration order (matches `Select::params`).
            pub const COLUMNS: &[&str] = &[$(stringify!($col)),*];

            /// Type-level marker for this table (`Field::Table`).
            #[allow(dead_code)]
            #[derive(Clone, Copy, Debug, Default)]
            pub struct Table;

            impl $crate::TableDef for Table {
                fn table_def() -> $crate::Table {
                    table()
                }
            }

            $(
                #[allow(non_camel_case_types)]
                #[allow(dead_code)]
                #[derive(Clone, Copy, Debug, Default)]
                pub struct $col;

                impl $col {
                    #[allow(dead_code)]
                    pub const NAME: &'static str = stringify!($col);
                }

                impl $crate::Field for $col {
                    type Table = Table;
                    type Ty = $ty;
                    const NAME: &'static str = stringify!($col);
                }
            )*

            #[allow(dead_code)]
            pub struct Row {
                $( pub $col: <$ty as SqlType>::Rust),*
            }

            impl $crate::Selection for Row {
                type Table = Table;
                type Out = Row;

                fn push_columns(cols: &mut Vec<&'static str>) {
                    $( cols.push(stringify!($col)); )*
                }
                fn from_row(row: &$crate::rusqlite::Row<'_>) -> $crate::rusqlite::Result<Self::Out> {
                    Ok(Row {
                        $( $col: <$col as Selection>::from_row(row)? ),*
                    })
                }
            }

            // Compile-time check that every primary key names a declared column.
            mod inner {
                $(
                    #[allow(unused_imports)]
                    use super::$key;
                )*
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use crate::*;

    #[test]
    fn builder() {
        let t = Table::new("media")
            .column::<Blob>("id")
            .column::<Integer>("user_id")
            .column::<Bool>("archived")
            .column::<Nullable<Text>>("title")
            .primary_key(["id", "user_id"]);
        assert_eq!(t.col("archived").unwrap().ty, Ty::Integer(Integer));
        assert!(t.col("title").unwrap().nullable);
    }

    #[test]
    fn table_macro_schema() {
        crate::table!(media (id, kind) {
            id -> Integer,
            user_id -> Blob,
            kind -> Integer,
            archived -> Bool,
            title -> Nullable<Text>,
        });

        let t = media::table();
        assert_eq!(t.pk, Key(vec!["id".into(), "kind".into()]));
        assert_eq!(t.col("archived").unwrap().ty, Ty::Integer(Integer));
        assert!(!t.col("archived").unwrap().nullable);
        assert!(t.col("title").unwrap().nullable);
        assert_eq!(
            media::COLUMNS,
            ["id", "user_id", "kind", "archived", "title"]
        );
    }
}
