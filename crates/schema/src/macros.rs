/// Declares a table once: its row struct, a typed column constant per field,
/// its [`TableDef`](crate::TableDef) and a by-name [`FromRow`](crate::FromRow).
///
/// ```
/// use tandem_schema::{TableDef, table};
///
/// table! {
///     /// A shared document.
///     #[derive(Clone, Debug, PartialEq)]
///     pub struct Doc("docs", key(id)) {
///         pub id: String,
///         pub owner: String,
///         pub title: Option<String>,
///         pub shared: bool = false, // a typed default
///     }
/// }
///
/// let t = Doc::table_def();
/// assert_eq!(t.name, "docs");
/// assert_eq!(t.col("shared").unwrap().default.as_deref(), Some("0"));
///
/// // One constant per field, named in upper case, typed by the field:
/// let mine = Doc::OWNER.eq("ann").or(Doc::SHARED.eq(true));
/// assert_eq!(mine.sql, r#"("owner" = ?) OR ("shared" = ?)"#);
/// ```
///
/// It expands to what you'd write by hand:
///
/// - the struct, with its attributes (`#[derive(..)]`, docs) and fields as
///   written, minus the defaults;
/// - `impl Doc { pub const OWNER: Col<Doc, String> = Col::new("owner"); .. }`;
/// - `impl TableDef for Doc`: the columns in order, `.default(..)`s, and the key;
/// - `impl FromRow for Doc`, reading each field by its column name.
/// - `Doc::star()`: every column constant as a tuple, for
///   `Doc::select(Doc::star())`.
///
/// So a table can move between `table!` and hand-written code without its
/// callers changing. Keep `#[serde(rename)]` off the fields: views read rows
/// as JSON keyed by column name. The key must name fields, checked at compile
/// time:
///
/// ```compile_fail
/// tandem_schema::table! {
///     pub struct Doc("docs", key(idd)) {
///         pub id: String,
///     }
/// }
/// ```
#[macro_export]
macro_rules! table {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ($table:literal, key($($key:ident),+ $(,)?)) {
            $(
                $(#[$fmeta:meta])*
                $fvis:vis $field:ident : $ty:ty $(= $default:expr)?
            ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $( $(#[$fmeta])* $fvis $field: $ty, )*
        }

        $crate::__private::paste! {
            impl $name {
                $(
                    #[doc = concat!("Column `", stringify!($field), "` of `", $table, "`.")]
                    #[allow(dead_code)]
                    $vis const [<$field:upper>]: $crate::Col<$name, $ty> =
                        $crate::Col::new(stringify!($field));
                )*
            }

            impl $name {
                #[allow(dead_code)]
                pub fn star() -> ( $( $crate::Col<$name, $ty> ),* ) {
                    ( $( Self::[<$field:upper>] ),* )
                }
            }

            impl $crate::TableDef for $name {
                fn table_def() -> $crate::Table {
                    $crate::Table::new($table)
                        $( .with($name::[<$field:upper>] $( .default($default) )?) )*
                        // Through the constants, so a key that names no
                        // field fails to compile.
                        .primary_key($crate::Key(::std::vec![
                            $( ::std::string::String::from($name::[<$key:upper>].name) ),+
                        ]))
                }
            }
        }

        impl $crate::FromRow for $name {
            fn from_row(
                row: &$crate::rusqlite::Row<'_>,
            ) -> $crate::rusqlite::Result<Self> {
                ::std::result::Result::Ok($name {
                    $( $field: row.get(stringify!($field))?, )*
                })
            }
        }
    };
}

#[cfg(all(test, feature = "json"))]
mod tests {
    use rusqlite::Connection;

    use crate::*;

    table! {
        /// Media, as the example declares it by hand.
        #[derive(Clone, Debug, PartialEq)]
        pub struct Media("media", key(id)) {
            pub id: String,
            pub user_id: String,
            /// 0 is a movie.
            pub kind: i64,
            pub title: String,
            pub note: Option<String>,
            pub archived: bool = false,
            pub tags: Json<Vec<String>> = Json(vec![]),
        }
    }

    table! {
        pub struct Pair("pairs", key(left, right,)) {
            pub left: i64,
            pub right: i64,
        }
    }

    fn hand_written() -> Table {
        Table::new("media")
            .column::<String>("id")
            .column::<String>("user_id")
            .column::<i64>("kind")
            .column::<String>("title")
            .column::<Option<String>>("note")
            .with(Column::of::<bool>("archived").default("0"))
            .with(Column::of::<Json<Vec<String>>>("tags").default("'[]'"))
            .primary_key("id")
    }

    #[test]
    fn expands_to_the_hand_written_table() {
        assert_eq!(Media::table_def(), hand_written());
        assert_eq!(
            Pair::table_def().pk,
            Key(vec!["left".into(), "right".into()])
        );
        let p = Pair { left: 1, right: 2 };
        assert_eq!((p.left, p.right), (1, 2));
    }

    #[test]
    fn constants_are_typed_columns() {
        let _: Col<Media, String> = Media::USER_ID;
        let _: Col<Media, Option<String>> = Media::NOTE;
        let _: Col<Media, Json<Vec<String>>> = Media::TAGS;
        assert_eq!(Media::USER_ID.name, "user_id");
    }

    #[test]
    fn reads_and_writes_through_it() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Sql::create_table(&Media::table_def()))
            .unwrap();
        Media::insert(
            &db,
            [
                Media::ID.set("m1"),
                Media::USER_ID.set("ann"),
                Media::KIND.set(0),
                Media::TITLE.set("Alien"),
            ],
        )
        .unwrap();

        let titles: Vec<String> = Media::select(Media::TITLE)
            .filter(Media::USER_ID.eq("ann").and(Media::ARCHIVED.eq(false)))
            .all(&db)
            .unwrap();
        assert_eq!(titles, ["Alien"]);

        let rows: Vec<Media> = Media::select_as::<Media>()
            .filter(Media::USER_ID.eq("ann"))
            .all(&db)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title, "Alien");

        // `FromRow` reads by name, so `SELECT *` (or any column order) works.
        let row: Media = db.query_one_as("SELECT * FROM media", []).unwrap();
        assert_eq!(
            row,
            Media {
                id: "m1".into(),
                user_id: "ann".into(),
                kind: 0,
                title: "Alien".into(),
                note: None,
                archived: false,
                tags: Json(vec![]),
            }
        );
    }
}
