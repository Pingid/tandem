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

/// A fieldless enum stored as an INTEGER column: each variant is its
/// discriminant, in SQLite, in JSON and in TypeScript.
///
/// ```
/// use tandem_schema::rusqlite::Connection;
/// use tandem_schema::{Col, ColumnType, Sql, Table, TableDef, int_enum};
///
/// int_enum! {
///     /// What a media row is.
///     #[derive(Clone, Copy, Debug, PartialEq, Eq)]
///     pub enum Kind {
///         Movie = 0,
///         Show = 1,
///     }
/// }
///
/// struct Media;
/// impl Media {
///     const ID: Col<Media, String> = Col::new("id");
///     const KIND: Col<Media, Kind> = Col::new("kind");
/// }
/// impl TableDef for Media {
///     fn table_def() -> Table {
///         Table::new("media")
///             .with(Media::ID)
///             .with(Media::KIND.default(Kind::Movie))
///             .primary_key(Media::ID)
///     }
/// }
///
/// let db = Connection::open_in_memory()?;
/// db.execute_batch(&Sql::create_table(&Media::table_def()))?;
/// Media::insert(&db, [Media::ID.set("m1"), Media::KIND.set(Kind::Show)])?;
/// Media::insert(&db, [Media::ID.set("m2")])?; // the default
///
/// let shows: Vec<String> = Media::select(Media::ID).filter(Media::KIND.eq(Kind::Show)).all(&db)?;
/// assert_eq!(shows, ["m1"]);
///
/// // Stored as the discriminant.
/// let raw: i64 = db.query_row("SELECT kind FROM media WHERE id = 'm1'", [], |r| r.get(0))?;
/// assert_eq!(raw, 1);
/// assert_eq!((Kind::Show.to_i64(), Kind::try_from(0)), (1, Ok(Kind::Movie)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// It expands to the enum as written, plus:
///
/// - `Kind::to_i64`, `From<Kind> for i64` and `TryFrom<i64> for Kind` (whose
///   error is the unknown number);
/// - rusqlite's `ToSql` and `FromSql`: reading a number that's no variant is
///   an error (`IntegralValueOutOfRange`, naming the column and the number),
///   not a panic or a wrong variant;
/// - [`ColumnType`](crate::ColumnType): `INTEGER`, plain;
/// - serde, as the number (`1`, not `"Show"`), which is how rows cross into
///   JSON, so a row struct with a `Kind` field reads and writes as a view's
///   rows do;
/// - with the `ts` feature, `ts_rs::TS` as the union of the values: `0 | 1`.
///
/// Every variant needs its value written out. Stored numbers outlive the
/// code, so they shouldn't change when variants are reordered or added:
///
/// ```compile_fail
/// tandem_schema::int_enum! {
///     pub enum Kind {
///         Movie,
///         Show,
///     }
/// }
/// ```
#[macro_export]
macro_rules! int_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$vmeta:meta])*
                $variant:ident = $value:literal
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $( $(#[$vmeta])* $variant = $value, )+
        }

        impl $name {
            /// The number this variant is stored as.
            // By reference: the enum needn't be `Copy`.
            #[allow(dead_code, clippy::wrong_self_convention)]
            pub fn to_i64(&self) -> i64 {
                match self {
                    $( $name::$variant => $value, )+
                }
            }
        }

        impl ::std::convert::From<$name> for i64 {
            fn from(v: $name) -> i64 {
                v.to_i64()
            }
        }

        impl ::std::convert::TryFrom<i64> for $name {
            /// The number, which is no variant's.
            type Error = i64;

            fn try_from(n: i64) -> ::std::result::Result<Self, i64> {
                match n {
                    $( $value => ::std::result::Result::Ok($name::$variant), )+
                    n => ::std::result::Result::Err(n),
                }
            }
        }

        impl $crate::rusqlite::types::ToSql for $name {
            fn to_sql(&self) -> $crate::rusqlite::Result<$crate::rusqlite::types::ToSqlOutput<'_>> {
                ::std::result::Result::Ok($crate::rusqlite::types::ToSqlOutput::Owned(
                    $crate::rusqlite::types::Value::Integer(self.to_i64()),
                ))
            }
        }

        impl $crate::rusqlite::types::FromSql for $name {
            fn column_result(
                v: $crate::rusqlite::types::ValueRef<'_>,
            ) -> $crate::rusqlite::types::FromSqlResult<Self> {
                let n = <i64 as $crate::rusqlite::types::FromSql>::column_result(v)?;
                <$name as ::std::convert::TryFrom<i64>>::try_from(n)
                    .map_err($crate::rusqlite::types::FromSqlError::OutOfRange)
            }
        }

        impl $crate::ColumnType for $name {
            const TY: $crate::Ty = $crate::Ty::INTEGER;
            type Ts = $name;
        }

        impl $crate::__private::serde::Serialize for $name {
            fn serialize<S: $crate::__private::serde::Serializer>(
                &self,
                s: S,
            ) -> ::std::result::Result<S::Ok, S::Error> {
                s.serialize_i64(self.to_i64())
            }
        }

        impl<'de> $crate::__private::serde::Deserialize<'de> for $name {
            fn deserialize<D: $crate::__private::serde::Deserializer<'de>>(
                d: D,
            ) -> ::std::result::Result<Self, D::Error> {
                use $crate::__private::serde::de::{Error, Unexpected};
                let n = <i64 as $crate::__private::serde::Deserialize>::deserialize(d)?;
                <$name as ::std::convert::TryFrom<i64>>::try_from(n).map_err(|n| {
                    D::Error::invalid_value(
                        Unexpected::Signed(n),
                        &concat!("a ", stringify!($name), " value"),
                    )
                })
            }
        }

        $crate::__int_enum_ts!($name, $($value),+);
    };
}

/// `int_enum!`'s TypeScript impl. Chosen by this crate's `ts` feature: a
/// `#[cfg]` in `int_enum!`'s output would test the caller's features instead.
#[cfg(feature = "ts")]
#[doc(hidden)]
#[macro_export]
macro_rules! __int_enum_ts {
    ($name:ident, $($value:literal),+) => {
        impl $crate::__private::ts_rs::TS for $name {
            type WithoutGenerics = Self;
            type OptionInnerType = Self;

            fn name(_: &$crate::__private::ts_rs::Config) -> ::std::string::String {
                [$(stringify!($value)),+].join(" | ")
            }
            fn inline(cfg: &$crate::__private::ts_rs::Config) -> ::std::string::String {
                <Self as $crate::__private::ts_rs::TS>::name(cfg)
            }
        }
    };
}

#[cfg(not(feature = "ts"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __int_enum_ts {
    ($($t:tt)*) => {};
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

    int_enum! {
        /// Media kinds.
        #[derive(Clone, Copy, Debug, PartialEq)]
        pub enum Kind {
            Movie = 0,
            /// A series.
            Show = 1,
            Gone = -1,
        }
    }

    table! {
        #[derive(Debug, PartialEq)]
        pub struct Item("items", key(id)) {
            pub id: String,
            pub kind: Kind = Kind::Show,
            pub was: Option<Kind>,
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
    fn int_enums_are_integer_columns() {
        let t = Item::table_def();
        let kind = t.col("kind").unwrap();
        assert_eq!(
            (kind.ty, kind.logical, kind.nullable),
            (Ty::INTEGER, Logical::Plain, false)
        );
        assert_eq!(kind.default.as_deref(), Some("1"));
        assert!(t.col("was").unwrap().nullable);

        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Sql::create_table(&t)).unwrap();
        Item::insert(&db, [Item::ID.set("a"), Item::WAS.set(Some(Kind::Gone))]).unwrap();
        let rows = Item::select_as::<Item>()
            .filter(Item::KIND.eq(Kind::Show).and(Item::WAS.is_not_null()))
            .all(&db)
            .unwrap();
        assert_eq!(
            rows,
            [Item {
                id: "a".into(),
                kind: Kind::Show,
                was: Some(Kind::Gone)
            }]
        );
        let raw: i64 = db
            .query_row("SELECT was FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(raw, -1);

        // A number that's no variant is an error, not a guess.
        db.execute("UPDATE items SET kind = 7", []).unwrap();
        let err = Item::select(Item::KIND).one(&db).unwrap_err();
        assert!(
            matches!(err, rusqlite::Error::IntegralValueOutOfRange(0, 7)),
            "{err:?}"
        );
        assert_eq!(Kind::try_from(7), Err(7));
        assert_eq!(i64::from(Kind::Gone), -1);
    }

    #[test]
    fn int_enums_cross_json_as_numbers() {
        assert_eq!(serde_json::to_string(&Kind::Show).unwrap(), "1");
        assert_eq!(serde_json::from_str::<Kind>("-1").unwrap(), Kind::Gone);
        let err = serde_json::from_str::<Kind>("7").unwrap_err().to_string();
        assert!(err.contains("a Kind value"), "{err}");
        assert!(serde_json::from_str::<Kind>(r#""Show""#).is_err());
    }

    #[cfg(feature = "ts")]
    #[test]
    fn int_enums_are_a_union_of_their_values_in_ts() {
        let t = Item::table_def();
        assert_eq!(t.col("kind").unwrap().ts.as_deref(), Some("0 | 1 | -1"));
        assert_eq!(
            t.col("was").unwrap().ts.as_deref(),
            Some("0 | 1 | -1 | null")
        );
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
