//! Typed column handles: the table definition's building blocks.
//!
//! ```
//! # use tandem_schema::{Col, Table, TableDef};
//! # pub struct Media;
//! impl Media {
//!     pub const ID: Col<Media, String> = Col::new("id");
//!     pub const KIND: Col<Media, i64> = Col::new("kind");
//! }
//! # impl TableDef for Media {
//! #     fn table_def() -> Table {
//! #         Table::new("media").with(Media::ID).with(Media::KIND).primary_key(Media::ID)
//! #     }
//! # }
//!
//! let f = Media::KIND.eq(0); // a Filter
//! assert_eq!(f.sql, r#""kind" = ?"#);
//!
//! let s = Media::select((Media::ID, Media::KIND)); // a Select of (String, i64)
//! assert_eq!(s.sql().0, r#"SELECT "id", "kind" FROM "media""#);
//!
//! let set = Media::ID.set("m1"); // an assignment for insert/update
//! assert_eq!(set.col, "id");
//! ```

use std::fmt;
use std::marker::PhantomData;

use rusqlite::types::Value;

use crate::filter::value;
use crate::{Column, ColumnType, Filter, Key, quote_ident};

/// Column `name` of table `R`, holding `T`. A `const`, so it costs nothing to
/// pass around, and its type keeps filters and selects honest: a
/// `Col<Media, i64>` only compares with numbers, and only selects from `media`.
///
/// ```compile_fail
/// # use tandem_schema::Col;
/// # struct Media;
/// const KIND: Col<Media, i64> = Col::new("kind");
/// KIND.eq("movie"); // a string isn't an i64
/// ```
///
/// ```compile_fail
/// # use tandem_schema::{Col, Table, TableDef};
/// # struct Media;
/// # impl TableDef for Media { fn table_def() -> Table { Table::new("media") } }
/// struct Doc;
/// const TITLE: Col<Doc, String> = Col::new("title");
/// Media::select(TITLE); // a column of `docs`, not `media`
/// ```
pub struct Col<R, T> {
    pub name: &'static str,
    _p: PhantomData<fn() -> (R, T)>,
}

// Manual impls: a derive would demand `R: Copy, T: Copy`, which `String` isn't.
impl<R, T> Clone for Col<R, T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<R, T> Copy for Col<R, T> {}

impl<R, T> fmt::Debug for Col<R, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Col({})", self.name)
    }
}

impl<R, T> Col<R, T> {
    pub const fn new(name: &'static str) -> Self {
        Col {
            name,
            _p: PhantomData,
        }
    }

    /// Ascending, for [`Select::order_by`](crate::Select::order_by).
    ///
    /// ```
    /// # use tandem_schema::Col;
    /// # struct Media;
    /// const TITLE: Col<Media, String> = Col::new("title");
    /// let (asc, desc) = (TITLE.asc(), TITLE.desc());
    /// assert_eq!((asc.col, asc.desc, desc.desc), ("title", false, true));
    /// ```
    pub fn asc(self) -> Order {
        Order {
            col: self.name,
            desc: false,
        }
    }

    /// Descending: newest first is `.order_by(Play::AT.desc())`.
    pub fn desc(self) -> Order {
        Order {
            col: self.name,
            desc: true,
        }
    }

    fn quoted(&self) -> String {
        quote_ident(self.name)
    }
}

impl<R, T: ColumnType> Col<R, T> {
    /// This column's definition with a typed default: `.with(Doc::SHARED.default(false))`.
    /// The value is written into the DDL as an SQL literal, quoted as needed.
    ///
    /// ```
    /// # use tandem_schema::{Col, Table};
    /// # struct Doc;
    /// const SHARED: Col<Doc, bool> = Col::new("shared");
    /// const TITLE: Col<Doc, String> = Col::new("title");
    /// const SCORE: Col<Doc, f64> = Col::new("score");
    ///
    /// let t = Table::new("docs")
    ///     .with(SHARED.default(false))
    ///     .with(TITLE.default("it's"))
    ///     .with(SCORE.default(1.0));
    /// let default = |c| t.col(c).unwrap().default.as_deref();
    /// assert_eq!(default("shared"), Some("0"));
    /// assert_eq!(default("title"), Some("'it''s'"));
    /// assert_eq!(default("score"), Some("1.0"));
    /// ```
    ///
    /// A default lets `Migrate` add a `NOT NULL` column to
    /// a table that already has rows.
    pub fn default(self, v: impl Into<T>) -> Column {
        Column::from(self).default(sql_literal(&value(&v.into())))
    }

    /// `name = value`, for `insert` and `update`.
    ///
    /// ```
    /// # use tandem_schema::{Col, rusqlite::types::Value};
    /// # struct Media;
    /// const KIND: Col<Media, i64> = Col::new("kind");
    /// const NOTE: Col<Media, Option<String>> = Col::new("note");
    ///
    /// assert_eq!(KIND.set(2).value, Value::Integer(2));
    /// assert_eq!(NOTE.set(Some("seen".to_string())).value, Value::Text("seen".into()));
    /// assert_eq!(NOTE.set(None::<String>).value, Value::Null); // `NULL` it out
    /// ```
    pub fn set(self, v: impl Into<T>) -> Set<R> {
        Set {
            col: self.name,
            value: value(&v.into()),
            _p: PhantomData,
        }
    }

    /// `name = ?`, with the value bound. The comparisons (`ne`, `gt`, `gte`,
    /// `lt`, `lte`) take anything that converts to the column's type, and
    /// combine with [`Filter::and`], [`Filter::or`] and `!`.
    ///
    /// ```
    /// # use tandem_schema::Col;
    /// # struct Media;
    /// const ID: Col<Media, String> = Col::new("id");
    /// const KIND: Col<Media, i64> = Col::new("kind");
    ///
    /// let f = KIND.gte(1).and(KIND.lt(3)).or(ID.eq("m1"));
    /// assert_eq!(f.sql, r#"(("kind" >= ?) AND ("kind" < ?)) OR ("id" = ?)"#);
    /// assert_eq!(f.params.len(), 3);
    /// ```
    pub fn eq(self, v: impl Into<T>) -> Filter {
        self.cmp("=", v.into())
    }
    pub fn ne(self, v: impl Into<T>) -> Filter {
        self.cmp("<>", v.into())
    }
    pub fn gt(self, v: impl Into<T>) -> Filter {
        self.cmp(">", v.into())
    }
    pub fn gte(self, v: impl Into<T>) -> Filter {
        self.cmp(">=", v.into())
    }
    pub fn lt(self, v: impl Into<T>) -> Filter {
        self.cmp("<", v.into())
    }
    pub fn lte(self, v: impl Into<T>) -> Filter {
        self.cmp("<=", v.into())
    }

    /// `name IN (...)`; an empty list matches nothing.
    ///
    /// ```
    /// # use tandem_schema::Col;
    /// # struct Media;
    /// const ID: Col<Media, String> = Col::new("id");
    ///
    /// assert_eq!(ID.is_in(["a", "b"]).sql, r#""id" IN (?, ?)"#);
    /// assert_eq!(ID.is_in(Vec::<String>::new()).sql, "0"); // never true
    /// assert_eq!((!ID.is_in(["a"])).sql, r#"NOT ("id" IN (?))"#);
    /// ```
    pub fn is_in<V: Into<T>>(self, vs: impl IntoIterator<Item = V>) -> Filter {
        let params: Vec<Value> = vs.into_iter().map(|v| value(&v.into())).collect();
        if params.is_empty() {
            return Filter::new("0", params);
        }
        let marks = vec!["?"; params.len()].join(", ");
        Filter::new(format!("{} IN ({marks})", self.quoted()), params)
    }

    fn cmp(self, op: &str, v: T) -> Filter {
        Filter::new(format!("{} {op} ?", self.quoted()), [value(&v)])
    }
}

impl<R> Col<R, String> {
    /// `name LIKE pattern`: `%` matches any run of characters, `_` any one.
    /// Only on text columns.
    ///
    /// ```
    /// # use tandem_schema::Col;
    /// # struct Media;
    /// const TITLE: Col<Media, String> = Col::new("title");
    /// assert_eq!(TITLE.like("Al%").sql, r#""title" LIKE ?"#);
    /// ```
    pub fn like(self, pattern: impl Into<String>) -> Filter {
        Filter::new(format!("{} LIKE ?", self.quoted()), [pattern.into()])
    }
}

impl<R, T> Col<R, Option<T>> {
    /// `name IS NULL`. Only on `Option` columns: `eq(None)` would be
    /// `name = NULL`, which SQL never counts as true.
    ///
    /// ```
    /// # use tandem_schema::Col;
    /// # struct Media;
    /// const NOTE: Col<Media, Option<String>> = Col::new("note");
    /// assert_eq!(NOTE.is_null().sql, r#""note" IS NULL"#);
    /// assert_eq!(NOTE.is_not_null().sql, r#""note" IS NOT NULL"#);
    /// ```
    pub fn is_null(self) -> Filter {
        Filter::new(format!("{} IS NULL", self.quoted()), [] as [Value; 0])
    }
    pub fn is_not_null(self) -> Filter {
        Filter::new(format!("{} IS NOT NULL", self.quoted()), [] as [Value; 0])
    }
}

/// The column's definition, as `Table::with` adds it.
impl<R, T: ColumnType> From<Col<R, T>> for Column {
    fn from(c: Col<R, T>) -> Self {
        Column::of::<T>(c.name)
    }
}

/// So a column can name a primary key: `.primary_key(Media::ID)`, or
/// `.primary_key((Pair::A, Pair::B))`.
impl<R, T> From<Col<R, T>> for String {
    fn from(c: Col<R, T>) -> Self {
        c.name.into()
    }
}

impl<R, T> From<Col<R, T>> for Key {
    fn from(c: Col<R, T>) -> Self {
        Key(vec![c.name.into()])
    }
}

/// An ordering key: `Media::TITLE.asc()`.
#[derive(Clone, Copy, Debug)]
pub struct Order {
    pub col: &'static str,
    pub desc: bool,
}

/// A column assignment for table `R`: `Media::TITLE.set("Alien")`.
pub struct Set<R> {
    pub col: &'static str,
    pub value: Value,
    _p: PhantomData<fn() -> R>,
}

/// A bound value as an SQL literal, for `DEFAULT`.
fn sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => format!("{f:?}"), // `1.0`, not `1`
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Blob(b) => {
            let hex: String = b.iter().map(|b| format!("{b:02X}")).collect();
            format!("X'{hex}'")
        }
    }
}
