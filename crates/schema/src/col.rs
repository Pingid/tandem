//! Typed column handles: the table definition's building blocks.
//!
//! ```ignore
//! impl Media {
//!     pub const ID: Col<Media, String> = Col::new("id");
//!     pub const KIND: Col<Media, i64> = Col::new("kind");
//! }
//!
//! Media::KIND.eq(0)                      // a Filter
//! Media::select((Media::ID, Media::KIND)) // a typed Select
//! Media::ID.set("m1")                    // an assignment for insert/update
//! ```

use std::fmt;
use std::marker::PhantomData;

use rusqlite::types::Value;

use crate::filter::value;
use crate::{Column, ColumnType, Filter, Key, quote_ident};

/// Column `name` of table `R`, holding `T`. A `const`, so it costs nothing to
/// pass around, and its type keeps filters and selects honest: a
/// `Col<Media, i64>` only compares with numbers, and only selects from `media`.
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

    pub fn asc(self) -> Order {
        Order {
            col: self.name,
            desc: false,
        }
    }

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
    pub fn default(self, v: impl Into<T>) -> Column {
        Column::from(self).default(sql_literal(&value(&v.into())))
    }

    /// `name = value`, for `insert` and `update`.
    pub fn set(self, v: impl Into<T>) -> Set<R> {
        Set {
            col: self.name,
            value: value(&v.into()),
            _p: PhantomData,
        }
    }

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
    /// `name LIKE pattern`.
    pub fn like(self, pattern: impl Into<String>) -> Filter {
        Filter::new(format!("{} LIKE ?", self.quoted()), [pattern.into()])
    }
}

impl<R, T> Col<R, Option<T>> {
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
