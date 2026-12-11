//! Reading and writing one table through its columns, and reading any SQL into
//! a type: the Rust-side counterpart of the client's `db.<table>` API.

use std::marker::PhantomData;

use rusqlite::types::FromSql;
use rusqlite::{Connection, OptionalExtension, Params, Row, params_from_iter};

use crate::{Col, ColumnType, Filter, Order, Set, TableDef, quote_ident};

// ============================================================================
// Columns: what a typed select returns
// ============================================================================

/// One column of table `R` (`Media::ID`), or a tuple of them
/// (`(Media::ID, Media::TITLE)`): what [`TableDef::select`] reads, and as what.
pub trait Columns<R> {
    type Out;

    /// Push the columns to select. Pushing none selects `*`.
    fn names(&self, out: &mut Vec<&'static str>);
    /// Read the next columns from `row`, starting at `*at`.
    fn read(&self, row: &Row<'_>, at: &mut usize) -> rusqlite::Result<Self::Out>;
}

impl<R, T: ColumnType> Columns<R> for Col<R, T> {
    type Out = T;

    fn names(&self, out: &mut Vec<&'static str>) {
        out.push(self.name);
    }
    fn read(&self, row: &Row<'_>, at: &mut usize) -> rusqlite::Result<T> {
        let v = row.get(*at)?;
        *at += 1;
        Ok(v)
    }
}

macro_rules! tuple_columns {
    ($($T:ident $i:tt),+) => {
        impl<R, $($T: Columns<R>),+> Columns<R> for ($($T,)+) {
            type Out = ($($T::Out,)+);

            fn names(&self, out: &mut Vec<&'static str>) {
                $(self.$i.names(out);)+
            }
            fn read(&self, row: &Row<'_>, at: &mut usize) -> rusqlite::Result<Self::Out> {
                Ok(($(self.$i.read(row, at)?,)+))
            }
        }
    };
}
tuple_columns!(A 0);
tuple_columns!(A 0, B 1);
tuple_columns!(A 0, B 1, C 2);
tuple_columns!(A 0, B 1, C 2, D 3);
tuple_columns!(A 0, B 1, C 2, D 3, E 4);
tuple_columns!(A 0, B 1, C 2, D 3, E 4, F 5);
tuple_columns!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
tuple_columns!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

/// Every column (`SELECT *`), read into `T` by its [`FromRow`]: what
/// [`TableDef::select_as`] reads. `T` reads by name, so it can be the table's
/// own row struct or one with only the fields a caller needs.
///
/// Alone, not in a tuple: it selects no columns of its own.
pub struct As<T>(PhantomData<fn() -> T>);

impl<T> As<T> {
    pub fn new() -> Self {
        As(PhantomData)
    }
}

impl<T> Default for As<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R, T: FromRow> Columns<R> for As<T> {
    type Out = T;

    fn names(&self, _: &mut Vec<&'static str>) {}

    fn read(&self, row: &Row<'_>, _: &mut usize) -> rusqlite::Result<T> {
        T::from_row(row)
    }
}

// ============================================================================
// Select
// ============================================================================

/// `SELECT <columns> FROM <R> WHERE .. ORDER BY .. LIMIT ..`, read as `C::Out`.
/// Built by [`TableDef::select`].
///
/// ```
/// # use tandem_schema::*;
/// # pub struct Media;
/// # impl Media {
/// #     pub const ID: Col<Media, String> = Col::new("id");
/// #     pub const KIND: Col<Media, i64> = Col::new("kind");
/// #     pub const TITLE: Col<Media, String> = Col::new("title");
/// # }
/// # impl TableDef for Media {
/// #     fn table_def() -> Table {
/// #         let t = Table::new("media").with(Media::ID).with(Media::KIND);
/// #         t.with(Media::TITLE).primary_key(Media::ID)
/// #     }
/// # }
/// let page = Media::select((Media::ID, Media::TITLE))
///     .filter(Media::KIND.eq(0))
///     .order_by(Media::TITLE.asc())
///     .order_by(Media::ID.desc()) // then by
///     .limit(20)
///     .offset(40);
/// let (sql, params) = page.sql();
/// assert_eq!(
///     sql,
///     r#"SELECT "id", "title" FROM "media" WHERE "kind" = ? ORDER BY "title" ASC, "id" DESC LIMIT 20 OFFSET 40"#
/// );
/// assert_eq!(params.len(), 1);
/// ```
///
/// Then read it as every row, exactly one, or one if any:
///
/// ```
/// # use tandem_schema::*;
/// # pub struct Media;
/// # impl Media {
/// #     pub const ID: Col<Media, String> = Col::new("id");
/// #     pub const KIND: Col<Media, i64> = Col::new("kind");
/// #     pub const TITLE: Col<Media, String> = Col::new("title");
/// # }
/// # impl TableDef for Media {
/// #     fn table_def() -> Table {
/// #         let t = Table::new("media").with(Media::ID).with(Media::KIND);
/// #         t.with(Media::TITLE).primary_key(Media::ID)
/// #     }
/// # }
/// # let db = rusqlite::Connection::open_in_memory()?;
/// # db.execute_batch(&Sql::create_table(&Media::table_def()))?;
/// for (id, title) in [("m1", "Alien"), ("m2", "Blade")] {
///     Media::insert(&db, [Media::ID.set(id), Media::KIND.set(0), Media::TITLE.set(title)])?;
/// }
/// let titles: Vec<String> = Media::select(Media::TITLE).order_by(Media::TITLE.asc()).all(&db)?;
/// assert_eq!(titles, ["Alien", "Blade"]);
///
/// let alien: String = Media::select(Media::TITLE).filter(Media::ID.eq("m1")).one(&db)?;
/// assert_eq!(alien, "Alien");
///
/// // `one` errors when nothing matches; `optional` says `None`.
/// let missing = Media::select(Media::TITLE).filter(Media::ID.eq("zz"));
/// assert!(matches!(missing.one(&db), Err(rusqlite::Error::QueryReturnedNoRows)));
/// assert_eq!(missing.optional(&db)?, None);
/// # Ok::<(), rusqlite::Error>(())
/// ```
#[must_use = "a Select does nothing until `.all(db)`, `.one(db)` or `.optional(db)`"]
pub struct Select<R, C> {
    cols: C,
    filter: Option<Filter>,
    order: Vec<Order>,
    limit: Option<u64>,
    offset: Option<u64>,
    _r: PhantomData<fn() -> R>,
}

impl<R: TableDef, C: Columns<R>> Select<R, C> {
    pub(crate) fn new(cols: C) -> Self {
        Select {
            cols,
            filter: None,
            order: vec![],
            limit: None,
            offset: None,
            _r: PhantomData,
        }
    }

    /// Only rows matching `f`; called again, rows matching both.
    pub fn filter(mut self, f: Filter) -> Self {
        self.filter = Some(match self.filter {
            Some(prev) => prev.and(f),
            None => f,
        });
        self
    }

    /// Then by `o`: `.order_by(Media::TITLE.asc())`.
    pub fn order_by(mut self, o: Order) -> Self {
        self.order.push(o);
        self
    }

    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(n);
        self
    }

    /// The statement this runs, with its parameters.
    pub fn sql(&self) -> (String, &[rusqlite::types::Value]) {
        let mut names = vec![];
        self.cols.names(&mut names);
        let cols = if names.is_empty() {
            "*".to_string()
        } else {
            let quoted: Vec<String> = names.iter().map(|c| quote_ident(c)).collect();
            quoted.join(", ")
        };
        let mut sql = format!("SELECT {cols} FROM {}", quote_ident(&R::table_name()));
        if let Some(f) = &self.filter {
            sql += &format!(" WHERE {}", f.sql);
        }
        if !self.order.is_empty() {
            let keys: Vec<String> = self
                .order
                .iter()
                .map(|o| {
                    format!(
                        "{} {}",
                        quote_ident(o.col),
                        if o.desc { "DESC" } else { "ASC" }
                    )
                })
                .collect();
            sql += &format!(" ORDER BY {}", keys.join(", "));
        }
        // SQLite needs a LIMIT before an OFFSET; -1 is "no limit".
        match (self.limit, self.offset) {
            (Some(l), Some(o)) => sql += &format!(" LIMIT {l} OFFSET {o}"),
            (Some(l), None) => sql += &format!(" LIMIT {l}"),
            (None, Some(o)) => sql += &format!(" LIMIT -1 OFFSET {o}"),
            (None, None) => {}
        }
        let params = self.filter.as_ref().map_or(&[][..], |f| &f.params[..]);
        (sql, params)
    }

    /// Every matching row.
    pub fn all(&self, db: &Connection) -> rusqlite::Result<Vec<C::Out>> {
        let (sql, params) = self.sql();
        let mut stmt = db.prepare(&sql)?;
        stmt.query_map(params_from_iter(params), |row| self.cols.read(row, &mut 0))?
            .collect()
    }

    /// The first matching row, or `QueryReturnedNoRows`.
    pub fn one(&self, db: &Connection) -> rusqlite::Result<C::Out> {
        let (sql, params) = self.sql();
        db.query_row(&sql, params_from_iter(params), |row| {
            self.cols.read(row, &mut 0)
        })
    }

    /// The first matching row, if any.
    pub fn optional(&self, db: &Connection) -> rusqlite::Result<Option<C::Out>> {
        self.one(db).optional()
    }
}

// ============================================================================
// Writes
// ============================================================================

pub(crate) fn insert<R: TableDef>(
    db: &Connection,
    sets: impl IntoIterator<Item = Set<R>>,
) -> rusqlite::Result<usize> {
    let (cols, values): (Vec<_>, Vec<_>) = sets.into_iter().map(|s| (s.col, s.value)).unzip();
    let names: Vec<String> = cols.iter().map(|c| quote_ident(c)).collect();
    let marks = vec!["?"; cols.len()].join(", ");
    let sql = format!(
        "INSERT INTO {} ({}) VALUES ({marks})",
        quote_ident(&R::table_name()),
        names.join(", ")
    );
    db.execute(&sql, params_from_iter(values))
}

pub(crate) fn update<R: TableDef>(
    db: &Connection,
    sets: impl IntoIterator<Item = Set<R>>,
    filter: Filter,
) -> rusqlite::Result<usize> {
    let (cols, mut values): (Vec<_>, Vec<_>) = sets.into_iter().map(|s| (s.col, s.value)).unzip();
    let assigns: Vec<String> = cols
        .iter()
        .map(|c| format!("{} = ?", quote_ident(c)))
        .collect();
    let sql = format!(
        "UPDATE {} SET {} WHERE {}",
        quote_ident(&R::table_name()),
        assigns.join(", "),
        filter.sql
    );
    values.extend(filter.params);
    db.execute(&sql, params_from_iter(values))
}

pub(crate) fn delete<R: TableDef>(db: &Connection, filter: Filter) -> rusqlite::Result<usize> {
    let sql = format!(
        "DELETE FROM {} WHERE {}",
        quote_ident(&R::table_name()),
        filter.sql
    );
    db.execute(&sql, params_from_iter(filter.params))
}

// ============================================================================
// Any SQL, read into a type
// ============================================================================

/// A type a result row reads into, for hand-written SQL (joins, aggregates).
/// Read columns by name, so the SELECT list's order doesn't matter:
///
/// ```
/// use tandem_schema::rusqlite::{Connection, Row};
/// use tandem_schema::{ConnExt, FromRow};
///
/// struct Count {
///     kind: i64,
///     n: i64,
/// }
///
/// impl FromRow for Count {
///     fn from_row(r: &Row<'_>) -> tandem_schema::rusqlite::Result<Self> {
///         Ok(Count { kind: r.get("kind")?, n: r.get("n")? })
///     }
/// }
///
/// let db = Connection::open_in_memory()?;
/// db.execute_batch("CREATE TABLE media (kind INTEGER); INSERT INTO media VALUES (0), (0), (1);")?;
///
/// let counts: Vec<Count> =
///     db.query_as("SELECT count(*) AS n, kind FROM media GROUP BY kind ORDER BY kind", [])?;
/// let counts: Vec<(i64, i64)> = counts.iter().map(|c| (c.kind, c.n)).collect();
/// assert_eq!(counts, [(0, 2), (1, 1)]);
/// # Ok::<(), tandem_schema::rusqlite::Error>(())
/// ```
///
/// Tuples of plain values read by position: `db.query_as::<(String, i64)>(..)`.
/// A `table!` struct reads by name, so `SELECT *` works for it.
pub trait FromRow: Sized {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self>;
}

macro_rules! tuple_from_row {
    ($($T:ident $i:tt),+) => {
        impl<$($T: FromSql),+> FromRow for ($($T,)+) {
            fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
                Ok(($(row.get::<_, $T>($i)?,)+))
            }
        }
    };
}
tuple_from_row!(A 0);
tuple_from_row!(A 0, B 1);
tuple_from_row!(A 0, B 1, C 2);
tuple_from_row!(A 0, B 1, C 2, D 3);
tuple_from_row!(A 0, B 1, C 2, D 3, E 4);
tuple_from_row!(A 0, B 1, C 2, D 3, E 4, F 5);
tuple_from_row!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
tuple_from_row!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

/// Query helpers on a connection (and so on a transaction, which derefs to one).
/// Parameters are rusqlite's: `[]`, `[a]`, `(a, b)`, or `params![..]`.
///
/// ```
/// use tandem_schema::ConnExt;
/// use tandem_schema::rusqlite::Connection;
///
/// let mut db = Connection::open_in_memory()?;
/// db.execute_batch(
///     "CREATE TABLE media (id TEXT, title TEXT, kind INTEGER);
///      INSERT INTO media VALUES ('m1', 'Alien', 0), ('m2', 'Blade', 1);",
/// )?;
///
/// let tx = db.transaction()?;
/// let rows: Vec<(String, i64)> = tx.query_as("SELECT title, kind FROM media ORDER BY id", [])?;
/// assert_eq!(rows, [("Alien".into(), 0), ("Blade".into(), 1)]);
///
/// let (title,): (String,) = tx.query_one_as("SELECT title FROM media WHERE id = ?", ["m2"])?;
/// assert_eq!(title, "Blade");
///
/// let none: Option<(String,)> =
///     tx.query_opt_as("SELECT title FROM media WHERE id = ?1 AND kind = ?2", ("m2", 0))?;
/// assert!(none.is_none());
/// tx.commit()?;
/// # Ok::<(), tandem_schema::rusqlite::Error>(())
/// ```
pub trait ConnExt {
    /// Every row, as `T`.
    fn query_as<T: FromRow>(&self, sql: &str, params: impl Params) -> rusqlite::Result<Vec<T>>;
    /// The first row, or `QueryReturnedNoRows`.
    fn query_one_as<T: FromRow>(&self, sql: &str, params: impl Params) -> rusqlite::Result<T>;
    /// The first row, if any.
    fn query_opt_as<T: FromRow>(
        &self,
        sql: &str,
        params: impl Params,
    ) -> rusqlite::Result<Option<T>>;
}

impl ConnExt for Connection {
    fn query_as<T: FromRow>(&self, sql: &str, params: impl Params) -> rusqlite::Result<Vec<T>> {
        self.prepare(sql)?
            .query_map(params, |r| T::from_row(r))?
            .collect()
    }

    fn query_one_as<T: FromRow>(&self, sql: &str, params: impl Params) -> rusqlite::Result<T> {
        self.query_row(sql, params, |r| T::from_row(r))
    }

    fn query_opt_as<T: FromRow>(
        &self,
        sql: &str,
        params: impl Params,
    ) -> rusqlite::Result<Option<T>> {
        self.query_one_as(sql, params).optional()
    }
}

#[cfg(all(test, feature = "json"))]
mod tests {
    use rusqlite::Connection;

    use crate::*;

    struct Media;

    impl Media {
        const ID: Col<Media, String> = Col::new("id");
        const KIND: Col<Media, i64> = Col::new("kind");
        const TITLE: Col<Media, String> = Col::new("title");
        const ARCHIVED: Col<Media, bool> = Col::new("archived");
        const NOTE: Col<Media, Option<String>> = Col::new("note");
        const TAGS: Col<Media, Json<Vec<String>>> = Col::new("tags");
    }

    impl TableDef for Media {
        fn table_def() -> Table {
            Table::new("media")
                .with(Media::ID)
                .with(Media::KIND)
                .with(Media::TITLE)
                .with(Media::ARCHIVED.default(false))
                .with(Media::NOTE)
                .with(Media::TAGS.default(Json(vec![])))
                .primary_key(Media::ID)
        }
    }

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Sql::create_table(&Media::table_def()))
            .unwrap();
        for (id, kind, title) in [("a", 0, "Alien"), ("b", 1, "Blade"), ("c", 0, "Cube")] {
            Media::insert(
                &db,
                [
                    Media::ID.set(id),
                    Media::KIND.set(kind),
                    Media::TITLE.set(title),
                ],
            )
            .unwrap();
        }
        db
    }

    #[test]
    fn columns_define_the_table() {
        let t = Media::table_def();
        assert_eq!(t.pk, Key(vec!["id".into()]));
        assert_eq!(t.col("kind").unwrap().ty, Ty::INTEGER);
        let archived = t.col("archived").unwrap();
        assert_eq!(
            (archived.ty, archived.logical),
            (Ty::INTEGER, Logical::Bool)
        );
        assert_eq!(archived.default.as_deref(), Some("0"));
        assert!(t.col("note").unwrap().nullable);
        assert!(!t.col("title").unwrap().nullable);
        assert_eq!(t.col("tags").unwrap().default.as_deref(), Some("'[]'"));
    }

    #[test]
    fn typed_select_filters_orders_and_limits() {
        let db = db();
        let rows = Media::select((Media::ID, Media::TITLE))
            .filter(Media::KIND.eq(0))
            .order_by(Media::TITLE.desc())
            .all(&db)
            .unwrap();
        assert_eq!(
            rows,
            [("c".into(), "Cube".into()), ("a".into(), "Alien".into())]
        );

        let first: Option<String> = Media::select(Media::ID)
            .order_by(Media::ID.asc())
            .offset(1)
            .limit(1)
            .optional(&db)
            .unwrap();
        assert_eq!(first.as_deref(), Some("b"));

        // Defaults and typed reads: bool, NULL as None, JSON parsed.
        let (archived, note, tags) = Media::select((Media::ARCHIVED, Media::NOTE, Media::TAGS))
            .filter(Media::ID.eq("a"))
            .one(&db)
            .unwrap();
        assert_eq!((archived, note, tags.0), (false, None, vec![]));
    }

    #[test]
    fn filters_compose() {
        let db = db();
        let ids = |f: Filter| -> Vec<String> {
            Media::select(Media::ID)
                .filter(f)
                .order_by(Media::ID.asc())
                .all(&db)
                .unwrap()
        };
        assert_eq!(
            ids(Media::KIND.eq(0).or(Media::ID.eq("b"))),
            ["a", "b", "c"]
        );
        assert_eq!(ids(Media::KIND.eq(0).and(Media::TITLE.like("C%"))), ["c"]);
        assert_eq!(ids(!Media::ID.is_in(["a", "c"])), ["b"]);
        assert_eq!(
            ids(Media::ID.is_in(Vec::<String>::new())),
            Vec::<String>::new()
        );
        assert_eq!(ids(Media::NOTE.is_null().and(Media::KIND.gt(0))), ["b"]);
    }

    #[test]
    fn update_and_delete_report_rows() {
        let db = db();
        let n = Media::update(
            &db,
            [
                Media::NOTE.set(Some("seen".to_string())),
                Media::ARCHIVED.set(true),
            ],
            Media::KIND.eq(0),
        )
        .unwrap();
        assert_eq!(n, 2);
        let archived: Vec<bool> = Media::select(Media::ARCHIVED)
            .order_by(Media::ID.asc())
            .all(&db)
            .unwrap();
        assert_eq!(archived, [true, false, true]);

        assert_eq!(Media::delete(&db, Media::ARCHIVED.eq(true)).unwrap(), 2);
        assert_eq!(Media::delete(&db, Media::ARCHIVED.eq(true)).unwrap(), 0);
    }

    #[test]
    fn query_as_reads_hand_written_sql() {
        struct Count {
            kind: i64,
            n: i64,
        }
        impl FromRow for Count {
            fn from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
                Ok(Count {
                    n: r.get("n")?,
                    kind: r.get("kind")?,
                })
            }
        }

        let db = db();
        let counts: Vec<Count> = db
            .query_as(
                "SELECT count(*) AS n, kind FROM media GROUP BY kind ORDER BY kind",
                [],
            )
            .unwrap();
        let counts: Vec<_> = counts.iter().map(|c| (c.kind, c.n)).collect();
        assert_eq!(counts, [(0, 2), (1, 1)]);

        let (title,): (String,) = db
            .query_one_as("SELECT title FROM media WHERE id = ?", ["b"])
            .unwrap();
        assert_eq!(title, "Blade");
        let none: Option<(String,)> = db
            .query_opt_as("SELECT title FROM media WHERE id = ?", ["zz"])
            .unwrap();
        assert!(none.is_none());
    }
}
