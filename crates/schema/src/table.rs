use crate::types::*;

/// A table's definition: what `CREATE TABLE` says, plus what SQLite doesn't
/// keep (each column's JSON and TypeScript meaning). Usually built in
/// [`TableDef::table_def`](crate::TableDef::table_def) from column constants;
/// it can also be built from names and types alone:
///
/// ```
/// use tandem_schema::{Column, Sql, Table};
///
/// let plays = Table::new("plays")
///     .column::<String>("user_id")
///     .column::<String>("media_id")
///     .column::<Option<i64>>("seconds") // nullable, because `Option`
///     .with(Column::of::<i64>("count").default("1")) // an SQL default, as written
///     .primary_key(("user_id", "media_id")); // a composite key
///
/// assert_eq!(
///     Sql::create_table(&plays),
///     r#"CREATE TABLE IF NOT EXISTS "plays" (
///   "user_id" TEXT NOT NULL,
///   "media_id" TEXT NOT NULL,
///   "seconds" INTEGER,
///   "count" INTEGER NOT NULL DEFAULT 1,
///   PRIMARY KEY ("user_id", "media_id")
/// );"#
/// );
/// ```
///
/// It serializes (it's what `Migrate` records), so a
/// definition can be stored, diffed or sent:
///
/// ```
/// # #[cfg(feature = "json")] {
/// # use tandem_schema::Table;
/// let t = Table::new("media").column::<String>("id").primary_key("id");
/// let json = serde_json::to_string(&t).unwrap();
/// assert_eq!(serde_json::from_str::<Table>(&json).unwrap(), t);
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub pk: Key,
}

/// A primary key's columns, in order. Anything naming columns converts:
///
/// ```
/// # use tandem_schema::{Col, Key};
/// # struct Pair;
/// const LEFT: Col<Pair, i64> = Col::new("left");
/// const RIGHT: Col<Pair, i64> = Col::new("right");
///
/// let key = Key(vec!["left".into(), "right".into()]);
/// assert_eq!(Key::from((LEFT, RIGHT)), key); // a tuple of columns
/// assert_eq!(Key::from(["left", "right"]), key); // an array of names
/// assert_eq!(Key::from(LEFT), Key(vec!["left".into()])); // one column
/// ```
#[derive(Clone, Default, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Key(pub Vec<String>);

/// One column's definition. From a column constant (`Media::TITLE.into()`),
/// a Rust type ([`Column::of`]), or a name and storage class with no
/// Rust type behind it:
///
/// ```
/// # use tandem_schema::{Column, Logical, Ty};
/// let raw = Column::from(("blob", Ty::BLOB)); // NOT NULL, plain
/// assert_eq!((raw.ty, raw.nullable), (Ty::BLOB, false));
///
/// let flag = Column::of::<Option<bool>>("flag");
/// assert_eq!((flag.ty, flag.nullable, flag.logical), (Ty::INTEGER, true, Logical::Bool));
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Column {
    pub name: String,
    pub ty: Ty,
    pub nullable: bool,
    pub default: Option<String>,
    /// How values cross into JSON. From the column's Rust type.
    #[serde(default)]
    pub logical: Logical,
    /// The values' TypeScript type (`"string | null"`), from the column's
    /// `ColumnType::Ts`, when this crate's `ts` feature is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
}

// ============================================================================
// Table builder
// ============================================================================

impl Table {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            columns: Default::default(),
            pk: Default::default(),
        }
    }

    /// Add a column: `.with(Media::TITLE)`, or with a default,
    /// `.with(Doc::SHARED.default(false))`.
    pub fn with(mut self, c: impl Into<Column>) -> Self {
        self.columns.push(c.into());
        self
    }

    /// Add a column by name and Rust type, without a handle: `.column::<i64>("n")`.
    pub fn column<T: ColumnType>(self, name: impl Into<String>) -> Self {
        self.with(Column::of::<T>(name))
    }

    /// The primary key: a column, a name, or a tuple or array of them. See [`Key`].
    pub fn primary_key(mut self, key: impl Into<Key>) -> Self {
        self.pk = key.into();
        self
    }
}

// ============================================================================
// Column builder
// ============================================================================

impl Column {
    /// A column holding `T`: its storage class, nullability and JSON meaning.
    pub fn of<T: ColumnType>(name: impl Into<String>) -> Self {
        Column {
            name: name.into(),
            ty: T::TY,
            nullable: T::NULLABLE,
            default: None,
            logical: T::LOGICAL,
            ts: ts::<T>(),
        }
    }

    /// Override whether it takes `NULL`. Prefer `Option<T>`, which also
    /// types the column's reads.
    pub fn nullable(mut self, n: bool) -> Self {
        self.nullable = n;
        self
    }

    /// An SQL default, written into the DDL as is: `"0"`, `"'draft'"`,
    /// `"(unixepoch())"`. For a typed value, quoted for you, use
    /// [`Col::default`](crate::Col::default).
    ///
    /// ```
    /// # use tandem_schema::{Column, Sql, Table};
    /// let t = Table::new("t").with(Column::of::<i64>("at").default("(unixepoch())"));
    /// assert!(Sql::create_table(&t).contains(r#""at" INTEGER NOT NULL DEFAULT (unixepoch())"#));
    /// ```
    pub fn default(mut self, n: impl Into<String>) -> Self {
        self.default = Some(n.into());
        self
    }
}

// ============================================================================
// Into Column
// ============================================================================
impl<'a, I: Into<Ty>> From<(&'a str, I)> for Column {
    fn from(value: (&'a str, I)) -> Self {
        Column {
            name: value.0.into(),
            ty: value.1.into(),
            nullable: false,
            default: None,
            logical: Logical::Plain,
            ts: None,
        }
    }
}

// ============================================================================
// Into Key
// ============================================================================
impl From<String> for Key {
    fn from(value: String) -> Self {
        Key(vec![value])
    }
}

impl<'a> From<&'a str> for Key {
    fn from(value: &'a str) -> Self {
        Key(vec![value.into()])
    }
}

impl<A: Into<String>, B: Into<String>> From<(A, B)> for Key {
    fn from(value: (A, B)) -> Self {
        Key(vec![value.0.into(), value.1.into()])
    }
}

impl<const N: usize, I> From<[I; N]> for Key
where
    I: Into<String>,
{
    fn from(value: [I; N]) -> Self {
        Key(value.into_iter().map(|x| x.into()).collect())
    }
}

// ============================================================================
// TypeScript
// ============================================================================

#[cfg(feature = "ts")]
fn ts<T: ColumnType>() -> Option<String> {
    // Integers cross into JS as JSON numbers, never BigInt.
    let cfg = ts_rs::Config::new().with_large_int("number");
    Some(<T::Ts as ts_rs::TS>::inline(&cfg))
}

#[cfg(not(feature = "ts"))]
fn ts<T>() -> Option<String> {
    None
}

#[cfg(all(test, feature = "ts", feature = "json"))]
mod tests {
    use crate::*;

    #[test]
    fn columns_know_their_logical_and_ts_types() {
        let t = Table::new("t")
            .column::<i64>("n")
            .column::<bool>("b")
            .column::<Option<String>>("s")
            .column::<Vec<u8>>("bytes")
            .column::<Json>("j");
        let ts = |c: &str| t.col(c).unwrap().ts.clone().unwrap();
        assert_eq!(ts("n"), "number");
        assert_eq!(ts("b"), "boolean");
        assert_eq!(ts("s"), "string | null");
        assert_eq!(ts("bytes"), "Array<number>");
        assert!(ts("j").contains("JsonValue"), "{}", ts("j"));
        assert_eq!(t.col("b").unwrap().logical, Logical::Bool);
        assert_eq!(t.col("j").unwrap().logical, Logical::Json);
        assert_eq!(t.col("s").unwrap().logical, Logical::Plain);
    }
}
