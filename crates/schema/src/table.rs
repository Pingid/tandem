use crate::types::*;

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub pk: Key,
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Key(pub Vec<String>);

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

    pub fn nullable(mut self, n: bool) -> Self {
        self.nullable = n;
        self
    }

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
