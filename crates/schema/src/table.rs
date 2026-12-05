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

    pub fn column<T: TypeSpec>(mut self, name: impl Into<String>) -> Self {
        // let (name, default) = column.meta();
        let v = Column {
            name: name.into(),
            default: T::default(),
            ty: T::ty(),
            nullable: T::nullable(),
        };
        self.columns.push(v);
        self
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
