use std::{
    any::{Any, TypeId, type_name},
    collections::HashMap,
    fmt,
    sync::Arc,
};

/// What a request carries besides its args, keyed by type: the app defines
/// what goes in (`struct User(String)`, a tenant, roles). On the server it is
/// set from auth before `dispatch`, never from op args; on the client it holds
/// the local identity, so filters run the same SQL on both sides.
///
/// Nothing is required by the library. An op that needs a value asks for it
/// with [`Ctx::require`], which fails the request when it is missing.
#[derive(Clone, Default)]
pub struct Ctx {
    values: HashMap<TypeId, (&'static str, Arc<dyn Any + Send + Sync>)>,
}

impl Ctx {
    pub fn new() -> Self {
        Self::default()
    }

    /// `self` with `value` set, replacing any previous `T`.
    pub fn with<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.insert(value);
        self
    }

    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        self.values
            .insert(TypeId::of::<T>(), (type_name::<T>(), Arc::new(value)));
    }

    pub fn get<T: 'static>(&self) -> Option<&T> {
        self.values.get(&TypeId::of::<T>())?.1.downcast_ref()
    }

    /// `get`, or an error naming the missing type: for values an op can't
    /// run without, so a request without them is refused rather than unscoped.
    pub fn require<T: 'static>(&self) -> crate::Result<&T> {
        self.get()
            .ok_or_else(|| anyhow::anyhow!("{} not set in Ctx", type_name::<T>()))
    }
}

/// Type names only: values may be secrets.
impl fmt::Debug for Ctx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.values.values().map(|(name, _)| name))
            .finish()
    }
}
