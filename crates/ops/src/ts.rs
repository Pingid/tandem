//! TypeScript for an app's ops, generated from its `Router` (feature `ts`).
//! `ops().ts()` renders every arg/row/output type plus one `Ops` map that a
//! typed JS store can check op names and payloads against.

/// The JS half of the wasm client: `Store`, which owns the transport and
/// listeners around a `JsClient`. Write it next to the generated `Ops`, so the
/// JS always matches the Rust it drives:
///
/// ```ignore
/// std::fs::write("ts/ops.gen.ts", ops().ts())?;
/// std::fs::write("ts/store.js", tandem::ts::STORE_JS)?;
/// ```
#[cfg(feature = "ts")]
pub const STORE_JS: &str = include_str!("../js/store.js");

/// `ts_rs::TS` when the `ts` feature is on, nothing otherwise, so the
/// registration methods carry the bound only when they need it.
#[cfg(feature = "ts")]
pub trait MaybeTs: ts_rs::TS + 'static {}
#[cfg(feature = "ts")]
impl<T: ts_rs::TS + 'static> MaybeTs for T {}

#[cfg(not(feature = "ts"))]
pub trait MaybeTs {}
#[cfg(not(feature = "ts"))]
impl<T> MaybeTs for T {}

#[cfg(feature = "ts")]
pub(crate) use imp::TsOps;

#[cfg(feature = "ts")]
mod imp {
    use std::any::TypeId;
    use std::collections::HashSet;

    use ts_rs::{Config, TS, TypeVisitor};

    const HEADER: &str = "// Generated from the app's `ops()` by tandem. Do not edit by hand.\n";

    #[derive(Default)]
    pub(crate) struct TsOps {
        decls: Decls,
        collections: Vec<String>,
        calls: Vec<String>,
    }

    impl TsOps {
        pub fn collection<A: TS + 'static, R: TS + 'static>(&mut self, name: &str) {
            self.decls.add::<A>();
            self.decls.add::<R>();
            let cfg = &self.decls.cfg;
            self.collections
                .push(format!("    {name:?}: {{ args: {}; row: {} }};", A::name(cfg), R::name(cfg)));
        }

        pub fn call<A: TS + 'static, O: TS + 'static>(&mut self, name: &str, mutation: bool) {
            self.decls.add::<A>();
            self.decls.add::<O>();
            let cfg = &self.decls.cfg;
            self.calls.push(format!(
                "    {name:?}: {{ args: {}; output: {}; mutation: {mutation} }};",
                A::name(cfg),
                O::name(cfg)
            ));
        }

        pub fn render(&self) -> String {
            // A type alias, not an interface: aliases get an implicit index
            // signature, so `Ops` satisfies the store's `Record<string, ...>` bound.
            format!(
                "{HEADER}\n{}\nexport type Ops = {{\n  collections: {{\n{}\n  }};\n  calls: {{\n{}\n  }};\n}};\n",
                self.decls.out.iter().map(|d| format!("{d}\n")).collect::<String>(),
                self.collections.join("\n"),
                self.calls.join("\n"),
            )
        }
    }

    /// Named types, each declared once, with their dependencies.
    struct Decls {
        cfg: Config,
        seen: HashSet<TypeId>,
        /// Distinct types can share a TS name (ts-rs maps `serde_json::Value`
        /// and its own JSON helper both to `JsonValue`): declare each name once.
        names: HashSet<String>,
        out: Vec<String>,
    }

    impl Default for Decls {
        fn default() -> Self {
            Self {
                // Ids and rows cross into JS as JSON numbers, never BigInt.
                cfg: Config::new().with_large_int("number"),
                seen: HashSet::new(),
                names: HashSet::new(),
                out: Vec::new(),
            }
        }
    }

    impl Decls {
        fn add<T: TS + 'static + ?Sized>(&mut self) {
            if !self.seen.insert(TypeId::of::<T>()) {
                return;
            }
            // Primitives and containers (`Vec<Movie>`) have no declaration of
            // their own, but their dependencies (`Movie`) still do.
            if T::output_path().is_some() && self.names.insert(T::ident(&self.cfg)) {
                let docs = T::docs().map(|d| format!("{}\n", d.trim_end())).unwrap_or_default();
                self.out.push(format!("{docs}export {}", T::decl(&self.cfg)));
            }
            T::visit_dependencies(self);
            // `Vec<Movie>` reports `Movie` as a generic, not a dependency.
            T::visit_generics(self);
        }
    }

    impl TypeVisitor for Decls {
        fn visit<T: TS + 'static + ?Sized>(&mut self) {
            self.add::<T>();
        }
    }
}
