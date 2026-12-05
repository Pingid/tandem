//! TypeScript for an app (feature `ts`): its ops' types, generated from its
//! `Router`, and the JS client that drives the wasm `JsClient`, shipped with
//! this crate so the two always match. Write them into the app's source tree:
//!
//! ```ignore
//! tandem::ts::write("web/src/tandem", &ops(), &[Adapter::Solid])?;
//! ```
//!
//! | file | |
//! |---|---|
//! | `ops.gen.ts` | the app's `Ops` map and every arg/row/output type |
//! | `store.ts` | `Store` (client in this thread) and `connect` (client in a Worker) |
//! | `query.ts` | types for table queries (`store.query` / `store.live`) |
//! | `worker.ts` | `serve`: the worker's side of `connect` |
//! | `engine.ts`, `rpc.ts` | what those are built on; `rpc.ts` also suits the app's own workers |
//! | `solid.ts`, `react.ts` | optional [`Adapter`]s |
//!
//! The sources are TypeScript with only erasable syntax, so bundlers, Bun,
//! Deno and Node's type stripping all run them as they are.

/// Optional framework bindings, each one file that imports its framework.
#[cfg(feature = "ts")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Adapter {
    /// `solid.ts`: `useCollection`, a subscription as a signal.
    Solid,
    /// `react.ts`: `useCollection`, a subscription as state.
    React,
}

#[cfg(feature = "ts")]
impl Adapter {
    fn file(self) -> (&'static str, &'static str) {
        match self {
            Adapter::Solid => ("solid.ts", include_str!("../ts/solid.ts")),
            Adapter::React => ("react.ts", include_str!("../ts/react.ts")),
        }
    }
}

/// The client's own files: everything but `ops.gen.ts` and the adapters.
#[cfg(feature = "ts")]
pub const CLIENT: &[(&str, &str)] = &[
    ("rpc.ts", include_str!("../ts/rpc.ts")),
    ("engine.ts", include_str!("../ts/engine.ts")),
    ("query.ts", include_str!("../ts/query.ts")),
    ("store.ts", include_str!("../ts/store.ts")),
    ("worker.ts", include_str!("../ts/worker.ts")),
];

/// Every file [`write`] writes, as (file name, contents).
#[cfg(feature = "ts")]
pub fn files(router: &crate::Router, adapters: &[Adapter]) -> Vec<(&'static str, String)> {
    let mut out = vec![("ops.gen.ts", router.ts())];
    out.extend(CLIENT.iter().map(|&(name, src)| (name, src.to_string())));
    out.extend(
        adapters
            .iter()
            .map(|a| a.file())
            .map(|(name, src)| (name, src.to_string())),
    );
    out
}

/// Writes [`files`] into `dir` (created if missing). Identical files are left
/// alone: rewriting one would make a dev server reload for nothing.
#[cfg(feature = "ts")]
pub fn write(
    dir: impl AsRef<std::path::Path>,
    router: &crate::Router,
    adapters: &[Adapter],
) -> std::io::Result<()> {
    let dir = dir.as_ref();
    std::fs::create_dir_all(dir)?;
    for (name, contents) in files(router, adapters) {
        let path = dir.join(name);
        if std::fs::read_to_string(&path).ok().as_deref() != Some(contents.as_str()) {
            std::fs::write(path, contents)?;
        }
    }
    Ok(())
}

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
    use std::collections::{BTreeMap, HashSet};

    use tandem_schema::{Table, TableDef, Ty};
    use ts_rs::{Config, TS, TypeVisitor};

    const HEADER: &str = "// Generated from the app's `ops()` by tandem. Do not edit by hand.\n";

    #[derive(Default)]
    pub(crate) struct TsOps {
        decls: Decls,
        collections: Vec<String>,
        calls: Vec<String>,
        sync: BTreeMap<String, Table>,
        /// Queryable tables: name -> row type.
        tables: BTreeMap<String, String>,
    }

    impl TsOps {
        pub fn sync<T: TableDef + 'static>(&mut self) {
            let table = T::table_def();
            assert!(
                self.sync.insert((&table.name).into(), table).is_none(),
                "Duplicate tables"
            )
        }

        /// A table with a query op: its row type, from its columns.
        pub fn table_query(&mut self, table: &Table) {
            let fields: Vec<String> = table
                .columns
                .iter()
                .map(|c| format!("{:?}: {}", c.name, column_ts(c)))
                .collect();
            let row = format!("{{ {} }}", fields.join("; "));
            // Json columns' types refer to `JsonValue`: make sure it's declared.
            if row.contains("JsonValue") {
                self.decls.add::<serde_json::Value>();
            }
            assert!(
                self.tables.insert(table.name.clone(), row).is_none(),
                "table {:?} queryable twice",
                table.name
            );
        }

        pub fn collection<A: TS + 'static, R: TS + 'static>(&mut self, name: &str) {
            self.decls.add::<A>();
            self.decls.add::<R>();
            let cfg = &self.decls.cfg;
            self.collections.push(format!(
                "    {name:?}: {{ args: {}; row: {} }};",
                A::name(cfg),
                R::name(cfg)
            ));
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
            let tables: Vec<String> = self
                .tables
                .iter()
                .map(|(name, row)| format!("    {name:?}: {{ row: {row} }};"))
                .collect();
            format!(
                "{HEADER}\n{}\nexport type Ops = {{\n  collections: {{\n{}\n  }};\n  calls: {{\n{}\n  }};\n  tables: {{\n{}\n  }};\n}};\n",
                self.decls
                    .out
                    .iter()
                    .map(|d| format!("{d}\n"))
                    .collect::<String>(),
                self.collections.join("\n"),
                self.calls.join("\n"),
                tables.join("\n"),
            )
        }
    }

    /// A column's TS type: from its marker when the schema recorded one, else
    /// from how it's stored (and read: see `sql::to_json`).
    fn column_ts(c: &tandem_schema::Column) -> String {
        if let Some(ts) = &c.ts {
            return ts.clone();
        }
        let base = match (c.logical, c.ty) {
            (tandem_schema::Logical::Bool, _) => "boolean",
            (tandem_schema::Logical::Json, _) => "JsonValue",
            (_, Ty::Integer(_) | Ty::Real(_)) => "number",
            (_, Ty::Text(_)) => "string",
            (_, Ty::Blob(_)) => "Array<number>",
        };
        if c.nullable {
            format!("{base} | null")
        } else {
            base.into()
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
                let docs = T::docs()
                    .map(|d| format!("{}\n", d.trim_end()))
                    .unwrap_or_default();
                self.out
                    .push(format!("{docs}export {}", T::decl(&self.cfg)));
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
