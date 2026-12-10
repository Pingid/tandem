//! TypeScript for an app (feature `ts`): its ops' types, generated from its
//! `Api`, and the JS client that drives the wasm `JsClient`, shipped with
//! this crate so the two always match. Write them into the app's source tree:
//!
//! ```ignore
//! tandem::ts::write("web/src/tandem", &api(), &[Adapter::Solid])?;
//! ```
//!
//! | file | |
//! |---|---|
//! | `api.gen.ts` | the app's `Api` map and every arg/row/output type |
//! | `client.ts` | `open` (the client: in a Worker, shared by tabs when possible), `local` (in this thread) |
//! | `query.ts` | types for table queries (`store.query` / `store.live`) |
//! | `worker.ts` | `serve`: the worker's side of `connect` |
//! | `host.ts`, `rpc.ts`, `channel.ts` | what those are built on; `rpc.ts` also suits the app's own workers |
//! | `solid.ts`, `react.ts` | optional [`Adapter`]s |
//!
//! The sources are TypeScript with only erasable syntax, so bundlers, Bun,
//! Deno and Node's type stripping all run them as they are.

/// Optional framework bindings, each one file that imports its framework.
#[cfg(feature = "ts")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Adapter {
    /// `solid.ts`: `useLive`, live rows as a signal.
    Solid,
    /// `react.ts`: `useLive`, live rows as state.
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

/// The client's own files: everything but `api.gen.ts` and the adapters.
#[cfg(feature = "ts")]
pub const CLIENT: &[(&str, &str)] = &[
    ("rpc.ts", include_str!("../ts/rpc.ts")),
    ("channel.ts", include_str!("../ts/channel.ts")),
    ("host.ts", include_str!("../ts/host.ts")),
    ("query.ts", include_str!("../ts/query.ts")),
    ("client.ts", include_str!("../ts/client.ts")),
    ("worker.ts", include_str!("../ts/worker.ts")),
];

/// Every file [`write`] writes, as (file name, contents).
#[cfg(feature = "ts")]
pub fn files(api: &crate::Api, adapters: &[Adapter]) -> Vec<(&'static str, String)> {
    let mut out = vec![("api.gen.ts", api.ts())];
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
    api: &crate::Api,
    adapters: &[Adapter],
) -> std::io::Result<()> {
    let dir = dir.as_ref();
    std::fs::create_dir_all(dir)?;
    for (name, contents) in files(api, adapters) {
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
pub use imp::TsOps;

/// `T`'s name without its path or generics: `app::tables::Media` → `Media`.
/// What a view's row type is called in TS.
#[cfg(feature = "ts")]
pub(crate) fn short_name<T: ?Sized>() -> &'static str {
    let full = std::any::type_name::<T>();
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base)
}

#[cfg(feature = "ts")]
mod imp {
    use std::any::TypeId;
    use std::collections::{BTreeMap, HashSet};

    use tandem_schema::{Column, Table, Ty};
    use ts_rs::{Config, TS, TypeVisitor};

    const HEADER: &str = "// Generated from the app's `api()` by tandem. Do not edit by hand.\n";

    /// The app's op types, as parts register them ([`crate::Api::ts_types`]).
    #[derive(Default)]
    pub struct TsOps {
        decls: Decls,
        views: Vec<String>,
        calls: Vec<String>,
        /// Synced tables with a query or write op, by name.
        tables: BTreeMap<String, TableTs>,
        /// Each client-side table's row type name, by table name.
        rows: BTreeMap<String, String>,
        /// The api has [`crate::sql`]: `db.sql` in JS.
        pub(crate) sql: bool,
    }

    impl TsOps {
        /// A table with a query op (`queries`).
        pub fn table_query(&mut self, table: &Table, scope: Option<&str>) {
            let t = self.table(table, scope);
            assert!(!t.query, "table {:?} queryable twice", table.name);
            t.query = true;
        }

        /// An on-demand table (`on_demand`): `get` by key.
        pub fn table_get(&mut self, table: &Table) {
            self.table(table, None).get = true;
        }

        /// A table with a write op (`writes`).
        pub fn table_write(&mut self, table: &Table, scope: Option<&str>) {
            let t = self.table(table, scope);
            assert!(!t.write, "table {:?} writable twice", table.name);
            t.write = true;
        }

        fn table(&mut self, table: &Table, scope: Option<&str>) -> &mut TableTs {
            let row = match self.rows.get(&table.name) {
                Some(name) => name.clone(),
                None => self.row(table, |_| false),
            };
            // An insert may leave out what gets filled in: by the database
            // (nullable, defaulted) or by the client (the scope).
            let insert = self.row(table, |c| {
                c.nullable || c.default.is_some() || Some(c.name.as_str()) == scope
            });
            let key = table
                .pk
                .0
                .iter()
                .map(|k| format!("{k:?}"))
                .collect::<Vec<_>>();
            self.tables
                .entry(table.name.clone())
                .or_insert_with(|| TableTs {
                    row,
                    insert,
                    key: if key.is_empty() {
                        "never".into()
                    } else {
                        key.join(" | ")
                    },
                    query: false,
                    write: false,
                    get: false,
                })
        }

        /// A registered table's row type, built from its columns and
        /// declared as `name` (its Rust type's name, which apps import).
        /// Views and `tables` refer to it, so no row needs a `TS` derive,
        /// and every type for one table agrees.
        pub fn table_row(&mut self, name: &str, table: &Table) {
            if self.rows.contains_key(&table.name) {
                return;
            }
            let row = self.row(table, |_| false);
            self.decls
                .declare(name, format!("export type {name} = {row};"));
            self.rows.insert(table.name.clone(), name.to_string());
        }

        /// A view over `table`, which must be registered (`Api::register_table`).
        pub fn view<A: TS + 'static>(&mut self, name: &str, table: &Table) {
            self.decls.add::<A>();
            let row = &self.rows[&table.name];
            let args = A::name(&self.decls.cfg);
            self.views
                .push(format!("    {name:?}: {{ args: {args}; row: {row} }};"));
        }

        /// `table`'s row as a TS object type, `{ "id": string; ... }`, with
        /// the columns `optional` picks marked `?`.
        fn row(&mut self, table: &Table, optional: impl Fn(&Column) -> bool) -> String {
            let fields: Vec<String> = table
                .columns
                .iter()
                .map(|c| {
                    let q = if optional(c) { "?" } else { "" };
                    format!("{:?}{q}: {}", c.name, column_ts(c))
                })
                .collect();
            let row = format!("{{ {} }}", fields.join("; "));
            // Json columns' types refer to `JsonValue`: make sure it's declared.
            if row.contains("JsonValue") {
                self.decls.add::<serde_json::Value>();
            }
            row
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
            // signature, so `Api` satisfies the store's `Record<string, ...>` bound.
            let tables: Vec<String> = self
                .tables
                .iter()
                .map(|(name, t)| {
                    format!(
                        "    {name:?}: {{\n      row: {};\n      insert: {};\n      key: {};\n      query: {};\n      write: {};\n      get: {};\n    }};",
                        t.row, t.insert, t.key, t.query, t.write, t.get
                    )
                })
                .collect();
            format!(
                "{HEADER}\n{}\nexport type Api = {{\n  views: {{\n{}\n  }};\n  calls: {{\n{}\n  }};\n  tables: {{\n{}\n  }};\n  sql: {};\n}};\n",
                {
                    let mut decls: Vec<_> = self.decls.out.iter().collect();
                    decls.sort();
                    decls
                        .iter()
                        .map(|(_, d)| format!("{d}\n"))
                        .collect::<String>()
                },
                self.views.join("\n"),
                self.calls.join("\n"),
                tables.join("\n"),
                self.sql,
            )
        }
    }

    struct TableTs {
        row: String,
        /// The row, with columns the database can fill (nullable, defaulted) optional.
        insert: String,
        /// The primary key columns, as a union of names.
        key: String,
        query: bool,
        write: bool,
        /// On demand: `db.<table>.get(key)`.
        get: bool,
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
        /// Declarations by name. Sorted when rendered: visiting order can
        /// differ between builds (which of two same-named types comes first),
        /// and the generated file must not.
        out: Vec<(String, String)>,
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
        /// Declare `ident` as `decl`, once. Declaring it again the same way
        /// (two views over one table) is fine; differently is a bug.
        fn declare(&mut self, ident: &str, decl: String) {
            if self.names.insert(ident.to_string()) {
                self.out.push((ident.to_string(), decl));
            } else if let Some((_, have)) = self.out.iter().find(|(n, _)| n == ident) {
                assert!(
                    *have == decl,
                    "two different TS types named {ident:?}:\n{have}\n{decl}"
                );
            }
        }

        fn add<T: TS + 'static + ?Sized>(&mut self) {
            if !self.seen.insert(TypeId::of::<T>()) {
                return;
            }
            // Primitives and containers (`Vec<Movie>`) have no declaration of
            // their own, but their dependencies (`Movie`) still do.
            // `ident` only for named types: ts-rs panics on it for the rest.
            let ident = T::output_path().map(|_| T::ident(&self.cfg));
            if let Some(ident) = ident.filter(|i| self.names.insert(i.clone())) {
                let docs = T::docs()
                    .map(|d| format!("{}\n", d.trim_end()))
                    .unwrap_or_default();
                self.out
                    .push((ident, format!("{docs}export {}", T::decl(&self.cfg))));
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

#[cfg(all(test, feature = "ts"))]
mod tests {
    use super::short_name;

    mod rows {
        pub struct Media;
        pub struct Page<T>(T);
    }

    #[test]
    fn short_names_drop_path_and_generics() {
        assert_eq!(short_name::<rows::Media>(), "Media");
        assert_eq!(short_name::<rows::Page<rows::Media>>(), "Page");
        assert_eq!(short_name::<String>(), "String");
    }
}
