//! Declarative migrations: declare the tables, and `migrate` makes the
//! database match them.
//!
//! The definitions a database was last migrated to live in that database, in
//! `_tandem_schema` (one JSON `Table` per row), written in the same
//! transaction as the DDL. So the record can't drift from the tables it
//! describes: a crash mid-migration rolls back both, and every database (the
//! server's, each browser's OPFS copy) carries its own.
//!
//! ```
//! use tandem_schema::rusqlite::Connection;
//! use tandem_schema::{Change, Migrate, Table, TableDef};
//!
//! struct Media;
//! impl TableDef for Media {
//!     fn table_def() -> Table {
//!         Table::new("media").column::<String>("id").primary_key("id")
//!     }
//! }
//!
//! fn migrate(db: &Connection) -> Result<(), tandem_schema::MigrateError> {
//!     let m = Migrate::new().with::<Media>().migrate(db)?;
//!     for (table, change) in &m.changes {
//!         println!("{table}: {change:?}");
//!     }
//!     Ok(())
//! }
//!
//! let db = Connection::open_in_memory()?;
//! migrate(&db)?; // media: Created
//! migrate(&db)?; // nothing: the record says it matches
//!
//! // The record is a table like any other.
//! let recorded: String = db.query_row("SELECT name FROM _tandem_schema", [], |r| r.get(0))?;
//! assert_eq!(recorded, "media");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use rusqlite::{Connection, Transaction, TransactionBehavior};

use crate::{Column, Key, Sql, Table, TableDef, Ty, quote_ident};

const RECORD: &str = "_tandem_schema";

/// The tables an app declares, in creation order. Change a declaration and
/// migrate again; each table gets the least it needs:
///
/// ```
/// use tandem_schema::rusqlite::Connection;
/// use tandem_schema::{Change, Migrate, Table};
///
/// let db = Connection::open_in_memory()?;
/// let migrate = |t: &Table| {
///     let mut m = Migrate::new();
///     m.with_table(t.clone());
///     m.migrate(&db)
/// };
///
/// let v1 = Table::new("media")
///     .column::<String>("id")
///     .column::<String>("title")
///     .primary_key("id");
/// assert_eq!(migrate(&v1)?.changes, [("media".to_string(), Change::Created)]);
/// db.execute("INSERT INTO media (id, title) VALUES ('m1', 'Alien')", [])?;
///
/// // Appended a nullable column: `ADD COLUMN`, rows untouched.
/// let v2 = v1.clone().column::<Option<String>>("note");
/// assert_eq!(
///     migrate(&v2)?.changes,
///     [("media".to_string(), Change::Added(vec!["note".into()]))]
/// );
///
/// // Dropped a column: rebuilt, the other columns' data copied over.
/// let v3 = Table::new("media")
///     .column::<String>("id")
///     .column::<Option<String>>("note")
///     .primary_key("id");
/// assert_eq!(
///     migrate(&v3)?.changes,
///     [("media".to_string(), Change::Rebuilt { dropped: vec!["title".into()] })]
/// );
/// let id: String = db.query_row("SELECT id FROM media", [], |r| r.get(0))?;
/// assert_eq!(id, "m1");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Migrate {
    tables: Vec<Table>,
}

/// What [`Migrate::migrate`] changed.
///
/// ```
/// # use tandem_schema::rusqlite::Connection;
/// # use tandem_schema::{Migrate, Table};
/// let db = Connection::open_in_memory()?;
/// let mut both = Migrate::new();
/// both.with_table(Table::new("media").column::<String>("id"));
/// both.with_table(Table::new("old_notes").column::<String>("id"));
/// both.migrate(&db)?;
///
/// // `old_notes` is no longer declared: reported, not dropped.
/// let mut one = Migrate::new();
/// one.with_table(Table::new("media").column::<String>("id"));
/// let m = one.migrate(&db)?;
/// assert!(m.is_empty());
/// assert_eq!(m.orphans, ["old_notes"]);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Migration {
    /// Tables whose `CREATE TABLE` changed, in declaration order.
    pub changes: Vec<(String, Change)>,
    /// Tables migrated before but no longer declared. Left in place, data
    /// and all: dropping one is the app's call.
    pub orphans: Vec<String>,
}

impl Migration {
    /// Nothing changed in the tables.
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

/// How one table changed. See [`Migrate`] for each in action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// Didn't exist; created.
    Created,
    /// Existed with no record (made before `Migrate`, say) and already matched.
    Adopted,
    /// These columns were appended with `ADD COLUMN`.
    Added(Vec<String>),
    /// Rebuilt (a column dropped, retyped, reordered, its NULL or default
    /// changed, or the primary key changed). `dropped` columns' data is gone.
    Rebuilt { dropped: Vec<String> },
}

/// Why a migration didn't happen. Each leaves the database as it was:
/// the tables, the record and whatever `migrate_with` ran roll back together.
///
/// ```
/// use tandem_schema::rusqlite::Connection;
/// use tandem_schema::{Column, Migrate, MigrateError, Table};
///
/// let db = Connection::open_in_memory()?;
/// let migrate = |t: Table| {
///     let mut m = Migrate::new();
///     m.with_table(t);
///     m.migrate(&db)
/// };
/// let v1 = Table::new("media").column::<String>("id");
/// migrate(v1.clone())?;
/// db.execute("INSERT INTO media (id) VALUES ('m1')", [])?;
///
/// // NOT NULL with no default: nothing to fill the existing row's `kind` with.
/// let err = migrate(v1.clone().column::<i64>("kind")).unwrap_err();
/// assert!(matches!(err, MigrateError::NeedsDefault { ref column, .. } if column == "kind"));
///
/// // With one, it's added.
/// migrate(v1.with(Column::of::<i64>("kind").default("0")))?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub enum MigrateError {
    Sql(rusqlite::Error),
    /// A stored definition didn't parse.
    Record(serde_json::Error),
    /// Two declared tables share a name.
    DuplicateTable(String),
    /// A `NOT NULL` column without a default can't be added to a table with
    /// rows: there'd be nothing to put in it. Give it a default.
    NeedsDefault {
        table: String,
        column: String,
    },
    /// The migration would leave rows referencing missing rows.
    ForeignKeys {
        table: String,
    },
    /// `migrate` runs its own transaction, and needs foreign keys off outside
    /// it, so it can't run inside one.
    InTransaction,
    /// What `migrate_with` ran after the tables failed; nothing was committed.
    After(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for MigrateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MigrateError::Sql(e) => write!(f, "migration failed: {e}"),
            MigrateError::Record(e) => write!(f, "{RECORD}: bad table definition: {e}"),
            MigrateError::DuplicateTable(t) => write!(f, "table {t:?} is declared twice"),
            MigrateError::NeedsDefault { table, column } => write!(
                f,
                "can't add NOT NULL column {table}.{column} to a table with rows: give it a default"
            ),
            MigrateError::ForeignKeys { table } => {
                write!(f, "migration would break foreign keys in {table:?}")
            }
            MigrateError::InTransaction => write!(f, "can't migrate inside a transaction"),
            MigrateError::After(e) => write!(f, "after migrating: {e}"),
        }
    }
}

impl std::error::Error for MigrateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            MigrateError::Sql(e) => Some(e),
            MigrateError::Record(e) => Some(e),
            MigrateError::After(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for MigrateError {
    fn from(e: rusqlite::Error) -> Self {
        MigrateError::Sql(e)
    }
}

impl From<serde_json::Error> for MigrateError {
    fn from(e: serde_json::Error) -> Self {
        MigrateError::Record(e)
    }
}

impl Migrate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Declare `T`'s table; tables are created in the order declared.
    pub fn with<T: TableDef>(mut self) -> Self {
        self.with_table(T::table_def());
        self
    }

    /// Declare a table from its definition, for one with no `TableDef`
    /// (built at runtime, or registered by a library).
    pub fn with_table(&mut self, table: Table) {
        self.tables.push(table);
    }

    pub fn tables(&self) -> &[Table] {
        &self.tables
    }

    /// Make `db`'s tables match these, and record them.
    ///
    /// Run it before anything that hangs off the tables: a rebuild drops a
    /// table's indexes and triggers, which sync's `api.install` recreates.
    /// Not inside a transaction: it runs its own, with foreign keys off for
    /// its length (restored after, and checked before it commits).
    pub fn migrate(&self, db: &Connection) -> Result<Migration, MigrateError> {
        self.migrate_with(db, |_| Ok::<(), rusqlite::Error>(()))
    }

    /// [`Migrate::migrate`], then `after` in the same transaction, before it
    /// commits: for what hangs off the tables (sync's triggers, which a
    /// rebuild drops). Other connections never see the tables migrated
    /// without it. If `after` fails, nothing is committed.
    ///
    /// ```
    /// # use tandem_schema::rusqlite::Connection;
    /// # use tandem_schema::{Migrate, MigrateError, Table};
    /// let db = Connection::open_in_memory()?;
    /// let mut m = Migrate::new();
    /// m.with_table(Table::new("media").column::<String>("id").column::<String>("title"));
    ///
    /// // Indexes: `IF NOT EXISTS`, since `after` runs on every migrate.
    /// m.migrate_with(&db, |tx| {
    ///     tx.execute_batch("CREATE INDEX IF NOT EXISTS media_title ON media (title)")
    /// })?;
    ///
    /// // A failing `after` rolls the whole migration back.
    /// let fresh = Connection::open_in_memory()?;
    /// let err = m.migrate_with(&fresh, |_| Err("no")).unwrap_err();
    /// assert!(matches!(err, MigrateError::After(_)));
    /// let tables: i64 = fresh.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
    /// assert_eq!(tables, 0);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn migrate_with<E>(
        &self,
        db: &Connection,
        after: impl FnOnce(&Connection) -> Result<(), E>,
    ) -> Result<Migration, MigrateError>
    where
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let mut seen = HashSet::new();
        if let Some(t) = self.tables.iter().find(|t| !seen.insert(&t.name)) {
            return Err(MigrateError::DuplicateTable(t.name.clone()));
        }
        if !db.is_autocommit() {
            return Err(MigrateError::InTransaction);
        }

        let fks: bool = db.pragma_query_value(None, "foreign_keys", |r| r.get(0))?;
        if fks {
            db.pragma_update(None, "foreign_keys", false)?;
        }
        let result = self.migrate_in(db, after);
        if fks {
            db.pragma_update(None, "foreign_keys", true)?;
        }
        result
    }

    fn migrate_in<E>(
        &self,
        db: &Connection,
        after: impl FnOnce(&Connection) -> Result<(), E>,
    ) -> Result<Migration, MigrateError>
    where
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        // IMMEDIATE: take the write lock before reading the record, so two
        // processes starting at once migrate one after the other.
        let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {RECORD} (
               name TEXT PRIMARY KEY NOT NULL,
               def TEXT NOT NULL
             ) WITHOUT ROWID;"
        ))?;
        let recorded = recorded(&tx)?;

        let mut m = Migration::default();
        for target in &self.tables {
            let from = match recorded.get(&target.name) {
                Some(t) => Some(t.clone()),
                None => introspect(&tx, &target.name)?,
            };
            let change = match from {
                None => {
                    tx.execute_batch(&Sql::create_table(target))?;
                    Some(Change::Created)
                }
                Some(from) if from.same_ddl(target) => {
                    (!recorded.contains_key(&target.name)).then_some(Change::Adopted)
                }
                Some(from) => Some(alter(&tx, &from, target)?),
            };
            if let Some(change) = change {
                m.changes.push((target.name.clone(), change));
            }
            // Always: a changed `logical` or `ts` alters no SQL, but the
            // record should still say what the app declared.
            tx.execute(
                &format!("INSERT OR REPLACE INTO {RECORD} (name, def) VALUES (?, ?)"),
                (&target.name, serde_json::to_string(target)?),
            )?;
        }

        let declared: HashSet<&str> = self.tables.iter().map(|t| t.name.as_str()).collect();
        m.orphans = recorded
            .into_keys()
            .filter(|n| !declared.contains(n.as_str()))
            .collect();

        after(&tx).map_err(|e| MigrateError::After(e.into()))?;

        if !m.is_empty() {
            let broken: Option<String> = tx
                .prepare("SELECT \"table\" FROM pragma_foreign_key_check LIMIT 1")?
                .query_map([], |r| r.get(0))?
                .next()
                .transpose()?;
            if let Some(table) = broken {
                return Err(MigrateError::ForeignKeys { table });
            }
        }
        tx.commit()?;
        Ok(m)
    }
}

/// Turn `from` into `target`, which differ.
fn alter(tx: &Connection, from: &Table, target: &Table) -> Result<Change, MigrateError> {
    let has = |c: &Column, t: &Table| t.columns.iter().any(|o| o.name == c.name);

    // A new NOT NULL column with no default: fine on an empty table (the
    // rebuild copies no rows), impossible on one with rows.
    if let Some(c) = target
        .columns
        .iter()
        .find(|c| !c.addable() && !has(c, from))
    {
        let rows: bool = tx.query_row(
            &format!("SELECT EXISTS (SELECT 1 FROM {})", quote_ident(&from.name)),
            [],
            |r| r.get(0),
        )?;
        if rows {
            return Err(MigrateError::NeedsDefault {
                table: target.name.clone(),
                column: c.name.clone(),
            });
        }
    }

    let change = if Sql::adds_only(from, target) {
        Change::Added(
            target.columns[from.columns.len()..]
                .iter()
                .map(|c| c.name.clone())
                .collect(),
        )
    } else {
        Change::Rebuilt {
            dropped: from
                .columns
                .iter()
                .filter(|c| !has(c, target))
                .map(|c| c.name.clone())
                .collect(),
        }
    };
    for stmt in Sql::migrate_table(from, target) {
        tx.execute_batch(&stmt)?;
    }
    Ok(change)
}

fn recorded(tx: &Connection) -> Result<BTreeMap<String, Table>, MigrateError> {
    let mut stmt = tx.prepare(&format!("SELECT name, def FROM {RECORD}"))?;
    let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let (name, def) = row?;
        out.insert(name, serde_json::from_str(&def)?);
    }
    Ok(out)
}

/// A table's definition as SQLite has it, for one with no record. What
/// SQLite doesn't keep (`logical`, `ts`) is left empty; `same_ddl` ignores it.
fn introspect(tx: &Connection, name: &str) -> rusqlite::Result<Option<Table>> {
    let mut stmt = tx.prepare(
        "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?) ORDER BY cid",
    )?;
    let rows = stmt
        .query_map([name], |r| {
            let col = Column {
                name: r.get(0)?,
                ty: affinity(&r.get::<_, String>(1)?),
                nullable: !r.get::<_, bool>(2)?,
                default: r.get(3)?,
                logical: Default::default(),
                ts: None,
            };
            Ok((col, r.get::<_, i64>(4)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(None); // no such table
    }

    let mut pk: Vec<_> = rows.iter().filter(|(_, k)| *k > 0).collect();
    pk.sort_by_key(|(_, k)| *k);
    let mut t = Table::new(name);
    t.pk = Key(pk.into_iter().map(|(c, _)| c.name.clone()).collect());
    t.columns = rows.into_iter().map(|(c, _)| c).collect();
    Ok(Some(t))
}

/// A declared type's storage class, by SQLite's affinity rules.
fn affinity(declared: &str) -> Ty {
    let d = declared.to_ascii_uppercase();
    if d.contains("INT") {
        Ty::INTEGER
    } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
        Ty::TEXT
    } else if d.contains("BLOB") || d.is_empty() {
        Ty::BLOB
    } else {
        Ty::REAL // REAL, FLOA, DOUB, and NUMERIC, which `Ty` has no word for
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::*;
    use crate::Json;

    fn v1() -> Table {
        Table::new("media")
            .column::<String>("id")
            .column::<i64>("kind")
            .column::<String>("title")
            .primary_key("id")
    }

    fn seeded(t: Table) -> Connection {
        let db = Connection::open_in_memory().unwrap();
        let mut s = Migrate::new();
        s.with_table(t);
        s.migrate(&db).unwrap();
        db.execute(
            "INSERT INTO media (id, kind, title) VALUES ('a', 0, 'Alien')",
            [],
        )
        .unwrap();
        db
    }

    fn migrate(
        db: &Connection,
        tables: impl IntoIterator<Item = Table>,
    ) -> Result<Migration, MigrateError> {
        let mut s = Migrate::new();
        tables.into_iter().for_each(|t| s.with_table(t));
        s.migrate(db)
    }

    fn stored(db: &Connection, name: &str) -> Table {
        let def: String = db
            .query_row(
                "SELECT def FROM _tandem_schema WHERE name = ?",
                [name],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str(&def).unwrap()
    }

    fn change(c: Change) -> Vec<(String, Change)> {
        vec![("media".into(), c)]
    }

    #[test]
    fn creates_then_does_nothing() {
        let db = Connection::open_in_memory().unwrap();
        assert_eq!(
            migrate(&db, [v1()]).unwrap().changes,
            change(Change::Created)
        );
        assert!(migrate(&db, [v1()]).unwrap().is_empty());
        assert_eq!(stored(&db, "media"), v1());
    }

    #[test]
    fn appends_addable_columns_in_place() {
        let db = seeded(v1());
        let v2 = v1()
            .column::<Option<String>>("note")
            .with(Column::of::<bool>("archived").default("0"));
        assert_eq!(
            migrate(&db, [v2.clone()]).unwrap().changes,
            change(Change::Added(vec!["note".into(), "archived".into()]))
        );
        let row: (String, Option<String>, bool) = db
            .query_row("SELECT title, note, archived FROM media", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(row, ("Alien".into(), None, false));
        assert!(stored(&db, "media").same_ddl(&v2));
    }

    #[test]
    fn rebuilds_and_reports_dropped_columns() {
        let db = seeded(v1());
        let v2 = Table::new("media")
            .column::<String>("id")
            .column::<String>("title")
            .primary_key("id");
        assert_eq!(
            migrate(&db, [v2]).unwrap().changes,
            change(Change::Rebuilt {
                dropped: vec!["kind".into()]
            })
        );
        let title: String = db
            .query_row("SELECT title FROM media", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "Alien");
    }

    #[test]
    fn refuses_a_required_column_it_cant_fill_and_changes_nothing() {
        let db = seeded(v1());
        let v2 = v1().column::<String>("owner"); // NOT NULL, no default
        match migrate(&db, [v2.clone()]) {
            Err(MigrateError::NeedsDefault { table, column }) => {
                assert_eq!((table.as_str(), column.as_str()), ("media", "owner"))
            }
            other => panic!("expected NeedsDefault, got {other:?}"),
        }
        assert_eq!(stored(&db, "media"), v1());
        assert!(db.prepare("SELECT owner FROM media").is_err());

        // On an empty table there's nothing to fill: it's rebuilt.
        db.execute("DELETE FROM media", []).unwrap();
        assert_eq!(
            migrate(&db, [v2]).unwrap().changes,
            change(Change::Rebuilt { dropped: vec![] })
        );
    }

    #[test]
    fn json_and_ts_only_changes_touch_no_sql_but_update_the_record() {
        let db = Connection::open_in_memory().unwrap();
        let t = |tags: Column| {
            Table::new("t")
                .column::<i64>("id")
                .with(tags)
                .primary_key("id")
        };
        migrate(&db, [t(Column::of::<Json<Vec<String>>>("tags"))]).unwrap();

        let now = t(Column::of::<Json>("tags"));
        assert!(migrate(&db, [now.clone()]).unwrap().is_empty());
        assert_eq!(stored(&db, "t"), now);
    }

    #[test]
    fn adopts_tables_made_before_it() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Sql::create_table(&v1())).unwrap();
        assert_eq!(
            migrate(&db, [v1()]).unwrap().changes,
            change(Change::Adopted)
        );
        assert!(migrate(&db, [v1()]).unwrap().is_empty());

        // An older shape than declared: migrated from what SQLite has.
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(&Sql::create_table(&v1())).unwrap();
        let v2 = v1().column::<Option<String>>("note");
        assert_eq!(
            migrate(&db, [v2]).unwrap().changes,
            change(Change::Added(vec!["note".into()]))
        );
    }

    #[test]
    fn order_doesnt_matter_and_undeclared_tables_are_kept() {
        let other = Table::new("other").column::<i64>("id").primary_key("id");
        let db = Connection::open_in_memory().unwrap();
        migrate(&db, [v1(), other.clone()]).unwrap();
        assert!(migrate(&db, [other, v1()]).unwrap().is_empty());

        let m = migrate(&db, [v1()]).unwrap();
        assert_eq!(m.orphans, ["other"]);
        db.execute("INSERT INTO other (id) VALUES (1)", []).unwrap();
    }

    #[test]
    fn rebuilding_a_parent_keeps_its_children() {
        let db = seeded(v1());
        db.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE plays (
               media_id TEXT NOT NULL REFERENCES media (id) ON DELETE CASCADE
             );
             INSERT INTO plays VALUES ('a');",
        )
        .unwrap();

        // Dropping `kind` rebuilds `media`. With foreign keys on during the
        // drop, the cascade would delete every play.
        let v2 = Table::new("media")
            .column::<String>("id")
            .column::<String>("title")
            .primary_key("id");
        migrate(&db, [v2]).unwrap();

        let plays: i64 = db
            .query_row("SELECT count(*) FROM plays", [], |r| r.get(0))
            .unwrap();
        assert_eq!(plays, 1);
        let fks: bool = db
            .pragma_query_value(None, "foreign_keys", |r| r.get(0))
            .unwrap();
        assert!(fks, "foreign keys are back on");
    }

    #[test]
    fn runs_after_in_its_transaction() {
        let db = Connection::open_in_memory().unwrap();
        let mut s = Migrate::new();
        s.with_table(v1());

        // A failing `after` takes the migration down with it.
        let err = s
            .migrate_with(&db, |tx| {
                tx.execute_batch("CREATE TABLE extra (x)")?;
                Err::<(), Box<dyn std::error::Error + Send + Sync>>("nope".into())
            })
            .unwrap_err();
        assert!(matches!(err, MigrateError::After(_)), "{err}");
        let tables: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type = 'table'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0, "nothing committed");

        s.migrate_with(&db, |tx| tx.execute_batch("CREATE TABLE extra (x)"))
            .unwrap();
        db.execute("INSERT INTO extra VALUES (1)", []).unwrap();
        db.execute(
            "INSERT INTO media (id, kind, title) VALUES ('a', 0, 'A')",
            [],
        )
        .unwrap();
    }

    #[test]
    fn refuses_what_it_cant_do() {
        let db = Connection::open_in_memory().unwrap();
        assert!(matches!(
            migrate(&db, [v1(), v1()]),
            Err(MigrateError::DuplicateTable(t)) if t == "media"
        ));
        db.execute_batch("BEGIN").unwrap();
        assert!(matches!(
            migrate(&db, [v1()]),
            Err(MigrateError::InTransaction)
        ));
    }
}
