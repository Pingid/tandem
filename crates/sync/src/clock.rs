//! Per-cell clocks, kept by triggers. Every write to a synced table, from any
//! code path (tandem ops, `store.insert`, raw SQL), stamps each changed column
//! with a hybrid logical clock (HLC) and a version. SyncRequest reads the stamps;
//! merging compares them.
//!
//! Everything here is plain SQL: the HLC is computed in the trigger from
//! `_sync_meta`, so any connection (another process, the sqlite3 CLI) records
//! its writes the same way.
//!
//! - `_sync_meta(k, v)`: `site` (this replica's id), `hlc` (the last one
//!   issued or seen), `ver` (local write counter), and, on a client, the
//!   server it syncs with and how far each side has got.
//! - `_sync_clock(tbl, scope, pk, col, hlc, site, via, ver)`: who last wrote
//!   each cell and when. `col` is a column name, or `__row` for the row's
//!   existence (inserted / deleted). `via` is the peer the value came from
//!   (`NULL` if written here), so it isn't sent back there. `ver` orders
//!   changes for "since" queries.

use rusqlite::{Connection, OptionalExtension, params};
use tandem_schema::Table;

use tandem_core::Result;
use tandem_core::sql::quote;

/// The pseudo-column for a row's existence.
pub const ROW: &str = "__row";

/// HLCs pack `wall_ms << COUNTER_BITS | counter`, as in sqlite_sync: one
/// integer, ordered by `<`, exact as a JS number until ~2248.
pub const COUNTER_BITS: u32 = 10;

/// Remote clocks further ahead than this are refused: one peer with a broken
/// clock would otherwise drag every other one forward for good.
pub const MAX_DRIFT_MS: i64 = 5 * 60 * 1000;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS _sync_meta (k TEXT PRIMARY KEY NOT NULL, v) WITHOUT ROWID;
INSERT OR IGNORE INTO _sync_meta VALUES ('site', lower(hex(randomblob(16)))), ('hlc', 0), ('ver', 0);
CREATE TABLE IF NOT EXISTS _sync_clock (
  tbl   TEXT    NOT NULL,
  scope TEXT    NOT NULL,
  pk    TEXT    NOT NULL,
  col   TEXT    NOT NULL,
  hlc   INTEGER NOT NULL,
  site  TEXT    NOT NULL,
  via   TEXT,
  ver   INTEGER NOT NULL,
  PRIMARY KEY (tbl, scope, pk, col)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _sync_clock_ver ON _sync_clock (ver);
";

/// Wall clock in ms, from SQLite. `clock_ms` in `_sync_meta` overrides it (tests).
pub const NOW_MS: &str = "coalesce((SELECT v FROM _sync_meta WHERE k = 'clock_ms'), \
     CAST(unixepoch('subsec') * 1000 AS INTEGER))";

/// Issue the next HLC: never `<=` one issued or seen before.
fn tick_sql() -> String {
    format!(
        "UPDATE _sync_meta SET v = max(v + 1, {NOW_MS} << {COUNTER_BITS}) WHERE k = 'hlc';
         UPDATE _sync_meta SET v = v + 1 WHERE k = 'ver';"
    )
}

const HLC: &str = "(SELECT v FROM _sync_meta WHERE k = 'hlc')";
const SITE: &str = "(SELECT v FROM _sync_meta WHERE k = 'site')";
const VER: &str = "(SELECT v FROM _sync_meta WHERE k = 'ver')";
/// Triggers stay out of the way while a sync writes the merged result.
const NOT_APPLYING: &str = "NOT EXISTS (SELECT 1 FROM _sync_meta WHERE k = 'applying')";

/// What on-demand tables' rows a client wants: every key a live `get` holds
/// (`refs`), whether it has been fetched whole yet, and when the last handle
/// let go (it's evicted a while after). Client side only: created by
/// [`install_interest`], an `on_install_client` hook.
const INTEREST: &str = "
CREATE TABLE IF NOT EXISTS _sync_interest (
  tbl      TEXT    NOT NULL,
  pk       TEXT    NOT NULL,
  refs     INTEGER NOT NULL DEFAULT 0,
  fetched  INTEGER NOT NULL DEFAULT 0,
  released INTEGER,
  PRIMARY KEY (tbl, pk)
) WITHOUT ROWID;
";

/// The tables and triggers for one synced table, and stamps for rows that
/// predate them, on either side. Idempotent. `scope`: the scope column;
/// `None` for an on-demand table, whose rows all sit in the scope `''`.
pub fn install(db: &Connection, t: &Table, scope: Option<&str>) -> Result<()> {
    drop_old_engine(db)?;
    db.execute_batch(SCHEMA)?;
    if let Some(scope) = scope {
        anyhow::ensure!(
            t.col(scope).is_some(),
            "sync: {:?} has no scope column {scope:?}",
            t.name
        );
    }
    anyhow::ensure!(!t.pk.0.is_empty(), "sync: {:?} needs a primary key", t.name);
    db.execute_batch(&triggers(t, scope))?;
    backfill(db, t, scope)
}

/// A client's record of the on-demand rows it wants. Idempotent.
pub fn install_interest(db: &Connection) -> Result<()> {
    Ok(db.execute_batch(INTEREST)?)
}

/// The pull-only engine this replaced kept `_sync_clock(epoch, v)`,
/// `_sync_rows`, `_sync_cursor` and `_dead_*` tables, and triggers under the
/// names used here. Its metadata is no use now: drop it (the rows stay, and
/// `backfill` stamps them).
fn drop_old_engine(db: &Connection) -> Result<()> {
    let old: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('_sync_clock') WHERE name = 'epoch')",
        [],
        |r| r.get(0),
    )?;
    if !old {
        return Ok(());
    }
    let names: Vec<(String, String)> = db
        .prepare(
            "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'trigger')
               AND (name LIKE '!_sync!_%' ESCAPE '!' OR name LIKE '!_dead!_%' ESCAPE '!')",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (kind, name) in names {
        db.execute_batch(&format!(
            "DROP {} IF EXISTS {};",
            kind.to_uppercase(),
            quote(&name)
        ))?;
    }
    Ok(())
}

/// The columns that sync as cells: all but the key and the scope.
pub fn cells<'t>(t: &'t Table, scope: Option<&str>) -> impl Iterator<Item = &'t str> {
    t.columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(move |c| Some(*c) != scope && !t.pk.0.iter().any(|k| k == c))
}

/// The clock scope of rows every scope shares: those with a NULL scope, in a
/// table whose scope column is nullable. What [`crate::SyncEngine::changed_scopes`]
/// names when one changed: tell everyone.
pub const SHARED_SCOPE: &str = "*";

/// A row's clock scope, in SQL: its scope column ([`SHARED_SCOPE`] if NULL),
/// or `''` (on-demand).
fn scope_sql(scope: Option<&str>, prefix: &str) -> String {
    match scope {
        Some(col) => format!("coalesce({prefix}{}, {})", quote(col), lit(SHARED_SCOPE)),
        None => "''".into(),
    }
}

/// `json_array(<p>"a", <p>"b")`: a row's key as one text value, the same text
/// `serde_json` writes for the key's values.
pub fn pk_json(t: &Table, prefix: &str) -> String {
    let cols: Vec<_> =
        t.pk.0
            .iter()
            .map(|c| format!("{prefix}{}", quote(c)))
            .collect();
    format!("json_array({})", cols.join(", "))
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn triggers(t: &Table, scope: Option<&str>) -> String {
    let name = &t.name;
    let table = quote(name);
    let tbl = lit(name);
    let trigger = |event: &str| quote(&format!("_sync_{name}_{event}"));
    let stamp = |row: &str, col: &str, when: &str| {
        format!(
            "INSERT OR REPLACE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
             SELECT {tbl}, {}, {}, {}, {HLC}, {SITE}, NULL, {VER}{when};",
            scope_sql(scope, &format!("{row}.")),
            pk_json(t, &format!("{row}.")),
            lit(col)
        )
    };
    let tick = tick_sql();
    let all_cells: String = cells(t, scope).map(|c| stamp("NEW", c, "")).collect();
    let changed_cells: String = cells(t, scope)
        .map(|c| {
            stamp(
                "NEW",
                c,
                &format!(" WHERE NEW.{0} IS NOT OLD.{0}", quote(c)),
            )
        })
        .collect();
    let any_changed = cells(t, scope)
        .map(|c| format!("NEW.{0} IS NOT OLD.{0}", quote(c)))
        .collect::<Vec<_>>()
        .join(" OR ");
    let any_changed = if any_changed.is_empty() {
        "0".into()
    } else {
        any_changed
    };
    let key_moved =
        t.pk.0
            .iter()
            .map(String::as_str)
            .chain(scope)
            .map(|c| format!("NEW.{0} IS NOT OLD.{0}", quote(c)))
            .collect::<Vec<_>>()
            .join(" OR ");
    let (ins, upd, del, key) = (
        trigger("ins"),
        trigger("upd"),
        trigger("del"),
        trigger("key"),
    );
    let row_new = stamp("NEW", ROW, "");
    let row_old = stamp("OLD", ROW, "");

    // Replaced on every install, so a table that gained a column stamps it too.
    format!(
        "DROP TRIGGER IF EXISTS {key}; DROP TRIGGER IF EXISTS {ins};
         DROP TRIGGER IF EXISTS {upd}; DROP TRIGGER IF EXISTS {del};
         CREATE TRIGGER {key} BEFORE UPDATE ON {table} WHEN {key_moved} BEGIN
             SELECT RAISE(ABORT, 'sync: a synced row''s key and scope can''t change; delete and insert instead');
         END;
         CREATE TRIGGER {ins} AFTER INSERT ON {table} WHEN {NOT_APPLYING} BEGIN
             {tick} {row_new} {all_cells}
         END;
         CREATE TRIGGER {upd} AFTER UPDATE ON {table} WHEN {NOT_APPLYING} AND ({any_changed}) BEGIN
             {tick} {changed_cells}
         END;
         CREATE TRIGGER {del} AFTER DELETE ON {table} WHEN {NOT_APPLYING} BEGIN
             {tick} {row_old}
         END;"
    )
}

/// Stamp rows written before the triggers existed (or while they were off),
/// as local writes. Rows that already have a stamp are left alone.
fn backfill(db: &Connection, t: &Table, scope: Option<&str>) -> Result<()> {
    let missing: i64 = db.query_row(
        &format!(
            "SELECT count(*) FROM {} WHERE NOT EXISTS (SELECT 1 FROM _sync_clock
                 WHERE tbl = ? AND pk = {} AND col = '{ROW}')",
            quote(&t.name),
            pk_json(t, &format!("{}.", quote(&t.name)))
        ),
        [&t.name],
        |r| r.get(0),
    )?;
    if missing == 0 {
        return Ok(());
    }
    db.execute_batch(&tick_sql())?;
    for col in std::iter::once(ROW).chain(cells(t, scope)) {
        db.execute(
            &format!(
                "INSERT OR IGNORE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
                 SELECT ?1, {}, {}, ?2, {HLC}, {SITE}, NULL, {VER} FROM {}",
                scope_sql(scope, ""),
                pk_json(t, ""),
                quote(&t.name)
            ),
            params![t.name, col],
        )?;
    }
    Ok(())
}

/// See `SyncEngine::compact`. Records the highest version forgotten as
/// `compacted`: the server resets clients that haven't pulled past it.
pub fn compact(db: &Connection, tables: &[Table], max_age_ms: i64) -> Result<usize> {
    if get::<String>(db, "site")?.is_none() {
        return Ok(0);
    }
    let horizon = (now_ms(db)? - max_age_ms) << COUNTER_BITS;
    // A client keeps its own deletes until the server has them.
    let acked: i64 = match get::<String>(db, "server")? {
        Some(_) => get(db, "acked")?.unwrap_or(0),
        None => i64::MAX,
    };
    let mut forgotten = 0;
    for t in tables {
        let dead = format!(
            "SELECT scope, pk, ver FROM _sync_clock c
             WHERE tbl = ?1 AND col = '{ROW}' AND hlc < ?2 AND (via IS NOT NULL OR ver <= ?3)
               AND NOT EXISTS (SELECT 1 FROM {} WHERE {} = c.pk)",
            quote(&t.name),
            pk_json(t, "")
        );
        let rows: Vec<(String, String, i64)> = db
            .prepare(&dead)?
            .query_map(params![t.name, horizon, acked], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for (scope, pk, ver) in rows {
            db.execute(
                "DELETE FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ?",
                params![t.name, scope, pk],
            )?;
            db.execute(
                "INSERT INTO _sync_meta (k, v) VALUES ('compacted', ?1)
                 ON CONFLICT (k) DO UPDATE SET v = max(v, ?1)",
                [ver],
            )?;
            forgotten += 1;
        }
    }
    Ok(forgotten)
}

// ---- meta ----------------------------------------------------------------------

pub fn get<T: rusqlite::types::FromSql>(db: &Connection, k: &str) -> Result<Option<T>> {
    Ok(db
        .query_row("SELECT v FROM _sync_meta WHERE k = ?", [k], |r| r.get(0))
        .optional()?)
}

pub fn set(db: &Connection, k: &str, v: impl rusqlite::ToSql) -> Result<()> {
    db.execute(
        "INSERT OR REPLACE INTO _sync_meta (k, v) VALUES (?, ?)",
        params![k, v],
    )?;
    Ok(())
}

pub fn site(db: &Connection) -> Result<String> {
    get(db, "site")?.ok_or_else(|| anyhow::anyhow!("sync: not installed on this database"))
}

pub fn now_ms(db: &Connection) -> Result<i64> {
    Ok(db.query_row(&format!("SELECT {NOW_MS}"), [], |r| r.get(0))?)
}

/// A fresh HLC and version for writes made by the engine itself.
pub fn tick(db: &Connection) -> Result<(i64, i64)> {
    db.execute_batch(&tick_sql())?;
    Ok((get(db, "hlc")?.unwrap_or(0), get(db, "ver")?.unwrap_or(0)))
}

/// Run `f` with the triggers off: for writes that aren't local edits (merging
/// a sync, or a view's fetch landing in the cache). No-op wrapper on a
/// database without sync. Call inside a transaction: the flag must never be
/// committed.
pub fn quietly<T>(db: &Connection, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let synced: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = '_sync_meta')",
        [],
        |r| r.get(0),
    )?;
    if !synced {
        return f();
    }
    db.execute(
        "INSERT OR REPLACE INTO _sync_meta (k, v) VALUES ('applying', 1)",
        [],
    )?;
    let out = f();
    db.execute("DELETE FROM _sync_meta WHERE k = 'applying'", [])?;
    out
}
