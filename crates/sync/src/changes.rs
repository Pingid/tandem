//! Change sets: the cells a replica has that another hasn't seen, and the
//! merge that applies them. Per-cell last-writer-wins: a cell takes the value
//! with the greatest `(hlc, site)`, so replicas that have seen the same
//! changes hold the same rows, in whatever order the changes arrived.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use tandem_core::sql::table_write::{by_key, insert, key_filter, update_row};
use tandem_core::sql::{Filter, Plan, RawRow, delete_keys};
use tandem_core::{Ctx, Result};

use super::clock::{self, COUNTER_BITS, MAX_DRIFT_MS, ROW, SHARED_SCOPE};
use super::engine::{Interest, Keys, SyncedTable};

/// One cell's latest value and who wrote it. For `col: "__row"`, `value` is
/// whether the row exists.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Change {
    pub table: String,
    pub pk: Vec<Json>,
    pub col: String,
    pub value: Json,
    pub hlc: i64,
    pub site: String,
    /// A row every scope shares (its scope is NULL), not the receiver's own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[cfg_attr(feature = "ts", ts(as = "Option<bool>", optional))]
    pub shared: bool,
}

/// Changes from `site`, up to its version `until`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ChangeSet {
    pub site: String,
    pub until: i64,
    pub changes: Vec<Change>,
}

/// What merging a change set did.
#[derive(Debug, Default)]
pub struct Merged {
    /// Cells that took the incoming value.
    pub applied: usize,
    /// Rows refused (another scope's, or failing `validate`), with the
    /// columns that were pushed for them.
    pub rejected: Vec<(String, Vec<Json>, Vec<String>)>,
    /// Tables written.
    pub touched: Vec<String>,
}

/// A synced table with the scope value this side syncs it for.
pub struct Scoped {
    pub(crate) table: SyncedTable,
    pub scope: String,
}

impl Scoped {
    /// The clock scope of this side's rows, or of the shared ones.
    fn clock_scope(&self, shared: bool) -> &str {
        if shared { SHARED_SCOPE } else { &self.scope }
    }
}

/// Every cell in `tables`' scopes changed after `since`, except ones that
/// came from `skip_via` (they'd only echo back). `on_demand`: include those
/// tables too (a client's push); a server's pull sends them by interest.
pub fn collect(
    db: &Connection,
    tables: &[Scoped],
    since: i64,
    skip_via: Option<&str>,
    on_demand: bool,
) -> Result<ChangeSet> {
    let site = clock::site(db)?;
    let until: i64 = clock::get(db, "ver")?.unwrap_or(0);
    let mut changes = vec![];
    for s in tables.iter().filter(|s| on_demand || !s.table.on_demand()) {
        let t = &s.table.table;
        // This scope's cells, and the shared rows' if the table has them.
        let mut stmt = db.prepare(
            "SELECT pk, col, hlc, site, scope = ?6 FROM _sync_clock
             WHERE tbl = ?1 AND scope IN (?2, ?6) AND ver > ?3 AND ver <= ?4
               AND (via IS NULL OR via IS NOT ?5)
             ORDER BY ver",
        )?;
        let cells = stmt
            .query_map(
                params![
                    t.name,
                    s.scope,
                    since,
                    until,
                    skip_via,
                    s.clock_scope(s.table.shared)
                ],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        s.table.shared && r.get::<_, bool>(4)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<(String, String, i64, String, bool)>>>()?;
        let mut rows: HashMap<(bool, String), Option<RawRow>> = HashMap::new();
        for (pk_text, col, hlc, site, shared) in cells {
            let pk: Vec<Json> = serde_json::from_str(&pk_text)?;
            let row = match rows.get(&(shared, pk_text.clone())) {
                Some(r) => r.clone(),
                None => {
                    // Same key in another scope is not this scope's row.
                    let r = by_key(db, t, &pk)?.filter(|r| holds(s, r, shared));
                    rows.insert((shared, pk_text.clone()), r.clone());
                    r
                }
            };
            let value = match (&row, col.as_str()) {
                (row, ROW) => Json::Bool(row.is_some()),
                (Some(row), col) => row.get(col).cloned().unwrap_or(Json::Null),
                // A deleted row's cells: its `__row` stamp says all there is.
                (None, _) => continue,
            };
            changes.push(Change {
                table: t.name.clone(),
                pk,
                col,
                value,
                hlc,
                site,
                shared,
            });
        }
    }
    Ok(ChangeSet {
        site,
        until,
        changes,
    })
}

/// Merge `set` into `db`, inside the caller's transaction. With `check`, as
/// the server: each changed row must be in `cx`'s scope and pass the table's
/// `validate`, or the row's changes are refused (and listed in `rejected`).
pub fn apply(
    db: &Connection,
    tables: &[Scoped],
    set: &ChangeSet,
    check: Option<&Ctx>,
) -> Result<Merged> {
    let mut merged = Merged::default();
    if set.changes.is_empty() {
        return Ok(merged);
    }
    // Check everything first: a bad batch changes nothing.
    for c in &set.changes {
        let s = scoped(tables, &c.table)?;
        if c.col != ROW && !clock::cells(&s.table.table, s.table.scope_col).any(|x| x == c.col) {
            bail!("sync: {:?} has no synced column {:?}", c.table, c.col);
        }
        if c.shared && !s.table.shared {
            bail!("sync: {:?} has no shared rows", c.table);
        }
    }
    let now = clock::now_ms(db)?;
    let newest = set.changes.iter().map(|c| c.hlc).max().unwrap_or(0);
    let ahead = (newest >> COUNTER_BITS) - now;
    if ahead > MAX_DRIFT_MS {
        bail!("sync: {} sent a clock {ahead} ms ahead of ours", set.site);
    }
    // Our next local write must sort after everything we've seen.
    db.execute(
        "UPDATE _sync_meta SET v = max(v, ?) WHERE k = 'hlc'",
        [newest],
    )?;
    let (_, ver) = clock::tick(db)?;

    // Rows, in order of first appearance. A shared row and this scope's row
    // with the same key (one deleted, the other inserted) stay apart.
    let mut order: Vec<(String, String, bool)> = vec![];
    let mut rows: HashMap<(String, String, bool), Vec<&Change>> = HashMap::new();
    for c in &set.changes {
        let k = (
            c.table.clone(),
            Json::from(c.pk.clone()).to_string(),
            c.shared,
        );
        if !rows.contains_key(&k) {
            order.push(k.clone());
        }
        rows.entry(k).or_default().push(c);
    }

    clock::quietly(db, || {
        for k in order {
            let changes = &rows[&k];
            let s = scoped(tables, &k.0)?;
            let (t, scope_col, shared) = (&s.table.table, s.table.scope_col, k.2);
            let clock_scope = s.clock_scope(shared);
            let pk = &changes[0].pk;

            // The cells where the incoming value wins.
            let mut winners: Vec<&Change> = vec![];
            for c in changes {
                let ours: Option<(i64, String)> = db
                    .query_row(
                        "SELECT hlc, site FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ? AND col = ?",
                        params![t.name, clock_scope, k.1, c.col],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                if ours.is_none_or(|o| (c.hlc, &c.site) > (o.0, &o.1)) {
                    winners.retain(|w| w.col != c.col);
                    winners.push(c);
                }
            }
            if winners.is_empty() {
                continue;
            }

            let current = by_key(db, t, pk)?;
            let alive = match winners.iter().find(|c| c.col == ROW) {
                Some(c) => c.value.as_bool().unwrap_or(false),
                None => current.is_some(),
            };
            let mut row = current.clone().unwrap_or_else(|| {
                let mut r = RawRow::new();
                if let Some(col) = scope_col {
                    let scope = if shared {
                        Json::Null
                    } else {
                        s.scope.clone().into()
                    };
                    r.insert(col.into(), scope);
                }
                for (col, v) in t.pk.0.iter().zip(pk) {
                    r.insert(col.clone(), v.clone());
                }
                r
            });
            let set_cols: RawRow = winners
                .iter()
                .filter(|c| c.col != ROW)
                .map(|c| (c.col.clone(), c.value.clone()))
                .collect();
            row.extend(set_cols.clone());

            let refuse = |merged: &mut Merged| {
                let cols = changes.iter().map(|c| c.col.clone()).collect();
                merged.rejected.push((t.name.clone(), pk.clone(), cols));
            };
            // On-demand rows: writable before and after (checked once written,
            // inside a savepoint, so a refused write is undone).
            let mut after: Option<Filter> = None;
            if let Some(cx) = check {
                // Shared rows are the server's to write.
                let refused = if shared || current.as_ref().is_some_and(|r| !holds(s, r, false)) {
                    true
                } else if let Some(writable) = s.table.writable {
                    let w = writable(cx)?;
                    let was_ok = current.is_none() || matches(db, t, pk, &w)?;
                    after = alive.then_some(w);
                    !was_ok
                } else {
                    false
                };
                if refused || (alive && (s.table.validate)(cx, &row).is_err()) {
                    refuse(&mut merged);
                    continue;
                }
            }

            db.execute_batch("SAVEPOINT merge_row")?;
            match (alive, current.is_some()) {
                (true, true) if !set_cols.is_empty() => update_row(db, t, pk, &set_cols)?,
                (true, false) => insert(db, t, &row).map_err(|e| {
                    anyhow!(
                        "sync: can't create {} {}: {e} (a new row must arrive whole)",
                        t.name,
                        k.1
                    )
                })?,
                (false, true) => delete_keys(db, t, std::slice::from_ref(pk))?,
                _ => {}
            }
            if let Some(w) = &after
                && !matches(db, t, pk, w)?
            {
                db.execute_batch("ROLLBACK TO merge_row; RELEASE merge_row")?;
                refuse(&mut merged);
                continue;
            }
            db.execute_batch("RELEASE merge_row")?;
            for c in &winners {
                db.execute(
                    "INSERT OR REPLACE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    params![
                        t.name,
                        clock_scope,
                        k.1,
                        c.col,
                        c.hlc,
                        c.site,
                        set.site,
                        ver
                    ],
                )?;
            }
            merged.applied += winners.len();
            if !merged.touched.contains(&t.name) {
                merged.touched.push(t.name.clone());
            }
        }
        Ok(())
    })?;
    Ok(merged)
}

/// After a reset pull (everything the server has): drop local rows it
/// doesn't list as alive, they were deleted while we weren't looking. Rows
/// with local changes the server hasn't acknowledged (`acked`) stay: they're
/// new here, and the next push sends them.
pub fn prune(
    db: &Connection,
    tables: &[Scoped],
    pull: &ChangeSet,
    acked: i64,
) -> Result<Vec<String>> {
    let alive: std::collections::HashSet<(String, String)> = pull
        .changes
        .iter()
        .filter(|c| c.col == ROW && c.value == Json::Bool(true))
        .map(|c| (c.table.clone(), Json::from(c.pk.clone()).to_string()))
        .collect();
    let mut touched = vec![];
    clock::quietly(db, || {
        for s in tables.iter().filter(|s| !s.table.on_demand()) {
            let t = &s.table.table;
            let scope_col = s.table.scope_col.expect("scoped table");
            let col = tandem_core::sql::quote(scope_col);
            let local: Vec<(String, bool)> = db
                .prepare(&format!(
                    "SELECT {}, {col} IS NULL FROM {} WHERE {col} = ?1 OR (?2 AND {col} IS NULL)",
                    clock::pk_json(t, ""),
                    tandem_core::sql::quote(&t.name),
                ))?
                .query_map(params![s.scope, s.table.shared], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            for (pk, shared) in local {
                if alive.contains(&(t.name.clone(), pk.clone())) {
                    continue;
                }
                let clock_scope = s.clock_scope(shared);
                let unpushed: bool = db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ?
                         AND via IS NULL AND ver > ?)",
                    params![t.name, clock_scope, pk, acked],
                    |r| r.get(0),
                )?;
                if unpushed {
                    continue;
                }
                let key: Vec<Json> = serde_json::from_str(&pk)?;
                delete_keys(db, t, std::slice::from_ref(&key))?;
                db.execute(
                    "DELETE FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ?",
                    params![t.name, clock_scope, pk],
                )?;
                if !touched.contains(&t.name) {
                    touched.push(t.name.clone());
                }
            }
        }
        Ok(())
    })?;
    Ok(touched)
}

/// Re-stamp the server's side of refused rows as fresh local writes, so the
/// next pull carries them back and the client converges on them, instead of
/// pushing the refused change forever. Refused rows the client may not see
/// (or that aren't there) come back in the returned `gone` instead: for an
/// on-demand row a tombstone would reach every client.
pub fn restamp(
    db: &Connection,
    tables: &[Scoped],
    rejected: &[(String, Vec<Json>, Vec<String>)],
    cx: &Ctx,
) -> Result<BTreeMap<String, Keys>> {
    let mut gone: BTreeMap<String, Keys> = BTreeMap::new();
    if rejected.is_empty() {
        return Ok(gone);
    }
    let (hlc, ver) = clock::tick(db)?;
    let site = clock::site(db)?;
    for (table, pk, cols) in rejected {
        let s = scoped(tables, table)?;
        let t = &s.table.table;
        // A refused shared row is re-sent as shared: every client has it.
        let (visible, shared) = match s.table.readable {
            Some(readable) => (matches(db, t, pk, &readable(cx)?)?, false),
            None => match by_key(db, t, pk)? {
                Some(r) if holds(s, &r, false) => (true, false),
                Some(r) if holds(s, &r, true) => (true, true),
                _ => (false, false),
            },
        };
        let cols: Vec<&str> = match (visible, s.table.on_demand()) {
            // Ours: re-send what we hold.
            (true, _) => cols.iter().map(String::as_str).chain([ROW]).collect(),
            (false, true) => {
                gone.entry(table.clone()).or_default().push(pk.clone());
                continue;
            }
            // Another scope's, or not there: in this scope, it's deleted.
            (false, false) => vec![ROW],
        };
        for col in cols {
            db.execute(
                "INSERT OR REPLACE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
                 VALUES (?, ?, ?, ?, ?, ?, NULL, ?)",
                params![
                    table,
                    s.clock_scope(shared),
                    Json::from(pk.clone()).to_string(),
                    col,
                    hlc,
                    site,
                    ver
                ],
            )?;
        }
    }
    Ok(gone)
}

/// What a sync sends for on-demand tables.
#[derive(Default)]
pub struct Wanted {
    pub changes: Vec<Change>,
    pub fetched: BTreeMap<String, Keys>,
    pub gone: BTreeMap<String, Keys>,
}

/// Server: the cells of the rows a client asked for. `fetch` keys whole (its
/// own cells too: it may have none of them); `watch` keys only past `since`,
/// minus `skip_via`'s. A row `cx` may not read, or that isn't there at all,
/// is `gone`.
pub fn collect_interest(
    db: &Connection,
    tables: &[Scoped],
    interest: &BTreeMap<String, Interest>,
    since: i64,
    until: i64,
    skip_via: Option<&str>,
    cx: &Ctx,
) -> Result<Wanted> {
    let mut out = Wanted::default();
    for (table, i) in interest {
        let s = scoped(tables, table)?;
        anyhow::ensure!(s.table.on_demand(), "sync: {table:?} isn't on demand");
        let t = &s.table.table;
        let readable = (s.table.readable.expect("on-demand table"))(cx)?;
        let keys = i
            .fetch
            .iter()
            .map(|k| (k, true))
            .chain(i.watch.iter().map(|k| (k, false)));
        for (pk, fetch) in keys {
            anyhow::ensure!(
                pk.len() == t.pk.0.len(),
                "sync: bad key {} for {table:?}",
                Json::from(pk.clone())
            );
            if fetch {
                out.fetched
                    .entry(table.clone())
                    .or_default()
                    .push(pk.clone());
            }
            let row = by_key(db, t, pk)?;
            if row.is_some() && !matches(db, t, pk, &readable)? {
                out.gone.entry(table.clone()).or_default().push(pk.clone());
                continue;
            }
            let pk_text = Json::from(pk.clone()).to_string();
            let (from, via) = if fetch { (0, None) } else { (since, skip_via) };
            let mut stmt = db.prepare(
                "SELECT col, hlc, site FROM _sync_clock
                 WHERE tbl = ?1 AND scope = '' AND pk = ?2 AND ver > ?3 AND ver <= ?4
                   AND (via IS NULL OR via IS NOT ?5)",
            )?;
            let cells = stmt
                .query_map(params![table, pk_text, from, until, via], |r| {
                    Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<(String, i64, String)>>>()?;
            if fetch && cells.is_empty() && row.is_none() {
                // Nothing here, nor ever was (or long forgotten).
                out.gone.entry(table.clone()).or_default().push(pk.clone());
                continue;
            }
            for (col, hlc, site) in cells {
                let value = match (&row, col.as_str()) {
                    (row, ROW) => Json::Bool(row.is_some()),
                    (Some(row), col) => row.get(col).cloned().unwrap_or(Json::Null),
                    (None, _) => continue,
                };
                out.changes.push(Change {
                    table: table.clone(),
                    pk: pk.clone(),
                    col,
                    value,
                    hlc,
                    site,
                    shared: false,
                });
            }
        }
    }
    Ok(out)
}

/// A row is this side's own (`shared: false`: its scope is ours), or a shared
/// one (its scope is NULL, in a table that has shared rows). On-demand tables
/// have no scope: their rows are always "own".
fn holds(s: &Scoped, row: &RawRow, shared: bool) -> bool {
    match (s.table.scope_col, shared) {
        (None, shared) => !shared,
        (Some(col), false) => row.get(col).and_then(Json::as_str) == Some(&s.scope),
        (Some(col), true) => s.table.shared && row.get(col).is_none_or(Json::is_null),
    }
}

/// Whether the row at `pk` exists and matches `f`.
fn matches(db: &Connection, t: &tandem_schema::Table, pk: &[Json], f: &Filter) -> Result<bool> {
    Ok(!Plan::all(t.clone(), key_filter(t, pk).and(f.clone()))
        .run(db)?
        .is_empty())
}

fn scoped<'a>(tables: &'a [Scoped], name: &str) -> Result<&'a Scoped> {
    tables
        .iter()
        .find(|s| s.table.table.name == name)
        .ok_or_else(|| anyhow!("sync: unknown table {name:?}"))
}
