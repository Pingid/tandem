//! Change sets: the cells a replica has that another hasn't seen, and the
//! merge that applies them. Per-cell last-writer-wins: a cell takes the value
//! with the greatest `(hlc, site)`, so replicas that have seen the same
//! changes hold the same rows, in whatever order the changes arrived.

use std::collections::HashMap;

use anyhow::{anyhow, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::sql::{RawRow, delete_keys};
use crate::table_write::{by_key, insert, update_row};
use crate::{Ctx, Result};

use super::clock::{self, COUNTER_BITS, MAX_DRIFT_MS, ROW};
use super::engine::SyncedTable;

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

/// Every cell in `tables`' scopes changed after `since`, except ones that
/// came from `skip_via` (they'd only echo back).
pub fn collect(
    db: &Connection,
    tables: &[Scoped],
    since: i64,
    skip_via: Option<&str>,
) -> Result<ChangeSet> {
    let site = clock::site(db)?;
    let until: i64 = clock::get(db, "ver")?.unwrap_or(0);
    let mut changes = vec![];
    for s in tables {
        let t = &s.table.table;
        let mut stmt = db.prepare(
            "SELECT pk, col, hlc, site FROM _sync_clock
             WHERE tbl = ?1 AND scope = ?2 AND ver > ?3 AND ver <= ?4 AND (via IS NULL OR via IS NOT ?5)
             ORDER BY ver",
        )?;
        let cells = stmt
            .query_map(params![t.name, s.scope, since, until, skip_via], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get(2)?,
                    r.get(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<(String, String, i64, String)>>>()?;
        let mut rows: HashMap<String, Option<RawRow>> = HashMap::new();
        for (pk_text, col, hlc, site) in cells {
            let pk: Vec<Json> = serde_json::from_str(&pk_text)?;
            let row = match rows.get(&pk_text) {
                Some(r) => r.clone(),
                None => {
                    // Same key in another scope is not this scope's row.
                    let r = by_key(db, t, &pk)?.filter(|r| {
                        r.get(s.table.scope_col).and_then(Json::as_str) == Some(&s.scope)
                    });
                    rows.insert(pk_text.clone(), r.clone());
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

    // Rows, in order of first appearance.
    let mut order: Vec<(String, String)> = vec![];
    let mut rows: HashMap<(String, String), Vec<&Change>> = HashMap::new();
    for c in &set.changes {
        let k = (c.table.clone(), Json::from(c.pk.clone()).to_string());
        if !rows.contains_key(&k) {
            order.push(k.clone());
        }
        rows.entry(k).or_default().push(c);
    }

    clock::quietly(db, || {
        for k in order {
            let changes = &rows[&k];
            let s = scoped(tables, &k.0)?;
            let (t, scope_col) = (&s.table.table, s.table.scope_col);
            let pk = &changes[0].pk;

            // The cells where the incoming value wins.
            let mut winners: Vec<&Change> = vec![];
            for c in changes {
                let ours: Option<(i64, String)> = db
                    .query_row(
                        "SELECT hlc, site FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ? AND col = ?",
                        params![t.name, s.scope, k.1, c.col],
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
                r.insert(scope_col.into(), s.scope.clone().into());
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

            if let Some(cx) = check {
                let theirs = current
                    .as_ref()
                    .is_some_and(|r| r.get(scope_col).and_then(Json::as_str) != Some(&s.scope));
                let refused = if theirs {
                    Some(anyhow!("not in your scope"))
                } else if alive {
                    (s.table.validate)(cx, &row).err()
                } else {
                    None
                };
                if refused.is_some() {
                    let cols = changes.iter().map(|c| c.col.clone()).collect();
                    merged.rejected.push((t.name.clone(), pk.clone(), cols));
                    continue;
                }
            }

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
            for c in &winners {
                db.execute(
                    "INSERT OR REPLACE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    params![t.name, s.scope, k.1, c.col, c.hlc, c.site, set.site, ver],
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
        for s in tables {
            let t = &s.table.table;
            let local: Vec<String> = db
                .prepare(&format!(
                    "SELECT {} FROM {} WHERE {} = ?",
                    clock::pk_json(t, ""),
                    crate::sql::quote(&t.name),
                    crate::sql::quote(s.table.scope_col)
                ))?
                .query_map([&s.scope], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for pk in local {
                if alive.contains(&(t.name.clone(), pk.clone())) {
                    continue;
                }
                let unpushed: bool = db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ?
                         AND via IS NULL AND ver > ?)",
                    params![t.name, s.scope, pk, acked],
                    |r| r.get(0),
                )?;
                if unpushed {
                    continue;
                }
                let key: Vec<Json> = serde_json::from_str(&pk)?;
                delete_keys(db, t, std::slice::from_ref(&key))?;
                db.execute(
                    "DELETE FROM _sync_clock WHERE tbl = ? AND scope = ? AND pk = ?",
                    params![t.name, s.scope, pk],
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
/// pushing the refused change forever.
pub fn restamp(
    db: &Connection,
    tables: &[Scoped],
    rejected: &[(String, Vec<Json>, Vec<String>)],
) -> Result<()> {
    if rejected.is_empty() {
        return Ok(());
    }
    let (hlc, ver) = clock::tick(db)?;
    let site = clock::site(db)?;
    for (table, pk, cols) in rejected {
        let s = scoped(tables, table)?;
        let current = by_key(db, &s.table.table, pk)?
            .filter(|r| r.get(s.table.scope_col).and_then(Json::as_str) == Some(&s.scope));
        // Not ours (or not there): the client should drop it. Ours: re-send what we hold.
        let cols: Vec<&str> = match &current {
            None => vec![ROW],
            Some(_) => cols.iter().map(String::as_str).chain([ROW]).collect(),
        };
        for col in cols {
            db.execute(
                "INSERT OR REPLACE INTO _sync_clock (tbl, scope, pk, col, hlc, site, via, ver)
                 VALUES (?, ?, ?, ?, ?, ?, NULL, ?)",
                params![
                    table,
                    s.scope,
                    Json::from(pk.clone()).to_string(),
                    col,
                    hlc,
                    site,
                    ver
                ],
            )?;
        }
    }
    Ok(())
}

fn scoped<'a>(tables: &'a [Scoped], name: &str) -> Result<&'a Scoped> {
    tables
        .iter()
        .find(|s| s.table.table.name == name)
        .ok_or_else(|| anyhow!("sync: unknown table {name:?}"))
}
