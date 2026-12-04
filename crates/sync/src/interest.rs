//! The client's side of on-demand tables: which rows it wants (`_sync_interest`),
//! and holding only those.
//!
//! - A live `get` handle *retains* its key; closing it *releases* it. A key
//!   the client hasn't fetched yet goes in the next sync's `fetch` (the whole
//!   row); keys it holds go in `watch` (changes since its cursor).
//! - A released row stays, still watched, for [`GRACE_MS`]: reopening it
//!   soon costs nothing. After that a sync evicts it: the row and its clocks,
//!   unless it has local changes the server hasn't acknowledged yet.
//! - Rows the client writes through `"<table>.write"` are watched too (as if
//!   just released), so they stay current until evicted.

use std::collections::BTreeMap;

use rusqlite::{Connection, params};
use serde_json::Value as Json;

use tandem_core::Result;
use tandem_core::sql::delete_keys;

use super::changes::Scoped;
use super::clock;
use super::engine::{Interest, Keys};

/// How long a released row stays cached (and watched) before eviction.
pub const GRACE_MS: i64 = 60_000;

/// A `get` handle opened on `pk` (JSON text). True if the row must be
/// fetched (it wasn't held already): the caller should sync soon.
pub fn retain(db: &Connection, table: &str, pk: &str) -> Result<bool> {
    db.execute(
        "INSERT INTO _sync_interest (tbl, pk, refs) VALUES (?1, ?2, 1)
         ON CONFLICT (tbl, pk) DO UPDATE SET refs = refs + 1, released = NULL",
        params![table, pk],
    )?;
    let fetched: bool = db.query_row(
        "SELECT fetched FROM _sync_interest WHERE tbl = ? AND pk = ?",
        params![table, pk],
        |r| r.get(0),
    )?;
    Ok(!fetched)
}

/// A `get` handle on `pk` closed. The last one starts the grace period.
pub fn release(db: &Connection, table: &str, pk: &str) -> Result<()> {
    db.execute(
        &format!(
            "UPDATE _sync_interest SET refs = max(refs - 1, 0),
                 released = CASE WHEN refs <= 1 THEN {} ELSE released END
             WHERE tbl = ? AND pk = ?",
            clock::NOW_MS
        ),
        params![table, pk],
    )?;
    Ok(())
}

/// The client wrote `pk`: keep it current until it's evicted like a released row.
pub fn touch(db: &Connection, table: &str, pk: &str) -> Result<()> {
    db.execute(
        &format!(
            "INSERT INTO _sync_interest (tbl, pk, fetched, released) VALUES (?1, ?2, 1, {0})
             ON CONFLICT (tbl, pk) DO UPDATE SET
                 fetched = 1, released = CASE WHEN refs = 0 THEN {0} ELSE NULL END",
            clock::NOW_MS
        ),
        params![table, pk],
    )?;
    Ok(())
}

/// What the next sync asks for, per on-demand table.
pub fn wanted(db: &Connection, tables: &[Scoped]) -> Result<BTreeMap<String, Interest>> {
    let mut out = BTreeMap::new();
    for s in tables.iter().filter(|s| s.table.on_demand()) {
        let t = &s.table.table.name;
        let mut stmt = db.prepare(
            "SELECT pk, fetched FROM _sync_interest WHERE tbl = ? AND (refs > 0 OR fetched)",
        )?;
        let mut i = Interest::default();
        for row in stmt.query_map([t], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))? {
            let (pk, fetched) = row?;
            let pk: Vec<Json> = serde_json::from_str(&pk)?;
            if fetched {
                i.watch.push(pk)
            } else {
                i.fetch.push(pk)
            }
        }
        if !i.fetch.is_empty() || !i.watch.is_empty() {
            out.insert(t.clone(), i);
        }
    }
    Ok(out)
}

/// After a sync reply: mark `fetched` rows held, drop `gone` ones, evict
/// rows released longer than [`GRACE_MS`] ago. Rows with changes past
/// `acked` stay (the server hasn't got them). Returns the tables written.
pub fn settle(
    db: &Connection,
    tables: &[Scoped],
    fetched: &BTreeMap<String, Keys>,
    gone: &BTreeMap<String, Keys>,
    acked: i64,
) -> Result<Vec<String>> {
    let mut touched = vec![];
    for (table, keys) in fetched {
        for pk in keys {
            db.execute(
                "UPDATE _sync_interest SET fetched = 1 WHERE tbl = ? AND pk = ?",
                params![table, Json::from(pk.clone()).to_string()],
            )?;
        }
    }
    clock::quietly(db, || {
        for s in tables.iter().filter(|s| s.table.on_demand()) {
            let t = &s.table.table;
            let mut drop: Vec<String> = gone
                .get(&t.name)
                .into_iter()
                .flatten()
                .map(|pk| Json::from(pk.clone()).to_string())
                .collect();
            let stale: Vec<String> = db
                .prepare(&format!(
                    "SELECT pk FROM _sync_interest WHERE tbl = ? AND refs = 0 AND released <= {} - ?",
                    clock::NOW_MS
                ))?
                .query_map(params![t.name, GRACE_MS], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            drop.extend(stale.iter().cloned());
            for pk in drop {
                let unpushed: bool = db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM _sync_clock WHERE tbl = ? AND scope = '' AND pk = ?
                         AND via IS NULL AND ver > ?)",
                    params![t.name, pk, acked],
                    |r| r.get(0),
                )?;
                if unpushed {
                    continue;
                }
                let key: Vec<Json> = serde_json::from_str(&pk)?;
                delete_keys(db, t, std::slice::from_ref(&key))?;
                db.execute(
                    "DELETE FROM _sync_clock WHERE tbl = ? AND scope = '' AND pk = ?",
                    params![t.name, pk],
                )?;
                if stale.contains(&pk) {
                    db.execute(
                        "DELETE FROM _sync_interest WHERE tbl = ? AND pk = ?",
                        params![t.name, pk],
                    )?;
                } else {
                    // Gone, but a handle may still be open: it shows nothing,
                    // and the key isn't asked for again until it's reopened.
                    db.execute(
                        "UPDATE _sync_interest SET fetched = 1 WHERE tbl = ? AND pk = ?",
                        params![t.name, pk],
                    )?;
                }
                if !touched.contains(&t.name) {
                    touched.push(t.name.clone());
                }
            }
        }
        Ok(())
    })?;
    Ok(touched)
}
