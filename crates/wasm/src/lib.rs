//! wasm-bindgen layer for tandem, as a library. It exports one JS class,
//! `JsClient`, the same for every app, plus storage helpers. An app's own wasm
//! crate (a cdylib) depends on this and exports an `open` that builds one:
//!
//! ```ignore
//! #[wasm_bindgen]
//! pub async fn open(user: String) -> Result<JsClient, JsError> {
//!     let db = tandem::wasm::opfs(&format!("app-{user}")).await?;
//!     app::migrate(&db).map_err(tandem::wasm::js_err)?;
//!     let client = Client::new(Ctx::new().with(app::User(user)), db, app::api()).map_err(js_err)?;
//!     Ok(JsClient::new(client)) // `Client::new` installs sync's triggers
//! }
//! ```
//!
//! `#[wasm_bindgen]` items in a dependency are exported from the final
//! cdylib, so the app gets `JsClient` without redeclaring it. Only one
//! `#[wasm_bindgen(start)]` may exist in that binary: it's this crate's.

#![cfg(all(target_family = "wasm", target_os = "unknown"))]

mod client;

pub use client::JsClient;

use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{self, OpfsSAHPoolCfgBuilder};
use tandem_core::rusqlite::{Connection, OpenFlags};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(typescript_custom_section)]
const TS_TYPES: &str = r#"
export type ClientEvent =
  | { type: "changed"; sub: number }
  | { type: "done"; req: number }
  | { type: "error"; sub: number; message: string }
  | { type: "failed"; op: string; message: string };

export type Outcome = { ok: unknown } | { error: string };
"#;

#[wasm_bindgen(start)]
fn start() {
    console_error_panic_hook::set_once();
}

// ---- storage helpers --------------------------------------------------------

/// A persistent database in OPFS, under its own pool directory (so different
/// databases can be owned by different workers).
///
/// Only works in a dedicated Worker (sync access handles), one owner at a time.
pub async fn opfs(name: &str) -> Result<Connection, JsError> {
    let vfs = format!("tandem-{name}");
    let cfg = OpfsSAHPoolCfgBuilder::new()
        .vfs_name(&vfs)
        .directory(&format!(".tandem/{name}"))
        .build();
    sahpool::install::<WasmOsCallback>(&cfg, false)
        .await
        .map_err(js_err)?;
    Connection::open_with_flags_and_vfs(format!("/{name}.db"), OpenFlags::default(), vfs.as_str())
        .map_err(js_err)
}

/// A database that lives as long as the page. Works anywhere.
pub fn memory() -> Result<Connection, JsError> {
    Connection::open_in_memory().map_err(js_err)
}

// ---- conversions --------------------------------------------------------------

/// For anything `Display`, including `anyhow::Error` (which `JsError` can't take).
pub fn js_err(e: impl std::fmt::Display) -> JsError {
    JsError::new(&e.to_string())
}

/// `json_compatible`: maps become plain objects, so results look like the JSON.
pub fn to_js<T: Serialize + ?Sized>(v: &T) -> Result<JsValue, JsError> {
    v.serialize(&serde_wasm_bindgen::Serializer::json_compatible())
        .map_err(js_err)
}

pub fn from_js<T: DeserializeOwned>(v: JsValue) -> Result<T, JsError> {
    serde_wasm_bindgen::from_value(v).map_err(js_err)
}
