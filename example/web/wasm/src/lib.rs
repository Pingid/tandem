//! The example app's wasm entry point. Everything app-specific about the
//! client lives here, as plain Rust: storage, migrations, ops, scope.
//! The `JsClient` class itself comes from `tandem::wasm`.

#![cfg(all(target_family = "wasm", target_os = "unknown"))]

use serde::Deserialize;
use tandem::wasm::{JsClient, from_js, js_err};
use tandem::{Client, Ctx};
use tandem_example::User;
use wasm_bindgen::prelude::*;

#[derive(Default, Deserialize)]
#[serde(default)]
struct Options {
    /// Keep the cache in OPFS across reloads. Needs a dedicated Worker.
    persist: bool,
}

/// Open `user`'s client.
#[wasm_bindgen]
pub async fn open(
    user: String,
    #[wasm_bindgen(unchecked_param_type = "{ persist?: boolean }")] options: JsValue,
) -> Result<JsClient, JsError> {
    let opts: Options = if options.is_undefined() {
        Options::default()
    } else {
        from_js(options)?
    };

    let db = if opts.persist {
        tandem::wasm::opfs(&format!("media-{user}")).await?
    } else {
        tandem::wasm::memory()?
    };
    // Creates or migrates the cache's tables, from the api.
    let client =
        Client::new(Ctx::new().with(User(user)), db, tandem_example::api()).map_err(js_err)?;
    Ok(JsClient::new(client))
}
