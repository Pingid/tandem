//! The sans-IO client for JS. Rust owns the state (cache, subscriptions,
//! in-flight requests); JS owns the transport and the listeners (`tandem_ops::ts`: `engine.ts`, `store.ts`).
//!
//! Ids are plain JS numbers. Transport messages are JSON strings, so JS can
//! send them as-is; rows and results are plain JS objects.
//!
//! The same class for every app: ops are type-erased behind the `Router`, so
//! nothing here depends on the app. The app constructs it with `JsClient::new`
//! from its own exported `open` function.

use serde_json::json;
use tandem_ops::{Client, Event};
use wasm_bindgen::prelude::*;

use crate::{from_js, js_err, to_js};

#[wasm_bindgen]
pub struct JsClient {
    inner: Client,
}

/// Rust-only: not exported, so JS can only get a `JsClient` from the app's `open`.
impl JsClient {
    pub fn new(inner: Client) -> Self {
        Self { inner }
    }

    pub fn client(&mut self) -> &mut Client {
        &mut self.inner
    }
}

#[wasm_bindgen]
impl JsClient {
    // ---- app -> client --------------------------------------------------------

    /// Returns a subscription id. `get` works immediately; a fetch is queued.
    pub fn subscribe(&mut self, op: &str, args: JsValue) -> Result<f64, JsError> {
        let sub = self
            .inner
            .subscribe_raw(op, from_js(args)?)
            .map_err(js_err)?;
        Ok(sub as f64)
    }

    /// Like `subscribe`, but local only: rows arrive from other replies (sync).
    pub fn watch(&mut self, op: &str, args: JsValue) -> Result<f64, JsError> {
        let sub = self.inner.watch_raw(op, from_js(args)?).map_err(js_err)?;
        Ok(sub as f64)
    }

    pub fn unsubscribe(&mut self, sub: f64) {
        self.inner.unsubscribe_raw(sub as u64);
    }

    /// The subscription's rows. A new JS array per call: cache it on the JS side.
    #[wasm_bindgen(unchecked_return_type = "Record<string, unknown>[]")]
    pub fn get(&self, sub: f64) -> Result<JsValue, JsError> {
        to_js(self.inner.get_raw(sub as u64))
    }

    /// Queues a call or mutation; returns its request id. Finishes with a `done` event.
    pub fn call(&mut self, op: &str, args: JsValue) -> Result<f64, JsError> {
        let req = self.inner.call_raw(op, from_js(args)?).map_err(js_err)?;
        Ok(req as f64)
    }

    /// The outcome of a finished request, once; `undefined` otherwise.
    #[wasm_bindgen(unchecked_return_type = "Outcome | undefined")]
    pub fn take(&mut self, req: f64) -> Result<JsValue, JsError> {
        match self.inner.take_raw(req as u64) {
            None => Ok(JsValue::UNDEFINED),
            Some(Ok(ok)) => to_js(&json!({ "ok": ok })),
            Some(Err(error)) => to_js(&json!({ "error": error })),
        }
    }

    /// Run a registered query against the local cache, synchronously.
    #[wasm_bindgen(js_name = queryLocal)]
    pub fn query_local(&self, op: &str, args: JsValue) -> Result<JsValue, JsError> {
        to_js(
            &self
                .inner
                .query_local_raw(op, from_js(args)?)
                .map_err(js_err)?,
        )
    }

    /// Re-request every subscription and pull synced tables (reconnect, focus, ...).
    #[wasm_bindgen(js_name = refetchAll)]
    pub fn refetch_all(&mut self) -> Result<(), JsError> {
        self.inner.refetch_all().map_err(js_err)
    }

    // ---- transport <-> client -------------------------------------------------

    /// Next message to send, as JSON, or `undefined`.
    #[wasm_bindgen(js_name = pollOutgoing)]
    pub fn poll_outgoing(&mut self) -> Result<Option<String>, JsError> {
        self.inner
            .poll_outgoing()
            .map(|m| serde_json::to_string(&m))
            .transpose()
            .map_err(js_err)
    }

    /// A reply from the server, as JSON.
    pub fn receive(&mut self, msg: &str) -> Result<(), JsError> {
        let msg = serde_json::from_str(msg).map_err(js_err)?;
        self.inner.receive(msg).map_err(js_err)
    }

    // ---- client -> UI -----------------------------------------------------------

    #[wasm_bindgen(js_name = pollEvent, unchecked_return_type = "ClientEvent | undefined")]
    pub fn poll_event(&mut self) -> Result<JsValue, JsError> {
        let Some(event) = self.inner.poll_event() else {
            return Ok(JsValue::UNDEFINED);
        };
        to_js(&match event {
            Event::Changed(sub) => json!({ "type": "changed", "sub": sub }),
            Event::Done(req) => json!({ "type": "done", "req": req }),
            Event::Error { sub, message } => {
                json!({ "type": "error", "sub": sub, "message": message })
            }
            Event::Failed { op, message } => {
                json!({ "type": "failed", "op": op, "message": message })
            }
        })
    }
}
