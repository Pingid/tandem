//! Ops over HTTP, from one SQLite db.
//!
//! POST /rpc   one `ClientMsg` in, one `ServerMsg` out (JSON)
//! GET  /*     the repo root, so the plain-JS demo needs no bundler:
//!             http://localhost:3001/example/web/wasm/?user=alice

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::User;
use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use tandem::rusqlite::Connection;
use tandem::wire::{ClientMsg, ServerMsg};
use tandem::{Ctx, Router};
use tower_http::services::ServeDir;

struct App {
    ops: Router,
    db: Connection,
}

type Shared = Arc<Mutex<App>>;

pub async fn start_server(router: Router, db: Connection) {
    let app: Shared = Arc::new(Mutex::new(App { ops: router, db }));

    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    let http = axum::Router::new()
        .route("/rpc", post(rpc))
        .fallback_service(ServeDir::new(root))
        .with_state(app);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3001")
        .await
        .unwrap();
    println!("rpc on http://localhost:3001/rpc");
    println!("plain demo: http://localhost:3001/example/web/wasm/?user=alice");
    axum::serve(listener, http).await.unwrap();
}

async fn rpc(
    State(app): State<Shared>,
    headers: HeaderMap,
    Json(msg): Json<ClientMsg>,
) -> Json<ServerMsg> {
    // Stand-in for real auth: trust a header. Identity never comes from the
    // message. No header, no `User`: scoped ops refuse the request.
    let mut cx = Ctx::new();
    if let Some(user) = headers.get("x-user").and_then(|v| v.to_str().ok()) {
        cx.insert(User(user.to_string()));
    }

    // Fake network latency, so the cached-then-fresh render is visible.
    tokio::time::sleep(Duration::from_millis(400)).await;

    let app = app.lock().unwrap();
    Json(app.ops.dispatch(&cx, &app.db, msg))
}
