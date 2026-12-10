//! Ops over HTTP and WebSocket, from one SQLite db.
//!
//! POST /rpc         one `ClientMsg` in, one `ServerMsg` out (JSON); user from `x-user`
//! GET  /ws?user=    the same messages both ways, plus `{"type":"changed"}`
//!                   pushes when another connection wrote to this user's rows
//! GET  /*           the repo root, so the plain-JS demo needs no bundler:
//!                   http://localhost:3001/example/web/wasm/?user=alice

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::User;
use axum::Json;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::routing::{get, post};
use tandem::op::Op;
use tandem::rusqlite::Connection;
use tandem::sync::{SHARED_SCOPE, SyncEngine, SyncRequest};
use tandem::wire::{ClientMsg, ServerMsg};
use tandem::{Api, Ctx};
use tokio::sync::mpsc;
use tower_http::services::ServeDir;

struct App {
    ops: Api,
    engine: SyncEngine,
    db: Mutex<Connection>,
    /// Open WebSockets, by id.
    sockets: Mutex<HashMap<u64, Socket>>,
    next_socket: AtomicU64,
}

type Shared = Arc<App>;

struct Socket {
    user: String,
    out: mpsc::UnboundedSender<String>,
    /// The on-demand rows its client watches, from its latest sync.
    interest: HashSet<(String, String)>,
}

/// Deletes older than this are forgotten (clients further behind resync).
const TOMBSTONE_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;

pub async fn start_server(ops: Api, engine: SyncEngine, db: Connection) {
    let app: Shared = Arc::new(App {
        ops,
        engine,
        db: Mutex::new(db),
        sockets: Mutex::default(),
        next_socket: AtomicU64::new(0),
    });

    let compactor = app.clone();
    tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_secs(60 * 60));
        loop {
            every.tick().await;
            let db = compactor.db.lock().unwrap();
            match compactor.engine.compact(&db, TOMBSTONE_TTL_MS) {
                Ok(0) => {}
                Ok(n) => println!("compacted {n} old deletes"),
                Err(e) => eprintln!("compaction failed: {e}"),
            }
        }
    });

    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    let http = axum::Router::new()
        .route("/rpc", post(rpc))
        .route("/ws", get(ws))
        .fallback_service(ServeDir::new(root))
        .with_state(app);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3001")
        .await
        .unwrap();
    println!("rpc on http://localhost:3001/rpc and ws://localhost:3001/ws");
    println!("plain demo: http://localhost:3001/example/web/wasm/?user=alice");
    axum::serve(listener, http).await.unwrap();
}

impl App {
    /// Run one message for `user`, then tell the other sockets whose rows it
    /// wrote to that they should sync.
    async fn handle(&self, user: Option<&str>, msg: ClientMsg, from: Option<u64>) -> ServerMsg {
        // Stand-in for real auth: trust the caller's word. Identity never
        // comes from the message; no user, no `User`: scoped ops refuse.
        let mut cx = Ctx::new();
        if let Some(user) = user {
            cx.insert(User(user.to_string()));
        }

        // Fake network latency, so the cached-then-fresh render is visible.
        tokio::time::sleep(Duration::from_millis(400)).await;

        // A sync names the on-demand rows its client watches: remember them.
        if msg.op == SyncRequest::NAME
            && let Some(id) = from
            && let Some(s) = self.sockets.lock().unwrap().get_mut(&id)
        {
            s.interest = SyncRequest::interest_of(&msg.args).into_iter().collect();
        }

        let (reply, scopes, rows) = {
            let db = self.db.lock().unwrap();
            let before = SyncEngine::version(&db).unwrap_or(0);
            let reply = self.ops.dispatch(&cx, &db, msg);
            (
                reply,
                SyncEngine::changed_scopes(&db, before).unwrap_or_default(),
                SyncEngine::changed_rows(&db, before).unwrap_or_default(),
            )
        };
        // Media is scoped by user id, so a scope is a user; docs go by interest.
        let push = serde_json::to_string(&ServerMsg::Changed).expect("serializes");
        for (id, s) in self.sockets.lock().unwrap().iter() {
            let concerned = scopes.iter().any(|x| *x == s.user || x == SHARED_SCOPE)
                || rows.iter().any(|r| s.interest.contains(r));
            if Some(*id) != from && concerned {
                let _ = s.out.send(push.clone());
            }
        }
        reply
    }
}

async fn rpc(
    State(app): State<Shared>,
    headers: HeaderMap,
    Json(msg): Json<ClientMsg>,
) -> Json<ServerMsg> {
    let user = headers.get("x-user").and_then(|v| v.to_str().ok());
    Json(app.handle(user, msg, None).await)
}

async fn ws(
    State(app): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
    up: WebSocketUpgrade,
) -> Response {
    let user = q.get("user").cloned().unwrap_or_default();
    up.on_upgrade(move |socket| session(app, user, socket))
}

/// One socket: messages in are handled concurrently (replies carry their
/// id); replies and pushes go out through one outbox.
async fn session(app: Shared, user: String, mut socket: WebSocket) {
    let id = app.next_socket.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    app.sockets.lock().unwrap().insert(
        id,
        Socket {
            user: user.clone(),
            out: tx.clone(),
            interest: HashSet::new(),
        },
    );
    loop {
        tokio::select! {
            Some(out) = rx.recv() => {
                if socket.send(Message::Text(out.into())).await.is_err() {
                    break;
                }
            }
            msg = socket.recv() => match msg {
                Some(Ok(Message::Text(text))) => {
                    let (app, tx, user) = (app.clone(), tx.clone(), user.clone());
                    tokio::spawn(async move {
                        let reply = match serde_json::from_str::<ClientMsg>(&text) {
                            Ok(msg) => app.handle(Some(&user), msg, Some(id)).await,
                            Err(e) => ServerMsg::Error { id: 0, message: format!("bad message: {e}") },
                        };
                        let _ = tx.send(serde_json::to_string(&reply).expect("serializes"));
                    });
                }
                Some(Ok(_)) => {}
                _ => break,
            }
        }
    }
    app.sockets.lock().unwrap().remove(&id);
}
