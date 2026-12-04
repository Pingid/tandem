# tandem

A SQLite server-client framework: define ops once, run them on either side.

Ops live in a crate both sides compile. The server dispatches them;
the client runs them against its local SQLite cache or sends them, and keeps
subscriptions current. Sync, and whatever comes next, are optional bundles on top.

> Early and changing. Proper docs will come later.

## Define ops

```rust
use tandem::op::{Collection, Op, collection, mutation, query};
use tandem::{Ctx, Filter, Result, Router};

/// The app's identity. tandem doesn't require one; ops that need it ask.
pub struct User(pub String);

#[derive(Serialize, Deserialize)]
pub struct MyMovies {}

impl Op for MyMovies {
    const NAME: &'static str = "media.my_movies";
    type Output = Vec<Media>;
}

impl Collection for MyMovies {
    type Row = Media; // a `TableDef`

    fn filter(&self, cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?; // missing → the request is refused
        Ok(Filter::new("user_id = ? AND kind = 0", [id.clone()]))
    }
}

pub fn ops() -> Router {
    Router::new()
        .bundle(query::<Movies>())
        .bundle(mutation::<AddMedia>())
        .bundle(collection::<MyMovies>())
}
```

## Serve them

```rust
let ops = ops();
ops.install(&db)?; // setup for bundles such as sync

// per request, after auth:
let cx = Ctx::new().with(User(user_id));
let reply = ops.dispatch(&cx, &db, msg); // ClientMsg in, ServerMsg out
```

## Use them from a client

The client is sans-IO: you move messages; it never does network calls itself.

```rust
let mut client = Client::new(Ctx::new().with(User("alice".into())), local_db, ops());

let movies = client.subscribe(&MyMovies {})?; // cached rows right away
client.get(&movies);                          // &[Media]

while let Some(msg) = client.poll_outgoing() { /* send it */ }
client.receive(reply)?;                       // when a reply arrives
while let Some(ev) = client.poll_event() { /* Changed(sub), Done(req), ... */ }
```

## Sync a table

```rust
use tandem::sync::{SyncEngine, SyncTable};

impl SyncTable for Media {
    fn scope(cx: &Ctx) -> Result<Filter> {
        let User(id) = cx.require()?;
        Ok(Filter::new("user_id = ?", [id.clone()]))
    }
}

let engine = SyncEngine::new();
let ops = Router::new().bundle(engine.sync::<Media>());
// Clients pull changes with `sync.pull`, which also runs after every mutation.
```

## From JS

`tandem::wasm` exports a `JsClient` class; `Store` (`crates/ops/js/store.js`) wraps it
with a transport and listeners, typed by the generated `Ops`. Write both from Rust
so the JS always matches the tandem version you build against:

```rust
std::fs::write("ts/ops.gen.ts", ops().ts())?;
std::fs::write("ts/store.js", tandem::ts::STORE_JS)?;
```

```ts
const store = new Store<Ops>(await open("alice", {}), httpTransport("/rpc"));
const sub = store.subscribe("media.my_movies", {});
store.listen(sub, () => render(store.get(sub)));
await store.call("media.add", { id, kind: 0, title: "Alien" });
```

## Crates

| Crate | |
|---|---|
| `tandem-db` (`tandem`) | re-exports the crates below |
| `tandem-ops` | ops, `Router`, `Client`, `Ctx` |
| `tandem-schema` | table definitions |
| `tandem-sync` | `SyncEngine` (feature `sync`, on by default) |
| `tandem-wasm` | the JS-facing client (feature `wasm`) |

## Run the example

Needs Rust, [just](https://just.systems/), [wasm-pack](https://rustwasm.github.io/wasm-pack/),
[zig](https://ziglang.org/) (compiles SQLite for wasm; see `.cargo/config.toml`) and [bun](https://bun.sh/).

```sh
just example   # builds the wasm client, then server on :3001 + demo on :5181
just test
```

Open <http://localhost:5181/?user=alice> (or `?user=bob`). The server also serves
a no-bundler version at <http://localhost:3001/example/web/wasm/?user=alice>.
