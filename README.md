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

### Query a synced table

A synced table holds every row the user may see, so it can be queried on the
client with no server round trip. Opt in per table:

```rust
let ops = Router::new()
    .bundle(engine.sync::<Media>())
    .bundle(engine.queries::<Media>()); // the local-only op "media.query"
```

The generated `Ops` then carries the table's row type (from its columns:
`Bool` is `boolean`, `Nullable<Text>` is `string | null`, `Json<T>` is `T`),
and the query is typed from it:

```ts
const movies = await store.query("media", {
  select: ["title", "kind"],             // result: { title: string; kind: number }[]
  where: { kind: { in: [0, 1] }, title: { like: "%alien%" } },
  orderBy: [{ kind: "desc" }, { title: "asc" }],
  limit: 25,
});
const live = store.live("media", { where: { kind: 0 } }); // a Sub, re-run by every pull
```

Operators: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `like`, `isNull`,
combined with `AND` / `OR` / `NOT`. The server refuses these ops: the query is
compiled (columns checked, values bound) and run only against the client's cache.

## From JS

`tandem::wasm` exports a `JsClient` class. The JS around it ships with tandem as
TypeScript (erasable syntax only, so Vite, Bun, Deno and Node run it as is). Write it
into your app from Rust, so it always matches the tandem you build against:

```rust
use tandem::ts::Adapter;
tandem::ts::write("web/src/tandem", &ops(), &[Adapter::Solid])?; // or React, or none
```

That writes `ops.gen.ts` (your ops' types), `store.ts`, `worker.ts`, their internals
(`engine.ts`, `rpc.ts`) and any adapters. The client runs in the page or in a Worker
behind the same `Store` API:

```ts
// in the page
const store = new Store<Ops>(await open("alice"), httpTransport("/rpc"));

// or in a Worker: wasm, SQLite and network off the main thread, and OPFS persistence
const store = await connect<Ops>(new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }), { user: "alice" });

const sub = store.subscribe("media.my_movies", {});
store.listen(sub, () => render(store.get(sub))); // reads stay synchronous
await store.call("media.add", { id, kind: 0, title: "Alien" });
```

```ts
// worker.ts
serve(async ({ user }: { user: string }) => {
  await init();
  return { client: await open(user, { persist: true }), transport: httpTransport("/rpc") };
});
```

With the Solid adapter: `const movies = useCollection(store, "media.my_movies", {})`.
`rpc.ts` is a small typed RPC (`expose` / `connect`) that also suits the app's own workers.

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
just ts-check
```

Open <http://localhost:5181/?user=alice> (or `?user=bob`): its client runs in a Worker
and persists in OPFS. The server also serves a no-bundler version, client in the page,
at <http://localhost:3001/example/web/wasm/?user=alice>.
