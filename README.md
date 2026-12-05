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

Local-first: every client holds its rows in its own SQLite and writes them
directly; the server holds everyone's. Triggers record each changed column with a
hybrid logical clock, whatever made the write (a tandem op, `db.media.update`, raw
SQL), and sync swaps the changed cells both ways in one round trip, merging per
column: last writer wins. Concurrent edits to different columns both survive;
a delete beats concurrent edits; every replica ends up with the same rows.

```rust
use tandem::op::{SyncEngine, SyncTable};

impl SyncTable for Media {
    const SCOPE: &'static str = "user_id"; // each row belongs to one user

    fn scope(cx: &Ctx) -> Result<String> {
        let User(id) = cx.require()?;      // from auth, on the server
        Ok(id.clone())
    }

    // Optional: runs on the client for table writes, and on the server for every
    // pushed row. A refused row is answered with the server's version.
    fn validate(_: &Ctx, row: &RawRow) -> Result<()> { Ok(()) }
}

let engine = SyncEngine::new();
let ops = Router::new().bundle(engine.sync::<Media>()); // the op "sync"
ops.install(&db)?; // on the server's db and each client's (`Client::new` does it)
```

A client syncs after each table write, on `refetch_all` (after mutations, on
reconnect), when the network comes back, every 30 s, and when the server says
`changed`. Unsynced changes are just clock rows past the server's cursor, so they
survive a reload (OPFS).

**Pushes.** Over a WebSocket (`webSocketTransport` in JS), the server can tell a
user's other connections to sync now. Around each request:

```rust
let before = SyncEngine::version(&db)?;
let reply = ops.dispatch(&cx, &db, msg);
for scope in SyncEngine::changed_scopes(&db, before)? {
    // send `ServerMsg::Changed` to that scope's other sockets
}
```

**Compaction.** Deleted rows leave clocks behind. `engine.compact(&db, max_age_ms)`
forgets those older than `max_age_ms` (run it now and then on the server, say
daily with 30 days). A client that hasn't synced since then gets a full resync on
its next sync and drops the rows deleted meanwhile, keeping its own unsynced
changes.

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
const movies = await db.media.query({
  select: ["title", "kind"],             // result: { title: string; kind: number }[]
  where: { kind: { in: [0, 1] }, title: { like: "%alien%" } },
  orderBy: [{ kind: "desc" }, { title: "asc" }],
  limit: 25,
});
const live = db.media.live({ where: { kind: 0 } }); // re-run on every change: live.rows
```

Operators: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `like`, `isNull`,
combined with `AND` / `OR` / `NOT`. The server refuses these ops: the query is
compiled (columns checked, values bound) and run only against the client's cache.

### Sync on demand

For rows clients fetch one at a time (shared documents, say) rather than a whole
scope: a client holds only the rows it asks for, kept current while it watches them,
with permissions checked per row.

```rust
impl OnDemandTable for Doc {
    fn readable(cx: &Ctx) -> Result<Filter> {       // which rows `cx` may read
        let User(me) = cx.require()?;
        Ok(Filter::new("owner = ? OR shared = 1", [me.clone()]))
    }
    // fn writable(cx) -> Result<Filter>: before and after a write (default: readable)
}
Router::new().bundle(engine.on_demand::<Doc>()).bundle(engine.writes::<Doc>())
```

```ts
const doc = db.docs.get({ id });        // Live: the cached row at once, the server's after a sync
await db.docs.update({ id }, { title }); // local first, as with synced tables
doc.close();                             // evicted a minute later (unless unsynced)
```

Each sync carries the client's interest: ids it hasn't got yet (`fetch`, sent whole)
and ids it holds (`watch`, changes since its cursor). Rows it may not read come back
as `gone`. To push changes to the right sockets, a server remembers each one's
`Sync::interest_of(args)` and checks it against `SyncEngine::changed_rows(db, before)`.
Queries over an on-demand table see only the rows the client holds.

### Write to a synced table

Any write to the client's SQLite syncs. From JS, typed writes come with:

```rust
let ops = Router::new()
    .bundle(engine.sync::<Media>())
    .bundle(engine.writes::<Media>()); // the local op "media.write"
```

```ts
await db.media.insert({ id, kind: 0, title: "Alien" }); // user_id: filled in
await db.media.upsert({ id, title: "Aliens" });          // existing row: key + changes
await db.media.update({ kind: 0 }, { title: "?" });      // where, set (not the key or scope)
await db.media.delete({ id });
```

They run on the client's SQLite: every query and collection on the table updates
at once, and a sync follows. They touch only the client's scope, and run
`validate`, so a bad write fails before anything is sent.

## From JS

`tandem::wasm` exports a `JsClient` class. The JS around it ships with tandem as
TypeScript (erasable syntax only, so Vite, Bun, Deno and Node run it as is). Write it
into your app from Rust, so it always matches the tandem you build against:

```rust
use tandem::ts::Adapter;
tandem::ts::write("web/src/tandem", &ops(), &[Adapter::Solid])?; // or React, or none
```

That writes `ops.gen.ts` (your ops' types), `store.ts`, `worker.ts`, their internals
(`engine.ts`, `rpc.ts`, `channel.ts`) and any adapters. Then:

```ts
const db = await open<Ops>({
  name: `media-${user}`, // one database (and one worker) per name
  worker: () => new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
  params: { user },
});

const movies = db.media.live({ where: { kind: 0 } }); // a synced table, kept current
movies.listen(() => render(movies.rows));            // rows: synchronous, stable until a change
movies.close();

await db.media.update({ id }, { title: "Alien³" });  // local, synced in the background
await db.call("media.add", { id, kind: 0, title: "Alien" }); // an op on the server
db.sync();                                           // now, not in the background
await db.status();                                   // { unsynced, synced }
```

```ts
// worker.ts
serve(async ({ user }: { user: string }) => {
  await init();
  return { client: await open(user, { persist: true }), transport: webSocketTransport(`/ws?user=${user}`) };
});
```

The client runs in a Worker: wasm, SQLite and network off the main thread, OPFS
persistence. Only one context can own an OPFS database, so where the browser
allows, `open` shares one worker between all the app's tabs: they elect a leader
(Web Locks) that runs it, and every tab talks to it over a BroadcastChannel.
Writes in one tab show in the others at once; when the leader closes, another tab
takes over and live queries carry on. `local(client, transport)` runs the client in
this thread instead (tests, Deno).

- `db.<table>` for each synced table: `query` / `live` with `engine.queries`,
  `insert` / `upsert` / `update` / `delete` with `engine.writes`.
- `db.collection(op, args)`: a server-side query whose rows are cached and kept
  current, for tables you don't sync.
- `db.call(op, args)`: any op on the server; `{ local: true }` runs a query op on
  the client's SQLite.

Live handles suit React as they are (`useSyncExternalStore(h.subscribe, h.getSnapshot)`);
the adapters wrap them: `const movies = useLive(() => db.media.live(q))`.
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
shared by all the user's tabs, persists in OPFS, and talks to the server over a
WebSocket. Open a second tab to watch writes cross between them. The server also serves a no-bundler version, client in the page,
at <http://localhost:3001/example/web/wasm/?user=alice>.
