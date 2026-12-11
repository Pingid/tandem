# tandem

A SQLite server-client framework: define ops once, run them on either side.

Your tables and ops live in one Rust crate that the server and the (wasm) client
both compile. The server dispatches ops; the client runs them against its own
SQLite or sends them, and keeps live queries current. Sync is an optional part
on top.

> Early and changing. Proper docs will come later.

## A synced table, end to end

**1. Declare the table** (Rust, shared crate):

```rust
use tandem::schema::{Col, Table, TableDef};
use tandem::sync::SyncTable;
use tandem::{Ctx, Result};

pub struct User(pub String); // your identity type; tandem doesn't need one

pub struct Media;

// Typed columns: they define the table, and build filters and queries.
impl Media {
    pub const ID: Col<Media, String> = Col::new("id");
    pub const USER_ID: Col<Media, String> = Col::new("user_id");
    pub const KIND: Col<Media, i64> = Col::new("kind");
    pub const TITLE: Col<Media, String> = Col::new("title");
}

impl TableDef for Media {
    fn table_def() -> Table {
        Table::new("media")
            .with(Media::ID)
            .with(Media::USER_ID)
            .with(Media::KIND)
            .with(Media::TITLE)
            .primary_key(Media::ID)
    }
}

impl SyncTable for Media {
    const SCOPE: &'static str = Media::USER_ID.name; // each row belongs to one user

    fn scope(cx: &Ctx) -> Result<String> {
        let User(id) = cx.require()?; // missing → the request is refused
        Ok(id.clone())
    }
}
```

**2. Register its ops:**

```rust
use tandem::Api;
use tandem::sync::{SyncEngine, queries, sync, writes};

pub fn api() -> Api {
    let engine = SyncEngine::new();
    Api::new()
        .add(sync::<Media>(&engine))    // "sync": push + pull
        .add(queries::<Media>(&engine)) // "media.query": typed reads, client-only
        .add(writes::<Media>(&engine))  // "media.write": typed writes, client-only
}
```

**3. Serve them:**

```rust
let api = api();
api.install(&db)?; // creates or migrates its tables (`media`), then sync's clocks and triggers

// per request, after auth:
let cx = Ctx::new().with(User(user_id));
let reply = api.dispatch(&cx, &db, msg); // ClientMsg in, ServerMsg out
```

**4. Open a client** in your wasm crate, and serve it from a worker:

```rust
#[wasm_bindgen]
pub async fn open(user: String) -> Result<JsClient, JsError> {
    let db = tandem::wasm::opfs(&format!("media-{user}")).await?;
    // `Client::new` creates or migrates the cache's tables, like `install`.
    let client = Client::new(Ctx::new().with(User(user)), db, app::api()).map_err(js_err)?;
    Ok(JsClient::new(client))
}
```

```ts
// worker.ts
serve(async ({ user }: { user: string }) => {
  await init();
  return {
    client: await open(user),
    transport: webSocketTransport(`/ws?user=${user}`),
  };
});
```

**5. Use it**, typed from your ops:

```ts
const db = await open<Api>({
  name: `media-${user}`, // one database per name
  worker: () =>
    new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
  params: { user },
});

const movies = db.media.live({ where: { kind: 0 }, orderBy: { title: "asc" } });
movies.sub(() => render(movies.rows)); // synchronous rows, stable until a change

await db.media.insert({ id, kind: 0, title: "Alien" }); // user_id filled in
await db.media.update({ id }, { title: "Alien³" }); // shows at once, syncs in the background
await db.status(); // { unsynced: 0, synced: true }
movies.close();
```

The types come from Rust: `tandem::ts::write("web/src/tandem", &api(), &[Adapter::Solid])`
writes `api.gen.ts` plus the client's TypeScript (erasable syntax only, so Vite,
Bun, Deno and Node run it as is).

## How sync behaves

- **Any write syncs.** Triggers stamp each changed column with a hybrid logical
  clock, whatever made the write: a tandem op, `db.media.update`, raw SQL.
- **Per-column last writer wins.** Concurrent edits to different columns both
  survive; a delete beats concurrent edits; every replica converges.
- **One round trip** pushes local changes and pulls everyone else's. It runs after
  each local write, on reconnect, when the network returns, every 30 s, and when
  the server pushes `changed`.
- **Offline-safe.** Unsynced changes are just clock rows past the server's cursor,
  so they survive a reload (OPFS).
- **The server checks pushes.** A row must be in the user's scope and pass
  `validate`; a refused row is answered with the server's version.

```rust
impl SyncTable for Media {
    // ...
    fn validate(_: &Ctx, row: &RawRow) -> Result<()> {
        let title = row.get("title").and_then(|t| t.as_str()).unwrap_or("");
        anyhow::ensure!(!title.trim().is_empty(), "title: can't be empty");
        Ok(())
    }
}
```

`validate` also runs on the client for `db.<table>` writes, so a bad write fails
before anything is sent.

**Pushes.** To tell a user's other sockets to sync now:

```rust
let before = SyncEngine::version(&db)?;
let reply = api.dispatch(&cx, &db, msg);
for scope in SyncEngine::changed_scopes(&db, before)? {
    // send ServerMsg::Changed to that scope's other sockets
}
```

**Compaction.** `engine.compact(&db, max_age_ms)` forgets deletes older than
`max_age_ms` (say daily, 30 days). A client further behind resyncs from scratch,
keeping its own unsynced changes.

## Table queries

```ts
const rows = await db.media.query({
  select: ["title", "kind"], // → { title: string; kind: number }[]
  where: {
    kind: { in: [0, 1] },
    OR: [{ title: { like: "%alien%" } }, { kind: 2 }],
  },
  orderBy: [{ kind: "desc" }, { title: "asc" }],
  limit: 25,
});
```

Operators: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `like`, `isNull`,
combined with `AND` / `OR` / `NOT`. Queries run only on the client's cache (the
server refuses them); columns are checked and every value is bound.

Column types map to TS: `Bool` → `boolean`, `Nullable<Text>` → `string | null`,
`Json<T>` → `T`.

## Writes

```ts
await db.media.insert({ id, kind: 0, title: "Alien" }); // fails if the key exists
await db.media.upsert({ id, title: "Aliens" }); // new row whole, or key + changes
await db.media.update({ kind: 0 }, { title: "?" }); // where, set (not key or scope)
await db.media.delete({ id });
```

## On-demand tables

For rows clients open one at a time (shared documents): a client holds only what
it asks for, and permissions are checked per row.

```rust
impl OnDemandTable for Doc {
    fn readable(cx: &Ctx) -> Result<Filter> {
        let User(me) = cx.require()?;
        Ok(Filter::new("owner = ? OR shared = 1", [me.clone()]))
    }
    // writable(cx): checked before and after a write (default: readable)
}

Api::new().add(on_demand::<Doc>(&engine)).add(writes::<Doc>(&engine))
```

```ts
const doc = db.docs.get({ id }); // cached row at once, the server's after a sync
await db.docs.update({ id }, { title }); // local first, like any synced table
doc.close(); // evicted a minute later, unless unsynced
```

Rows the user may not read come back empty. To push on-demand changes, remember
each socket's `SyncRequest::interest_of(args)` and match it against
`SyncEngine::changed_rows(&db, before)`.

## Ops

An op is its args struct. Add it to the `Api`; call it from JS with
`db.call(name, args)`.

```rust
#[derive(Serialize, Deserialize, TS)]
pub struct AddMedia { pub id: String, pub kind: i64, pub title: String }

impl Op for AddMedia {
    const NAME: &'static str = "media.add";
    type Output = ();
}

impl Mutation for AddMedia { // server-only, in a transaction
    fn apply(&self, cx: &Ctx, tx: &Transaction) -> Result<()> {
        let User(me) = cx.require()?;
        tx.execute("INSERT INTO media VALUES (?, ?, ?, ?)", params![self.id, me, self.kind, self.title])?;
        Ok(())
    }
}

Api::new().add(mutation::<AddMedia>())
```

| Kind       | Runs                                                                                              | Registered with     |
| ---------- | ------------------------------------------------------------------------------------------------- | ------------------- |
| `Query`    | server, or the client's cache (`{ local: true }`)                                                 | `query::<Q>()`      |
| `Mutation` | server, in a transaction; clients refresh after                                                   | `mutation::<M>()`   |
| `View`     | a table + filter; rows cached on the client, kept current (`db.view`) — for tables you don't sync | `view::<C>()`       |
| `HookedOp` | server handler plus client `prepare` / `apply` hooks                                              | `HookedOp::new(..)` |

## Without JS

The Rust `Client` is sans-IO: you move messages, it never touches the network.

```rust
let mut client = Client::new(Ctx::new().with(User("alice".into())), local_db, api())?;

let movies = client.subscribe(&MyMovies {})?; // cached rows right away
client.get(&movies);                          // &[Media]

while let Some(msg) = client.poll_outgoing() { /* send it */ }
client.receive(reply)?;
while let Some(ev) = client.poll_event() { /* Changed(sub), Done(req), ... */ }
```

## Extending the Api

Anything that implements `Part` (closures `FnOnce(Api) -> Api` do) can be `add`ed.
Sync is built only on the core's public hooks; your parts get the same ones.

```rust
let notes = |api: Api| {
    api
        .on_install(|db| Ok(db.execute_batch("CREATE TABLE IF NOT EXISTS ...")?))
        .local_read("notes.get", compile, Some(Watch::new(on_open, on_close))) // client-only read
        .local_write("notes.write", "notes", handler)                           // client-only write
        .add(HookedOp::new(serve).prepare(prepare).apply(apply).on_refresh()) // background op
};
```

`claim_table` marks a table your part keeps current, so view fetches leave
it alone.

## Crates

| Crate                  |                                                                   |
| ---------------------- | ----------------------------------------------------------------- |
| `tandem-db` (`tandem`) | re-exports the crates below                                       |
| `tandem-core`          | ops, `Api`, `Client`, `Ctx`, `Part`, and the hooks parts build on |
| `tandem-schema`        | table definitions                                                 |
| `tandem-sync`          | `SyncEngine` (feature `sync`, on by default)                      |
| `tandem-wasm`          | the JS-facing client (feature `wasm`)                             |

## Run the example

Needs Rust, [just](https://just.systems/), [wasm-pack](https://rustwasm.github.io/wasm-pack/),
[zig](https://ziglang.org/) (compiles SQLite for wasm; see `.cargo/config.toml`) and [bun](https://bun.sh/).

```sh
just example   # wasm client, then server on :3001 + demo on :5181
just test
just ts-check
```

Open <http://localhost:5181/?user=alice> and a second tab to watch writes cross
between them; try `?user=bob` too. Tabs share one worker and one OPFS database
(a leader tab runs it; another takes over when it closes). A no-bundler version
runs at <http://localhost:3001/example/web/wasm/?user=alice>.
