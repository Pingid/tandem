// Headless smoke test of the wasm client (in this thread) against the example
// server, and a type-check of the client API against the generated `Api`.
//   cargo run -p tandem-example   (in another terminal)
//   deno run --allow-net --allow-read example/web/wasm/eg.ts

import init, { open } from "./pkg/tandem_example_wasm.js";
import {
  httpTransport,
  local,
  type Client,
  type Live,
} from "../tandem/client.ts";
import type { Api } from "../tandem/api.gen.ts";

await init();
const db = local<Api>(
  await open("alice", {}),
  httpTransport("http://127.0.0.1:3001/rpc", { "x-user": "alice" }),
);
db.onEvent = (ev) => console.log("event", ev);

const nextChange = <R>(live: Live<R>) =>
  new Promise<void>((resolve) => {
    const stop = live.sub(() => (stop(), resolve()));
  });

// A view: fetched from the server, cached, kept current.
const mine = db.view("media.mine", {}); // Live<Media>
console.log("cached", mine.rows);
await nextChange(mine);
const titles: string[] = mine.rows.map((m) => m.title); // typed: Media
console.log("fresh", titles);

// `call` resolves on `done`; the refresh it triggers lands after.
const refreshed = nextChange(mine);
const out: null = await db.call("media.add", {
  id: crypto.randomUUID(),
  kind: 0,
  title: "From Deno",
});
await refreshed;
console.log(
  "after add",
  out,
  mine.rows.map((m) => m.title),
);
console.log(
  "local query",
  (await db.call("media.movies", {}, { local: true })).map((m) => m.title),
);
mine.close();

const removed: boolean = await db.call("media.remove", { id: "nope" });
console.log("remove unknown →", removed);

// Table queries: typed by the generated row, run against the synced cache.
db.refresh();
await db.call("sync", {});
const shows = await db.media.query({
  select: ["title", "kind"],
  where: { kind: { in: [0, 1] }, title: { like: "%e%" } },
  orderBy: [{ kind: "desc" }, { title: "asc" }],
  limit: 3,
});
const _narrowed: { title: string; kind: number }[] = shows;
console.log("table query", shows);

// Table writes: to the local SQLite at once, synced in the background.
const id = crypto.randomUUID();
const [inserted] = await db.media.insert({ id, kind: 1, title: "Written" }); // user_id: filled in
const [updated] = await db.media.update({ id }, { title: "Rewritten" });
await db.media.upsert({ id, title: "Upserted" });
const row = await db.media.query({ select: ["title"], where: { id } });
const gone = await db.media.delete({ id });
console.log(
  "writes",
  inserted!.title,
  updated!.title,
  row[0]!.title,
  "deleted",
  gone,
);
try {
  await db.media.insert({
    id: crypto.randomUUID(),
    user_id: "bob",
    kind: 0,
    title: "Not mine",
  });
} catch (e) {
  console.log("refused:", (e as Error).message);
}
await db.call("sync", {});
console.log("status", await db.status());

db.close();

// Compile-time only (`deno check`): never called.
function _typeErrors(c: Client<Api>) {
  // @ts-expect-error: not a view
  c.view("media.add", {});
  // @ts-expect-error: wrong args
  c.call("media.remove", { title: "x" });
  // @ts-expect-error: not a synced table
  c.movies.query();
  // @ts-expect-error: no such column
  c.media.query({ select: ["name"] });
  // @ts-expect-error: no such column in where
  c.media.query({ where: { name: "x" } });
  // @ts-expect-error: misspelt operator
  c.media.query({ where: { kind: { gtt: 1 } } });
  // @ts-expect-error: like is for text columns
  c.media.query({ where: { kind: { like: "1%" } } });
  // @ts-expect-error: wrong value type
  c.media.query({ where: { title: 3 } });
  // @ts-expect-error: not a direction
  c.media.query({ orderBy: { title: "up" } });
  // @ts-expect-error: insert needs every column without a default
  c.media.insert({ id: "x", title: "t" });
  // @ts-expect-error: can't set the primary key
  c.media.update({}, { id: "y" });
  // @ts-expect-error: no such column to set
  c.media.update({}, { name: "y" });
  // @ts-expect-error: an upsert row needs its key
  c.media.upsert({ title: "t" });
  // @ts-expect-error: delete needs a where
  c.media.delete();
  void (async () => {
    const [m] = await c.media.query({ select: ["title"] });
    // @ts-expect-error: not selected
    m!.kind;
    const live = c.media.live({ select: ["id"] });
    const _id: string | undefined = live.rows[0]?.id;
    const s: { unsynced: number; synced: boolean } = await c.status();
    void s;
  });
}
