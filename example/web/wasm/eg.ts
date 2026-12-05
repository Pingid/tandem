// Headless smoke test of the wasm client (in this thread) against the example
// server, and a type-check of the store against the generated `Ops`.
//   cargo run -p tandem-example   (in another terminal)
//   deno run --allow-net --allow-read example/web/wasm/eg.ts

import init, { open } from "./pkg/tandem_example_wasm.js";
import { httpTransport, Store } from "../tandem/store.ts";
import type { Ops } from "../tandem/ops.gen.ts";

await init();
const store = new Store<Ops>(
  await open("alice", {}),
  httpTransport("http://127.0.0.1:3001/rpc", { "x-user": "alice" }),
);
store.onEvent = (ev) => console.log("event", ev);

const sub = store.subscribe("media.mine", {}); // Sub<Media>
const nextChange = () =>
  new Promise<void>((resolve) => {
    const stop = store.listen(sub, () => (stop(), resolve()));
  });
console.log("cached", store.get(sub));

await nextChange();
const titles: string[] = store.get(sub).map((m) => m.title); // typed: Media
console.log("fresh", titles);

// `call` resolves on `done`; the refetch it triggers lands after.
const refetched = nextChange();
const out: null = await store.call("media.add", { id: crypto.randomUUID(), kind: 0, title: "From Deno" });
await refetched;
console.log("after add", out, store.get(sub).map((m) => m.title));
console.log("local query", (await store.queryLocal("media.movies", {})).map((m) => m.title));

const removed: boolean = await store.call("media.remove", { id: "nope" });
console.log("remove unknown →", removed);

// Table queries: typed by the generated row, run against the synced cache.
await store.call("sync.pull", {});
const shows = await store.query("media", {
  select: ["title", "kind"],
  where: { kind: { in: [0, 1] }, title: { like: "%e%" } },
  orderBy: [{ kind: "desc" }, { title: "asc" }],
  limit: 3,
});
const _narrowed: { title: string; kind: number }[] = shows;
console.log("table query", shows);

store.dispose();

// Compile-time only (`deno check`): never called.
function _typeErrors(s: Store<Ops>) {
  // @ts-expect-error: not a collection
  s.subscribe("media.add", {});
  // @ts-expect-error: wrong args
  s.call("media.remove", { title: "x" });
  // @ts-expect-error: not a queryable table
  s.query("movies", {});
  // @ts-expect-error: no such column
  s.query("media", { select: ["name"] });
  // @ts-expect-error: no such column in where
  s.query("media", { where: { name: "x" } });
  // @ts-expect-error: misspelt operator
  s.query("media", { where: { kind: { gtt: 1 } } });
  // @ts-expect-error: like is for text columns
  s.query("media", { where: { kind: { like: "1%" } } });
  // @ts-expect-error: wrong value type
  s.query("media", { where: { title: 3 } });
  // @ts-expect-error: not a direction
  s.query("media", { orderBy: { title: "up" } });
  void (async () => {
    const [m] = await s.query("media", { select: ["title"] });
    // @ts-expect-error: not selected
    m!.kind;
    const live = s.live("media", { select: ["id"] });
    const _id: string | undefined = s.get(live)[0]?.id;
  });
}
