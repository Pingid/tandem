// The app's glue to tandem: start the client in a worker once, then
// `useCollection` ties a subscription to a component's lifetime.

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { Ops } from "../tandem/ops.gen.ts";
import { useCollection as collection, useQuery as query } from "../tandem/solid.ts";
import {
  connect as connectWorker,
  type CollectionName,
  type Row,
  type Selected,
  type Store,
  type TableQuery,
  type TableRow,
} from "../tandem/store.ts";
import type { Params } from "./worker.ts";

export type { Media } from "../tandem/ops.gen.ts";
export type Collection = CollectionName<Ops>;
/** A `media` row as table queries see it. */
export type MediaRow = TableRow<Ops, "media">;

let store: Store<Ops> | undefined;

/** Start `user`'s client in a worker (./worker.ts); it reaches the server via Vite's `/rpc` proxy. */
export async function connect(user: string): Promise<Store<Ops>> {
  const worker = new Worker(new URL("./worker.ts", import.meta.url), { type: "module" });
  store = await connectWorker<Ops, Params>(worker, { user });
  store.onEvent = (ev) => say(JSON.stringify(ev));
  void store.call("sync.pull", {}).then(logPull);
  return store;
}

export function useStore(): Store<Ops> {
  if (!store) throw new Error("call connect() before rendering");
  return store;
}

/** The Solid adapter's `useCollection` on the app's store, with logging. */
export function useCollection<K extends Collection>(
  op: K,
  args: Ops["collections"][K]["args"],
  { local = false } = {},
): Accessor<readonly Row<Ops, K>[]> {
  say(`${local ? "watch" : "subscribe"} ${op}`);
  onCleanup(() => say(`unsubscribe ${op}`));
  return collection(useStore(), op, args, { local });
}

/** The Solid adapter's `useQuery` on `media`, with logging. */
export function useMediaQuery<const S extends keyof MediaRow = keyof MediaRow>(
  q: TableQuery<MediaRow, S>,
): Accessor<readonly Selected<MediaRow, S>[]> {
  say(`live media.query ${JSON.stringify(q)}`);
  onCleanup(() => say("stop media.query"));
  return query(useStore(), "media", q);
}

/** Ask the server for changes to synced tables, and log what came back. */
export function pull() {
  return useStore().call("sync.pull", {}).then(logPull);
}

function logPull(p: Ops["calls"]["sync.pull"]["output"]) {
  const tables = Object.entries(p.tables).map(
    ([t, c]) => `${t}: ${c!.rows.length} rows, ${c!.removed.length} removed`,
  );
  say(`pull @${p.cursor}${p.reset ? " (reset)" : ""} → ${tables.join("; ") || "no changes"}`);
}

// ---- event log ----------------------------------------------------------------

export type LogLine = { id: number; at: number; text: string };

const t0 = performance.now();
let nextId = 0;
const [log, setLog] = createSignal<LogLine[]>([]);
export { log };

/** Append to the log. Deferred, so it's safe to call while a component renders. */
export function say(text: string) {
  const line = { id: nextId++, at: (performance.now() - t0) / 1000, text };
  queueMicrotask(() => setLog((l) => [line, ...l].slice(0, 60)));
}
