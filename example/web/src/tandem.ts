// The bridge between tandem's Store and Solid: connect once, then
// `useCollection` ties a subscription to a component's lifetime.

import { createSignal, onCleanup, type Accessor } from "solid-js";
import init, { open } from "../wasm/pkg/tandem_example_wasm.js";
import { httpTransport, Store } from "../../../crates/wasm/js/store.js";
import type { Ops } from "../wasm/ops.gen.ts";

export type { Media } from "../wasm/ops.gen.ts";
export type Collection = keyof Ops["collections"] & string;

let store: Store<Ops> | undefined;

/** Load the wasm, open `user`'s client, and talk to the server via Vite's `/rpc` proxy. */
export async function connect(user: string): Promise<Store<Ops>> {
  await init();
  store = new Store<Ops>(await open(user, { persist: false }), httpTransport("/rpc", { "x-user": user }));
  store.onEvent = (ev) => say(JSON.stringify(ev));
  void store.call("sync.pull", {}).then(logPull);
  return store;
}

export function useStore(): Store<Ops> {
  if (!store) throw new Error("call connect() before rendering");
  return store;
}

/**
 * Subscribe while the calling component is mounted. Returns the rows as a
 * signal: the cached rows immediately, then whatever the server says.
 */
export function useCollection<K extends Collection>(
  op: K,
  args: Ops["collections"][K]["args"],
  { local = false } = {},
): Accessor<readonly Ops["collections"][K]["row"][]> {
  const store = useStore();
  const sub = local ? store.watch(op, args) : store.subscribe(op, args);
  const [rows, setRows] = createSignal(store.get(sub));
  say(`${local ? "watch" : "subscribe"} ${op} → sub ${sub}, ${store.get(sub).length} cached rows`);

  const stop = store.listen(sub, () => setRows(store.get(sub)));
  onCleanup(() => {
    stop();
    store.unsubscribe(sub);
    say(`unsubscribe sub ${sub}`);
  });
  return rows;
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
