// The app's glue to tandem: open the client once, then `useLive` ties live
// rows to a component's lifetime.

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { Ops } from "../tandem/ops.gen.ts";
import { useLive } from "../tandem/solid.ts";
import {
  open,
  type Client,
  type CollectionName,
  type Row,
  type Selected,
  type TableQuery,
  type TableRow,
} from "../tandem/store.ts";
import type { Params } from "./worker.ts";

export type { Media } from "../tandem/ops.gen.ts";
export type Collection = CollectionName<Ops>;
/** A `media` row as table queries see it. */
export type MediaRow = TableRow<Ops, "media">;

let db: Client<Ops> | undefined;
let me = "";

/** Who `connect` signed in as. */
export const currentUser = () => me;

/**
 * Open `user`'s client: one worker (./worker.ts) for all this user's tabs,
 * started by whichever tab leads. It reaches the server over Vite's `/ws` proxy.
 */
export async function connect(user: string): Promise<Client<Ops>> {
  me = user;
  db = await open<Ops, Params>({
    name: `media-${user}`,
    worker: () => new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
    params: { user },
  });
  db.onEvent = (ev) => say(JSON.stringify(ev));
  void db.call("sync", {}).then(logSync);
  return db;
}

export function useDb(): Client<Ops> {
  if (!db) throw new Error("call connect() before rendering");
  return db;
}

/** A collection's rows while the component lives, with logging. */
export function useCollection<K extends Collection>(
  op: K,
  args: Ops["collections"][K]["args"],
  { fetch = true } = {},
): Accessor<readonly Row<Ops, K>[]> {
  say(`${fetch ? "fetch" : "watch"} ${op}`);
  onCleanup(() => say(`close ${op}`));
  const db = useDb();
  return useLive(() => db.collection(op, args, { fetch }));
}

/** A live query on `media` while the component lives, with logging. */
export function useMediaQuery<const S extends keyof MediaRow = keyof MediaRow>(
  q: TableQuery<MediaRow, S>,
): Accessor<readonly Selected<MediaRow, S>[]> {
  say(`live media ${JSON.stringify(q)}`);
  onCleanup(() => say("close media query"));
  const db = useDb();
  return useLive(() => db.media.live(q));
}

/** Sync now (it also runs after every local write, on pushes and every 30 s), and log it. */
export function pull() {
  return useDb().call("sync", {}).then(logSync);
}

function logSync(s: Ops["calls"]["sync"]["output"]) {
  const refused = s.rejected ? `, ${s.rejected} rows refused` : "";
  say(`sync → pushed ${s.applied} cells${refused}; pulled ${s.pull.changes.length} cells @${s.pull.until}`);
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
