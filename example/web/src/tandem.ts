// The app's glue to tandem: open the client once, then `useLive` ties live
// rows to a component's lifetime.

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { Api } from "../tandem/api.gen.ts";
import { useLive } from "../tandem/solid.ts";
import {
  open,
  type Client,
  type ViewName,
  type Row,
  type Selected,
  type TableQuery,
  type TableRow,
} from "../tandem/client.ts";
import type { Params } from "./worker.ts";

export type { Media } from "../tandem/api.gen.ts";
export type View = ViewName<Api>;
/** A `media` row as table queries see it. */
export type MediaRow = TableRow<Api, "media">;

let db: Client<Api> | undefined;
let me = "";

/** Who `connect` signed in as. */
export const currentUser = () => me;

/**
 * Open `user`'s client: one worker (./worker.ts) for all this user's tabs,
 * started by whichever tab leads. It reaches the server over Vite's `/ws` proxy.
 */
export async function connect(user: string): Promise<Client<Api>> {
  me = user;
  db = await open<Api, Params>({
    name: `media-${user}`,
    worker: () => new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
    params: { user },
  });
  db.onEvent = (ev) => say(JSON.stringify(ev));
  void db.call("sync", {}).then(logSync);
  return db;
}

export function useDb(): Client<Api> {
  if (!db) throw new Error("call connect() before rendering");
  return db;
}

/** A view's rows while the component lives, with logging. */
export function useCollection<K extends View>(
  op: K,
  args: Api["views"][K]["args"],
  { fetch = true } = {},
): Accessor<readonly Row<Api, K>[]> {
  say(`${fetch ? "fetch" : "watch"} ${op}`);
  onCleanup(() => say(`close ${op}`));
  const db = useDb();
  return useLive(() => db.view(op, args, { fetch }));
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

function logSync(s: Api["calls"]["sync"]["output"]) {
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
