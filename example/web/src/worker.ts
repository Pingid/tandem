// The client's thread: the wasm client, its SQLite cache and the server
// transport all live here; the page holds only snapshots. Being a dedicated
// Worker also lets the cache persist in OPFS across reloads.

import init, { open } from "../wasm/pkg/tandem_example_wasm.js";
import { httpTransport, serve } from "../tandem/worker.ts";

export type Params = { user: string };

serve(async ({ user }: Params) => {
  await init();
  return { client: await openCache(user), transport: httpTransport("/rpc", { "x-user": user }) };
});

/** OPFS allows one owner per database: a second tab as the same user gets a memory cache. */
async function openCache(user: string) {
  try {
    return await open(user, { persist: true });
  } catch (err) {
    console.warn(`persistent cache unavailable (${(err as Error).message}); using memory`);
    return await open(user, { persist: false });
  }
}
