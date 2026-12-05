// The client's thread, shared by every tab: the wasm client, its SQLite cache
// (in OPFS, so it survives reloads) and the connection to the server. The
// leader tab starts it (`connectShared`); all tabs talk to it.

import init, { open } from "../wasm/pkg/tandem_example_wasm.js";
import { serve, webSocketTransport } from "../tandem/worker.ts";

export type Params = { user: string };

serve(async ({ user }: Params) => {
  await init();
  return {
    client: await open(user, { persist: true }),
    // Requests, replies, and the server's "changed" pushes (Vite proxies /ws).
    transport: webSocketTransport(`/ws?user=${encodeURIComponent(user)}`),
  };
});
