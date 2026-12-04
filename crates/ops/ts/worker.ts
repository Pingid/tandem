// The worker's side of `connect` (store.ts): the wasm client, its transport
// and the SQLite cache all live in the worker; the page keeps only snapshots.
// A dedicated Worker is also what OPFS persistence needs.
//
//   // worker.ts
//   import init, { open } from "./pkg/app_wasm.js";
//   import { serve, httpTransport } from "./tandem/worker.ts";
//
//   serve(async ({ user }: { user: string }) => {
//     await init();
//     return { client: await open(user, { persist: true }), transport: httpTransport("/rpc") };
//   });

import { Engine, type ClientLike, type Transport } from "./engine.ts";
import { expose, type Port } from "./rpc.ts";
import type { HostApi } from "./store.ts";

export { httpTransport, type ClientLike, type Transport } from "./engine.ts";

/**
 * Serve a Store's backend on `port` (the worker's own scope by default).
 * `open` runs once, with the params given to `connect`, and its errors reject
 * `connect`.
 */
export function serve<P>(
  open: (params: P) => Promise<{ client: ClientLike; transport: Transport }>,
  port: Port = globalThis as unknown as Port,
): void {
  let engine: Engine | undefined;
  const ready = () => engine ?? fail();
  const host: HostApi = {
    async open(params) {
      if (engine) throw new Error("tandem: already open");
      const { client, transport } = await open(params as P);
      engine = new Engine(client, transport, emit);
    },
    subscribe: (sub, op, args, local) => ready().subscribe(sub, op, args, local),
    unsubscribe: (sub) => ready().unsubscribe(sub),
    call: (op, args) => ready().call(op, args),
    queryLocal: (op, args) => ready().queryLocal(op, args),
    refetch: () => ready().refetch(),
    dispose: () => engine?.dispose(),
  };
  const { emit } = expose(port, host);
}

function fail(): never {
  throw new Error("tandem: not open yet");
}
