// The worker's side of `connect` and `connectShared` (store.ts): the wasm
// client, its transport and the SQLite cache all live in the worker; pages
// keep only snapshots. A dedicated Worker is also what OPFS persistence needs.
//
//   // worker.ts
//   import init, { open } from "./pkg/app_wasm.js";
//   import { serve, webSocketTransport } from "./tandem/worker.ts";
//
//   serve(async ({ user }: { user: string }) => {
//     await init();
//     return { client: await open(user, { persist: true }), transport: webSocketTransport(`/ws?user=${user}`) };
//   });
//
// One worker serves the tab that started it (over the Worker port) and, with
// `connectShared`, every tab of the app (over a BroadcastChannel), each as
// its own connection to one client.

import { HOST, channelPort, locks, tabLock, type ChannelMsg } from "./channel.ts";
import { Engine, type Backend, type ClientLike, type Transport } from "./engine.ts";
import { expose, type Port } from "./rpc.ts";
import type { HostApi } from "./store.ts";

export { httpTransport, webSocketTransport, type ClientLike, type Transport } from "./engine.ts";

/**
 * Serve Stores from this worker. `open` runs once, with the params the
 * starting tab passes, and its errors reject that tab's `connect`.
 */
export function serve<P>(
  open: (params: P) => Promise<{ client: ClientLike; transport: Transport }>,
  port: Port = globalThis as unknown as Port,
): void {
  let engine: Engine | undefined;
  serveConnection(port, () => engine ?? fail(), {
    async open(params, channel) {
      if (engine) throw new Error("tandem: already open");
      const { client, transport } = await open(params as P);
      engine = new Engine(client, transport);
      if (channel) hostChannel(engine, channel);
    },
  });
}

/** One Store's connection, served on `port`. Returns a function that ends it. */
function serveConnection(port: Port, engine: () => Engine, extra: Partial<HostApi> = {}): () => void {
  let conn: Backend | undefined;
  const backend = () => (conn ??= engine().connect(emit));
  const api: HostApi = {
    open: async () => fail("already open"),
    ...extra,
    subscribe: (sub, op, args, local) => backend().subscribe(sub, op, args, local),
    unsubscribe: (sub) => backend().unsubscribe(sub),
    call: (op, args) => backend().call(op, args),
    queryLocal: (op, args) => backend().queryLocal(op, args),
    refetch: () => backend().refetch(),
    dispose: () => {
      conn?.dispose();
      conn = undefined;
    },
  };
  const { emit, close } = expose(port, api);
  return () => {
    api.dispose();
    close();
  };
}

/** Serve every tab on `channel`, each as its own connection, until the tab is gone. */
function hostChannel(engine: Engine, channel: string): void {
  const id = crypto.randomUUID();
  const bc = new BroadcastChannel(channel);
  const tabs = new Map<string, ReturnType<typeof channelPort>>();
  bc.onmessage = (e: MessageEvent<ChannelMsg>) => {
    const m = e.data;
    if ("hello" in m) return void bc.postMessage({ ready: id } satisfies ChannelMsg);
    if (!("to" in m) || m.to !== HOST) return;
    let port = tabs.get(m.from);
    if (!port) {
      const tab = m.from;
      const p = (port = channelPort(bc, HOST, tab));
      tabs.set(tab, p);
      const end = serveConnection(p, () => engine);
      // The tab holds this lock while it lives: getting it means it's gone.
      void locks().request(tabLock(channel, tab), () => {
        end();
        tabs.delete(tab);
      });
    }
    port.deliver(m.msg);
  };
  bc.postMessage({ ready: id } satisfies ChannelMsg);
}

function fail(why = "not open yet"): never {
  throw new Error(`tandem: ${why}`);
}
