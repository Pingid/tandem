// Typed RPC over anything that posts messages: a Worker, `self` inside one,
// a MessagePort, a BroadcastChannel. App-agnostic and dependency-free, so an
// app can use it for its own workers too:
//
//   // math.worker.ts
//   const api = { add: (a: number, b: number) => a + b };
//   export type MathApi = typeof api;
//   expose(self, api);
//
//   // main.ts
//   const math = connect<MathApi>(new Worker(new URL("./math.worker.ts", import.meta.url), { type: "module" }));
//   await math.add(1, 2); // 3, typed
//
// Besides request/reply, the exposed side can `emit` values the other side
// receives in order, interleaved correctly with replies (one channel).

/** The part of Worker / MessagePort / worker `self` this needs. */
export interface Port {
  postMessage(msg: unknown): void;
  addEventListener(type: "message", listener: (e: MessageEvent) => void): void;
  removeEventListener(type: "message", listener: (e: MessageEvent) => void): void;
  /** MessagePort needs it when listening via addEventListener. */
  start?(): void;
}

/** `Api`, as seen from the other side: every method returns a Promise. */
export type Remote<Api> = {
  readonly [K in keyof Api as Api[K] extends (...args: any[]) => any ? K : never]: Api[K] extends (
    ...args: infer A
  ) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : never;
};

type Wire =
  | { rpc: "call"; id: number; method: string; args: unknown[] }
  | { rpc: "ok"; id: number; value: unknown }
  | { rpc: "err"; id: number; message: string }
  | { rpc: "emit"; value: unknown };

const isWire = (d: unknown): d is Wire => typeof d === "object" && d !== null && "rpc" in d;

const disposers = new WeakMap<object, () => void>();

/** Reject every pending call on `remote` and stop listening. The port is left open. */
export function disconnect(remote: object): void {
  disposers.get(remote)?.();
}

/**
 * Serve `api` on `port`. Methods may be sync or async; a throw becomes a
 * rejected promise on the caller's side (message only: Errors don't clone well).
 */
export function expose(port: Port, api: object): { emit(value: unknown): void; close(): void } {
  const methods = api as Record<string, (...args: unknown[]) => unknown>;
  const reply = (msg: Wire) => port.postMessage(msg);
  const onMessage = async (e: MessageEvent) => {
    if (!isWire(e.data) || e.data.rpc !== "call") return;
    const { id, method, args } = e.data;
    try {
      const fn = methods[method];
      if (typeof fn !== "function") throw new Error(`no method ${method}`);
      reply({ rpc: "ok", id, value: await fn.apply(api, args) });
    } catch (err) {
      reply({ rpc: "err", id, message: err instanceof Error ? err.message : String(err) });
    }
  };
  port.addEventListener("message", onMessage);
  port.start?.();
  return {
    emit: (value) => reply({ rpc: "emit", value }),
    close: () => port.removeEventListener("message", onMessage),
  };
}

/**
 * Call what the other side `expose`d. `onEmit` gets everything it emits.
 * A crashed worker never replies: `disconnect` on the worker's `error` event
 * rejects whatever is pending.
 */
export function connect<Api>(port: Port, onEmit: (value: unknown) => void = () => {}): Remote<Api> {
  let next = 0;
  const pending = new Map<number, { resolve(v: unknown): void; reject(e: Error): void }>();

  const onMessage = (e: MessageEvent) => {
    if (!isWire(e.data)) return;
    const msg = e.data;
    if (msg.rpc === "emit") return onEmit(msg.value);
    if (msg.rpc === "call") return;
    const waiter = pending.get(msg.id);
    pending.delete(msg.id);
    if (msg.rpc === "ok") waiter?.resolve(msg.value);
    else waiter?.reject(new Error(msg.message));
  };
  port.addEventListener("message", onMessage);
  port.start?.();

  const dispose = () => {
    port.removeEventListener("message", onMessage);
    for (const w of pending.values()) w.reject(new Error("rpc: disconnected"));
    pending.clear();
  };

  const remote = new Proxy({} as Remote<Api>, {
    get(_, prop) {
      // Not thenable, so `await connect(...)` doesn't try to call `then`.
      if (typeof prop !== "string" || prop === "then") return undefined;
      return (...args: unknown[]) =>
        new Promise((resolve, reject) => {
          const id = next++;
          pending.set(id, { resolve, reject });
          port.postMessage({ rpc: "call", id, method: prop, args } satisfies Wire);
        });
    },
  });
  disposers.set(remote, dispose);
  return remote;
}
