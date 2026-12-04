// The part of the JS client that touches the wasm `JsClient`: it owns the
// transport, drains outgoing messages and events, and resolves calls. It runs
// wherever the `JsClient` lives: the page (`new Store(client, transport)`) or
// a Worker (`serve` in worker.ts). Either way the `Store` sees it as a
// `Backend`, and gets rows pushed to it, so its reads stay synchronous.

/**
 * What the client tells the UI. Same shape as the wasm `ClientEvent`; `sub`
 * is the Store's subscription id.
 */
export type ClientEvent =
  | { type: "changed"; sub: number }
  | { type: "done"; req: number }
  | { type: "error"; sub: number; message: string }
  | { type: "failed"; op: string; message: string };

export type Outcome = { ok: unknown } | { error: string };

/** The wasm `JsClient`, structurally, so this file doesn't import any app's pkg. */
export interface ClientLike {
  subscribe(op: string, args: unknown): number;
  watch(op: string, args: unknown): number;
  unsubscribe(sub: number): void;
  get(sub: number): Record<string, unknown>[];
  call(op: string, args: unknown): number;
  take(req: number): Outcome | undefined;
  queryLocal(op: string, args: unknown): any;
  refetchAll(): void;
  pollOutgoing(): string | undefined;
  receive(msg: string): void;
  pollEvent(): ClientEvent | undefined;
}

/**
 * Messages out, messages in. Replies arrive through `sub`, in any order
 * (the client matches them by id), so this fits HTTP, WebSocket or postMessage.
 */
export interface Transport {
  send(msg: string): void;
  sub(cb: (msg: string) => void): () => void;
}

/** What a backend pushes to its Store: client events, plus the rows that changed. */
export type BackendEvent =
  | { type: "changed"; sub: number; rows: readonly unknown[] }
  /** A subscription's first rows (the cache): not a change, so not an event for the app. */
  | { type: "rows"; sub: number; rows: readonly unknown[] }
  | Exclude<ClientEvent, { type: "changed" }>;

/**
 * What a `Store` drives. Subscription ids are the Store's, so `subscribe` can
 * return one synchronously even across a worker boundary. Results may be
 * values or promises: the Store awaits them either way.
 */
export interface Backend {
  subscribe(sub: number, op: string, args: unknown, local: boolean): unknown;
  unsubscribe(sub: number): unknown;
  call(op: string, args: unknown): Promise<unknown>;
  queryLocal(op: string, args: unknown): unknown;
  refetch(): unknown;
  dispose(): unknown;
}

/** A `Backend` around a `JsClient` in this thread. Never throws from the fire-and-forget methods. */
export class Engine implements Backend {
  #client: ClientLike;
  #transport: Transport;
  #emit: (e: BackendEvent) => void;
  #unsub: () => void;
  /** Store sub id → client sub id, and back. */
  #toClient = new Map<number, number>();
  #toStore = new Map<number, number>();
  #waiters = new Map<number, { resolve(v: unknown): void; reject(e: Error): void }>();

  constructor(client: ClientLike, transport: Transport, emit: (e: BackendEvent) => void) {
    this.#client = client;
    this.#transport = transport;
    this.#emit = emit;
    this.#unsub = transport.sub((msg) => {
      try {
        this.#client.receive(msg);
      } catch (err) {
        console.warn(`tandem: bad message: ${message(err)}`);
      }
      this.#pump();
    });
  }

  subscribe(sub: number, op: string, args: unknown, local: boolean) {
    try {
      const id = local ? this.#client.watch(op, args) : this.#client.subscribe(op, args);
      this.#toClient.set(sub, id);
      this.#toStore.set(id, sub);
      this.#emit({ type: "rows", sub, rows: this.#client.get(id) });
    } catch (err) {
      this.#emit({ type: "error", sub, message: message(err) });
    }
    this.#pump();
  }

  unsubscribe(sub: number) {
    const id = this.#toClient.get(sub);
    if (id === undefined) return;
    this.#client.unsubscribe(id);
    this.#toClient.delete(sub);
    this.#toStore.delete(id);
  }

  call(op: string, args: unknown): Promise<unknown> {
    let req: number;
    try {
      req = this.#client.call(op, args);
    } catch (err) {
      return Promise.reject(err);
    }
    const done = new Promise((resolve, reject) => this.#waiters.set(req, { resolve, reject }));
    this.#pump();
    return done;
  }

  queryLocal(op: string, args: unknown): unknown {
    return this.#client.queryLocal(op, args);
  }

  refetch() {
    try {
      this.#client.refetchAll();
    } catch (err) {
      this.#emit({ type: "failed", op: "refetch", message: message(err) });
    }
    this.#pump();
  }

  dispose() {
    this.#unsub();
    for (const w of this.#waiters.values()) w.reject(new Error("tandem: store disposed"));
    this.#waiters.clear();
  }

  // Send everything queued, then report what changed.
  #pump() {
    for (let msg; (msg = this.#client.pollOutgoing()) !== undefined; ) this.#transport.send(msg);
    for (let ev; (ev = this.#client.pollEvent()) !== undefined; ) {
      if (ev.type === "done") {
        const outcome = this.#client.take(ev.req);
        const waiter = this.#waiters.get(ev.req);
        this.#waiters.delete(ev.req);
        if (waiter && outcome) "ok" in outcome ? waiter.resolve(outcome.ok) : waiter.reject(new Error(outcome.error));
        this.#emit(ev);
      } else if (ev.type === "changed" || ev.type === "error") {
        const sub = this.#toStore.get(ev.sub);
        if (sub === undefined) continue; // unsubscribed meanwhile
        this.#emit(ev.type === "changed" ? { type: "changed", sub, rows: this.#client.get(ev.sub) } : { ...ev, sub });
      } else {
        this.#emit(ev);
      }
    }
  }
}

/**
 * One POST per message. A failed request becomes an `error` reply for that id,
 * so the client and any waiting promise see it like any other server error.
 */
export function httpTransport(url: string, headers: Record<string, string> = {}): Transport {
  const subs = new Set<(msg: string) => void>();
  const deliver = (msg: string) => subs.forEach((cb) => cb(msg));
  return {
    send(msg) {
      const { id } = JSON.parse(msg);
      fetch(url, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: msg })
        .then(async (res) => (res.ok ? res.text() : Promise.reject(new Error(`${res.status} ${await res.text()}`))))
        .then(deliver, (err) => deliver(JSON.stringify({ type: "error", id, message: message(err) })));
    },
    sub(cb) {
      subs.add(cb);
      return () => void subs.delete(cb);
    },
  };
}

const message = (err: unknown) => (err instanceof Error ? err.message : String(err));
