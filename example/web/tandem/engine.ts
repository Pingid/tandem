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
  /** The backend was replaced (a new leader tab): subscribe again. */
  | { type: "reset" }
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

/**
 * Drives a `JsClient` in this thread: the transport, the pump, background
 * sync. Each Store talks to it through its own connection (`connect`), so one
 * client can serve several (every tab's, in a shared worker setup), each with
 * its own subscription ids and events.
 */
export class Engine {
  #client: ClientLike;
  #transport: Transport;
  #unsub: () => void;
  /** Client sub id → its connection and that connection's sub id. */
  #subs = new Map<number, { conn: Connection; sub: number }>();
  #waiters = new Map<number, { conn: Connection; resolve(v: unknown): void; reject(e: Error): void }>();
  #conns = new Set<Connection>();
  #timer: ReturnType<typeof setInterval>;
  #online = () => this.refetch();

  constructor(client: ClientLike, transport: Transport) {
    this.#client = client;
    this.#transport = transport;
    this.#unsub = transport.sub((msg) => {
      try {
        this.#client.receive(msg);
      } catch (err) {
        console.warn(`tandem: bad message: ${message(err)}`);
      }
      this.#pump();
    });
    // Background sync: local writes sync at once (the client sends it); this
    // catches other devices' writes, and anything a lost connection held back.
    this.#timer = setInterval(() => this.refetch(), 30_000);
    globalThis.addEventListener?.("online", this.#online);
  }

  /**
   * A Backend for one Store. With `owner`, disposing it disposes the engine
   * (a Store with its own client); otherwise it just drops its subscriptions.
   */
  connect(emit: (e: BackendEvent) => void, { owner = false } = {}): Backend {
    const conn = new Connection(this, emit, owner);
    this.#conns.add(conn);
    return conn;
  }

  /** @internal */
  _subscribe(conn: Connection, sub: number, op: string, args: unknown, local: boolean): number | undefined {
    let id: number | undefined;
    try {
      id = local ? this.#client.watch(op, args) : this.#client.subscribe(op, args);
      this.#subs.set(id, { conn, sub });
      conn.emit({ type: "rows", sub, rows: this.#client.get(id) });
    } catch (err) {
      conn.emit({ type: "error", sub, message: message(err) });
    }
    this.#pump();
    return id;
  }

  /** @internal */
  _unsubscribe(id: number) {
    this.#client.unsubscribe(id);
    this.#subs.delete(id);
  }

  /** @internal */
  _call(conn: Connection, op: string, args: unknown): Promise<unknown> {
    let req: number;
    try {
      req = this.#client.call(op, args);
    } catch (err) {
      return Promise.reject(err);
    }
    const done = new Promise((resolve, reject) => this.#waiters.set(req, { conn, resolve, reject }));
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
      this.#broadcast({ type: "failed", op: "refetch", message: message(err) });
    }
    this.#pump();
  }

  /** @internal A connection went away: its calls fail, it hears nothing more. */
  _drop(conn: Connection) {
    this.#conns.delete(conn);
    for (const [req, w] of this.#waiters) {
      if (w.conn !== conn) continue;
      w.reject(new Error("tandem: store disposed"));
      this.#waiters.delete(req);
    }
  }

  #disposed = false;

  dispose() {
    if (this.#disposed) return;
    this.#disposed = true;
    clearInterval(this.#timer);
    globalThis.removeEventListener?.("online", this.#online);
    this.#unsub();
    for (const conn of [...this.#conns]) conn.dispose();
  }

  #broadcast(e: BackendEvent) {
    for (const conn of this.#conns) conn.emit(e);
  }

  // Send everything queued, then report what changed, to whom it concerns.
  #pump() {
    for (let msg; (msg = this.#client.pollOutgoing()) !== undefined; ) this.#transport.send(msg);
    for (let ev; (ev = this.#client.pollEvent()) !== undefined; ) {
      if (ev.type === "done") {
        const outcome = this.#client.take(ev.req);
        const waiter = this.#waiters.get(ev.req);
        this.#waiters.delete(ev.req);
        if (!waiter) continue; // a background call (sync): nobody to tell
        if (outcome) "ok" in outcome ? waiter.resolve(outcome.ok) : waiter.reject(new Error(outcome.error));
        waiter.conn.emit(ev);
      } else if (ev.type === "changed" || ev.type === "error") {
        const owner = this.#subs.get(ev.sub);
        if (!owner) continue; // unsubscribed meanwhile
        owner.conn.emit(
          ev.type === "changed"
            ? { type: "changed", sub: owner.sub, rows: this.#client.get(ev.sub) }
            : { ...ev, sub: owner.sub },
        );
      } else {
        this.#broadcast(ev);
      }
    }
  }
}

/** One Store's view of an Engine. Never throws from the fire-and-forget methods. */
class Connection implements Backend {
  #engine: Engine;
  #owner: boolean;
  /** This Store's sub id → client sub id. */
  #subs = new Map<number, number>();
  emit: (e: BackendEvent) => void;

  constructor(engine: Engine, emit: (e: BackendEvent) => void, owner: boolean) {
    this.#engine = engine;
    this.emit = emit;
    this.#owner = owner;
  }

  subscribe(sub: number, op: string, args: unknown, local: boolean) {
    this.unsubscribe(sub); // a re-subscribe (after a reset) replaces it
    const id = this.#engine._subscribe(this, sub, op, args, local);
    if (id !== undefined) this.#subs.set(sub, id);
  }

  unsubscribe(sub: number) {
    const id = this.#subs.get(sub);
    if (id === undefined) return;
    this.#subs.delete(sub);
    this.#engine._unsubscribe(id);
  }

  call(op: string, args: unknown): Promise<unknown> {
    return this.#engine._call(this, op, args);
  }

  queryLocal(op: string, args: unknown): unknown {
    return this.#engine.queryLocal(op, args);
  }

  refetch() {
    this.#engine.refetch();
  }

  dispose() {
    for (const sub of [...this.#subs.keys()]) this.unsubscribe(sub);
    this.#engine._drop(this);
    this.emit = () => {};
    if (this.#owner) this.#engine.dispose();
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

/**
 * Requests and replies over one WebSocket, plus the server's `changed` pushes
 * (sync now). Reconnects after a drop (every `retryMs`); meanwhile sends wait
 * in a queue, and requests the dropped socket never answered fail with an
 * `error` reply (the client retries what matters, like sync, on its own).
 * Every (re)connect tells the client to sync: it may have missed pushes.
 */
export function webSocketTransport(url: string | URL, { retryMs = 1000 } = {}): Transport {
  const subs = new Set<(msg: string) => void>();
  const deliver = (msg: string) => subs.forEach((cb) => cb(msg));
  const href = new URL(url, globalThis.location?.href);
  href.protocol = href.protocol.replace(/^http/, "ws");
  const queue: string[] = [];
  const unanswered = new Set<number>();
  let socket: WebSocket | undefined;

  const send = (msg: string) => {
    if (socket?.readyState !== WebSocket.OPEN) return void queue.push(msg);
    unanswered.add(JSON.parse(msg).id);
    socket.send(msg);
  };
  const open = () => {
    const ws = (socket = new WebSocket(href));
    ws.onopen = () => {
      for (const msg of queue.splice(0)) send(msg);
      deliver(JSON.stringify({ type: "changed" }));
    };
    ws.onmessage = (e) => {
      const msg = String(e.data);
      const { id } = JSON.parse(msg);
      if (id !== undefined) unanswered.delete(id);
      deliver(msg);
    };
    ws.onclose = () => {
      for (const id of unanswered) deliver(JSON.stringify({ type: "error", id, message: "connection lost" }));
      unanswered.clear();
      if (socket === ws) setTimeout(open, retryMs);
    };
  };
  open();
  return {
    send,
    sub(cb) {
      subs.add(cb);
      return () => void subs.delete(cb);
    },
  };
}

const message = (err: unknown) => (err instanceof Error ? err.message : String(err));
