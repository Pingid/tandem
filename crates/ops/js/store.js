// @ts-check
// The JS half of the client. The wasm `JsClient` owns all state (cache,
// subscriptions, in-flight requests) and never does IO; this owns the
// transport, the listeners, and stable snapshots. App-agnostic: pass the
// app's generated `Ops` type to get typed op names, args, rows and outputs.
//
//   import type { Ops } from "./ops.gen.ts";
//   const store = new Store<Ops>(await open(user), httpTransport("/rpc"));
//
// React:
//   const sub = useMemo(() => store.subscribe("media.mine", {}), []);
//   useEffect(() => () => store.unsubscribe(sub), [sub]);
//   const rows = useSyncExternalStore((cb) => store.listen(sub, cb), () => store.get(sub));

/**
 * What every app's generated `Ops` looks like.
 * @typedef {{
 *   collections: Record<string, { args: unknown, row: unknown }>,
 *   calls: Record<string, { args: unknown, output: unknown, mutation: boolean }>,
 * }} OpsShape
 */

/**
 * A subscription id that remembers its row type.
 * @template R
 * @typedef {number & { readonly __row?: R }} Sub
 */

/**
 * @typedef {| { type: "changed", sub: number }
 *           | { type: "done", req: number }
 *           | { type: "error", sub: number, message: string }
 *           | { type: "failed", op: string, message: string }} ClientEvent
 * @typedef {{ ok: unknown } | { error: string }} Outcome
 */

/**
 * The wasm `JsClient`, structurally, so this file doesn't import any app's pkg.
 * @typedef {{
 *   subscribe(op: string, args: unknown): number,
 *   watch(op: string, args: unknown): number,
 *   unsubscribe(sub: number): void,
 *   get(sub: number): Record<string, unknown>[],
 *   call(op: string, args: unknown): number,
 *   take(req: number): Outcome | undefined,
 *   queryLocal(op: string, args: unknown): any,
 *   refetchAll(): void,
 *   pollOutgoing(): string | undefined,
 *   receive(msg: string): void,
 *   pollEvent(): ClientEvent | undefined,
 * }} ClientLike
 */

/**
 * Messages out, messages in. Replies arrive through `sub`, in any order
 * (the client matches them by id), so this fits HTTP, WebSocket or postMessage.
 * @typedef {{ send(msg: string): void, sub(cb: (msg: string) => void): () => void }} Transport
 */

/** @type {readonly never[]} */
const EMPTY = Object.freeze([]);

/** @template {OpsShape} [O=OpsShape] */
export class Store {
  #client;
  #transport;
  #unsub;
  /** @type {Map<number, readonly unknown[]>} */
  #snapshots = new Map();
  /** @type {Map<number, Set<() => void>>} */
  #listeners = new Map();
  /** @type {Map<number, { resolve: (v: any) => void, reject: (e: Error) => void }>} */
  #waiters = new Map();
  /** @type {(e: ClientEvent) => void} */
  onEvent = () => {};

  /** @param {ClientLike} client @param {Transport} transport */
  constructor(client, transport) {
    this.#client = client;
    this.#transport = transport;
    this.#unsub = transport.sub((msg) => {
      this.#client.receive(msg);
      this.#pump();
    });
  }

  /**
   * Watch a collection. Cached rows are readable with `get` immediately.
   * @template {keyof O["collections"] & string} K
   * @param {K} op
   * @param {O["collections"][K]["args"]} args
   * @returns {Sub<O["collections"][K]["row"]>}
   */
  subscribe(op, args) {
    const sub = this.#client.subscribe(op, args);
    this.#snapshots.set(sub, this.#client.get(sub));
    this.#pump();
    return sub;
  }

  /**
   * Like `subscribe`, but never fetches: for tables kept current by sync.
   * Fires whenever a pull (or any other reply) changes the rows.
   * @template {keyof O["collections"] & string} K
   * @param {K} op
   * @param {O["collections"][K]["args"]} args
   * @returns {Sub<O["collections"][K]["row"]>}
   */
  watch(op, args) {
    const sub = this.#client.watch(op, args);
    this.#snapshots.set(sub, this.#client.get(sub));
    return sub;
  }

  /** @param {number} sub */
  unsubscribe(sub) {
    this.#client.unsubscribe(sub);
    this.#snapshots.delete(sub);
    this.#listeners.delete(sub);
  }

  /**
   * Same array until the next change: safe as a useSyncExternalStore snapshot.
   * @template R
   * @param {Sub<R>} sub
   * @returns {readonly R[]}
   */
  get(sub) {
    return /** @type {readonly R[]} */ (this.#snapshots.get(sub) ?? EMPTY);
  }

  /** @param {number} sub @param {() => void} cb @returns {() => void} */
  listen(sub, cb) {
    let set = this.#listeners.get(sub);
    if (!set) this.#listeners.set(sub, (set = new Set()));
    const listeners = set;
    listeners.add(cb);
    return () => void listeners.delete(cb);
  }

  /**
   * Call an op on the server. Mutations refetch subscriptions and pull.
   * @template {keyof O["calls"] & string} K
   * @param {K} op
   * @param {O["calls"][K]["args"]} args
   * @returns {Promise<O["calls"][K]["output"]>}
   */
  call(op, args) {
    const req = this.#client.call(op, args);
    const done = new Promise((resolve, reject) => this.#waiters.set(req, { resolve, reject }));
    this.#pump();
    return done;
  }

  /**
   * Run a query against the local cache, synchronously.
   * @template {keyof O["calls"] & string} K
   * @param {K} op
   * @param {O["calls"][K]["args"]} args
   * @returns {O["calls"][K]["output"]}
   */
  queryLocal(op, args) {
    return this.#client.queryLocal(op, args);
  }

  refetch() {
    this.#client.refetchAll();
    this.#pump();
  }

  dispose() {
    this.#unsub();
  }

  // Send everything queued, then tell the UI what changed.
  #pump() {
    for (let msg; (msg = this.#client.pollOutgoing()) !== undefined; ) this.#transport.send(msg);
    for (let ev; (ev = this.#client.pollEvent()) !== undefined; ) {
      this.onEvent(ev);
      if (ev.type === "changed") {
        this.#snapshots.set(ev.sub, this.#client.get(ev.sub));
        this.#listeners.get(ev.sub)?.forEach((cb) => cb());
      } else if (ev.type === "done") {
        const outcome = this.#client.take(ev.req);
        const waiter = this.#waiters.get(ev.req);
        this.#waiters.delete(ev.req);
        if (!waiter || !outcome) continue;
        "ok" in outcome ? waiter.resolve(outcome.ok) : waiter.reject(new Error(outcome.error));
      } else if (ev.type === "error") {
        console.warn(`subscription ${ev.sub}: ${ev.message}`);
      } else {
        console.warn(`${ev.op}: ${ev.message}`);
      }
    }
  }
}

/**
 * One POST per message. A failed request becomes an `error` reply for that id,
 * so the client and any waiting promise see it like any other server error.
 * @param {string} url @param {Record<string, string>} headers @returns {Transport}
 */
export function httpTransport(url, headers = {}) {
  /** @type {Set<(msg: string) => void>} */
  const subs = new Set();
  const deliver = (/** @type {string} */ msg) => subs.forEach((cb) => cb(msg));
  return {
    send(msg) {
      const { id } = JSON.parse(msg);
      fetch(url, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: msg })
        .then(async (res) => (res.ok ? res.text() : Promise.reject(new Error(`${res.status} ${await res.text()}`))))
        .then(deliver, (err) => deliver(JSON.stringify({ type: "error", id, message: String(err.message ?? err) })));
    },
    sub(cb) {
      subs.add(cb);
      return () => void subs.delete(cb);
    },
  };
}
