// What the app holds: subscriptions, synchronous snapshots, listeners and
// typed calls, whether the wasm client runs in this thread or in a Worker.
// Typed by the app's generated `Ops`.
//
//   // in this thread
//   const store = new Store<Ops>(await open(user), httpTransport("/rpc"));
//
//   // in a Worker (see worker.ts for the worker's side)
//   const store = await connect<Ops>(new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }), { user });
//
//   const sub = store.subscribe("media.mine", {});
//   store.listen(sub, () => render(store.get(sub)));
//   await store.call("media.add", { id, kind: 0, title: "Alien" });
//
//   // synced tables with `engine.queries::<T>()`: typed queries on the cache
//   const movies = store.live("media", { select: ["title"], where: { kind: 0 }, orderBy: { title: "asc" } });

import { Engine, type Backend, type BackendEvent, type ClientEvent, type ClientLike, type Transport } from "./engine.ts";
import { queryOp, type Selected, type TableQuery } from "./query.ts";
import { connect as rpc, disconnect, type Port } from "./rpc.ts";

export { httpTransport, type Backend, type ClientEvent, type ClientLike, type Transport } from "./engine.ts";
export type { Cond, Dir, OrderBy, Selected, TableQuery, Where } from "./query.ts";

/** What every app's generated `Ops` looks like. */
export type OpsShape = {
  collections: Record<string, { args: unknown; row: unknown }>;
  calls: Record<string, { args: unknown; output: unknown; mutation: boolean }>;
  /** Synced tables with a query op (`engine.queries::<T>()`), by table name. */
  tables: Record<string, { row: unknown }>;
};

/** A subscription id that remembers its row type. */
export type Sub<R> = number & { readonly __row?: R };

export type CollectionName<O extends OpsShape> = keyof O["collections"] & string;
export type CallName<O extends OpsShape> = keyof O["calls"] & string;
export type Row<O extends OpsShape, K extends CollectionName<O>> = O["collections"][K]["row"];
export type TableName<O extends OpsShape> = keyof O["tables"] & string;
export type TableRow<O extends OpsShape, T extends TableName<O>> = O["tables"][T]["row"];

const EMPTY: readonly never[] = Object.freeze([]);

export class Store<O extends OpsShape = OpsShape> {
  #backend: Backend;
  #next = 1;
  #snapshots = new Map<number, readonly unknown[]>();
  #listeners = new Map<number, Set<() => void>>();
  /** Every client event, for logging. Errors are also `console.warn`ed. */
  onEvent: (e: ClientEvent) => void = () => {};

  /** A wasm `JsClient` in this thread, talking to the server over `transport`. */
  constructor(client: ClientLike, transport: Transport);
  /** Any other backend (`connect` builds one for a Worker). It gets the Store's event sink. */
  constructor(backend: (emit: (e: BackendEvent) => void) => Backend);
  constructor(a: ClientLike | ((emit: (e: BackendEvent) => void) => Backend), transport?: Transport) {
    const emit = (e: BackendEvent) => this.#deliver(e);
    this.#backend = typeof a === "function" ? a(emit) : new Engine(a, transport!, emit);
  }

  /** Watch a collection. Its cached rows follow at once: synchronously in this thread. */
  subscribe<K extends CollectionName<O>>(op: K, args: O["collections"][K]["args"]): Sub<Row<O, K>> {
    return this.#open(op, args, false);
  }

  /**
   * Like `subscribe`, but never fetches: for tables kept current by sync.
   * Fires whenever a pull (or any other reply) changes the rows.
   */
  watch<K extends CollectionName<O>>(op: K, args: O["collections"][K]["args"]): Sub<Row<O, K>> {
    return this.#open(op, args, true);
  }

  unsubscribe(sub: number) {
    this.#snapshots.delete(sub);
    this.#listeners.delete(sub);
    this.#fire(this.#backend.unsubscribe(sub));
  }

  /** Same array until the next change: safe as a useSyncExternalStore snapshot. */
  get<R>(sub: Sub<R>): readonly R[] {
    return (this.#snapshots.get(sub) ?? EMPTY) as readonly R[];
  }

  /** Called after every change to `sub`'s rows. Returns the unlisten function. */
  listen(sub: number, cb: () => void): () => void {
    let set = this.#listeners.get(sub);
    if (!set) this.#listeners.set(sub, (set = new Set()));
    const listeners = set;
    listeners.add(cb);
    return () => void listeners.delete(cb);
  }

  /** Call an op on the server. Mutations refetch subscriptions and pull. */
  async call<K extends CallName<O>>(op: K, args: O["calls"][K]["args"]): Promise<O["calls"][K]["output"]> {
    return (await this.#backend.call(op, args)) as O["calls"][K]["output"];
  }

  /** Run a query against the local cache. */
  async queryLocal<K extends CallName<O>>(op: K, args: O["calls"][K]["args"]): Promise<O["calls"][K]["output"]> {
    return (await this.#backend.queryLocal(op, args)) as O["calls"][K]["output"];
  }

  /**
   * Query a synced table's rows in the local cache, once. `select` narrows
   * the result type to those columns.
   */
  async query<T extends TableName<O>, const S extends keyof TableRow<O, T> = keyof TableRow<O, T>>(
    table: T,
    q: TableQuery<TableRow<O, T>, S> = {},
  ): Promise<Selected<TableRow<O, T>, S>[]> {
    return (await this.#backend.queryLocal(queryOp(table), q)) as Selected<TableRow<O, T>, S>[];
  }

  /**
   * `query`, kept current: a subscription that re-runs whenever a pull
   * writes to the table, and fires only when its own rows change.
   */
  live<T extends TableName<O>, const S extends keyof TableRow<O, T> = keyof TableRow<O, T>>(
    table: T,
    q: TableQuery<TableRow<O, T>, S> = {},
  ): Sub<Selected<TableRow<O, T>, S>> {
    return this.#open(queryOp(table), q, true);
  }

  /** Re-request every subscription and pull synced tables (reconnect, focus, ...). */
  refetch() {
    this.#fire(this.#backend.refetch());
  }

  dispose() {
    this.#fire(this.#backend.dispose());
  }

  #open(op: string, args: unknown, local: boolean): number {
    const sub = this.#next++;
    this.#snapshots.set(sub, EMPTY);
    this.#fire(this.#backend.subscribe(sub, op, args, local));
    return sub;
  }

  #deliver(e: BackendEvent) {
    if (e.type === "rows" || e.type === "changed") {
      if (!this.#snapshots.has(e.sub)) return; // unsubscribed meanwhile
      this.#snapshots.set(e.sub, e.rows);
      this.#listeners.get(e.sub)?.forEach((cb) => cb());
      if (e.type === "rows") return;
    }
    const ev: ClientEvent = e.type === "changed" ? { type: "changed", sub: e.sub } : e;
    if (ev.type === "error") console.warn(`tandem: subscription ${ev.sub}: ${ev.message}`);
    if (ev.type === "failed") console.warn(`tandem: ${ev.op}: ${ev.message}`);
    this.onEvent(ev);
  }

  // A remote backend returns promises for fire-and-forget methods; they only
  // reject when the worker is gone, which `connect` reports once, itself.
  #fire(result: unknown) {
    if (result instanceof Promise) result.catch(() => {});
  }
}

/** What `serve` exposes in the worker: a Backend, plus `open`. */
export type HostApi = Backend & { open(params: unknown): Promise<void> };

/**
 * A Store whose client runs in a Worker started with `serve` (worker.ts).
 * `params` go to the worker's `open`. Resolves once the client is open.
 * Pass a Worker to have `dispose` terminate it, or any `Port` (a MessagePort
 * to a worker another tab owns, say) to leave it running.
 */
export async function connect<O extends OpsShape, P = unknown>(worker: Worker | Port, params: P): Promise<Store<O>> {
  let emit!: (e: BackendEvent) => void;
  const remote = rpc<HostApi>(worker, (e) => emit(e as BackendEvent));
  const store = new Store<O>((sink) => {
    emit = sink;
    return {
      subscribe: remote.subscribe,
      unsubscribe: remote.unsubscribe,
      call: remote.call,
      queryLocal: remote.queryLocal,
      refetch: remote.refetch,
      dispose: () => {
        void remote.dispose().catch(() => {});
        disconnect(remote);
        if (isWorker(worker)) worker.terminate();
      },
    };
  });
  if (isWorker(worker)) {
    // A crashed worker never replies: reject what's pending, and say so once.
    const fail = (message: string) => {
      disconnect(remote);
      emit({ type: "failed", op: "worker", message });
    };
    worker.addEventListener("error", (e) => fail(e.message || "worker crashed"));
    worker.addEventListener("messageerror", () => fail("worker sent a message that couldn't be read"));
  }
  try {
    await remote.open(params);
  } catch (err) {
    store.dispose();
    throw err;
  }
  return store;
}

const isWorker = (w: Worker | Port): w is Worker => typeof Worker !== "undefined" && w instanceof Worker;
