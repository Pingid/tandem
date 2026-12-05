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
//
//   // ...and `engine.writes::<T>()`: writes, on the cache at once, then checked by the server
//   await store.update("media", { where: { id }, set: { title: "Alien³" } });

import { Engine, type Backend, type BackendEvent, type ClientEvent, type ClientLike, type Transport } from "./engine.ts";
import {
  queryOp,
  writeOp,
  type Delete,
  type Selected,
  type TableQuery,
  type Update,
  type Upsert,
  type Written,
} from "./query.ts";
import { HOST, channelPort, hold, locks, tabLock, type ChannelMsg } from "./channel.ts";
import { connect as rpc, disconnect, type Port, type Remote } from "./rpc.ts";

export { httpTransport, webSocketTransport, type Backend, type ClientEvent, type ClientLike, type Transport } from "./engine.ts";
export type { Cond, Delete, Dir, OrderBy, Selected, TableQuery, Update, Upsert, Where, Written } from "./query.ts";

/** What every app's generated `Ops` looks like. */
export type OpsShape = {
  collections: Record<string, { args: unknown; row: unknown }>;
  calls: Record<string, { args: unknown; output: unknown; mutation: boolean }>;
  /** Synced tables with a query op (`engine.queries`) or a write op (`engine.writes`), by name. */
  tables: Record<string, { row: unknown; insert: unknown; key: string; query: boolean; write: boolean }>;
};

/** A subscription id that remembers its row type. */
export type Sub<R> = number & { readonly __row?: R };

export type CollectionName<O extends OpsShape> = keyof O["collections"] & string;
export type CallName<O extends OpsShape> = keyof O["calls"] & string;
export type Row<O extends OpsShape, K extends CollectionName<O>> = O["collections"][K]["row"];
type Flagged<O extends OpsShape, F extends "query" | "write"> = {
  [K in keyof O["tables"]]: O["tables"][K][F] extends true ? K : never;
}[keyof O["tables"]] &
  string;
/** Tables with a query op. */
export type TableName<O extends OpsShape> = Flagged<O, "query">;
/** Tables with a write op. */
export type WritableName<O extends OpsShape> = Flagged<O, "write">;
type AnyTable<O extends OpsShape> = keyof O["tables"] & string;
export type TableRow<O extends OpsShape, T extends AnyTable<O>> = O["tables"][T]["row"];
/** A row to insert: columns the database can fill in are optional. */
export type TableInsert<O extends OpsShape, T extends AnyTable<O>> = O["tables"][T]["insert"];
/** The primary key's column names. */
export type TableKey<O extends OpsShape, T extends AnyTable<O>> = O["tables"][T]["key"] & keyof TableRow<O, T>;

const EMPTY: readonly never[] = Object.freeze([]);

const list = <T>(x: T | readonly T[]): readonly T[] => (Array.isArray(x) ? x : [x]) as readonly T[];

export class Store<O extends OpsShape = OpsShape> {
  #backend: Backend;
  #next = 1;
  #snapshots = new Map<number, readonly unknown[]>();
  /** What each subscription is, to subscribe again after a reset. */
  #opened = new Map<number, { op: string; args: unknown; local: boolean }>();
  #listeners = new Map<number, Set<() => void>>();
  /** Every client event, for logging. Errors are also `console.warn`ed. */
  onEvent: (e: ClientEvent) => void = () => {};

  /** A wasm `JsClient` in this thread, talking to the server over `transport`. */
  constructor(client: ClientLike, transport: Transport);
  /** Any other backend (`connect` builds one for a Worker). It gets the Store's event sink. */
  constructor(backend: (emit: (e: BackendEvent) => void) => Backend);
  constructor(a: ClientLike | ((emit: (e: BackendEvent) => void) => Backend), transport?: Transport) {
    const emit = (e: BackendEvent) => this.#deliver(e);
    this.#backend = typeof a === "function" ? a(emit) : new Engine(a, transport!).connect(emit, { owner: true });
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
    this.#opened.delete(sub);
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

  // ---- writes: on the cache at once, then confirmed (or taken back) by the server ----

  /** Insert rows; fails if a key exists. Resolves with the rows as stored (defaults filled in). */
  async insert<T extends WritableName<O>>(
    table: T,
    rows: TableInsert<O, T> | readonly TableInsert<O, T>[],
  ): Promise<TableRow<O, T>[]> {
    return (await this.#write<T>(table, { insert: list(rows) })).rows;
  }

  /** Insert rows, or change the given columns of the ones that exist. */
  async upsert<T extends WritableName<O>>(
    table: T,
    rows:
      | Upsert<TableRow<O, T>, TableInsert<O, T>, TableKey<O, T>>
      | readonly Upsert<TableRow<O, T>, TableInsert<O, T>, TableKey<O, T>>[],
  ): Promise<TableRow<O, T>[]> {
    return (await this.#write<T>(table, { upsert: list(rows) })).rows;
  }

  /** Set columns on every row matching `where` (`{}`: all of yours). Resolves with the changed rows. */
  async update<T extends WritableName<O>>(
    table: T,
    change: Update<TableRow<O, T>, TableKey<O, T>>,
  ): Promise<TableRow<O, T>[]> {
    return (await this.#write<T>(table, { update: change })).rows;
  }

  /** Delete every row matching `where`. Resolves with how many went. */
  async delete<T extends WritableName<O>>(table: T, change: Delete<TableRow<O, T>>): Promise<number> {
    return (await this.#write<T>(table, { delete: change })).removed.length;
  }

  async #write<T extends WritableName<O>>(table: T, w: unknown): Promise<Written<TableRow<O, T>>> {
    return (await this.#backend.call(writeOp(table), w)) as Written<TableRow<O, T>>;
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
    this.#opened.set(sub, { op, args, local });
    this.#fire(this.#backend.subscribe(sub, op, args, local));
    return sub;
  }

  #deliver(e: BackendEvent) {
    if (e.type === "reset") {
      // A new backend (another tab took over): it knows none of our subscriptions.
      for (const [sub, s] of this.#opened) this.#fire(this.#backend.subscribe(sub, s.op, s.args, s.local));
      return;
    }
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
export type HostApi = Backend & {
  /** Open the client with the app's params; with `channel`, also serve every tab there. */
  open(params: unknown, channel?: string): Promise<void>;
};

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

/**
 * A Store whose client runs in a Worker shared by every tab of the app, so
 * they all use one OPFS database (only one context may own it). Tabs elect a
 * leader with a Web Lock; the leader starts the worker (`worker()`, running
 * `serve`) and every tab, the leader included, talks to it over a
 * BroadcastChannel. When the leader tab closes, the next one takes over:
 * Stores subscribe again by themselves, and calls in flight at that moment
 * fail (their writes may or may not have landed; sync makes either safe).
 *
 *   const store = await connectShared<Ops>({
 *     name: `media-${user}`, // one database per name
 *     worker: () => new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
 *     params: { user },
 *   });
 */
export async function connectShared<O extends OpsShape, P = unknown>(opts: {
  name: string;
  worker: () => Worker;
  params: P;
}): Promise<Store<O>> {
  const channel = `tandem:${opts.name}`;
  const me = crypto.randomUUID();
  await hold(tabLock(channel, me)); // the host cleans up after us once it's free
  const bc = new BroadcastChannel(channel);
  const port = channelPort(bc, me, HOST);
  let emit: (e: BackendEvent) => void = () => {};
  const remoteFor = () => rpc<HostApi>(port, (e) => emit(e as BackendEvent));
  let remote: Remote<HostApi> = remoteFor();
  let host: string | undefined;
  let ready!: () => void;
  const first = new Promise<void>((r) => (ready = r));

  bc.onmessage = (e: MessageEvent<ChannelMsg>) => {
    const m = e.data;
    if ("ready" in m) {
      if (m.ready === host) return;
      if (host !== undefined) {
        // A new leader: the old one's calls will never be answered.
        disconnect(remote);
        remote = remoteFor();
        emit({ type: "reset" });
      }
      host = m.ready;
      ready();
    } else if ("to" in m && m.to === me) {
      port.deliver(m.msg);
    }
  };
  bc.postMessage({ hello: me } satisfies ChannelMsg);
  // Lead when nobody else does; the lock is ours until this tab closes.
  void locks().request(channel, () => lead(opts.worker, opts.params, channel));

  const store = new Store<O>((sink) => {
    emit = sink;
    return {
      subscribe: (sub, op, args, local) => remote.subscribe(sub, op, args, local),
      unsubscribe: (sub) => remote.unsubscribe(sub),
      call: (op, args) => remote.call(op, args),
      queryLocal: (op, args) => remote.queryLocal(op, args),
      refetch: () => remote.refetch(),
      dispose: () => {
        void remote.dispose().catch(() => {});
        disconnect(remote);
        bc.close();
      },
    };
  });
  await first;
  return store;
}

/**
 * The leader's job: keep a worker serving `channel`. Opening can fail while
 * the previous leader's worker still holds the database: retry, backing off.
 * A worker that crashes is replaced. Gives up (and the lock) after 10 failed
 * opens in a row, so another tab can try.
 */
async function lead(make: () => Worker, params: unknown, channel: string): Promise<void> {
  for (let failures = 0; failures < 10; ) {
    const worker = make();
    const remote = rpc<HostApi>(worker);
    const crashed = new Promise<string>((resolve) =>
      worker.addEventListener("error", (e) => resolve(e.message || "worker failed")),
    );
    try {
      await Promise.race([remote.open(params, channel), crashed.then((m) => Promise.reject(new Error(m)))]);
      failures = 0;
      console.warn(`tandem: worker crashed (${await crashed}); starting another`);
    } catch (err) {
      failures++;
      console.warn(`tandem: worker didn't open (${err instanceof Error ? err.message : err}); retrying`);
      await new Promise((r) => setTimeout(r, Math.min(100 * 2 ** failures, 2000)));
    }
    disconnect(remote);
    worker.terminate();
  }
}
