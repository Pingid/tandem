// What the app holds: one typed client for reads, writes and calls, whether
// the wasm client runs in this thread, in a Worker, or in a Worker shared by
// every tab. Typed by the app's generated `Api`.
//
//   const db = await open<Api>({ name: `media-${user}`, worker: () => new Worker(...), params: { user } });
//
//   const movies = db.media.live({ where: { kind: 0 }, orderBy: { title: "asc" } });
//   movies.sub(() => render(movies.rows));        // movies.close() when done
//
//   await db.media.insert({ id, kind: 0, title: "Alien" });
//   await db.media.update({ id }, { title: "Alien³" });
//   await db.call("media.add", { ... });             // an op on the server
//   const rows = await db.sql<{ n: number }>`SELECT count(*) AS n FROM media WHERE kind = ${kind}`;
//   db.refresh();                                    // now, rather than in the background

import {
  Host,
  type Backend,
  type BackendEvent,
  type ClientEvent,
  type ClientLike,
  type Transport,
} from "./host.ts";
import {
  getOp,
  queryOp,
  writeOp,
  type Selected,
  type TableQuery,
  type Upsert,
  type Where,
  type Written,
} from "./query.ts";
import {
  HOST,
  channelPort,
  hold,
  locks,
  tabLock,
  type ChannelMsg,
} from "./channel.ts";
import { connect as rpc, disconnect, type Port, type Remote } from "./rpc.ts";

export {
  httpTransport,
  webSocketTransport,
  type Backend,
  type ClientEvent,
  type ClientLike,
  type Transport,
} from "./host.ts";
export type {
  Cond,
  Dir,
  OrderBy,
  Selected,
  TableQuery,
  Upsert,
  Where,
  Written,
} from "./query.ts";

/** What every app's generated `Api` looks like. */
export type ApiShape = {
  views: Record<string, { args: unknown; row: unknown }>;
  calls: Record<string, { args: unknown; output: unknown; mutation: boolean }>;
  /** Synced tables with a query op (`engine.queries`) or a write op (`engine.writes`), by name. */
  tables: Record<
    string,
    {
      row: unknown;
      insert: unknown;
      key: string;
      query: boolean;
      write: boolean;
      get: boolean;
    }
  >;
  /** Whether the api has `tandem::sql()`: `db.sql`. */
  sql: boolean;
};

export type ViewName<O extends ApiShape> = keyof O["views"] & string;
export type CallName<O extends ApiShape> = keyof O["calls"] & string;
export type Row<
  O extends ApiShape,
  K extends ViewName<O>,
> = O["views"][K]["row"];
type AnyTable<O extends ApiShape> = keyof O["tables"] & string;
export type TableRow<
  O extends ApiShape,
  T extends AnyTable<O>,
> = O["tables"][T]["row"];
/** A row to insert: columns filled in for you (scope, defaults, nullable) are optional. */
export type TableInsert<
  O extends ApiShape,
  T extends AnyTable<O>,
> = O["tables"][T]["insert"];
/** The primary key's column names. */
export type TableKey<
  O extends ApiShape,
  T extends AnyTable<O>,
> = O["tables"][T]["key"] & keyof TableRow<O, T>;

/** Where sync stands (`status()`). */
export type Status = { unsynced: number; synced: boolean };

// ---- live handles ------------------------------------------------------------------

/**
 * Rows kept current: a live table query or a view. `rows` is the same
 * array until the next change, so it suits `useSyncExternalStore` as is:
 * `useSyncExternalStore(h.subscribe, h.getSnapshot)`.
 */
export class Live<R> {
  get: () => readonly R[];

  #listen: (cb: () => void) => () => void;
  #close: () => void;

  /** @internal Made by the client. */
  constructor(
    get: () => readonly R[],
    listen: (cb: () => void) => () => void,
    close: () => void,
  ) {
    this.get = get;
    this.#listen = listen;
    this.#close = close;
  }

  get rows(): readonly R[] {
    return this.get();
  }

  /** Called after every change. Returns the unlisten function. */
  sub(cb: () => void): () => void {
    return this.#listen(cb);
  }

  /** `listen` and `rows`, as `useSyncExternalStore` wants them (pre-bound). */
  readonly subscribe = (cb: () => void) => this.sub(cb);
  readonly getSnapshot = () => this.rows;

  /** Stop: no more changes, and the client forgets the query. */
  close(): void {
    this.#close();
  }
}

// `using rows = db.media.live(...)` where the runtime has explicit resource management.
const dispose = (Symbol as { dispose?: symbol }).dispose;
if (dispose)
  Object.defineProperty(Live.prototype, dispose, {
    value(this: Live<unknown>) {
      this.close();
    },
  });

// ---- tables ------------------------------------------------------------------------

/** Reads on a synced table with `engine.queries`: from the client's own SQLite. */
export type ReadTable<R> = {
  /** The matching rows, once. `select` narrows the row type. */
  query<const S extends keyof R = keyof R>(
    q?: TableQuery<R, S>,
  ): Promise<Selected<R, S>[]>;
  /** The matching rows, kept current: re-run on every change to the table. */
  live<const S extends keyof R = keyof R>(
    q?: TableQuery<R, S>,
  ): Live<Selected<R, S>>;
};

/** Writes on a synced table with `engine.writes`: to the client's own SQLite, synced in the background. */
export type WriteTable<R, I, K extends keyof R> = {
  /** New rows; fails if a key exists. Resolves with them as stored (scope, defaults filled in). */
  insert(rows: I | readonly I[]): Promise<R[]>;
  /** New rows whole; existing ones by key, changing only the columns given. */
  upsert(rows: Upsert<R, I, K> | readonly Upsert<R, I, K>[]): Promise<R[]>;
  /** Set columns (not the key or scope) on every row matching `where`. Resolves with the changed rows. */
  update(where: Where<R>, set: Partial<Omit<R, K>>): Promise<R[]>;
  /** Delete every row matching `where`. Resolves with how many went. */
  delete(where: Where<R>): Promise<number>;
};

/** An on-demand table (`engine.on_demand`): the client holds only the rows it asks for. */
export type GetTable<R, K extends keyof R> = {
  /**
   * One row by key, kept current while open: the cached row at once (if
   * held), the server's after a sync. Empty if there's no such row or it
   * isn't yours to read. Close it when done: the row is evicted a while after.
   */
  get(key: Pick<R, K>): Live<R>;
};

type TableOps<
  O extends ApiShape,
  T extends AnyTable<O>,
> = (O["tables"][T]["get"] extends true
  ? GetTable<TableRow<O, T>, TableKey<O, T>>
  : {}) &
  (O["tables"][T]["query"] extends true ? ReadTable<TableRow<O, T>> : {}) &
  (O["tables"][T]["write"] extends true
    ? WriteTable<TableRow<O, T>, TableInsert<O, T>, TableKey<O, T>>
    : {});

/** `db.media`, `db.people`, ...: one object per synced table. */
export type Tables<O extends ApiShape> = {
  readonly [T in AnyTable<O>]: TableOps<O, T>;
};

// ---- sql ---------------------------------------------------------------------------

/** The op `tandem::sql()` adds. */
export const SQL_OP = "sql";

/** A parameter: arrays and objects bind as JSON text, booleans as 1/0. */
export type SqlValue =
  | string
  | number
  | boolean
  | null
  | readonly unknown[]
  | { readonly [k: string]: unknown };

/**
 * Any read-only SQL against the client's own SQLite, as a tagged template:
 * each `${value}` is a bound parameter, never spliced into the text. Rows are
 * objects by column name, with values as SQLite holds them (booleans 0/1,
 * JSON columns as text). `R` is yours to state: nothing checks it.
 *
 *   const rows = await db.sql<{ title: string }>`SELECT title FROM media WHERE kind = ${kind}`;
 *   using live = db.sql.live<{ title: string }>`SELECT title FROM media ORDER BY title`;
 */
export type Sql = {
  /** The rows, once. */
  <R = Record<string, unknown>>(
    strings: TemplateStringsArray,
    ...values: SqlValue[]
  ): Promise<R[]>;
  /** The rows, kept current: re-run whenever a table the query reads changes. */
  live<R = Record<string, unknown>>(
    strings: TemplateStringsArray,
    ...values: SqlValue[]
  ): Live<R>;
};

/** The op's args: the text with `?1`, `?2`, ... for the values. */
export const sqlArgs = (
  strings: TemplateStringsArray,
  values: readonly SqlValue[],
) => ({
  sql: strings.reduce((text, part, i) => `${text}?${i}${part}`),
  params: values,
});

/** What `open` returns: the client's methods, plus one property per synced table (and `sql`, with `tandem::sql()`). */
export type Client<O extends ApiShape = ApiShape> = ClientCore<O> &
  Tables<O> &
  (O["sql"] extends true ? { readonly sql: Sql } : {});

// ---- the client --------------------------------------------------------------------

const EMPTY: readonly never[] = Object.freeze([]);

const list = <T>(x: T | readonly T[]): readonly T[] =>
  (Array.isArray(x) ? x : [x]) as readonly T[];

/**
 * The client's methods. Get one from `open` (or `local`), which also gives
 * it a property per synced table (`db.media`); `table(name)` is the same, for
 * a table whose name a method here already uses.
 */
export class ClientCore<O extends ApiShape = ApiShape> {
  #backend: Backend;
  #next = 1;
  #snapshots = new Map<number, readonly unknown[]>();
  /** What each subscription is, to subscribe again after a reset. */
  #opened = new Map<number, { op: string; args: unknown; local: boolean }>();
  #listeners = new Map<number, Set<() => void>>();
  #tables = new Map<string, unknown>();
  #sql: Sql = Object.assign(
    async (strings: TemplateStringsArray, ...values: SqlValue[]) =>
      (await this.#backend.queryLocal(
        SQL_OP,
        sqlArgs(strings, values),
      )) as never[],
    {
      live: (strings: TemplateStringsArray, ...values: SqlValue[]) =>
        this.#live<never>(SQL_OP, sqlArgs(strings, values), true),
    },
  );
  /** Every client event, for logging. Errors are also `console.warn`ed. */
  onEvent: (e: ClientEvent) => void = () => {};

  /** A wasm `JsClient` in this thread, talking to the server over `transport`. Prefer `local()`. */
  constructor(client: ClientLike, transport: Transport);
  /** Any other backend (`connect` builds one for a Worker). It gets the client's event sink. */
  constructor(backend: (emit: (e: BackendEvent) => void) => Backend);
  constructor(
    a: ClientLike | ((emit: (e: BackendEvent) => void) => Backend),
    transport?: Transport,
  ) {
    const emit = (e: BackendEvent) => this.#deliver(e);
    this.#backend =
      typeof a === "function"
        ? a(emit)
        : new Host(a, transport!).connect(emit, { owner: true });
    // `db.media`: a table, unless it's one of the methods here.
    return new Proxy(this, {
      get: (target, prop) => {
        if (typeof prop === "string" && !(prop in target)) {
          // Not thenable or JSON-able: `await` and JSON.stringify probe these.
          if (prop === "then" || prop === "toJSON") return undefined;
          // `db.sql`: a table named "sql" is still `db.table("sql")`.
          if (prop === "sql") return target.#sql;
          return target.table(prop as AnyTable<O>);
        }
        const v = Reflect.get(target, prop, target);
        return typeof v === "function" ? v.bind(target) : v;
      },
      set: (target, prop, value) => Reflect.set(target, prop, value, target),
    });
  }

  /** A synced table's reads and writes, by name (what `db.<name>` returns). */
  table<T extends AnyTable<O>>(name: T): TableOps<O, T> {
    let t = this.#tables.get(name);
    if (!t) this.#tables.set(name, (t = this.#table(name)));
    return t as TableOps<O, T>;
  }

  /**
   * Call an op. On the server by default; `{ local: true }` runs a query op
   * against the client's own SQLite instead.
   */
  async call<K extends CallName<O>>(
    op: K,
    args: O["calls"][K]["args"],
    { local = false }: { local?: boolean } = {},
  ): Promise<O["calls"][K]["output"]> {
    const out = local
      ? this.#backend.queryLocal(op, args)
      : this.#backend.call(op, args);
    return (await out) as O["calls"][K]["output"];
  }

  /**
   * A view (a server-side query whose rows the client caches), kept
   * current. For tables you don't sync: a synced table's `live` is the same
   * thing without the fetch. `{ fetch: false }` only watches the cache.
   */
  view<K extends ViewName<O>>(
    op: K,
    args: O["views"][K]["args"],
    { fetch = true }: { fetch?: boolean } = {},
  ): Live<Row<O, K>> {
    return this.#live(op, args, !fetch);
  }

  /** Sync now: push local writes, pull everyone else's, refresh views. */
  refresh(): void {
    this.#fire(this.#backend.refresh());
  }

  /** Whether everything written here has reached the server. */
  status(): Promise<Status> {
    return Promise.resolve(
      this.#backend.queryLocal("sync.status", {}),
    ) as Promise<Status>;
  }

  /** Shut the client down (and its worker, if it owns one). */
  close(): void {
    this.#fire(this.#backend.dispose());
  }

  #table(name: string) {
    const write = async (w: unknown) =>
      (await this.#backend.call(writeOp(name), w)) as Written<unknown>;
    return {
      query: async (q: unknown = {}) =>
        await this.#backend.queryLocal(queryOp(name), q),
      live: (q: unknown = {}) => this.#live(queryOp(name), q, true),
      get: (key: unknown) => this.#live(getOp(name), key, true),
      insert: async (rows: unknown) =>
        (await write({ insert: list(rows) })).rows,
      upsert: async (rows: unknown) =>
        (await write({ upsert: list(rows) })).rows,
      update: async (where: unknown, set: unknown) =>
        (await write({ update: { where, set } })).rows,
      delete: async (where: unknown) =>
        (await write({ delete: { where } })).removed.length,
    };
  }

  #live<R>(op: string, args: unknown, local: boolean): Live<R> {
    const sub = this.#next++;
    this.#snapshots.set(sub, EMPTY);
    this.#opened.set(sub, { op, args, local });
    this.#fire(this.#backend.subscribe(sub, op, args, local));
    return new Live<R>(
      () => (this.#snapshots.get(sub) ?? EMPTY) as readonly R[],
      (cb) => {
        let set = this.#listeners.get(sub);
        if (!set) this.#listeners.set(sub, (set = new Set()));
        const listeners = set;
        listeners.add(cb);
        return () => void listeners.delete(cb);
      },
      () => {
        if (!this.#opened.delete(sub)) return;
        this.#snapshots.delete(sub);
        this.#listeners.delete(sub);
        this.#fire(this.#backend.unsubscribe(sub));
      },
    );
  }

  #deliver(e: BackendEvent) {
    if (e.type === "reset") {
      // A new backend (another tab took over): it knows none of our subscriptions.
      for (const [sub, s] of this.#opened)
        this.#fire(this.#backend.subscribe(sub, s.op, s.args, s.local));
      return;
    }
    if (e.type === "rows" || e.type === "changed") {
      if (!this.#snapshots.has(e.sub)) return; // closed meanwhile
      this.#snapshots.set(e.sub, e.rows);
      this.#listeners.get(e.sub)?.forEach((cb) => cb());
      if (e.type === "rows") return;
    }
    const ev: ClientEvent =
      e.type === "changed" ? { type: "changed", sub: e.sub } : e;
    if (ev.type === "error")
      console.warn(`tandem: query ${ev.sub}: ${ev.message}`);
    if (ev.type === "failed") console.warn(`tandem: ${ev.op}: ${ev.message}`);
    this.onEvent(ev);
  }

  // A remote backend returns promises for fire-and-forget methods; they only
  // reject when the worker is gone, which `connect` reports once, itself.
  #fire(result: unknown) {
    if (result instanceof Promise) result.catch(() => {});
  }
}

/** A client whose wasm `JsClient` runs in this thread (tests, Deno, no worker). */
export function local<O extends ApiShape>(
  client: ClientLike,
  transport: Transport,
): Client<O> {
  return new ClientCore<O>(client, transport) as Client<O>;
}

/**
 * The client, in the best place available: a Worker shared by every tab of
 * the app where Web Locks and BroadcastChannel exist (one OPFS database for
 * all tabs: `connectShared`), else a Worker of its own (`connect`). `worker`
 * starts a Worker running `serve` (worker.ts); `params` go to its `open`.
 */
export async function open<O extends ApiShape, P = unknown>(opts: {
  /** One database (and one shared worker) per name: put the user in it. */
  name: string;
  worker: () => Worker;
  params: P;
}): Promise<Client<O>> {
  const shared =
    typeof BroadcastChannel !== "undefined" &&
    !!(globalThis.navigator as { locks?: unknown } | undefined)?.locks;
  return shared
    ? connectShared<O, P>(opts)
    : connect<O, P>(opts.worker(), opts.params);
}

/** What `serve` exposes in the worker: a Backend, plus `open`. */
export type HostApi = Backend & {
  /** Open the client with the app's params; with `channel`, also serve every tab there. */
  open(params: unknown, channel?: string): Promise<void>;
};

/**
 * A client that runs in a Worker started with `serve` (worker.ts).
 * `params` go to the worker's `open`. Resolves once the client is open.
 * Pass a Worker to have `dispose` terminate it, or any `Port` (a MessagePort
 * to a worker another tab owns, say) to leave it running.
 */
export async function connect<O extends ApiShape, P = unknown>(
  worker: Worker | Port,
  params: P,
): Promise<Client<O>> {
  let emit!: (e: BackendEvent) => void;
  const remote = rpc<HostApi>(worker, (e) => emit(e as BackendEvent));
  const store = new ClientCore<O>((sink) => {
    emit = sink;
    return {
      subscribe: remote.subscribe,
      unsubscribe: remote.unsubscribe,
      call: remote.call,
      queryLocal: remote.queryLocal,
      refresh: remote.refresh,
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
    worker.addEventListener("error", (e) =>
      fail(e.message || "worker crashed"),
    );
    worker.addEventListener("messageerror", () =>
      fail("worker sent a message that couldn't be read"),
    );
  }
  try {
    await remote.open(params);
  } catch (err) {
    store.close();
    throw err;
  }
  return store as Client<O>;
}

const isWorker = (w: Worker | Port): w is Worker =>
  typeof Worker !== "undefined" && w instanceof Worker;

/**
 * A client that runs in a Worker shared by every tab of the app, so
 * they all use one OPFS database (only one context may own it). Tabs elect a
 * leader with a Web Lock; the leader starts the worker (`worker()`, running
 * `serve`) and every tab, the leader included, talks to it over a
 * BroadcastChannel. When the leader tab closes, the next one takes over:
 * Clients subscribe again by themselves, and calls in flight at that moment
 * fail (their writes may or may not have landed; sync makes either safe).
 *
 *   const store = await connectShared<Api>({
 *     name: `media-${user}`, // one database per name
 *     worker: () => new Worker(new URL("./worker.ts", import.meta.url), { type: "module" }),
 *     params: { user },
 *   });
 */
export async function connectShared<O extends ApiShape, P = unknown>(opts: {
  name: string;
  worker: () => Worker;
  params: P;
}): Promise<Client<O>> {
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

  const store = new ClientCore<O>((sink) => {
    emit = sink;
    return {
      subscribe: (sub, op, args, local) =>
        remote.subscribe(sub, op, args, local),
      unsubscribe: (sub) => remote.unsubscribe(sub),
      call: (op, args) => remote.call(op, args),
      queryLocal: (op, args) => remote.queryLocal(op, args),
      refresh: () => remote.refresh(),
      dispose: () => {
        void remote.dispose().catch(() => {});
        disconnect(remote);
        bc.close();
      },
    };
  });
  await first;
  return store as Client<O>;
}

/**
 * The leader's job: keep a worker serving `channel`. Opening can fail while
 * the previous leader's worker still holds the database: retry, backing off.
 * A worker that crashes is replaced. Gives up (and the lock) after 10 failed
 * opens in a row, so another tab can try.
 */
async function lead(
  make: () => Worker,
  params: unknown,
  channel: string,
): Promise<void> {
  for (let failures = 0; failures < 10; ) {
    const worker = make();
    const remote = rpc<HostApi>(worker);
    const crashed = new Promise<string>((resolve) =>
      worker.addEventListener("error", (e) =>
        resolve(e.message || "worker failed"),
      ),
    );
    try {
      await Promise.race([
        remote.open(params, channel),
        crashed.then((m) => Promise.reject(new Error(m))),
      ]);
      failures = 0;
      console.warn(
        `tandem: worker crashed (${await crashed}); starting another`,
      );
    } catch (err) {
      failures++;
      console.warn(
        `tandem: worker didn't open (${err instanceof Error ? err.message : err}); retrying`,
      );
      await new Promise((r) =>
        setTimeout(r, Math.min(100 * 2 ** failures, 2000)),
      );
    }
    disconnect(remote);
    worker.terminate();
  }
}
