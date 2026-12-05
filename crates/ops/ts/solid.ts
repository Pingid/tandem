// Solid adapter (optional): subscriptions tied to the calling component.
//
//   const movies = useCollection(store, "media.my_movies", {});
//   const titles = useQuery(store, "media", { select: ["title"], orderBy: { title: "asc" } });
//   <For each={movies()}>{(m) => <li>{m.title}</li>}</For>

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { TableQuery } from "./query.ts";
import type { CollectionName, OpsShape, Row, Selected, Store, Sub, TableName, TableRow } from "./store.ts";

/**
 * Subscribe while the calling component (or root) lives. The rows, as a
 * signal: the cache first, then whatever the server says. `local` watches
 * without fetching, for synced tables.
 */
export function useCollection<O extends OpsShape, K extends CollectionName<O>>(
  store: Store<O>,
  op: K,
  args: O["collections"][K]["args"],
  { local = false }: { local?: boolean } = {},
): Accessor<readonly Row<O, K>[]> {
  return track(store, local ? store.watch(op, args) : store.subscribe(op, args));
}

/**
 * A live table query (`store.live`) while the calling component lives: the
 * rows as a signal, re-run whenever a pull writes to the table.
 */
export function useQuery<
  O extends OpsShape,
  T extends TableName<O>,
  const S extends keyof TableRow<O, T> = keyof TableRow<O, T>,
>(store: Store<O>, table: T, q: TableQuery<TableRow<O, T>, S> = {}): Accessor<readonly Selected<TableRow<O, T>, S>[]> {
  return track(store, store.live(table, q));
}

/** `sub`'s rows as a signal; unsubscribes on cleanup. */
function track<O extends OpsShape, R>(store: Store<O>, sub: Sub<R>): Accessor<readonly R[]> {
  const [rows, setRows] = createSignal(store.get(sub));
  const stop = store.listen(sub, () => setRows(() => store.get(sub)));
  onCleanup(() => {
    stop();
    store.unsubscribe(sub);
  });
  return rows;
}
