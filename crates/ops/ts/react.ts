// React adapter (optional): subscriptions tied to the calling component.
//
//   const movies = useCollection(store, "media.my_movies", {});
//   const titles = useQuery(store, "media", { select: ["title"], orderBy: { title: "asc" } });
//   return <ul>{movies.map((m) => <li key={m.id}>{m.title}</li>)}</ul>;

import { useEffect, useState } from "react";
import type { TableQuery } from "./query.ts";
import type { CollectionName, OpsShape, Row, Selected, Store, Sub, TableName, TableRow } from "./store.ts";

const EMPTY: readonly never[] = Object.freeze([]);

/**
 * Subscribe while the component is mounted; args are compared by value. The
 * rows: the cache first, then whatever the server says. `local` watches
 * without fetching, for synced tables.
 *
 * Subscribes in an effect, not during render, so StrictMode's double mount
 * and abandoned renders can't leak subscriptions. The cost: the first render
 * is empty, the next has the cache.
 */
export function useCollection<O extends OpsShape, K extends CollectionName<O>>(
  store: Store<O>,
  op: K,
  args: O["collections"][K]["args"],
  { local = false }: { local?: boolean } = {},
): readonly Row<O, K>[] {
  return useSub(store, () => (local ? store.watch(op, args) : store.subscribe(op, args)), [op, JSON.stringify(args), local]);
}

/**
 * A live table query (`store.live`) while the component is mounted; the
 * query is compared by value. Re-runs whenever a pull writes to the table.
 */
export function useQuery<
  O extends OpsShape,
  T extends TableName<O>,
  const S extends keyof TableRow<O, T> = keyof TableRow<O, T>,
>(store: Store<O>, table: T, q: TableQuery<TableRow<O, T>, S> = {}): readonly Selected<TableRow<O, T>, S>[] {
  return useSub(store, () => store.live(table, q), [table, JSON.stringify(q)]);
}

/** Open a subscription in an effect (see `useCollection`), keyed by `deps`. */
function useSub<O extends OpsShape, R>(store: Store<O>, open: () => Sub<R>, deps: unknown[]): readonly R[] {
  const [rows, setRows] = useState<readonly R[]>(EMPTY);
  useEffect(() => {
    const sub = open();
    setRows(store.get(sub));
    const stop = store.listen(sub, () => setRows(store.get(sub)));
    return () => {
      stop();
      store.unsubscribe(sub);
    };
  }, [store, ...deps]);
  return rows;
}
