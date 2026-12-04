// React adapter (optional): a subscription tied to the calling component.
//
//   const movies = useCollection(store, "media.my_movies", {});
//   return <ul>{movies.map((m) => <li key={m.id}>{m.title}</li>)}</ul>;

import { useEffect, useState } from "react";
import type { CollectionName, OpsShape, Row, Store } from "./store.ts";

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
  const key = JSON.stringify(args);
  const [rows, setRows] = useState<readonly Row<O, K>[]>(EMPTY);
  useEffect(() => {
    const sub = local ? store.watch(op, args) : store.subscribe(op, args);
    setRows(store.get(sub));
    const stop = store.listen(sub, () => setRows(store.get(sub)));
    return () => {
      stop();
      store.unsubscribe(sub);
    };
  }, [store, op, key, local]);
  return rows;
}
