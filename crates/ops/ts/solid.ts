// Solid adapter (optional): a subscription tied to the calling component.
//
//   const movies = useCollection(store, "media.my_movies", {});
//   <For each={movies()}>{(m) => <li>{m.title}</li>}</For>

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { CollectionName, OpsShape, Row, Store } from "./store.ts";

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
  const sub = local ? store.watch(op, args) : store.subscribe(op, args);
  const [rows, setRows] = createSignal(store.get(sub));
  const stop = store.listen(sub, () => setRows(() => store.get(sub)));
  onCleanup(() => {
    stop();
    store.unsubscribe(sub);
  });
  return rows;
}
