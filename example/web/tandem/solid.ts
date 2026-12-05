// Solid adapter (optional): live rows tied to the calling component.
//
//   const movies = useLive(() => db.media.live({ where: { kind: 0 } }));
//   <For each={movies()}>{(m) => <li>{m.title}</li>}</For>

import { createSignal, onCleanup, type Accessor } from "solid-js";
import type { Live } from "./store.ts";

/**
 * Open a live query (or collection) for as long as the calling component
 * (or root) lives: its rows as a signal, closed on cleanup.
 */
export function useLive<R>(open: () => Live<R>): Accessor<readonly R[]> {
  const live = open();
  const [rows, setRows] = createSignal(live.rows);
  const stop = live.listen(() => setRows(() => live.rows));
  onCleanup(() => {
    stop();
    live.close();
  });
  return rows;
}
