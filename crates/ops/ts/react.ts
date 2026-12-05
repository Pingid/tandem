// React adapter (optional): live rows tied to the calling component.
//
//   const movies = useLive(() => db.media.live({ where: { kind } }), [kind]);
//   return <ul>{movies.map((m) => <li key={m.id}>{m.title}</li>)}</ul>;

import { useEffect, useState } from "react";
import type { Live } from "./store.ts";

const EMPTY: readonly never[] = Object.freeze([]);

/**
 * Open a live query (or collection) while the component is mounted, again
 * whenever `deps` change; its rows, re-rendering on every change.
 *
 * Opens in an effect, not during render, so StrictMode's double mount and
 * abandoned renders can't leak queries. The cost: the first render is empty.
 */
export function useLive<R>(open: () => Live<R>, deps: readonly unknown[] = []): readonly R[] {
  const [rows, setRows] = useState<readonly R[]>(EMPTY);
  useEffect(() => {
    const live = open();
    setRows(live.rows);
    const stop = live.listen(() => setRows(live.rows));
    return () => {
      stop();
      live.close();
    };
    // `open` is a fresh closure each render: `deps` say when it means something new.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return rows;
}
