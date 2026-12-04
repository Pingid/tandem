// Tabs and the leader's worker, over one BroadcastChannel (see
// `connectShared` in client.ts). Every message names who it's from and for,
// so each tab gets its own `rpc` connection on the shared channel.

import type { Port } from "./rpc.ts";

export type ChannelMsg =
  /** A tab is listening (its id): any host, say you're there. */
  | { hello: string }
  /** A host is serving (its id). A new id means a new leader: subscribe again. */
  | { ready: string }
  | { from: string; to: string; msg: unknown };

/** The worker's name on the channel. */
export const HOST = "host";

/** The lock a tab holds while it lives; the host waits on it to clean up after the tab. */
export const tabLock = (channel: string, tab: string) => `${channel}:tab:${tab}`;

/** A Port to `peer` over `bc`. The channel's owner routes messages for `me` in with `deliver`. */
export function channelPort(bc: BroadcastChannel, me: string, peer: string): Port & { deliver(msg: unknown): void } {
  const listeners = new Set<(e: MessageEvent) => void>();
  return {
    postMessage: (msg) => bc.postMessage({ from: me, to: peer, msg } satisfies ChannelMsg),
    addEventListener: (_, l) => void listeners.add(l),
    removeEventListener: (_, l) => void listeners.delete(l),
    deliver: (msg) => listeners.forEach((l) => l(new MessageEvent("message", { data: msg }))),
  };
}

/** The part of the Web Locks API this needs (typed here: not every TS lib has it). */
interface Locks {
  request(name: string, callback: () => unknown): Promise<unknown>;
}

/** `navigator.locks`, or a clear error where there's none (old browsers, Node). */
export function locks(): Locks {
  const l = (globalThis.navigator as { locks?: Locks } | undefined)?.locks;
  if (!l) throw new Error("tandem: sharing a worker between tabs needs Web Locks (navigator.locks)");
  return l;
}

/** Hold a Web Lock for as long as this context lives. Resolves once held. */
export function hold(name: string): Promise<void> {
  return new Promise((held) => {
    void locks().request(name, () => {
      held();
      return new Promise(() => {});
    });
  });
}
