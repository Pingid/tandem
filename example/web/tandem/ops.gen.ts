// Generated from the app's `ops()` by tandem. Do not edit by hand.

/**
 * A plain query: a projection, runnable locally or remotely.
 */
export type Movies = Record<symbol, never>;
export type Movie = { id: string, title: string, };
export type AddMedia = { id: string, kind: number, title: string, };
export type RemoveMedia = { id: string, };
/**
 * The user's movies.
 */
export type MyMovies = Record<symbol, never>;
/**
 * A full row: what collections cache.
 */
export type Media = { id: string, user_id: string, kind: number, title: string, };
/**
 * All the user's media: overlaps `MyMovies`.
 */
export type MyMedia = Record<symbol, never>;
/**
 * The op every client calls. Args are filled in by the client from its cache.
 */
export type Pull = { since?: number, epoch?: string, };
export type Pulled = { epoch: string, cursor: number, 
/**
 * The client's cursor was from another epoch (or it had none): `tables`
 * is everything in scope, and the client clears its synced tables first.
 */
reset: boolean, 
/**
 * Only tables with changes.
 */
tables: { [key in string]: Changes }, };
export type Changes = { 
/**
 * Whole rows, new or changed.
 */
rows: Array<{ [key in string]: JsonValue }>, 
/**
 * Primary keys (in pk column order) to delete: deleted, or out of scope now.
 */
removed: Array<Array<JsonValue>>, };
export type JsonValue = number | string | boolean | Array<JsonValue> | { [key in string]: JsonValue } | null;

export type Ops = {
  collections: {
    "media.my_movies": { args: MyMovies; row: Media };
    "media.mine": { args: MyMedia; row: Media };
  };
  calls: {
    "media.movies": { args: Movies; output: Array<Movie>; mutation: false };
    "media.add": { args: AddMedia; output: null; mutation: true };
    "media.remove": { args: RemoveMedia; output: boolean; mutation: true };
    "sync.pull": { args: Pull; output: Pulled; mutation: false };
  };
  tables: {
    "media": { row: { "id": string; "user_id": string; "kind": number; "title": string } };
  };
};
