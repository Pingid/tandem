// Generated from the app's `api()` by tandem. Do not edit by hand.

export type AddMedia = { id: string, kind: number, title: string, };
/**
 * One cell's latest value and who wrote it. For `col: "__row"`, `value` is
 * whether the row exists.
 */
export type Change = { table: string, pk: Array<JsonValue>, col: string, value: JsonValue, hlc: number, site: string, 
/**
 * A row every scope shares (its scope is NULL), not the receiver's own.
 */
shared?: boolean, };
/**
 * Changes from `site`, up to its version `until`.
 */
export type ChangeSet = { site: string, until: number, changes: Array<Change>, };
export type Doc = { "id": string; "owner": string; "title": string; "body": string; "shared": boolean };
/**
 * What a client wants of one on-demand table.
 */
export type Interest = { 
/**
 * Rows new to it: send them whole.
 */
fetch: Array<Array<JsonValue>>, 
/**
 * Rows it holds: send what changed since its cursor.
 */
watch: Array<Array<JsonValue>>, };
export type JsonValue = number | string | boolean | Array<JsonValue> | { [key in string]: JsonValue } | null;
export type Media = { "id": string; "user_id": string; "kind": number; "title": string };
export type Movie = { id: string, title: string, };
/**
 * A plain query: a projection, runnable locally or remotely.
 */
export type Movies = Record<symbol, never>;
/**
 * All the user's media: overlaps `MyMovies`.
 */
export type MyMedia = Record<symbol, never>;
/**
 * The user's movies.
 */
export type MyMovies = Record<symbol, never>;
export type RemoveMedia = { id: string, };
export type Status = { 
/**
 * Changed cells the server hasn't acknowledged yet (0: all saved).
 */
unsynced: number, 
/**
 * Whether this replica has synced with a server at all.
 */
synced: boolean, };
export type SyncReply = { 
/**
 * The server's site.
 */
site: string, 
/**
 * The push's `until`: the client's changes up to here are on the server.
 */
acked: number, 
/**
 * Pushed cells the server took.
 */
applied: number, 
/**
 * Pushed rows the server refused; `pull` carries its version of them.
 */
rejected: number, 
/**
 * The client was behind the server's compaction: `pull` is everything,
 * and the client drops rows it doesn't mention (deleted meanwhile).
 */
reset: boolean, pull: ChangeSet, 
/**
 * On-demand rows the client asked to `fetch`, now sent whole.
 */
fetched: { [key in string]: Array<Array<JsonValue>> }, 
/**
 * On-demand rows the client must drop: not there, or not its to read.
 */
gone: { [key in string]: Array<Array<JsonValue>> }, };
/**
 * The sync op's args. The client fills them in (`prepare`); call it with `{}`.
 */
export type SyncRequest = { site?: string, 
/**
 * The server the client last synced with: `since` and `push` are relative to it.
 */
server?: string, since?: number, push?: ChangeSet, 
/**
 * On-demand tables: which rows the client wants, by table.
 */
interest?: { [key in string]: Interest }, };
/**
 * Where this replica's sync stands: `store.status()` in JS. Runs locally.
 */
export type SyncStatus = Record<symbol, never>;

export type Api = {
  views: {
    "media.my_movies": { args: MyMovies; row: Media };
    "media.mine": { args: MyMedia; row: Media };
  };
  calls: {
    "media.movies": { args: Movies; output: Array<Movie>; mutation: false };
    "media.add": { args: AddMedia; output: null; mutation: true };
    "media.remove": { args: RemoveMedia; output: boolean; mutation: true };
    "sync": { args: SyncRequest; output: SyncReply; mutation: false };
    "sync.status": { args: SyncStatus; output: Status; mutation: false };
  };
  tables: {
    "docs": {
      row: Doc;
      insert: { "id": string; "owner": string; "title": string; "body": string; "shared"?: boolean };
      key: "id";
      query: false;
      write: true;
      get: true;
    };
    "media": {
      row: Media;
      insert: { "id": string; "user_id"?: string; "kind": number; "title": string };
      key: "id";
      query: true;
      write: true;
      get: false;
    };
  };
  sql: true;
};
