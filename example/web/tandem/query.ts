// Types for table queries (`store.query` / `store.live`) and writes
// (`store.insert` / `upsert` / `update` / `delete`), derived from a table's
// row type: the generated `Ops` only says what a row (and an insert, and the
// key) looks like, and everything here follows from it. The Rust side
// (`TableQuery`, `TableWrite`) checks the same rules at runtime.
//
//   store.query("people", {
//     select: ["email", "role"],
//     where: { role: { in: ["admin", "member"] }, id: { gt: 10 } },
//     orderBy: { created_at: "desc" },
//     limit: 25,
//   }); // Promise<{ email: string; role: string }[]>

export type Dir = "asc" | "desc";

type Ordered = number | string;

/** A column's condition: a value (equality; `null` means IS NULL) or operators, all of which must hold. */
export type Cond<T> =
  | T
  | ({
      eq?: T;
      /** Keeps rows where the column is null, as `!==` would. */
      ne?: T;
      in?: readonly NonNullable<T>[];
      notIn?: readonly NonNullable<T>[];
    } & (NonNullable<T> extends Ordered
      ? { gt?: NonNullable<T>; gte?: NonNullable<T>; lt?: NonNullable<T>; lte?: NonNullable<T> }
      : {}) &
      (NonNullable<T> extends string ? { /** SQL LIKE: `%` any run, `_` any one character. */ like?: string } : {}) &
      (null extends T ? { isNull?: boolean } : {}));

/** Every column condition must hold; `AND` / `OR` / `NOT` combine wheres. */
export type Where<R> = { [K in keyof R]?: Cond<R[K]> } & {
  AND?: readonly Where<R>[];
  OR?: readonly Where<R>[];
  NOT?: Where<R>;
};

/** One column per object; an array for several (the primary key always breaks ties). */
export type OrderBy<R> = { [K in keyof R]?: Dir } | readonly { [K in keyof R]?: Dir }[];

export type TableQuery<R, S extends keyof R = keyof R> = {
  /** Columns to return; all of them when absent. */
  select?: readonly S[];
  where?: Where<R>;
  orderBy?: OrderBy<R>;
  limit?: number;
  offset?: number;
};

/** The rows a query with `select: S[]` returns. */
export type Selected<R, S extends keyof R> = { [K in S]: R[K] };

/** The op behind `store.query("people", ...)`: Rust's `query_op`. */
export const queryOp = (table: string) => `${table}.query`;

// ---- writes ------------------------------------------------------------------

/** Set columns on every row matching `where`. The primary key (`K`) can't change. */
export type Update<R, K extends keyof R> = { where: Where<R>; set: Partial<Omit<R, K>> };

/** Delete every row matching `where`. */
export type Delete<R> = { where: Where<R> };

/** An upsert row: whole when new; when it exists, its key plus the columns to change. */
export type Upsert<R, I, K extends keyof R> = I | (Pick<R, K> & Partial<R>);

/** What the server says a write did (Rust's `Written`). */
export type Written<R> = { rows: R[]; removed: unknown[][] };

/** The op behind `store.insert("people", ...)` and friends: Rust's `write_op`. */
export const writeOp = (table: string) => `${table}.write`;
