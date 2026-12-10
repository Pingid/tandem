// Type-level checks for `db.sql` (no runtime: `just ts-check` compiles it).
import type { Client, Live } from "./client.ts";
import { sqlArgs } from "./client.ts";

type Base = { views: {}; calls: {}; tables: {} };

declare const withSql: Client<Base & { sql: true }>;
declare const without: Client<Base & { sql: false }>;

export async function checks() {
  const kind = 0;
  const rows: { title: string }[] = await withSql.sql<{ title: string }>`SELECT title FROM media WHERE kind = ${kind}`;
  const live: Live<{ n: number }> = withSql.sql.live<{ n: number }>`SELECT count(*) AS n FROM media`;
  // @ts-expect-error: no `sql()` in this api
  without.sql`SELECT 1`;
  // @ts-expect-error: a value that can't be a parameter
  withSql.sql`SELECT ${() => 1}`;
  return [rows, live];
}

// The text gets numbered parameters, the values stay apart.
const tag = (s: TemplateStringsArray, ...v: number[]) => sqlArgs(s, v);
const args = tag`SELECT * FROM t WHERE a = ${1} AND b IN (${2}, ${3})`;
if (args.sql !== "SELECT * FROM t WHERE a = ?1 AND b IN (?2, ?3)" || args.params.length !== 3) {
  throw new Error(`sqlArgs: ${JSON.stringify(args)}`);
}
