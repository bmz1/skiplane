import { randomUUID } from "node:crypto";
import { afterEach } from "vitest";

import {
  type AnyJobDefinition,
  Skiplane,
  type SkiplaneOptions,
} from "../src/index.js";
import { testPool } from "./setup.js";

const tables = new Set<string>();
const instances = new Set<Skiplane<readonly AnyJobDefinition[]>>();

afterEach(async () => {
  for (const s of instances) await s.close();
  instances.clear();
  for (const t of tables) await testPool.query(`DROP TABLE IF EXISTS "${t}"`);
  tables.clear();
});

export const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function waitFor<T>(
  fn: () =>
    | Promise<T | null | undefined | false>
    | T
    | null
    | undefined
    | false,
  timeout = 5000,
): Promise<T> {
  const start = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v as T;
    if (Date.now() - start > timeout) throw new Error("waitFor timed out");
    await wait(10);
  }
}

export function tableName(): string {
  const name = `jobs_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
  tables.add(name);
  tables.add(`${name}_migrations`);
  tables.add(`${name}_schedules`);
  return name;
}

export function makeSkiplane<const J extends readonly AnyJobDefinition[]>(
  options: Omit<SkiplaneOptions<J>, "pool"> & {
    pool?: SkiplaneOptions<J>["pool"];
  },
): Skiplane<J> {
  const skiplane = new Skiplane<J>({
    pool: testPool,
    tableName: options.tableName ?? tableName(),
    pollIntervalMs: 20,
    backoff: () => 10,
    ...options,
  });
  instances.add(skiplane as unknown as Skiplane<readonly AnyJobDefinition[]>);
  return skiplane;
}

export async function row(table: string, id: string) {
  const r = await testPool.query(`SELECT * FROM "${table}" WHERE id = $1`, [
    id,
  ]);
  return r.rows[0];
}
