// Child process for bench/run.ts: one Skiplane instance with one or more workers.
// Imports skiplane from SKIPLANE_SRC so the same harness can measure any checkout.
import { pathToFileURL } from "node:url";
import { Pool } from "pg";
import { benchTelemetry } from "./otel.js";

interface WorkerArgs {
  src: string;
  connectionString: string;
  table: string;
  kinds: string[];
  /** One `work()` per entry; each entry is the kinds it handles. */
  workers: string[][];
  concurrency: number;
  poolSize: number;
  handlerMs: number;
  pollIntervalMs?: number;
  listen: boolean;
  options?: Record<string, unknown>;
}

const args = JSON.parse(process.argv[2] as string) as WorkerArgs;
const mod = await import(pathToFileURL(`${args.src}/index.ts`).href);
const telemetry = await benchTelemetry(args.src);
const { Skiplane, defineJob } = mod;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const jobs = args.kinds.map((kind) =>
  defineJob(kind, {
    handler: args.handlerMs > 0 ? () => sleep(args.handlerMs) : () => {},
  }),
);

const pool = new Pool({
  connectionString: args.connectionString,
  max: args.poolSize,
});
const skiplane = new Skiplane({
  pool,
  jobs,
  tableName: args.table,
  listen: args.listen,
  pollIntervalMs: args.pollIntervalMs,
  ...telemetry,
  ...args.options,
});
skiplane.on("error", ({ error }: { error: unknown }) => {
  process.send?.({ type: "error", message: String(error) });
});

process.on("message", async (msg: { type: string }) => {
  if (msg.type === "start") {
    for (const kinds of args.workers) {
      skiplane.work({ kinds, concurrency: args.concurrency });
    }
    process.send?.({ type: "started" });
  }
  if (msg.type === "stop") {
    await skiplane.close();
    await pool.end();
    process.send?.({ type: "stopped" });
    process.exit(0);
  }
});
process.send?.({ type: "ready" });
