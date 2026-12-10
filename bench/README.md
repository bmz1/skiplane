# Benchmarks

Needs a Postgres with `pg_stat_statements` loaded
(`shared_preload_libraries = 'pg_stat_statements'`, then `CREATE EXTENSION pg_stat_statements`).

```sh
POSTGRES_URL=postgres://postgres:postgres@localhost:5432/skiplane npm run bench          # full suite, JSON lines
npx tsx bench/run.ts drain --jobs 50000 --procs 2 --concurrency 50           # one scenario
npx tsx bench/run.ts latency --rate 500 --src ../other-checkout/src          # compare another checkout
```

| Scenario  | What it measures |
|-----------|------------------|
| `enqueue` | `enqueue()` calls/s with `--in-flight` concurrent callers; `enqueueMany()` jobs/s in 1k batches |
| `drain`   | Prefill `--jobs`, start `--procs` worker processes × `--concurrency`, jobs/s until all complete. `--backlog N` adds N lower-priority runnable rows behind them (claim cost vs queue depth) |
| `latency` | Producer at `--rate` jobs/s for `--seconds`; pickup latency (`started_at - created_at`, DB clock) p50/p90/p99, statements per job |
| `idle`    | Statements/s hitting Postgres from idle workers (`--workers-per-proc` `work()` calls per process) |

Each run uses a fresh table and drops it afterwards. Handlers are no-ops unless `--handler-ms` is set.
`SKIPLANE_BENCH_OTEL=1` turns on `openTelemetry()` with a real SDK (every span recorded, batched to a
no-op exporter; metrics aggregated in memory) to measure instrumentation cost.

OpenTelemetry cost (2026-12-09, same box, drain 50k × 3 runs each): main 19.7k jobs/s, this release
with telemetry off 19.3k (noise), with telemetry on and every span sampled 16.0k (about −17%).
`enqueue()` 3.7k/s with telemetry off or on.

## Results (2026-12-07)

4 vCPU cloud VM, Postgres 16 on the same box (`synchronous_commit = on`), Node 22.
2 worker processes × concurrency 50, no-op handler unless noted. One run each, so treat ±10% as noise.

| | v1.0.2 | main 60aa216 | v2.0.0 (1f2b0c0, claim index fix #3) | v2.0.0 + batched acks |
|---|---:|---:|---:|---:|
| drain 50k, 1 kind (jobs/s) | 4,622 | 3,315 | 8,591 | **25,008** |
| drain 50k, 4 kinds (jobs/s) | n/a | 3,219 | 8,461 | **26,573** |
| drain 20k behind 200k backlog (jobs/s) | n/a | 808 | 8,201 | **27,057** |
| drain 20k, 5 ms handler, conc. 100 (jobs/s) | 4,227 | 5,600 | 7,702 | **18,146** |
| pickup at 500 jobs/s, p50 / p99 (ms) | 84.9 / 183.9 | 0.8 / 1.9 | 0.7 / 1.7 | 0.7 / 2.3 |
| statements per job at 500 jobs/s | 4.42 | 5.43 | 5.43 | 4.9 |
| idle statements/s (4 procs × 4 workers) | 4,241 | 16 | 16 | 16 |
| `enqueue()` /s, 32 in flight | 19,397* | 3,576 | 3,914 | 3,841 |
| `enqueueMany()` jobs/s | n/a | 94,155 | 97,083 | 96,193 |

\* v1 has no NOTIFY, dedupe or unnest insert; its enqueue is a plain single-row INSERT.
At 2,000 jobs/s this box is producer-bound (enqueue p50 > 1 s with 2 worker processes), so that row is left out.
