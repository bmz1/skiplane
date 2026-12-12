import {
  context,
  propagation,
  type Span,
  SpanKind,
  SpanStatusCode,
  trace,
} from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import {
  type DataPoint,
  type Histogram,
  MeterProvider,
  MetricReader,
} from "@opentelemetry/sdk-metrics";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  type ReadableSpan,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { defineJob, defineWorkflow, migrationScripts } from "../src/index.js";
import { openTelemetry } from "../src/otel.js";
import { makeSkiplane, row, tableName, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

class TestReader extends MetricReader {
  protected async onForceFlush(): Promise<void> {}
  protected async onShutdown(): Promise<void> {}
}

const exporter = new InMemorySpanExporter();
const tracerProvider = new BasicTracerProvider({
  spanProcessors: [new SimpleSpanProcessor(exporter)],
});
const contextManager = new AsyncLocalStorageContextManager();

let reader: TestReader;
let meterProvider: MeterProvider;

beforeAll(() => {
  context.setGlobalContextManager(contextManager.enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
});

afterAll(() => {
  context.disable();
  propagation.disable();
});

beforeEach(() => {
  exporter.reset();
  reader = new TestReader();
  meterProvider = new MeterProvider({ readers: [reader] });
});

const telemetry = (options: { links?: boolean } = {}) =>
  openTelemetry({ tracerProvider, meterProvider, ...options });

const spans = () => exporter.getFinishedSpans();
const named = (name: string) => spans().filter((s) => s.name === name);
const parentOf = (span: ReadableSpan) =>
  span.parentSpanContext?.spanId ?? undefined;

async function metric(name: string) {
  const { resourceMetrics } = await reader.collect();
  return resourceMetrics.scopeMetrics
    .flatMap((s) => s.metrics)
    .find((m) => m.descriptor.name === name);
}

function inSpan<T>(name: string, fn: (span: Span) => Promise<T>): Promise<T> {
  return tracerProvider
    .getTracer("test")
    .startActiveSpan(name, async (span) => {
      try {
        return await fn(span);
      } finally {
        span.end();
      }
    });
}

describe("openTelemetry", () => {
  it("continues the enqueuing trace in the handler and records metrics", async () => {
    let handlerSpanId: string | undefined;
    let childOfHandler: string | undefined;
    const send = defineJob("send", {
      handler: async () => {
        handlerSpanId = trace.getActiveSpan()?.spanContext().spanId;
        await inSpan("user-work", async () => {
          childOfHandler = trace.getActiveSpan()?.spanContext().spanId;
        });
      },
    });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [send],
      tableName: table,
      telemetry: telemetry(),
    });

    const { id } = await inSpan("http-request", () =>
      s.enqueue(send, undefined),
    );
    const stored = await row(table, id);
    expect(stored.trace_context.traceparent).toMatch(/^00-[0-9a-f]{32}-/);

    s.work();
    await waitFor(() => named("process send").length === 1);

    const [request] = named("http-request");
    const [enqueue] = named("enqueue send");
    const [processed] = named("process send");
    const [userWork] = named("user-work");
    if (!request || !enqueue || !processed || !userWork)
      throw new Error("missing span");

    const traceId = request.spanContext().traceId;
    for (const span of [enqueue, processed, userWork]) {
      expect(span.spanContext().traceId).toBe(traceId);
    }
    expect(enqueue.kind).toBe(SpanKind.PRODUCER);
    expect(parentOf(enqueue)).toBe(request.spanContext().spanId);
    expect(processed.kind).toBe(SpanKind.CONSUMER);
    expect(parentOf(processed)).toBe(enqueue.spanContext().spanId);
    expect(handlerSpanId).toBe(processed.spanContext().spanId);
    expect(parentOf(userWork)).toBe(processed.spanContext().spanId);
    expect(childOfHandler).toBe(userWork.spanContext().spanId);
    expect(processed.attributes).toMatchObject({
      "messaging.system": "skiplane",
      "messaging.destination.name": "send",
      "skiplane.job.id": id,
      "skiplane.job.attempt": 1,
      "skiplane.outcome": "completed",
    });
    expect(processed.status.code).toBe(SpanStatusCode.UNSET);

    const enqueued = await metric("skiplane.job.enqueued");
    expect(enqueued?.dataPoints).toMatchObject([
      { attributes: { "skiplane.job.kind": "send" }, value: 1 },
    ]);
    const duration = await metric("skiplane.job.duration");
    expect(duration?.dataPoints).toMatchObject([
      {
        attributes: {
          "skiplane.job.kind": "send",
          "skiplane.outcome": "completed",
        },
        value: { count: 1 },
      },
    ]);
    const wait = await metric("skiplane.job.wait");
    const waited = wait?.dataPoints[0] as DataPoint<Histogram> | undefined;
    expect(waited?.value.count).toBe(1);
    const active = await metric("skiplane.job.active");
    expect(active?.dataPoints[0]?.value).toBe(0);
  });

  it("records a failed attempt as an error span and the retry as a sibling", async () => {
    let calls = 0;
    const flaky = defineJob("flaky", {
      maxAttempts: 2,
      handler: async () => {
        calls += 1;
        if (calls === 1) throw new TypeError("boom");
      },
    });
    const s = makeSkiplane({ jobs: [flaky], telemetry: telemetry() });
    await s.enqueue(flaky, undefined);
    s.work();
    await waitFor(() => named("process flaky").length === 2);

    const [first, second] = named("process flaky");
    const [enqueue] = named("enqueue flaky");
    if (!first || !second || !enqueue) throw new Error("missing span");
    expect(first.status.code).toBe(SpanStatusCode.ERROR);
    expect(first.attributes).toMatchObject({
      "skiplane.outcome": "retry",
      "error.type": "TypeError",
      "skiplane.job.attempt": 1,
    });
    expect(first.events.map((e) => e.name)).toEqual(["exception"]);
    expect(second.attributes).toMatchObject({
      "skiplane.outcome": "completed",
      "skiplane.job.attempt": 2,
    });
    expect(parentOf(first)).toBe(enqueue.spanContext().spanId);
    expect(parentOf(second)).toBe(enqueue.spanContext().spanId);

    const duration = await metric("skiplane.job.duration");
    const outcomes = duration?.dataPoints.map(
      (p) => p.attributes["skiplane.outcome"],
    );
    expect(outcomes?.sort()).toEqual(["completed", "retry"]);
  });

  it("starts a new linked trace with links: true", async () => {
    const job = defineJob("linked", { handler: async () => {} });
    const s = makeSkiplane({
      jobs: [job],
      telemetry: telemetry({ links: true }),
    });
    await inSpan("request", () => s.enqueue(job, undefined));
    s.work();
    await waitFor(() => named("process linked").length === 1);
    const [enqueue] = named("enqueue linked");
    const [processed] = named("process linked");
    if (!enqueue || !processed) throw new Error("missing span");
    expect(processed.spanContext().traceId).not.toBe(
      enqueue.spanContext().traceId,
    );
    expect(parentOf(processed)).toBeUndefined();
    expect(processed.links.map((l) => l.context.spanId)).toEqual([
      enqueue.spanContext().spanId,
    ]);
  });

  it("enqueueMany shares one producer span across the batch", async () => {
    const job = defineJob("batch", { handler: async () => {} });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [job],
      tableName: table,
      telemetry: telemetry(),
    });
    const ids = await s.enqueueMany(job, [undefined, undefined, undefined]);
    const [enqueue] = named("enqueue batch");
    expect(enqueue?.attributes["messaging.batch.message_count"]).toBe(3);
    const stored = await Promise.all(ids.map((id) => row(table, id)));
    expect(new Set(stored.map((r) => r.trace_context.traceparent)).size).toBe(
      1,
    );
    const enqueued = await metric("skiplane.job.enqueued");
    expect(enqueued?.dataPoints[0]?.value).toBe(3);
  });

  it("enqueueBatch makes one producer span per kind and counts only inserted rows", async () => {
    const a = defineJob("batch.a", { handler: async () => {} });
    const b = defineJob("batch.b", { handler: async () => {} });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [a, b],
      tableName: table,
      telemetry: telemetry(),
    });
    await s.enqueue(a, undefined, { dedupeKey: "taken" });
    const results = await s.enqueueBatch([
      { job: a, payload: undefined },
      { job: a, payload: undefined, dedupeKey: "taken" },
      { job: b, payload: undefined },
    ]);
    const [spanA] = named("enqueue batch.a").filter(
      (sp) => sp.attributes["messaging.operation.name"] === "enqueueBatch",
    );
    const [spanB] = named("enqueue batch.b");
    expect(spanA?.attributes["messaging.batch.message_count"]).toBe(2);
    expect(spanB?.attributes["skiplane.outcome"]).toBe("completed");
    const stored = await row(table, results[2]?.id ?? "");
    expect(stored.trace_context.traceparent).toContain(
      spanB?.spanContext().traceId,
    );
    const enqueued = await metric("skiplane.job.enqueued");
    const byKind = Object.fromEntries(
      (enqueued?.dataPoints ?? []).map((p) => [
        p.attributes["skiplane.job.kind"],
        p.value,
      ]),
    );
    expect(byKind).toEqual({ "batch.a": 2, "batch.b": 1 }); // 1 enqueue + 1 of 2 batched
  });

  it("does not count a deduplicated enqueue", async () => {
    const job = defineJob("dedupe", { handler: async () => {} });
    const s = makeSkiplane({ jobs: [job], telemetry: telemetry() });
    await s.enqueue(job, undefined, { dedupeKey: "k" });
    const again = await s.enqueue(job, undefined, { dedupeKey: "k" });
    expect(again.deduplicated).toBe(true);
    expect(
      named("enqueue dedupe").map((sp) => sp.attributes["skiplane.outcome"]),
    ).toEqual(["completed", "deduplicated"]);
    const enqueued = await metric("skiplane.job.enqueued");
    expect(enqueued?.dataPoints[0]?.value).toBe(1);
  });

  it("traces workflow turns, executed steps and child workflows in one trace", async () => {
    let attempts = 0;
    const child = defineWorkflow("tchild", {
      handler: async (_run, ctx) => ctx.step("child-step", () => 7),
    });
    const parent = defineWorkflow("tparent", {
      handler: async (_run, ctx) => {
        const a = await ctx.step("load", () => 1);
        await ctx.sleep("pause", { delayMs: 20 });
        const b = await ctx.step(
          "flaky",
          () => {
            attempts += 1;
            if (attempts === 1) throw new Error("once");
            return 2;
          },
          { maxAttempts: 2 },
        );
        const c = await ctx.invokeWorkflow("kid", child, undefined);
        return a + b + c;
      },
    });
    const s = makeSkiplane({
      workflows: [parent, child],
      telemetry: telemetry(),
      backoff: () => 0,
    });
    const { id } = await inSpan("request", () =>
      s.workflows.start(parent, undefined),
    );
    s.work({ concurrency: 2 });
    const done = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(done.output).toBe(10);
    await waitFor(() => named("run tparent").length >= 3);

    const [request] = named("request");
    const [start] = named("start tparent");
    if (!request || !start) throw new Error("missing span");
    const traceId = request.spanContext().traceId;
    expect(spans().every((sp) => sp.spanContext().traceId === traceId)).toBe(
      true,
    );

    const turns = named("run tparent");
    expect(turns.map((t) => t.attributes["skiplane.outcome"])).toEqual([
      "suspended",
      "suspended",
      "completed",
    ]);
    expect(turns[0]?.attributes["skiplane.workflow.waiting_on"]).toEqual([
      "pause",
    ]);
    for (const turn of turns) {
      expect(parentOf(turn)).toBe(start.spanContext().spanId);
    }

    // Only executed attempts get spans: "load" runs once even though the
    // handler replays it on every turn.
    const [load] = named("step load");
    expect(named("step load")).toHaveLength(1);
    expect(parentOf(load as ReadableSpan)).toBe(turns[0]?.spanContext().spanId);
    const flaky = named("step flaky");
    expect(flaky.map((f) => f.attributes["skiplane.outcome"])).toEqual([
      "retry",
      "completed",
    ]);
    expect(flaky[0]?.status.code).toBe(SpanStatusCode.ERROR);

    const [invoke] = named("start tchild");
    const [childTurn] = named("run tchild");
    const [childStep] = named("step child-step");
    if (!invoke || !childTurn || !childStep) throw new Error("missing span");
    expect(parentOf(invoke)).toBe(turns[1]?.spanContext().spanId);
    expect(invoke.attributes["messaging.operation.name"]).toBe(
      "invokeWorkflow",
    );
    expect(parentOf(childTurn)).toBe(invoke.spanContext().spanId);
    expect(parentOf(childStep)).toBe(childTurn.spanContext().spanId);

    const stepDuration = await metric("skiplane.workflow.step.duration");
    const points = stepDuration?.dataPoints ?? [];
    expect(
      points.every((p) => !("skiplane.workflow.step.key" in p.attributes)),
    ).toBe(true);
    const started = await metric("skiplane.workflow.started");
    expect(
      started?.dataPoints
        .map((p) => [p.attributes["skiplane.workflow.name"], p.value])
        .sort(),
    ).toEqual([
      ["tchild", 1],
      ["tparent", 1],
    ]);
  });

  it("requires schema version 6 only when telemetry is on", async () => {
    const job = defineJob("plain", { handler: async () => {} });
    const table = tableName();
    // A database at version 5, as before this release.
    for (const m of migrationScripts({ tableName: table }).filter(
      (m) => m.version <= 5,
    )) {
      await testPool.query(m.sql);
    }
    const off = makeSkiplane({
      jobs: [job],
      tableName: table,
      autoMigrate: false,
    });
    expect((await off.migrationStatus()).requiredVersion).toBe(3);
    const { id } = await off.enqueue(job, undefined);
    expect(await off.getJob(id)).not.toBeNull();

    const on = makeSkiplane({
      jobs: [job],
      tableName: table,
      autoMigrate: false,
      telemetry: telemetry(),
    });
    expect((await on.migrationStatus()).requiredVersion).toBe(6);
    await expect(on.enqueue(job, undefined)).rejects.toThrow(
      /version 6|needs 6/,
    );
  });

  it("stores no trace context with traces: false", async () => {
    const job = defineJob("untraced", { handler: async () => {} });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [job],
      tableName: table,
      telemetry: openTelemetry({
        tracerProvider,
        meterProvider,
        traces: false,
      }),
    });
    const { id } = await inSpan("request", () => s.enqueue(job, undefined));
    expect((await row(table, id)).trace_context).toBeNull();
    expect(named("enqueue untraced")).toHaveLength(0);
    expect((await metric("skiplane.job.enqueued"))?.dataPoints[0]?.value).toBe(
      1,
    );
  });
});
