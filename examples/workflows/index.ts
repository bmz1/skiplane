import {
  defineJob,
  defineWorkflow,
  Skiplane,
  type StandardSchemaV1,
  WorkflowStepError,
} from "../../src/index.js";

const connectionString =
  process.env.POSTGRES_URL ??
  process.env.DATABASE_URL ??
  "postgres://postgres:postgres@localhost:5432/skiplane";

// Any Standard Schema works (Zod, Valibot, Effect Schema); this one only carries a type.
function shape<T>(): StandardSchemaV1<T, T> {
  return {
    "~standard": {
      version: 1,
      vendor: "example",
      validate: (value) => ({ value: value as T }),
    },
  };
}

// A child workflow: ships one item, with a flaky carrier API.
const ship = defineWorkflow("order.ship", {
  schema: shape<{ orderId: string; item: string }>(),
  handler: async ({ input }, ctx) =>
    ctx.step(
      "book-carrier",
      ({ attempt, idempotencyKey }) => {
        if (attempt === 1 && Math.random() < 0.5)
          throw new Error("carrier 503");
        console.log(`[ship] booked ${input.item} (key ${idempotencyKey})`);
        return `TRACK-${input.item.toUpperCase()}`;
      },
      { maxAttempts: 3, backoff: () => 100 },
    ),
});

// A plain job kind, run as a workflow step with ctx.invokeJob: it keeps its own
// retries and could run on a separate worker pool. `output` types its result.
const chargeCard = defineJob("payments.charge", {
  schema: shape<{ orderId: string; amount: number }>(),
  output: shape<{ chargeId: string }>(),
  handler: async (job) => {
    console.log(`[charge] charging ${job.payload.amount}`);
    return { chargeId: `ch_${job.payload.orderId}` };
  },
});

// The parent: charge, wait for a human approval, fan out shipments, refund on failure.
const checkout = defineWorkflow("order.checkout", {
  schema: shape<{ orderId: string; items: string[]; amount: number }>(),
  handler: async ({ input }, ctx) => {
    const charge = await ctx.invokeJob("charge", chargeCard, {
      orderId: input.orderId,
      amount: input.amount,
    });

    // The first branch to finish wins; the other's wait is cancelled.
    const approval = await ctx.race("approval", {
      approved: (c) => c.waitForSignal<{ by: string }>("approved", "approved"),
      timeout: (c) => c.sleep("approval-deadline", { delayMs: 10_000 }),
    });
    if (approval.winner === "timeout") {
      await ctx.step("refund-unapproved", () =>
        console.log(`[checkout] refund ${charge.chargeId}`),
      );
      return { status: "refunded" as const };
    }
    // Code outside steps re-runs on every turn, so this line prints once per turn.
    console.log(`[checkout] approved by ${approval.value.by}`);

    try {
      const tracking = await ctx.all(
        input.items.map((item) =>
          ctx.invokeWorkflow(`ship:${item}`, ship, {
            orderId: input.orderId,
            item,
          }),
        ),
      );
      await ctx.sleep("cool-off", { delayMs: 500 }); // durable: the worker slot is freed
      return { status: "shipped" as const, tracking };
    } catch (error) {
      if (!(error instanceof WorkflowStepError)) throw error;
      await ctx.step("refund-failed-shipping", () =>
        console.log(`[checkout] refund ${charge.chargeId}`),
      );
      return { status: "refunded" as const };
    }
  },
});

const skiplane = new Skiplane({
  connectionString,
  jobs: [chargeCard],
  workflows: [checkout, ship],
});
skiplane.on("workflowSuspended", ({ workflow, waitingOn }) =>
  console.log(`[events] ${workflow.name} parked on ${waitingOn.join(", ")}`),
);
skiplane.on("error", ({ error }) => console.error(error));

await using worker = skiplane.work({ concurrency: 4 });

const { id } = await skiplane.workflows.start(checkout, {
  orderId: "o_1",
  items: ["book", "lamp"],
  amount: 4200,
});
setTimeout(
  () =>
    void skiplane.workflows.signal(
      id,
      "approved",
      { by: "ada" },
      { dedupeKey: "approval" },
    ),
  300,
);

const run = await skiplane.workflows.waitForResult(id, { timeoutMs: 30_000 });
console.log(`[main] ${run.status}:`, run.output);
console.table(
  run.steps.map(({ key, kind, status, attempts }) => ({
    key,
    kind,
    status,
    attempts,
  })),
);

await worker.stop();
await skiplane.close();
