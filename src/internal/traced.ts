import type { ProducerScope, TelemetryResult } from "../telemetry.js";

/**
 * Runs `fn` with a producer scope active and ends the scope with
 * `describe`'s result, or as failed if `fn` throws.
 */
export async function traced<T>(
  scope: ProducerScope,
  fn: (scope: ProducerScope) => Promise<T>,
  describe: (value: T) => TelemetryResult,
): Promise<T> {
  let value: T;
  try {
    value = await scope.run(() => fn(scope));
  } catch (error) {
    scope.end({ outcome: "failed", error });
    throw error;
  }
  scope.end(describe(value));
  return value;
}
