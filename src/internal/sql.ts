const IDENTIFIER_PATTERN = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const MAX_IDENTIFIER_LENGTH = 63;

/** Node.js setTimeout/setInterval clamp delays above 2^31 - 1 ms to 1ms. */
export const MAX_TIMER_MS = 2_147_483_647;
export const MAX_INT4 = 2_147_483_647;
export const MIN_INT4 = -2_147_483_648;

export function assertValidIdentifier(value: string): void {
  if (!IDENTIFIER_PATTERN.test(value) || value.length > MAX_IDENTIFIER_LENGTH) {
    throw new Error(`Invalid SQL identifier: ${value}`);
  }
}

export function clampInt(
  name: string,
  value: number | undefined,
  fallback: number,
  min: number,
  max = Number.MAX_SAFE_INTEGER,
): number {
  const n = value ?? fallback;
  if (!Number.isFinite(n)) {
    throw new RangeError(`${name} must be a finite number.`);
  }
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

export function quoteIdentifier(value: string): string {
  assertValidIdentifier(value);
  return `"${value}"`;
}

/** Derived names (indexes, channels) are truncated by Postgres at 63 bytes. */
export function derivedIdentifier(base: string, suffix: string): string {
  return `${base.slice(0, MAX_IDENTIFIER_LENGTH - suffix.length - 1)}_${suffix}`;
}

export function serializeError(error: unknown): string {
  if (error instanceof Error) {
    return error.stack ?? `${error.name}: ${error.message}`;
  }
  if (typeof error === "string") {
    return error;
  }
  try {
    return JSON.stringify(error) ?? String(error);
  } catch {
    return String(error);
  }
}
