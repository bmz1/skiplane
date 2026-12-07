const IDENTIFIER_PATTERN = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const MAX_IDENTIFIER_LENGTH = 63;

export function assertValidIdentifier(value: string): void {
  if (!IDENTIFIER_PATTERN.test(value) || value.length > MAX_IDENTIFIER_LENGTH) {
    throw new Error(`Invalid SQL identifier: ${value}`);
  }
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
