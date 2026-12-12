/** Plain-text output for the CLI: aligned tables, relative times, no colour. */

export function table(
  headers: readonly string[],
  rows: readonly (readonly string[])[],
): string {
  if (rows.length === 0) {
    return "";
  }
  const all = [headers, ...rows];
  const widths = headers.map((_, i) =>
    Math.max(...all.map((row) => (row[i] ?? "").length)),
  );
  return all
    .map((row) =>
      row
        .map((cell, i) =>
          i === row.length - 1 ? cell : cell.padEnd(widths[i] ?? 0),
        )
        .join("  ")
        .trimEnd(),
    )
    .map((line) => `${line}\n`)
    .join("");
}

/** `5s ago`, `in 3m`, `2d ago`; `-` for null. */
export function relative(date: Date | null, now: Date): string {
  if (date === null) {
    return "-";
  }
  const ms = date.getTime() - now.getTime();
  const abs = Math.abs(ms);
  const units: [number, string][] = [
    [86_400_000, "d"],
    [3_600_000, "h"],
    [60_000, "m"],
    [1_000, "s"],
  ];
  const [size, unit] = units.find(([size]) => abs >= size) ?? [1_000, "s"];
  const n = Math.floor(abs / size);
  if (n === 0) {
    return "now";
  }
  return ms < 0 ? `${n}${unit} ago` : `in ${n}${unit}`;
}

/** ISO time with the relative time after it, for detail views. */
export function timestamp(date: Date | null, now: Date): string {
  return date === null ? "-" : `${date.toISOString()} (${relative(date, now)})`;
}

/** First line only, cut to `max` characters. */
export function truncate(text: string | null, max: number): string {
  if (text === null || text === "") {
    return "-";
  }
  const line = text.split("\n", 1)[0] ?? "";
  return line.length > max ? `${line.slice(0, max - 1)}…` : line;
}

export function json(value: unknown, indent = 2): string {
  return JSON.stringify(value, null, indent) ?? "null";
}

/** `key: value` lines with aligned values; multi-line values are indented. */
export function fields(entries: readonly [string, string][]): string {
  const width = Math.max(...entries.map(([k]) => k.length)) + 1;
  return entries
    .map(([key, value]) => {
      const [first, ...rest] = value.split("\n");
      const pad = " ".repeat(width + 1);
      return `${`${key}:`.padEnd(width)} ${first}\n${rest.map((l) => `${pad}${l}\n`).join("")}`;
    })
    .join("");
}
