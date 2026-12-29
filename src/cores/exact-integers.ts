/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Whole numbers past 2^53. A JS number rounds them: a grid showed the wrong
 * ID, and an edit of that row changed its neighbour. Every driver here hands
 * them over as digit strings instead, and everything smaller as a number.
 */

/** Prefer number when it round-trips; otherwise a decimal string (JSON-safe). */
export function coerceDriverBigint(v: bigint): number | string {
  const asNumber = Number(v);
  return Number.isSafeInteger(asNumber) ? asNumber : v.toString();
}

/** The bigint cells of an object or array row, coerced. A row without any is returned as it is. */
export function coerceBigints<T extends object>(row: T): T {
  const cells = row as Record<string | number, unknown>;
  let out: Record<string | number, unknown> | undefined;
  for (const key in cells) {
    const value = cells[key];
    if (typeof value !== 'bigint') continue;
    out ??= (Array.isArray(row) ? [...row] : { ...row }) as unknown as Record<string | number, unknown>;
    out[key] = coerceDriverBigint(value);
  }
  return (out ?? row) as T;
}

/** A number the driver handed over as text: digits when a JS number would round it. */
export function exactNumberFromText(text: string | null): number | string | null {
  if (text === null) return null;
  const value = Number(text);
  return /^-?\d+$/.test(text) && !Number.isSafeInteger(value) ? text : value;
}
