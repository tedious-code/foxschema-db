/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * A limit on the size of what is read, beside the one on its rows. A few
 * thousand rows of large text can fill the memory of the whole process.
 */

/** What a cell costs besides its text. */
const CELL_BYTES = 8;
/** A JSON value nested deeper than this is not measured further. */
const MAX_DEPTH = 50;

/** Roughly the memory a value takes. */
function sizeOf(value: unknown, depth = 0): number {
  if (typeof value === 'string') return CELL_BYTES + value.length;
  if (typeof value !== 'object' || value === null) return CELL_BYTES;
  if (ArrayBuffer.isView(value)) return CELL_BYTES + value.byteLength;
  let size = CELL_BYTES;
  if (depth >= MAX_DEPTH) return size;
  if (Array.isArray(value)) for (const item of value) size += sizeOf(item, depth + 1);
  else for (const [key, item] of Object.entries(value)) size += key.length + sizeOf(item, depth + 1);
  return size;
}

/**
 * How much more may be read. One budget can cover several statements: call
 * `start` before each. An adapter offers it every row before keeping it, and
 * keeps none after the first that does not fit, so what is kept has no gaps.
 */
export class ReadBudget {
  /** True when the current statement had a row that did not fit. */
  cut = false;
  private skip = 0;

  constructor(
    private left: number,
    /** Keep only this many bytes of each binary cell, for a reader that shows no more. */
    private readonly binaryBytes = Infinity
  ) {}

  /** The first `skip` rows are only passed over: they are emptied and cost nothing. */
  start(skip = 0): void {
    this.cut = false;
    this.skip = skip;
  }

  /** Whether to keep this row. */
  take(row: unknown): boolean {
    if (this.cut) return false;
    if (this.skip > 0) {
      this.skip -= 1;
      if (Array.isArray(row)) row.length = 0;
      return true;
    }
    this.shortenBinary(row);
    const size = sizeOf(row);
    if (size > this.left) {
      this.cut = true;
      return false;
    }
    this.left -= size;
    return true;
  }

  private shortenBinary(row: unknown): void {
    if (this.binaryBytes === Infinity || typeof row !== 'object' || row === null) return;
    const cells = row as Record<string, unknown>;
    for (const key in cells) {
      const value = cells[key];
      // A copy: a view would keep the whole value in memory.
      if (value instanceof Uint8Array && value.byteLength > this.binaryBytes) {
        cells[key] = Uint8Array.prototype.slice.call(value, 0, this.binaryBytes);
      }
    }
  }
}
