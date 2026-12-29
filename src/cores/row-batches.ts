/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Reading a result a batch at a time, so a large one is never held whole.
 */

import type { ReadBudget } from './read-budget.js';

export interface BatchReadOptions {
  /** Rows per batch; the last one may be shorter. */
  batchSize: number;
  /**
   * Keep only the first `maxRows` rows. The statement still runs to its end:
   * SQLite and DuckDB make a statement's writes before its first row, and the
   * network drivers read the remaining rows and drop them.
   */
  maxRows?: number;
  /** Drop the rows past this size. Only {@link batchesOfRowEvents} applies it. */
  budget?: ReadBudget;
}

/** A result already in memory, in batches: for a driver that cannot do better. */
export function* sliceBatches<T>(rows: readonly T[], { batchSize, maxRows = Infinity }: BatchReadOptions): Generator<T[]> {
  const end = Math.min(rows.length, maxRows);
  for (let at = 0; at < end; at += batchSize) yield rows.slice(at, Math.min(at + batchSize, end));
}

/** A driver that hands over rows as they arrive, and can be told to wait. */
export interface RowEvents<T> {
  /** Send the statement. Then `row` per row, and `end` once, with the error if it failed. */
  start(row: (row: T) => void, end: (error?: unknown) => void): void;
  pause(): void;
  resume(): void;
}

/**
 * Batches from a driver's row events. The socket is paused while a full batch
 * waits to be taken. A reader that stops early still waits for the statement
 * to end, dropping its rows: until then the connection can run nothing else.
 */
export async function* batchesOfRowEvents<T>(
  events: RowEvents<T>,
  { batchSize, maxRows = Infinity, budget }: BatchReadOptions
): AsyncGenerator<T[]> {
  const ready: T[][] = [];
  let batch: T[] = [];
  let kept = 0;
  let paused = false;
  let dropping = false;
  let ended = false;
  let failure: { error: unknown } | undefined;
  let wake: () => void = () => undefined;
  /** Let rows flow until a batch is full or the statement ends. */
  const more = () =>
    new Promise<void>((resolve) => {
      // Set first: a resumed driver may deliver rows before resume() returns.
      wake = resolve;
      if (paused) {
        paused = false;
        events.resume();
      }
    });

  events.start(
    (row) => {
      if (dropping || kept >= maxRows || budget?.take(row) === false) return;
      kept += 1;
      batch.push(row);
      if (batch.length < batchSize) return;
      ready.push(batch);
      batch = [];
      if (!paused) {
        paused = true;
        events.pause();
      }
      wake();
    },
    (error) => {
      if (ended) return;
      ended = true;
      if (error !== undefined) failure = { error };
      // The last batch can fill in the same chunk that ends the statement:
      // left paused, the connection would never answer its next statement.
      if (paused) {
        paused = false;
        events.resume();
      }
      wake();
    }
  );

  try {
    for (;;) {
      const next = ready.shift();
      if (next) yield next;
      else if (!ended) await more();
      else if (failure) throw failure.error;
      else {
        if (batch.length > 0) yield batch;
        return;
      }
    }
  } finally {
    dropping = true;
    ready.length = 0;
    while (!ended) await more();
  }
}
