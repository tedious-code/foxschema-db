/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { describe, expect, it } from 'vitest';
import { ReadBudget } from './read-budget.js';
import { batchesOfRowEvents, sliceBatches, type RowEvents } from './row-batches.js';

/** A driver that delivers `rows` in chunks, and stops between chunks while paused, as a socket does. */
function driver(rows: number, chunk: number, failure?: Error) {
  const state = { paused: false, sent: 0, ended: false, pauses: 0 };
  let onRow: (row: number) => void;
  let onEnd: (error?: unknown) => void;
  const pump = () => {
    if (state.paused || state.ended) return;
    for (let i = 0; i < chunk && state.sent < rows; i++) onRow(state.sent++);
    if (state.sent >= rows) {
      state.ended = true;
      onEnd(failure);
    } else setImmediate(pump);
  };
  const events: RowEvents<number> = {
    start(row, end) {
      onRow = row;
      onEnd = end;
      setImmediate(pump);
    },
    pause() {
      state.paused = true;
      state.pauses += 1;
    },
    resume() {
      state.paused = false;
      setImmediate(pump);
    },
  };
  return { events, state };
}

async function collect<T>(batches: AsyncIterable<T>): Promise<T[]> {
  const all: T[] = [];
  for await (const batch of batches) all.push(batch);
  return all;
}

describe('batchesOfRowEvents', () => {
  it('hands over every row in order, in batches', async () => {
    const { events } = driver(25, 7);
    const batches = await collect(batchesOfRowEvents(events, { batchSize: 10 }));
    expect(batches.map((b) => b.length)).toEqual([10, 10, 5]);
    expect(batches.flat()).toEqual(Array.from({ length: 25 }, (_, i) => i));
  });

  it('makes the driver wait while a batch is not taken', async () => {
    const { events, state } = driver(1000, 5);
    const batches = batchesOfRowEvents(events, { batchSize: 10 });
    await batches.next();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(state.sent).toBe(10);
    await batches.return(undefined);
  });

  it('leaves the connection flowing when the last batch fills as the statement ends', async () => {
    const { events, state } = driver(20, 10);
    await collect(batchesOfRowEvents(events, { batchSize: 10 }));
    expect(state.pauses).toBeGreaterThan(0);
    expect(state.paused).toBe(false);
  });

  it('waits for the statement to end when the reader stops early', async () => {
    const { events, state } = driver(100, 5);
    for await (const _ of batchesOfRowEvents(events, { batchSize: 10 })) break;
    expect(state).toMatchObject({ ended: true, sent: 100, paused: false });
  });

  it('keeps rows up to the budget and still runs the statement to its end', async () => {
    const { events, state } = driver(100, 5);
    const budget = new ReadBudget(10 * 8);
    const batches = await collect(batchesOfRowEvents(events, { batchSize: Infinity, budget }));
    expect(batches.map((b) => b.length)).toEqual([10]);
    expect(budget.cut).toBe(true);
    expect(state).toMatchObject({ ended: true, sent: 100 });
  });

  it('keeps only maxRows rows and still runs the statement to its end', async () => {
    const { events, state } = driver(100, 30);
    const batches = await collect(batchesOfRowEvents(events, { batchSize: 10, maxRows: 15 }));
    expect(batches.map((b) => b.length)).toEqual([10, 5]);
    expect(state.sent).toBe(100);
  });

  it('fails with the driver error, after the batches that arrived before it', async () => {
    const { events } = driver(12, 3, new Error('connection lost'));
    const seen: number[] = [];
    await expect(
      (async () => {
        for await (const batch of batchesOfRowEvents(events, { batchSize: 10 })) seen.push(batch.length);
      })()
    ).rejects.toThrow('connection lost');
    expect(seen).toEqual([10]);
  });
});

describe('sliceBatches', () => {
  it('slices what is already read, up to maxRows', () => {
    expect([...sliceBatches([1, 2, 3, 4, 5], { batchSize: 2 })]).toEqual([[1, 2], [3, 4], [5]]);
    expect([...sliceBatches([1, 2, 3, 4, 5], { batchSize: 2, maxRows: 3 })]).toEqual([[1, 2], [3]]);
    expect([...sliceBatches([], { batchSize: 2 })]).toEqual([]);
  });
});
