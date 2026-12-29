/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { describe, expect, it } from 'vitest';
import { ReadBudget } from './read-budget.js';

const row = (n: number) => [1, 'x'.repeat(n)];

describe('ReadBudget', () => {
  it('keeps rows until one does not fit, and none after it', () => {
    const budget = new ReadBudget(1000);
    expect([row(400), row(900), row(1)].map((r) => budget.take(r))).toEqual([true, false, false]);
    expect(budget.cut).toBe(true);
  });

  it('is shared by the statements of a run', () => {
    const budget = new ReadBudget(1000);
    expect(budget.take(row(600))).toBe(true);
    budget.start();
    expect(budget.take(row(600))).toBe(false);
    budget.start();
    expect(budget.cut).toBe(false);
    expect(budget.take(row(100))).toBe(true);
  });

  it('measures what is inside a JSON, list or named cell', () => {
    const large = 'x'.repeat(2000);
    for (const value of [[{ a: { b: large } }], [['y', large]], { v: large }, [Buffer.alloc(2000)]]) {
      expect(new ReadBudget(1000).take(value)).toBe(false);
    }
    const loop: unknown[] = [];
    loop.push(loop);
    expect(new ReadBudget(1000).take(loop)).toBe(true);
  });

  it('empties the rows it only passes over, and does not count them', () => {
    const budget = new ReadBudget(1000);
    budget.start(2);
    const rows = [row(5000), row(5000), row(100)];
    expect(rows.map((r) => budget.take(r))).toEqual([true, true, true]);
    expect(rows.map((r) => r.length)).toEqual([0, 0, 2]);
  });

  it('shortens binary cells to what the reader shows', () => {
    const cells: unknown[] = [Buffer.alloc(5000, 1), Buffer.alloc(3, 2)];
    expect(new ReadBudget(1000, 33).take(cells)).toBe(true);
    expect(cells.map((c) => (c as Uint8Array).byteLength)).toEqual([33, 3]);
    expect((cells[0] as Uint8Array).buffer.byteLength).toBeLessThan(5000);
  });
});
