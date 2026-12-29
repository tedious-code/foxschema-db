/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { describe, expect, it } from 'vitest';
import { coerceBigints, exactNumberFromText } from './exact-integers.js';

describe('exact integers', () => {
  it('coerces the bigint cells of an object or array row, and only those', () => {
    expect(coerceBigints({ a: 1n, b: 9007199254740993n, c: 'x', d: null })).toEqual({ a: 1, b: '9007199254740993', c: 'x', d: null });
    expect(coerceBigints([-9007199254740993n, 2n, 1.5])).toEqual(['-9007199254740993', 2, 1.5]);
    const plain = [1, 'x'];
    expect(coerceBigints(plain)).toBe(plain);
  });

  it('keeps the digits of a whole number a JS number would round', () => {
    expect(['7', '-9007199254740991', '9007199254740993', '1.5', '1E+40', null].map(exactNumberFromText)).toEqual([
      7, -9007199254740991, '9007199254740993', 1.5, 1e40, null,
    ]);
  });
});
