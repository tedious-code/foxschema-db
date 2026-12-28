/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Batched reads against live servers. Skipped unless the URL is set:
 *
 *   FOX_POSTGRES_URL=postgresql://… FOX_MYSQL_URL=mysql://… npx vitest run packages/db/src/cores
 *
 * What needs proving is the drivers' own flow control: that a paused
 * connection resumes, ends its statement, and answers the next one. Tables are
 * temporary, so nothing is left on the server.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { getAdapter } from '../providers/adapter-registry.js';
import { ConnectionFactory } from './connection-factory.js';

const targets = [
  {
    dialect: 'postgres',
    url: process.env.FOX_POSTGRES_URL,
    series: (n: number) => `SELECT i, repeat('x', 200) AS note FROM generate_series(1, ${n}) i`,
  },
  {
    dialect: 'mysql',
    url: process.env.FOX_MYSQL_URL,
    series: (n: number) =>
      `WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < ${n})
       SELECT /*+ SET_VAR(cte_max_recursion_depth = 1000000) */ i, REPEAT('x', 200) AS note FROM s`,
  },
];

describe.each(targets)('readBatches · live $dialect', ({ dialect, url, series }) => {
  const live = url ? it : it.skip;
  const adapter = getAdapter(dialect);
  let conn: any;
  beforeAll(async () => {
    if (url) conn = await adapter.acquire(url, {}, true);
  });
  afterAll(async () => {
    if (conn) await adapter.release(conn);
    await adapter.closeAll();
  });
  const sizes = async (sql: string, batchSize: number, maxRows?: number) => {
    const all: number[] = [];
    for await (const batch of ConnectionFactory.readBatches(dialect, conn, sql, [], { batchSize, maxRows })) all.push(batch.length);
    return all;
  };
  const answers = async () => expect(await adapter.query(conn, 'SELECT 7 AS x', [])).toEqual([{ x: 7 }]);

  live('reads a large result and leaves the connection usable, whole or stopped early', async () => {
    expect(await sizes(series(100_000), 25_000)).toEqual([25_000, 25_000, 25_000, 25_000]);
    await answers();
    for await (const _ of ConnectionFactory.readBatches(dialect, conn, series(100_000), [], { batchSize: 10 })) break;
    await answers();
    expect(await sizes(series(100_000), 10, 25)).toEqual([10, 10, 5]);
    await answers();
  });

  live('reports a failing statement and leaves the connection usable', async () => {
    await expect(sizes('SELECT * FROM fox_no_such_table', 10)).rejects.toThrow(/fox_no_such_table/);
    await answers();
  });

  live('keeps the first rows of an unpageable statement and counts what it changed', async () => {
    const sql =
      dialect === 'postgres'
        ? `INSERT INTO fox_batches ${series(20_000)} RETURNING i`
        : `INSERT INTO fox_batches ${series(20_000)}`;
    await adapter.query(conn, 'CREATE TEMPORARY TABLE fox_batches (i INT, note TEXT)', []);
    const result = await ConnectionFactory.executePositional(dialect, conn, sql, [], 5);
    expect(result!.rows).toHaveLength(dialect === 'postgres' ? 5 : 0);
    expect(ConnectionFactory.affectedRows(dialect, conn)).toBe(20_000);
    const kept = await ConnectionFactory.executePositional(dialect, conn, 'SELECT i, i FROM fox_batches', [], 5);
    expect(kept).toMatchObject({ columns: ['i', 'i'] });
    expect(kept!.rows).toHaveLength(5);
    await adapter.query(conn, dialect === 'postgres' ? 'DROP TABLE fox_batches' : 'DROP TEMPORARY TABLE fox_batches', []);
  });
});
