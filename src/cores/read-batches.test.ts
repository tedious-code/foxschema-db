/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Batched reads against the two engines that need no server.
 */
import { createRequire } from 'node:module';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { getAdapter } from '../providers/adapter-registry.js';
import { ConnectionFactory } from './connection-factory.js';

const dir = mkdtempSync(join(tmpdir(), 'fox-read-batches-'));
const files = { sqlite: join(dir, 'a.db'), duckdb: join(dir, 'a.duckdb') };
const SERIES = {
  sqlite: 'WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 5000) SELECT i FROM s',
  duckdb: 'SELECT i::INT AS i FROM range(1, 5001) r(i)',
};

beforeAll(async () => {
  const Database = createRequire(import.meta.url)('better-sqlite3');
  new Database(files.sqlite).close();
  for (const dialect of ['sqlite', 'duckdb'] as const) {
    const conn = await getAdapter(dialect).acquire(files[dialect], {}, true);
    await getAdapter(dialect).query(conn, 'CREATE TABLE big (i INTEGER, note TEXT)', []);
    await getAdapter(dialect).query(conn, `INSERT INTO big SELECT i, 'n' || i FROM (${SERIES[dialect]}) x`, []);
    await getAdapter(dialect).query(conn, 'CREATE TABLE copy (i INTEGER)', []);
    await getAdapter(dialect).release(conn);
  }
});

afterAll(async () => {
  await getAdapter('sqlite').closeAll();
  await getAdapter('duckdb').closeAll();
  rmSync(dir, { recursive: true, force: true });
});

describe.each(['sqlite', 'duckdb'] as const)('readBatches · %s', (dialect) => {
  const adapter = getAdapter(dialect);
  const read = (conn: unknown, sql: string, batchSize: number, maxRows?: number, params: unknown[] = []) =>
    ConnectionFactory.readBatches<Record<string, any>>(dialect, conn, sql, params, { batchSize, maxRows });
  const rowsOf = async (batches: AsyncIterable<Record<string, any>[]>) => {
    const rows: Record<string, any>[] = [];
    for await (const batch of batches) rows.push(...batch);
    return rows;
  };
  const using = async (pooled: boolean, work: (conn: any) => Promise<void>) => {
    const conn = await adapter.acquire(files[dialect], {}, pooled);
    try {
      await work(conn);
    } finally {
      await adapter.release(conn);
    }
  };

  it.each([true, false])('returns the rows query() returns (pooled: %s)', (pooled) =>
    using(pooled, async (conn) => {
      const sql = 'SELECT i, note, i AS i2, NULL AS gap FROM big WHERE i > ? ORDER BY i';
      expect(await rowsOf(read(conn, sql, 700, undefined, [10]))).toEqual(await adapter.query(conn, sql, [10]));
    })
  );

  it('reads part of the result at a time', () =>
    using(true, async (conn) => {
      const sizes: number[] = [];
      for await (const batch of read(conn, 'SELECT * FROM big', 2000)) sizes.push(batch.length);
      expect(sizes).toEqual([2000, 2000, 1000]);
    })
  );

  it('leaves the shared connection free for others between batches', () =>
    using(true, async (conn) => {
      const batches = read(conn, 'SELECT i FROM big ORDER BY i', 1000);
      expect((await batches.next()).value).toHaveLength(1000);
      await adapter.query(conn, 'INSERT INTO copy VALUES (1)', []);
      await adapter.query(conn, 'DELETE FROM copy', []);
      expect(await rowsOf(batches)).toHaveLength(4000);
    })
  );

  it('stops at maxRows, and leaves nothing behind when the reader stops early', () =>
    using(true, async (conn) => {
      expect(await rowsOf(read(conn, 'SELECT i FROM big', 1000, 1500))).toHaveLength(1500);
      for await (const _ of read(conn, 'SELECT i FROM big', 10)) break;
      const temp =
        dialect === 'sqlite' ? 'SELECT name FROM sqlite_temp_master' : 'SELECT table_name FROM duckdb_tables() WHERE temporary';
      expect(await adapter.query(conn, temp, [])).toEqual([]);
    })
  );

  it('completes a RETURNING statement of which only the first rows are kept', () =>
    using(true, async (conn) => {
      const sql = 'INSERT INTO copy SELECT i FROM big RETURNING i';
      expect(await rowsOf(read(conn, sql, 10, 5))).toHaveLength(5);
      expect(await rowsOf(read(conn, sql, 10, 25))).toHaveLength(25);
      expect(await ConnectionFactory.executeOnConnection(dialect, conn, sql, [], 5)).toHaveLength(5);
      expect(await adapter.query(conn, 'SELECT count(*) AS n FROM copy', [])).toEqual([{ n: 15000 }]);
      await adapter.query(conn, 'DELETE FROM copy', []);
    })
  );

  it('sees the temporary tables and the open transaction of its connection', () =>
    using(true, async (conn) => {
      await adapter.query(conn, 'CREATE TEMP TABLE mine AS SELECT i FROM big WHERE i <= 30', []);
      expect(await rowsOf(read(conn, 'SELECT i FROM mine', 10))).toHaveLength(30);
      await adapter.query(conn, 'DROP TABLE mine', []);

      await adapter.beginTransaction!(conn);
      await adapter.query(conn, 'INSERT INTO copy SELECT i FROM big WHERE i <= 30', []);
      expect(await rowsOf(read(conn, 'SELECT i FROM copy', 10))).toHaveLength(30);
      await adapter.rollbackTransaction!(conn);
      expect(await rowsOf(read(conn, 'SELECT i FROM copy', 10))).toEqual([]);
    })
  );

  it('reports the error of a statement that fails', () =>
    using(true, async (conn) => {
      await expect(rowsOf(read(conn, 'SELECT * FROM missing_table', 10))).rejects.toThrow(/missing_table/);
    })
  );
});

describe('readBatches · what only one engine has', () => {
  it('sqlite keeps each value as it was stored, and reads a PRAGMA', async () => {
    const adapter = getAdapter('sqlite');
    const conn = await adapter.acquire(files.sqlite, {}, true);
    const collect = async (sql: string) => {
      const rows: unknown[] = [];
      for await (const batch of ConnectionFactory.readBatches('sqlite', conn, sql, [], { batchSize: 1 })) rows.push(...batch);
      return rows;
    };
    const sql = `SELECT '007' AS text, 1.5 AS real, x'00ff' AS blob, 1 AS a, 2 AS a UNION ALL SELECT 7, '1', NULL, 3, 4`;
    expect(await collect(sql)).toEqual(await adapter.query(conn, sql, []));
    expect(await collect('PRAGMA table_info(big)')).toHaveLength(2);
    await adapter.release(conn);
  });

  it('sqlite keeps the rows not yet read in a temporary table, not in memory', async () => {
    const adapter = getAdapter('sqlite');
    const conn = await adapter.acquire(files.sqlite, {}, true);
    const batches = ConnectionFactory.readBatches('sqlite', conn, 'SELECT i FROM big', [], { batchSize: 10 });
    await batches.next();
    const waiting = await adapter.query<{ name: string }>(conn, 'SELECT name FROM sqlite_temp_master', []);
    expect(waiting).toHaveLength(1);
    expect(await adapter.query(conn, `SELECT count(*) AS n FROM temp."${waiting[0]!.name}"`, [])).toEqual([{ n: 5000 }]);
    await batches.return(undefined);
    await adapter.release(conn);
  });

  it('duckdb reads the schema and variables its shared connection has set', async () => {
    const adapter = getAdapter('duckdb');
    const conn = await adapter.acquire(files.duckdb, {}, true);
    const one = async (sql: string) => {
      for await (const [row] of ConnectionFactory.readBatches<any>('duckdb', conn, sql, [], { batchSize: 1 })) return row;
    };
    await adapter.query(conn, 'CREATE SCHEMA "s.1"', []);
    await adapter.query(conn, 'CREATE TABLE "s.1".here AS SELECT 5 AS v', []);
    await adapter.query(conn, `SET schema='"s.1"'`, []);
    expect(await one('SELECT v FROM here')).toEqual({ v: 5 });
    await adapter.setCurrentSchema!(conn, 'main');
    await adapter.query(conn, 'SET VARIABLE fox = 7', []);
    expect(await one("SELECT getvariable('fox') AS v")).toEqual({ v: 7 });
    await adapter.query(conn, 'RESET VARIABLE fox', []);
    await adapter.release(conn);
  });
});
