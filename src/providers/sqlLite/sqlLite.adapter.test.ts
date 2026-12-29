/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * P0-9 (2026-12-07): SQLite has one cached handle per file, shared by the
 * whole server. A `BEGIN` typed in the editor put that handle — and so schema
 * load, every other tab and every other feature — inside the user's
 * transaction. `pooled: false` (an editor session) must get a handle of its own.
 */
import { ReadBudget } from '../../cores/read-budget.js';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sqliteAdapter } from './sqlLite.adapter.js';

const dbPath = join(tmpdir(), `fox-sqlite-adapter-${process.pid}-${Date.now()}.db`);
const a = sqliteAdapter as typeof sqliteAdapter & { transactionState?: (db: unknown) => string };

beforeAll(() => {
  const Database = createRequire(import.meta.url)('better-sqlite3') as new (path: string) => {
    exec(sql: string): void;
    close(): void;
  };
  const db = new Database(dbPath);
  db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)');
  db.close();
});

afterAll(async () => {
  await sqliteAdapter.closeAll();
  rmSync(dbPath, { force: true });
});

describe('sqliteAdapter dedicated handles', () => {
  it('opens its own handle for pooled: false, so a BEGIN on it stays there', async () => {
    const shared = await sqliteAdapter.acquire(dbPath, {}, true);
    const session = await sqliteAdapter.acquire(dbPath, {}, false);
    expect(session).not.toBe(shared);

    await sqliteAdapter.query(session, 'BEGIN', []);
    expect(a.transactionState?.(session)).toBe('open');
    expect(a.transactionState?.(shared)).toBe('idle');

    await sqliteAdapter.release(session);
    expect(session.open).toBe(false);
    // The shared handle is still the cached one, and still usable.
    expect(await sqliteAdapter.acquire(dbPath, {}, true)).toBe(shared);
    await expect(sqliteAdapter.query(shared, 'SELECT count(*) AS n FROM t', [])).resolves.toEqual([{ n: 0 }]);
  });
});

describe('sqliteAdapter rows', () => {
  const sql = 'SELECT 1 AS id, 9007199254740993 AS id, 1.5 UNION ALL SELECT 2, 3, 4';

  it('keeps two columns of one name and the digits of a big integer', async () => {
    const db = await sqliteAdapter.acquire(dbPath, {}, true);
    const read = await sqliteAdapter.queryPositional(db, sql, []);
    expect(read).toEqual({ columns: ['id', 'id', '1.5'], rows: [[1, '9007199254740993', 1.5], [2, 3, 4]] });
    expect((await sqliteAdapter.queryPositional(db, sql, [], 1)).rows).toHaveLength(1);
    expect(await sqliteAdapter.query(db, 'SELECT 9007199254740993 AS id', [])).toEqual([{ id: '9007199254740993' }]);
    // A row left unread would keep the handle busy.
    expect(await sqliteAdapter.queryPositional(db, 'DELETE FROM t', [])).toEqual({ columns: [], rows: [] });
  });
});

describe('sqliteAdapter with a size limit', () => {
  it('stops at the first row that does not fit, and leaves the handle free', async () => {
    const db = await sqliteAdapter.acquire(dbPath, {}, true);
    const budget = new ReadBudget(5000);
    const sql = "WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g) SELECT i, printf('%.*c', 1000, 'x') FROM g";
    expect((await sqliteAdapter.queryPositional(db, sql, [], undefined, budget)).rows).toHaveLength(4);
    expect(budget.cut).toBe(true);
    expect(await sqliteAdapter.query(db, 'SELECT 1 AS a', [])).toEqual([{ a: 1 }]);
  });
});
