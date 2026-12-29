/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { ReadBudget } from '../../cores/read-budget.js';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, describe, expect, it } from 'vitest';
import { coerceDriverBigint } from '../../cores/exact-integers.js';
import { duckDbAdapter } from './duckdb.adapter.js';

describe('coerceDriverBigint', () => {
  it('keeps safe integers as numbers', () => {
    expect(coerceDriverBigint(42n)).toBe(42);
    expect(coerceDriverBigint(BigInt(Number.MAX_SAFE_INTEGER))).toBe(Number.MAX_SAFE_INTEGER);
  });

  it('stringifies integers past MAX_SAFE_INTEGER so PK WHERE keys are not rounded', () => {
    const unsafe = 9007199254740993n; // Number(unsafe) === 9007199254740992
    expect(Number(unsafe)).toBe(9007199254740992);
    expect(Number.isSafeInteger(Number(unsafe))).toBe(false);
    expect(coerceDriverBigint(unsafe)).toBe('9007199254740993');
  });
});

describe('duckDbAdapter external-access lock', () => {
  const dir = mkdtempSync(join(tmpdir(), 'fox-duckdb-lock-'));
  const secretFile = join(dir, 'secret.txt');
  const outFile = join(dir, 'out.csv');
  const dbFile = join(dir, 'user.duckdb');
  writeFileSync(secretFile, 'TOP_SECRET');

  afterAll(async () => {
    await duckDbAdapter.closeAll();
    rmSync(dir, { recursive: true, force: true });
  });

  it('blocks read_text, ATTACH, COPY TO, and re-enabling external access while allowing normal SQL and schema switching', async () => {
    const handle = await duckDbAdapter.acquire(dbFile, {}, false);
    await duckDbAdapter.query(handle, 'CREATE SCHEMA s1', []);
    await duckDbAdapter.setCurrentSchema(handle, 's1');
    await duckDbAdapter.query(handle, 'CREATE TABLE items (id INT, name VARCHAR)', []);
    await duckDbAdapter.query(handle, "INSERT INTO items VALUES (1, 'ok')", []);
    const rows = await duckDbAdapter.query<{ id: number; name: string }>(handle, 'SELECT id, name FROM items', []);
    expect(rows).toEqual([{ id: 1, name: 'ok' }]);

    await expect(
      duckDbAdapter.query(handle, `SELECT * FROM read_text('${secretFile.replace(/'/g, "''")}')`, []),
    ).rejects.toThrow(/file system operations are disabled|permission/i);
    await expect(
      duckDbAdapter.query(handle, `ATTACH '${join(dir, 'other.db').replace(/'/g, "''")}' AS m`, []),
    ).rejects.toThrow(/file system operations are disabled|permission/i);
    await expect(
      duckDbAdapter.query(handle, `COPY (SELECT 1) TO '${outFile.replace(/'/g, "''")}'`, []),
    ).rejects.toThrow(/file system operations are disabled|permission/i);
    await expect(
      duckDbAdapter.query(handle, 'SET enable_external_access = true', []),
    ).rejects.toThrow(/configuration has been locked/i);
  });

  it('refuses to open FoxSchema internal metadata database paths', async () => {
    await expect(duckDbAdapter.acquire(join(dir, 'foxschema.db'), {}, false)).rejects.toThrow(
      /internal metadata database/i,
    );
  });
});

describe('duckDbAdapter backup folder', () => {
  const root = mkdtempSync(join(tmpdir(), 'fox-duckdb-backup-'));
  const backups = join(root, 'backups');
  const outside = join(root, 'outside');
  const sq = (p: string) => `'${p.replace(/'/g, "''")}'`;
  const previous = process.env.FOX_DUCKDB_BACKUP_DIR;

  afterAll(async () => {
    if (previous === undefined) delete process.env.FOX_DUCKDB_BACKUP_DIR;
    else process.env.FOX_DUCKDB_BACKUP_DIR = previous;
    await duckDbAdapter.closeAll();
    rmSync(root, { recursive: true, force: true });
  });

  it('lets the Backup panel export into FOX_DUCKDB_BACKUP_DIR and nowhere else', async () => {
    mkdirSync(backups);
    mkdirSync(outside);
    process.env.FOX_DUCKDB_BACKUP_DIR = backups;
    const handle = await duckDbAdapter.acquire(join(root, 'data.duckdb'), {}, false);
    await duckDbAdapter.query(handle, 'CREATE TABLE t AS SELECT 1 AS x', []);

    // What the Backup panel runs: EXPORT DATABASE into a new folder inside it.
    await duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(join(backups, 'b1'))} (FORMAT PARQUET)`, []);
    expect(existsSync(join(backups, 'b1', 't.parquet'))).toBe(true);

    const blocked = /file system operations are disabled|permission/i;
    await expect(
      duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(join(outside, 'b2'))} (FORMAT PARQUET)`, []),
    ).rejects.toThrow(blocked);
    await expect(
      duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(`${backups}/../outside/b3`)} (FORMAT PARQUET)`, []),
    ).rejects.toThrow(blocked);
    // A sibling whose name only starts like the folder is not inside it.
    mkdirSync(`${backups}-evil`);
    await expect(
      duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(join(`${backups}-evil`, 'b4'))} (FORMAT PARQUET)`, []),
    ).rejects.toThrow(blocked);
    await expect(
      duckDbAdapter.query(handle, "SET allowed_directories = ['/']", []),
    ).rejects.toThrow(/configuration has been locked/i);
  });

  // 2026-12-07: "Run backup now" failed on a default install — nothing
  // created ./backups, and EXPORT DATABASE cannot write into a missing folder.
  it('creates the backups folder when a backup runs, on a default install', async () => {
    const fresh = join(root, 'fresh-install', 'backups');
    process.env.FOX_DUCKDB_BACKUP_DIR = fresh;
    const handle = await duckDbAdapter.acquire(join(root, 'fresh.duckdb'), {}, false);
    await duckDbAdapter.query(handle, 'CREATE TABLE t AS SELECT 1 AS x', []);
    expect(existsSync(fresh)).toBe(false);
    await duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(join(fresh, 'b1'))} (FORMAT PARQUET)`, []);
    expect(existsSync(join(fresh, 'b1', 't.parquet'))).toBe(true);
    await duckDbAdapter.release(handle);
  });

  it('says which folder to create when it cannot create the backups folder', async () => {
    const blocker = join(root, 'not-a-folder');
    writeFileSync(blocker, '');
    process.env.FOX_DUCKDB_BACKUP_DIR = join(blocker, 'backups');
    const handle = await duckDbAdapter.acquire(join(root, 'blocked.duckdb'), {}, false);
    await expect(
      duckDbAdapter.query(handle, `EXPORT DATABASE ${sq(join(blocker, 'backups', 'b1'))} (FORMAT PARQUET)`, []),
    ).rejects.toThrow(/backups folder .*not-a-folder.*FOX_DUCKDB_BACKUP_DIR/is);
    await duckDbAdapter.release(handle);
  });
});

/**
 * P0-9 (2026-12-07): one cached connection per file served every caller, so
 * an editor session's BEGIN put schema load and every other tab inside the
 * user's transaction. A dedicated acquire gets its own connection.
 */
describe('duckDbAdapter dedicated connections', () => {
  const dir = mkdtempSync(join(tmpdir(), 'fox-duckdb-session-'));
  const dbFile = join(dir, 'session.duckdb');

  afterAll(async () => {
    await duckDbAdapter.closeAll();
    rmSync(dir, { recursive: true, force: true });
  });

  it('reads rows as arrays, with both columns of one name and the digits of a big integer', async () => {
    const db = await duckDbAdapter.acquire(dbFile, {}, true);
    const sql = 'SELECT i AS id, 9007199254740993 AS id FROM range(5000) r(i)';
    const all = await duckDbAdapter.queryPositional(db, sql, []);
    expect(all.columns).toEqual(['id', 'id']);
    expect(all.rows).toHaveLength(5000);
    expect(all.rows[1]).toEqual([1, '9007199254740993']);
    expect((await duckDbAdapter.queryPositional(db, sql, [], 3)).rows).toHaveLength(3);
    expect(await duckDbAdapter.queryPositional(db, 'CREATE TEMP TABLE none (id INT)', [])).toEqual({ columns: [], rows: [] });
    expect((await duckDbAdapter.queryPositional(db, 'SELECT 1 AS a WHERE false', [])).columns).toEqual(['a']);
  });

  it('stops at the first row that does not fit the size limit', async () => {
    const db = await duckDbAdapter.acquire(dbFile, {}, true);
    const budget = new ReadBudget(5000);
    const read = await duckDbAdapter.queryPositional(db, "SELECT i, repeat('x', 1000) FROM range(5000) r(i)", [], undefined, budget);
    expect(read.rows).toHaveLength(4);
    expect(budget.cut).toBe(true);
  });

  it('keeps a transaction on the dedicated connection out of the shared one', async () => {
    const shared = await duckDbAdapter.acquire(dbFile, {}, true);
    await duckDbAdapter.query(shared, 'CREATE TABLE t (id INT)', []);
    const session = await duckDbAdapter.acquire(dbFile, {}, false);
    expect(session.conn).not.toBe(shared.conn);

    await duckDbAdapter.query(session, 'BEGIN TRANSACTION', []);
    await duckDbAdapter.query(session, 'INSERT INTO t VALUES (1)', []);
    // Uncommitted: the shared connection must not see it, nor be inside it.
    expect(await duckDbAdapter.query(shared, 'SELECT count(*) AS n FROM t', [])).toEqual([{ n: 0 }]);

    await duckDbAdapter.release(session);
    expect(await duckDbAdapter.query(shared, 'SELECT count(*) AS n FROM t', [])).toEqual([{ n: 0 }]);
    // The external-access lock is instance-wide, so it holds on the new connection too.
    const another = await duckDbAdapter.acquire(dbFile, {}, false);
    await expect(duckDbAdapter.query(another, 'SET enable_external_access = true', [])).rejects.toThrow(
      /configuration has been locked/i,
    );
    await duckDbAdapter.release(another);
  });
});
