/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * O2 (2026-12-13): the SQL editor said "0 rows" for an UPDATE that changed
 * rows on PostgreSQL, Oracle and SQL Server. A write returns no result set,
 * and the count the driver did report (pg `rowCount`, oracledb
 * `rowsAffected`, mssql `rowsAffected`, mysql2 `affectedRows`, better-sqlite3
 * `changes`) never left the adapter. `ConnectionFactory.affectedRows` reads it
 * back for the statement that just ran on that connection.
 */
import { afterAll, afterEach, describe, expect, it, vi } from 'vitest';
import { createRequire } from 'node:module';
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ConnectionFactory } from './connection-factory.js';
import { oracleAdapter } from '../providers/oracle/oracle.adapter.js';
import { sqlServerAdapter } from '../providers/sqlServer/sqlserver.adapter.js';

afterEach(() => {
  vi.restoreAllMocks();
});

describe('ConnectionFactory.affectedRows', () => {
  it.each(['postgres', 'cockroachdb', 'yugabytedb', 'redshift'])('%s: pg rowCount of the last statement', async (dialect) => {
    const client = {
      query: vi.fn(async (q: unknown) =>
        typeof q === 'string'
          ? { rows: [], fields: [], rowCount: 3, command: 'UPDATE' }
          : { rows: [], fields: [], rowCount: 5, command: 'DELETE' }
      ),
    };
    await ConnectionFactory.executeOnConnection(dialect, client, 'UPDATE t SET a = 1', []);
    expect(ConnectionFactory.affectedRows(dialect, client)).toBe(3);
    await ConnectionFactory.executePositional(dialect, client, 'DELETE FROM t', []);
    expect(ConnectionFactory.affectedRows(dialect, client)).toBe(5);
  });

  it.each(['mysql', 'mariadb', 'tidb'])('%s: mysql2 affectedRows from the OK packet', async (dialect) => {
    const conn = { query: vi.fn(async () => [{ affectedRows: 2, serverStatus: 2 }, undefined]) };
    await ConnectionFactory.executePositional(dialect, conn, 'UPDATE t SET a = 1', []);
    expect(ConnectionFactory.affectedRows(dialect, conn)).toBe(2);
    // A SELECT has no OK packet: no count, not the previous statement's.
    conn.query.mockResolvedValueOnce([[[1]], [{ name: 'a' }]] as never);
    await ConnectionFactory.executePositional(dialect, conn, 'SELECT a FROM t', []);
    expect(ConnectionFactory.affectedRows(dialect, conn)).toBeUndefined();
  });

  it('oracle: oracledb rowsAffected', async () => {
    (oracleAdapter as any).driver = { OUT_FORMAT_OBJECT: 4002 };
    try {
      const conn = { execute: vi.fn(async () => ({ rowsAffected: 4 })) };
      const handle = { _type: 'tx', conn };
      await ConnectionFactory.executeOnConnection('oracle', handle, 'UPDATE t SET a = 1', []);
      expect(ConnectionFactory.affectedRows('oracle', handle)).toBe(4);
    } finally {
      (oracleAdapter as any).driver = undefined;
    }
  });

  // mssql's rowsAffected lists trigger statements' counts before the
  // statement's own ([2, 0, 2] for an UPDATE of 2 rows with an audit trigger,
  // checked live), so the statement's count is the last one. A DECLARE with an
  // initial value reports [1]; it changed no rows.
  it('sqlserver: the statement\'s own count, not its triggers\' or a DECLARE\'s', async () => {
    let reply: unknown = { recordset: undefined, recordsets: [], rowsAffected: [2, 0, 2] };
    class Request {
      input() {}
      query = vi.fn(async () => reply);
      batch = vi.fn(async () => ({ recordset: undefined, recordsets: [], rowsAffected: [6] }));
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ Request });
    const pooled = { _type: 'pool', pool: {} };
    await ConnectionFactory.executePositional('sqlserver', pooled, 'UPDATE t SET a = 1 WHERE id < 3', []);
    expect(ConnectionFactory.affectedRows('sqlserver', pooled)).toBe(2);
    reply = { recordset: undefined, recordsets: [], rowsAffected: [1] };
    await ConnectionFactory.executePositional('sqlserver', pooled, 'DECLARE @x int = 1', []);
    expect(ConnectionFactory.affectedRows('sqlserver', pooled)).toBeUndefined();
    const session = { _type: 'pool', pool: {}, dedicated: true, established: true, session: {} };
    await ConnectionFactory.executeOnConnection('sqlserver', session, 'DELETE FROM t', []);
    expect(ConnectionFactory.affectedRows('sqlserver', session)).toBe(6);
  });

  describe('sqlite', () => {
    const dbPath = join(tmpdir(), `fox-affected-${process.pid}-${Date.now()}.db`);
    afterAll(async () => {
      await ConnectionFactory.closeAll();
      rmSync(dbPath, { force: true });
    });

    it('better-sqlite3 changes, and none for a statement that changes no rows', async () => {
      const Database = createRequire(import.meta.url)('better-sqlite3') as new (p: string) => { exec(s: string): void; close(): void };
      const seed = new Database(dbPath);
      seed.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, a INT); INSERT INTO t (a) VALUES (1), (2), (3)');
      seed.close();
      const db = await ConnectionFactory.create('sqlite', { database: dbPath }, { pooled: false });
      try {
        await ConnectionFactory.executeOnConnection('sqlite', db, 'UPDATE t SET a = 9 WHERE id < 3', []);
        expect(ConnectionFactory.affectedRows('sqlite', db)).toBe(2);
        // sqlite3_changes() keeps the last DML's count through DDL; that is not this statement's.
        await ConnectionFactory.executeOnConnection('sqlite', db, 'CREATE TABLE u (id INT)', []);
        expect(ConnectionFactory.affectedRows('sqlite', db) ?? 0).toBe(0);
      } finally {
        await ConnectionFactory.close('sqlite', db);
      }
    });
  });

  it('is undefined for a dialect whose adapter keeps no count', () => {
    expect(ConnectionFactory.affectedRows('clickhouse', {})).toBeUndefined();
  });
});

/**
 * 2026-12-07: KILL, and Utilities Analyze / Optimize, answered 500 on SQL
 * Server although they ran. mssql leaves `recordset` undefined for a statement
 * that returns no rows; the adapter returned it as the row array and
 * `ConnectionFactory.executeQuery` read `.length` off undefined.
 */
describe('SQL Server statements that return no recordset', () => {
  it('succeed through executeQuery with an empty result', async () => {
    class Request {
      input() {}
      query = vi.fn(async () => ({ recordset: undefined, recordsets: [], rowsAffected: [] }));
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ Request });
    vi.spyOn(sqlServerAdapter, 'acquire').mockResolvedValue({ _type: 'pool', pool: {} } as never);
    vi.spyOn(sqlServerAdapter, 'release').mockResolvedValue();
    await expect(ConnectionFactory.executeQuery('sqlserver', { host: 'h' }, 'KILL 57', [])).resolves.toEqual([]);
    await expect(
      ConnectionFactory.executeQuery('sqlserver', { host: 'h' }, 'UPDATE STATISTICS dbo.t WITH FULLSCAN', [])
    ).resolves.toEqual([]);
  });
});
