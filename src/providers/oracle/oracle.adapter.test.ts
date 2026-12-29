/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { ReadBudget } from '../../cores/read-budget.js';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { keepStoredFields, oracleAdapter } from './oracle.adapter.js';

/**
 * node-oracledb defaults `autoCommit` to false, and closing a connection rolls
 * back what it did not commit. Every write the editor, grid Save and Data Peek
 * made on Oracle reported success and was then lost on release. These pin the
 * option the adapter hands `execute`.
 */
describe('oracle adapter · commit behaviour', () => {
  const OUT_FORMAT_OBJECT = 4002;

  function fakeConnection() {
    const execute = vi.fn(async (_sql: string, _params: unknown[], _opts: Record<string, unknown>) => ({ rows: [] }));
    const conn = { execute, commit: vi.fn(async () => undefined), rollback: vi.fn(async () => undefined), close: vi.fn(async () => undefined) };
    (oracleAdapter as any).driver = { OUT_FORMAT_OBJECT };
    return { handle: { _type: 'tx' as const, conn }, conn, execute };
  }

  const optionsOfCall = (execute: ReturnType<typeof fakeConnection>['execute'], n: number) =>
    execute.mock.calls[n]![2];

  afterEach(() => {
    (oracleAdapter as any).driver = undefined;
  });

  it('commits a statement run outside a transaction — release would roll it back', async () => {
    const { handle, execute } = fakeConnection();
    await oracleAdapter.query(handle as any, 'INSERT INTO t (a) VALUES (:1)', [1]);
    expect(optionsOfCall(execute, 0)).toMatchObject({ outFormat: OUT_FORMAT_OBJECT, autoCommit: true });
  });

  it('does not commit inside a transaction the caller opened, so commit/rollback still decide', async () => {
    const { handle, conn, execute } = fakeConnection();
    await oracleAdapter.beginTransaction(handle as any);
    await oracleAdapter.query(handle as any, 'UPDATE t SET a = :1', [2]);
    await oracleAdapter.commitTransaction(handle as any);
    expect(optionsOfCall(execute, 0)).toMatchObject({ autoCommit: false });
    expect(conn.commit).toHaveBeenCalledTimes(1);

    // After the commit the handle is back to statement-level commits.
    await oracleAdapter.query(handle as any, 'DELETE FROM t WHERE a = :1', [2]);
    expect(optionsOfCall(execute, 1)).toMatchObject({ autoCommit: true });
  });

  it('a rolled-back transaction leaves nothing committed, and ends the transaction', async () => {
    const { handle, conn, execute } = fakeConnection();
    await oracleAdapter.beginTransaction(handle as any);
    await oracleAdapter.query(handle as any, 'DELETE FROM t', []);
    await oracleAdapter.rollbackTransaction(handle as any);
    expect(optionsOfCall(execute, 0)).toMatchObject({ autoCommit: false });
    expect(conn.rollback).toHaveBeenCalledTimes(1);

    await oracleAdapter.query(handle as any, 'INSERT INTO t (a) VALUES (:1)', [3]);
    expect(optionsOfCall(execute, 1)).toMatchObject({ autoCommit: true });
  });
});

/**
 * Releasing an Oracle connection with an adapter transaction still open.
 *
 * node-oracledb's `connection.close()` rolls back any uncommitted work — for
 * a standalone connection (the session ends) and for a pooled one (the
 * driver rolls back before the connection rejoins the pool; node-oracledb
 * docs, "Connection Pooling": "any ongoing transaction will be rolled back").
 * So release() needs no explicit rollback; it must only close, never commit.
 * Outside a transaction `query` autocommits, so there is nothing pending.
 */
describe('oracle adapter · release with a transaction open', () => {
  const OUT_FORMAT_OBJECT = 4002;

  afterEach(() => {
    (oracleAdapter as any).driver = undefined;
  });

  function conn() {
    return {
      execute: vi.fn(async (_sql: string, _params: unknown[], _opts: Record<string, unknown>) => ({ rows: [] })),
      commit: vi.fn(async () => undefined),
      rollback: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
  }

  it.each(['pool', 'tx'] as const)('a %s handle is closed — which rolls back — and never committed', async (kind) => {
    (oracleAdapter as any).driver = { OUT_FORMAT_OBJECT };
    const c = conn();
    const handle = kind === 'pool' ? { _type: 'pool' as const, pool: {}, conn: c } : { _type: 'tx' as const, conn: c };
    await oracleAdapter.beginTransaction(handle as any);
    await oracleAdapter.query(handle as any, 'UPDATE t SET a = :1', [1]);
    await oracleAdapter.release(handle as any);
    expect(c.execute.mock.calls[0]![2]).toMatchObject({ autoCommit: false });
    expect(c.close).toHaveBeenCalledTimes(1);
    expect(c.commit).not.toHaveBeenCalled();
  });
});

/**
 * Review 2026-12-13: an editor session or migration opens a dedicated
 * connection with getConnection(). Without a connectTimeout an unreachable
 * listener held the request for the OS TCP timeout; the pooled path had one.
 */
describe('oracle adapter · dedicated connection', () => {
  afterEach(() => {
    (oracleAdapter as any).driver = undefined;
  });

  it('opens with a connect timeout, like the pool', async () => {
    const getConnection = vi.fn(async () => ({ execute: vi.fn(async () => ({})), close: vi.fn() }));
    (oracleAdapter as any).driver = { OUT_FORMAT_OBJECT: 4002, CLOB: 2017, getConnection };
    await oracleAdapter.acquire('h:1521/FREEPDB1', { username: 'u', password: 'p', timeout: { connectMs: 7_000 } } as any, false);
    expect(getConnection).toHaveBeenCalledWith(expect.objectContaining({ connectTimeout: 7 }));
  });
});

/**
 * 2026-12-07: Oracle DATE and TIMESTAMP showed seven hours late. Thin mode
 * builds a JS Date in the API server's local time and the editor serialised it
 * in UTC (`2024-01-15 00:00:00` as `2024-01-15T07:00:00.000Z`); a grid Save or
 * data migrate then bound that text, which the session's `DD-MON-RR` format
 * cannot read. Zoneless values are read as their wall-clock text; Fox's own
 * writes give the format explicitly (rowDml), not the session.
 */
describe('oracle adapter · dates and times', () => {
  const DB_TYPE_DATE = { name: 'DATE' };
  const DB_TYPE_TIMESTAMP = { name: 'TIMESTAMP' };
  const DB_TYPE_TIMESTAMP_TZ = { name: 'TIMESTAMP WITH TIME ZONE' };
  const DB_TYPE_TIMESTAMP_LTZ = { name: 'TIMESTAMP WITH LOCAL TIME ZONE' };
  const driverConsts = { OUT_FORMAT_OBJECT: 4002, CLOB: 2017, DB_TYPE_DATE, DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMP_TZ, DB_TYPE_TIMESTAMP_LTZ };

  afterEach(() => {
    (oracleAdapter as any).driver = undefined;
    vi.restoreAllMocks();
  });

  it('reads DATE and TIMESTAMP as wall-clock text; zoned timestamps stay instants', async () => {
    (oracleAdapter as any).driver = driverConsts;
    const execute = vi.fn(async (_sql: string, _params: unknown[], _opts: any) => ({ rows: [] }));
    await oracleAdapter.query({ _type: 'tx', conn: { execute } } as any, 'SELECT d FROM t', []);
    const handler = execute.mock.calls[0]![2].fetchTypeHandler as (m: { dbType: unknown }) => any;
    // Thin mode decodes a DATE into local-time fields; these are what was stored.
    expect(handler({ dbType: DB_TYPE_DATE }).converter(new Date(2024, 0, 15, 0, 0, 0))).toBe('2024-01-15 00:00:00');
    expect(handler({ dbType: DB_TYPE_DATE }).converter(new Date(2024, 0, 15, 10, 20, 30))).toBe('2024-01-15 10:20:30');
    expect(handler({ dbType: DB_TYPE_TIMESTAMP }).converter(new Date(2024, 0, 15, 10, 20, 30, 123))).toBe('2024-01-15 10:20:30.123');
    expect(handler({ dbType: DB_TYPE_DATE }).converter(null)).toBeNull();
    expect(handler({ dbType: DB_TYPE_TIMESTAMP_TZ })).toBeUndefined();
    expect(handler({ dbType: DB_TYPE_TIMESTAMP_LTZ })).toBeUndefined();
  });

  // Second pass: a session-wide NLS_DATE_FORMAT broke the user's own
  // `WHERE d > '01-JAN-24'` (ORA-01858). Sessions keep Oracle's defaults.
  it('leaves the session date format alone, on dedicated and pooled connections', async () => {
    const dedicated = { execute: vi.fn(async () => ({})), close: vi.fn(async () => undefined) };
    let poolConfig: any;
    const pooledConn = { execute: vi.fn(async () => ({})), close: vi.fn(async () => undefined) };
    (oracleAdapter as any).driver = {
      ...driverConsts,
      getConnection: vi.fn(async () => dedicated),
      createPool: vi.fn(async (config: any) => {
        poolConfig = config;
        return { getConnection: async () => pooledConn, close: async () => undefined };
      }),
    };
    await oracleAdapter.acquire('h:1521/svc', { username: 'u', password: 'p' }, false);
    expect(dedicated.execute).not.toHaveBeenCalled();
    await oracleAdapter.acquire(`h:1521/svc_${Date.now()}`, { username: 'u', password: 'p' }, true);
    expect(poolConfig.sessionCallback).toBeUndefined();
    expect(pooledConn.execute).not.toHaveBeenCalled();
  });

});

describe('oracle adapter · the hour daylight saving skips', () => {
  const zone = process.env.TZ;
  afterEach(() => {
    if (zone === undefined) delete process.env.TZ;
    else process.env.TZ = zone;
    (oracleAdapter as any).driver = undefined;
  });

  /** The driver's own factory (oracledb/lib/util.js). */
  const factory = () => ({
    makeDate: (local: boolean, y: number, mo: number, d: number, h: number, mi: number, s: number, ms: number) =>
      local ? new Date(y, mo - 1, d, h, mi, s, ms) : new Date(Date.UTC(y, mo - 1, d, h, mi, s, ms)),
  });

  async function shown(value: Date): Promise<string> {
    let handler: any;
    const driver = { DB_TYPE_TIMESTAMP: 'ts', DB_TYPE_DATE: 'date' };
    (oracleAdapter as any).driver = driver;
    const conn = { execute: async (_s: string, _p: unknown[], o: any) => { handler = o.fetchTypeHandler; return { rows: [] }; } };
    await oracleAdapter.query({ _type: 'tx', conn } as any, 'SELECT 1 FROM DUAL', []);
    return handler({ dbType: 'ts' }).converter(value);
  }

  it('is shown as stored', async () => {
    process.env.TZ = 'America/New_York';
    const util = factory();
    expect(await shown(util.makeDate(true, 2024, 3, 10, 2, 30, 0, 0))).toBe('2024-03-10 03:30:00');
    keepStoredFields(util);
    keepStoredFields(util);
    expect(await shown(util.makeDate(true, 2024, 3, 10, 2, 30, 0, 5))).toBe('2024-03-10 02:30:00.005');
    expect(await shown(util.makeDate(true, 2024, 3, 10, 3, 30, 0, 0))).toBe('2024-03-10 03:30:00');
    // A zoned value is an instant: still the plain Date it was.
    expect(util.makeDate(false, 2024, 3, 10, 2, 30, 0, 0).toISOString()).toBe('2024-03-10T02:30:00.000Z');
  });

  it('leaves a driver without that factory alone', () => {
    expect(() => { keepStoredFields(undefined); keepStoredFields({}); }).not.toThrow();
  });
});

describe('oracle adapter · rows', () => {
  afterEach(() => {
    (oracleAdapter as any).driver = undefined;
  });

  it('reads NUMBER as text, keeps two columns of one name, and stops at maxRows', async () => {
    const execute = vi.fn(async (_sql: string, _params: unknown[], _options: any) => ({ metaData: [{ name: 'ID' }, { name: 'ID_1' }], rows: [[1, 2]] }));
    (oracleAdapter as any).driver = { OUT_FORMAT_ARRAY: 4001, DB_TYPE_NUMBER: 'number', STRING: 'string' };
    const read = await oracleAdapter.queryPositional({ _type: 'tx', conn: { execute } } as any, 'SELECT a.id, b.id FROM a, b', [], 51);
    expect(read).toEqual({ columns: ['ID', 'ID_1'], rows: [[1, 2]] });
    const options = execute.mock.calls[0]![2];
    expect(options).toMatchObject({ outFormat: 4001, maxRows: 51 });
    const handler = options.fetchTypeHandler({ dbType: 'number' });
    expect(handler.type).toBe('string');
    expect(handler.converter('9007199254740993')).toBe('9007199254740993');
    expect(handler.converter('42')).toBe(42);
  });

  it('with a size limit, reads from a cursor, stops at the limit and closes it', async () => {
    (oracleAdapter as any).driver = { OUT_FORMAT_ARRAY: 4001 };
    const open = (getRows: (count: number) => Promise<unknown[][]>) => {
      const resultSet = { getRows: vi.fn(getRows), close: vi.fn(async () => undefined) };
      const execute = vi.fn(async (_sql: string, _params: unknown[], _options: any) => ({ metaData: [{ name: 'V' }], resultSet }));
      const read = (maxRows: number | undefined, budget: ReadBudget) =>
        oracleAdapter.queryPositional({ _type: 'tx', conn: { execute } } as any, 'SELECT v FROM t', [], maxRows, budget);
      return { resultSet, execute, read };
    };
    const rows = (n: number) => Array.from({ length: n }, () => ['x'.repeat(100)]);

    const endless = open(async (count) => rows(count));
    const budget = new ReadBudget(116 * 150);
    expect((await endless.read(undefined, budget)).rows).toHaveLength(150);
    expect(budget.cut).toBe(true);
    expect(endless.execute.mock.calls[0]![2]).toMatchObject({ resultSet: true });
    expect(endless.resultSet.getRows).toHaveBeenCalledTimes(2);
    expect(endless.resultSet.close).toHaveBeenCalledTimes(1);

    expect((await open(async (count) => rows(count)).read(120, new ReadBudget(1e9))).rows).toHaveLength(120);
    const failing = open(async () => { throw new Error('ORA-01476'); });
    await expect(failing.read(undefined, new ReadBudget(1e9))).rejects.toThrow('ORA-01476');
    expect(failing.resultSet.close).toHaveBeenCalledTimes(1);
  });
});
