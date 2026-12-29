/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * SQL Server and Azure SQL share one adapter class. What must still differ is
 * the dialect each registers under and Azure's encryption-on default.
 */
import { ReadBudget } from '../../cores/read-budget.js';
import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { sqlServerAdapter } from './sqlserver.adapter.js';
import { azureSqlAdapter } from '../azureSql/azuresql.adapter.js';

const config = (adapter: unknown) =>
  (adapter as { buildConfig(o: object): { options: { encrypt: boolean } } }).buildConfig({ host: 'h' });

describe('MssqlAdapter instances', () => {
  it('register as two dialects with separate pools', () => {
    expect(sqlServerAdapter.dialect).toBe('sqlserver');
    expect(azureSqlAdapter.dialect).toBe('azuresql');
    expect(sqlServerAdapter).not.toBe(azureSqlAdapter);
  });

  it('encrypts by default only for Azure SQL', () => {
    expect(config(sqlServerAdapter).options.encrypt).toBe(false);
    expect(config(azureSqlAdapter).options.encrypt).toBe(true);
  });
});

/**
 * P0-9 (2026-12-07): the editor's SQL Server session hopped 58 → 57 → 67. The
 * handle was the shared ConnectionPool itself, so every statement — even two
 * in one request — went to whichever pooled connection was free: BEGIN TRAN
 * on one, the UPDATE on another, ROLLBACK on a third ("no corresponding
 * BEGIN TRANSACTION"), and the open transactions stayed behind holding locks.
 */
describe('MssqlAdapter pooled: false', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  function stubDriver() {
    const pools: any[] = [];
    class ConnectionPool {
      config: any;
      connect = vi.fn(async () => {
        this.config.beforeConnect?.({});
        return this;
      });
      close = vi.fn(async () => undefined);
      on = vi.fn();
      constructor(config: any) {
        this.config = config;
        pools.push(this);
      }
    }
    class Request {
      constructor(readonly target: any) {}
      input() {}
      query = vi.fn(async () => ({ recordset: [] }));
      batch = vi.fn(async () => ({ recordset: [] }));
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ ConnectionPool, Request });
    return pools;
  }

  const a = sqlServerAdapter as never as {
    acquire: (cs: string, o: unknown, p: boolean) => Promise<any>;
    release: (h: unknown) => Promise<void>;
    query: (h: unknown, sql: string, p: unknown[]) => Promise<unknown>;
  };

  it('gives each dedicated acquire its own single-connection pool, closed on release', async () => {
    const pools = stubDriver();
    const cs = `Server=h;Database=demo_a;stamp=${Date.now()}`;
    const one = await a.acquire(cs, { host: 'h' }, false);
    const two = await a.acquire(cs, { host: 'h' }, false);

    expect(pools).toHaveLength(2);
    expect(one.pool).not.toBe(two.pool);
    for (const pool of pools) expect(pool.config.pool).toMatchObject({ max: 1, min: 1 });

    await a.release(one);
    expect(pools[0].close).toHaveBeenCalledTimes(1);
    expect(pools[1].close).not.toHaveBeenCalled();
    await a.release(two);
  });

  it('refuses to run on a dedicated connection the pool silently replaced', async () => {
    const pools = stubDriver();
    const handle = await a.acquire(`Server=h;stamp=${Date.now()}-r`, { host: 'h' }, false);
    await expect(a.query(handle, 'SELECT 1', [])).resolves.toBeDefined();
    // The driver reconnected under us: the session (and its transaction) is gone.
    pools[0].config.beforeConnect({});
    await expect(a.query(handle, 'SELECT 1', [])).rejects.toThrow(/connection was lost/i);
    await a.release(handle);
  });
});

/**
 * The shared pool hands each Request whichever TDS connection is free, and
 * mssql neither resets nor checks it on release. A batch that leaves a
 * transaction open (`BEGIN TRAN; UPDATE …` with no COMMIT) went back to the
 * pool with the transaction and its locks, for the next borrower to commit or
 * block on. tedious tracks the server's begin/commit/rollback ENVCHANGE tokens
 * in `connection.inTransaction`.
 */
describe('MssqlAdapter shared pool: a connection never goes back mid-transaction', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  type FakeTds = { inTransaction: boolean; closed: boolean; close: ReturnType<typeof vi.fn> };

  function stubDriver() {
    const pools: any[] = [];
    const tds: FakeTds[] = [];
    const released: FakeTds[] = [];
    class ConnectionPool {
      config: any;
      connect = vi.fn(async () => {
        const conn: FakeTds = { inTransaction: false, closed: false, close: vi.fn(() => { conn.closed = true; }) };
        tds.push(conn);
        this.config.beforeConnect?.(conn);
        return this;
      });
      close = vi.fn(async () => undefined);
      on = vi.fn();
      constructor(config: any) {
        this.config = config;
        pools.push(this);
      }
      async acquire() {
        return tds[tds.length - 1]!;
      }
      release(conn: FakeTds) {
        released.push(conn);
        return this;
      }
    }
    /** Like mssql's Request: borrow a connection, run, hand it back. */
    class Request {
      constructor(readonly target: any) {}
      input() {}
      query = vi.fn(async (sql: string) => {
        const conn: FakeTds = await this.target.acquire(this);
        if (/^\s*begin\s+tran/i.test(sql)) conn.inTransaction = true;
        if (/^\s*(commit|rollback)\b/i.test(sql)) conn.inTransaction = false;
        this.target.release(conn);
        return { recordset: [] };
      });
      /** A session's statements without parameters go as a batch; same effect here. */
      batch = vi.fn((sql: string) => this.query(sql));
    }
    const transactions: any[] = [];
    class Transaction {
      begin = vi.fn(async () => undefined);
      commit = vi.fn(async () => undefined);
      rollback = vi.fn(async () => undefined);
      constructor(readonly parent: any) {
        transactions.push(this);
      }
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ ConnectionPool, Request, Transaction });
    return { pools, tds, released, transactions };
  }

  const a = sqlServerAdapter as never as {
    acquire: (cs: string, o: unknown, p: boolean) => Promise<any>;
    release: (h: unknown) => Promise<void>;
    query: (h: unknown, sql: string, p: unknown[]) => Promise<unknown>;
    beginTransaction: (h: unknown) => Promise<void>;
    transactionState: (h: unknown) => string;
  };
  let n = 0;
  const cs = () => `Server=h;Database=demo_a;shared=${Date.now()}-${n++}`;

  it('closes a pooled connection a batch left inside a transaction, before the pool reuses it', async () => {
    const { tds, released } = stubDriver();
    const handle = await a.acquire(cs(), { host: 'h' }, true);
    await a.query(handle, 'BEGIN TRAN; UPDATE t SET a = 1', []);
    expect(released).toEqual([tds[0]]);
    expect(tds[0]!.close).toHaveBeenCalledTimes(1);
  });

  it('returns a pooled connection with no open transaction untouched', async () => {
    const { tds } = stubDriver();
    const handle = await a.acquire(cs(), { host: 'h' }, true);
    await a.query(handle, 'UPDATE t SET a = 1', []);
    expect(tds[0]!.close).not.toHaveBeenCalled();
  });

  it('keeps the transaction on a dedicated (session) connection — the session owns it', async () => {
    const { tds } = stubDriver();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    await a.query(handle, 'BEGIN TRAN', []);
    expect(tds[0]!.close).not.toHaveBeenCalled();
    expect(a.transactionState(handle)).toBe('open');
    await a.query(handle, 'ROLLBACK', []);
    expect(a.transactionState(handle)).toBe('idle');
    await a.release(handle);
  });

  it('rolls back an adapter transaction still open when its pooled handle is released', async () => {
    const { transactions } = stubDriver();
    const handle = await a.acquire(cs(), { host: 'h' }, true);
    await a.beginTransaction(handle);
    await a.release(handle);
    expect(transactions[0].rollback).toHaveBeenCalledTimes(1);
    expect(a.transactionState(handle)).toBe('unknown');
  });
});

/**
 * Verification 2026-12-13 (R1, R2). mssql 12.8.3's ConnectionPool.connect()
 * opens one test connection and destroys it before the real pool exists
 * (mssql/lib/base/connection-pool.js `_connect`), so `beforeConnect` fires
 * twice on a healthy one-connection pool: counting connects flagged every
 * dedicated handle "replaced" and its next statement failed with "The
 * connection was lost" — every SQL Server editor session and migration.
 *
 * And Request.query() always goes through sp_executesql (tedious `execSql`),
 * even with no parameters: `BEGIN TRAN` alone fails with "Transaction count
 * after EXECUTE indicates a mismatching number of BEGIN and COMMIT
 * statements", and a SET or a #temp table ends with the call. On a session a
 * statement without parameters must go as a batch (`execSqlBatch`).
 */
describe('MssqlAdapter dedicated handle on mssql 12.8.3', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  type Tds = { id: number; closed: boolean; inTransaction: boolean; nocount: boolean };

  function stubMssql() {
    const created: Tds[] = [];
    const log: { conn: number; mode: 'query' | 'batch'; sql: string; params: number }[] = [];
    const newTds = (config: any): Tds => {
      const tds: Tds = { id: created.length + 1, closed: false, inTransaction: false, nocount: false };
      created.push(tds);
      config.beforeConnect?.(tds);
      return tds;
    };
    class ConnectionPool {
      config: any;
      current?: Tds;
      constructor(config: any) {
        this.config = config;
      }
      /** Like mssql 12.8.3: one test connection, opened and destroyed, before the pool. */
      connect = vi.fn(async () => {
        const probe = newTds(this.config);
        probe.closed = true;
        return this;
      });
      /** tarn: validate (closed → drop) and create on demand, max 1. */
      async acquire() {
        if (!this.current || this.current.closed) this.current = newTds(this.config);
        return this.current;
      }
      release() {
        return this;
      }
      close = vi.fn(async () => {
        if (this.current) this.current.closed = true;
      });
      on = vi.fn();
    }
    class Request {
      arrayRowMode = false;
      private params = 0;
      constructor(readonly target: any) {}
      input() {
        this.params++;
      }
      private async run(mode: 'query' | 'batch', sql: string) {
        const conn: Tds = await this.target.acquire();
        log.push({ conn: conn.id, mode, sql, params: this.params });
        const text = sql.trim();
        if (/^begin\s+tran/i.test(text)) {
          // sp_executesql: the transaction count on return differs from entry.
          if (mode === 'query') {
            conn.inTransaction = true;
            throw new Error('Transaction count after EXECUTE indicates a mismatching number of BEGIN and COMMIT statements. Previous count = 0, current count = 1.');
          }
          conn.inTransaction = true;
        } else if (/^(commit|rollback)\b/i.test(text)) {
          if (!conn.inTransaction) throw new Error('The ROLLBACK TRANSACTION request has no corresponding BEGIN TRANSACTION.');
          conn.inTransaction = false;
        } else if (/^set\s+nocount\s+on/i.test(text)) {
          // A SET inside sp_executesql reverts when the call returns.
          if (mode === 'batch') conn.nocount = true;
        }
        const recordset: any[] = [];
        Object.defineProperty(recordset, 'columns', { enumerable: false, value: this.arrayRowMode ? [{ name: 'spid' }] : { spid: { name: 'spid' } } });
        if (/@@SPID/i.test(text)) recordset.push(this.arrayRowMode ? [conn.id] : { spid: conn.id });
        // mssql returns `columns` from query() in arrayRowMode, not from batch().
        return mode === 'query' && this.arrayRowMode
          ? { recordset, recordsets: [recordset], columns: [(recordset as unknown as { columns: unknown }).columns] }
          : { recordset, recordsets: [recordset] };
      }
      query = (sql: string) => this.run('query', sql);
      batch = (sql: string) => this.run('batch', sql);
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ ConnectionPool, Request });
    return { created, log };
  }

  const a = sqlServerAdapter as never as {
    acquire: (cs: string, o: unknown, p: boolean) => Promise<any>;
    release: (h: unknown) => Promise<void>;
    query: (h: unknown, sql: string, p: unknown[]) => Promise<any[]>;
    queryPositional: (h: unknown, sql: string, p: unknown[]) => Promise<{ columns: string[]; rows: unknown[][] }>;
    transactionState: (h: unknown) => string;
  };
  let n = 0;
  const cs = () => `Server=h;Database=demo_a;mssql1283=${Date.now()}-${n++}`;

  it('R1: a healthy session is not mistaken for a replaced one (the connect-time test connection)', async () => {
    const { log } = stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    for (let i = 0; i < 3; i++) await expect(a.query(handle, 'SELECT @@SPID AS spid', [])).resolves.toBeDefined();
    expect(new Set(log.map((e) => e.conn)).size).toBe(1);
    await a.release(handle);
  });

  it('R1: still refuses once the driver really reconnected under the session', async () => {
    const { created } = stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    await a.query(handle, 'SELECT @@SPID AS spid', []);
    // The server killed the session; the pool drops it and opens another.
    created.at(-1)!.closed = true;
    await expect(a.query(handle, 'SELECT @@SPID AS spid', [])).rejects.toThrow(/connection was lost/i);
    await a.release(handle);
  });

  it('R2: BEGIN TRAN, an UPDATE and ROLLBACK run as batches on one session; the transaction is tracked', async () => {
    const { log } = stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    await a.query(handle, 'BEGIN TRAN', []);
    expect(a.transactionState(handle)).toBe('open');
    await a.queryPositional(handle, 'UPDATE t SET a = 1', []);
    await a.query(handle, 'ROLLBACK', []);
    expect(a.transactionState(handle)).toBe('idle');
    const session = log.filter((e) => /TRAN|UPDATE|ROLLBACK/.test(e.sql));
    expect(session.map((e) => e.mode)).toEqual(['batch', 'batch', 'batch']);
    expect(new Set(session.map((e) => e.conn)).size).toBe(1);
    await a.release(handle);
  });

  it('R2: a SET on a session lasts beyond its statement', async () => {
    const { created } = stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    await a.query(handle, 'SET NOCOUNT ON', []);
    expect(created.at(-1)!.nocount).toBe(true);
    await a.release(handle);
  });

  it('R2: positional reads on a session keep their column names (batch returns them on the recordset)', async () => {
    stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    const out = await a.queryPositional(handle, 'SELECT @@SPID AS spid', []);
    expect(out.columns).toEqual(['spid']);
    expect(out.rows).toHaveLength(1);
    await a.release(handle);
  });

  it('R2: parameterized statements, and the shared pool, still go through sp_executesql', async () => {
    const { log } = stubMssql();
    const handle = await a.acquire(cs(), { host: 'h' }, false);
    await a.query(handle, 'SELECT @p0 AS v', [1]);
    expect(log.at(-1)).toMatchObject({ mode: 'query', params: 1 });
    await a.release(handle);
  });
});

/**
 * Second pass (2026-12): PostgreSQL, MySQL and Oracle return zoneless dates as
 * text; SQL Server still sent Date objects, serialised `2024-03-05T00:00:00.000Z`.
 * mssql reads them in UTC (useUTC), so the UTC fields are the stored value;
 * tedious keeps datetime2 / time digits past the millisecond on
 * `nanosecondsDelta`. datetimeoffset is an instant and stays a Date.
 */
describe('MssqlAdapter zoneless dates and times as text', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const t = (declaration: string) => ({ declaration });
  const withNs = (iso: string, ns: number) => Object.assign(new Date(iso), { nanosecondsDelta: ns });
  const meta = [
    { name: 'd', type: t('date') },
    { name: 'dt2', type: t('datetime2'), scale: 7 },
    { name: 'dt2s', type: t('datetime2'), scale: 2 },
    { name: 'dt2z', type: t('datetime2'), scale: 0 },
    { name: 'dt', type: t('datetime') },
    { name: 'sdt', type: t('smalldatetime') },
    { name: 'tm', type: t('time'), scale: 7 },
    { name: 'dto', type: t('datetimeoffset'), scale: 7 },
    { name: 'n', type: t('int') },
  ];
  const values = () => [
    new Date('2024-03-05T00:00:00.000Z'),
    withNs('2024-03-05T10:11:12.123Z', 0.0004567),
    withNs('2024-03-05T10:11:12.120Z', 0),
    withNs('2024-03-05T10:11:12.000Z', 0),
    new Date('2024-03-05T10:11:12.123Z'),
    new Date('2024-03-05T10:11:00.000Z'),
    withNs('1970-01-01T10:11:12.500Z', 0),
    new Date('2024-03-05T04:41:12.123Z'),
    7,
  ];
  const expected = [
    '2024-03-05',
    '2024-03-05 10:11:12.1234567',
    '2024-03-05 10:11:12.12',
    '2024-03-05 10:11:12',
    '2024-03-05 10:11:12.123',
    '2024-03-05 10:11:00',
    '10:11:12.5000000',
  ];

  function stub(result: () => unknown) {
    class Request {
      arrayRowMode = false;
      input() {}
      query = vi.fn(async () => result());
      batch = vi.fn(async () => result());
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ Request });
  }

  it('name-keyed rows', async () => {
    stub(() => {
      const v = values();
      const row = Object.fromEntries(meta.map((m, i) => [m.name, v[i]]));
      const recordset = Object.assign([row], { columns: Object.fromEntries(meta.map((m, i) => [m.name, { ...m, index: i }])) });
      return { recordset, rowsAffected: [1] };
    });
    const [row] = (await sqlServerAdapter.query({ _type: 'pool', pool: {} } as never, 'SELECT …', [])) as Record<string, unknown>[];
    expect(meta.slice(0, 7).map((m) => row![m.name])).toEqual(expected);
    expect(row!.dto).toBeInstanceOf(Date);
    expect(row!.n).toBe(7);
  });

  it('positional rows', async () => {
    stub(() => ({ recordset: [values()], columns: [meta], rowsAffected: [1] }));
    const result = await sqlServerAdapter.queryPositional({ _type: 'pool', pool: {} } as never, 'SELECT …', []);
    expect(result.rows[0]!.slice(0, 7)).toEqual(expected);
    expect(result.rows[0]![7]).toBeInstanceOf(Date);
  });

  it('with a size limit, takes rows as they arrive, of the first result only, and reports the last error', async () => {
    let failures: Error[] = [];
    class Request extends EventEmitter {
      stream = false;
      input() {}
      query = async () => {
        expect(this.stream).toBe(true);
        this.emit('recordset', meta);
        for (let i = 0; i < 5; i += 1) this.emit('row', values());
        this.emit('recordset', [{ name: 'other' }]);
        this.emit('row', ['other']);
        for (const failure of failures) this.emit('error', failure);
        return { rowsAffected: [5] };
      };
    }
    vi.spyOn(sqlServerAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ Request });
    const read = (budget: ReadBudget) =>
      sqlServerAdapter.queryPositional({ _type: 'pool', pool: {} } as never, 'SELECT …', [], undefined, budget);

    const all = await read(new ReadBudget(1e6));
    expect(all.columns).toEqual(meta.map((m) => m.name));
    expect(all.rows).toHaveLength(5);
    expect(all.rows[4]!.slice(0, 7)).toEqual(expected);
    const small = new ReadBudget(250);
    expect((await read(small)).rows.length).toBeLessThan(5);
    expect(small.cut).toBe(true);
    failures = [new Error('first'), new Error('Divide by zero')];
    await expect(read(new ReadBudget(1e6))).rejects.toThrow('Divide by zero');
  });
});
