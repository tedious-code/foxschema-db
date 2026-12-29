/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * mysql2's pool does not reset a connection on release(): one handed back
 * inside a transaction (`BEGIN` sent as SQL, or `SET autocommit = 0`) keeps it
 * — and its row locks — for whichever caller borrows it next (P0-9). MariaDB
 * and TiDB share this adapter.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { mysqlAdapter } from './mysql.adapter.js';

/** OK-packet server status bits (mysql2/lib/constants/server_status.js). */
const IN_TRANS = 1;
const AUTOCOMMIT = 2;

/** What mysql2 returns for a statement answered with an OK packet. */
const ok = (serverStatus: number) => ({ fieldCount: 0, affectedRows: 0, insertId: 0, info: '', serverStatus, warningStatus: 0 });

type Reply = unknown;

function fakeConnection(replies: Record<string, Reply>) {
  const answer = async (sql: string) => {
    const text = sql.replace(/\/\*[\s\S]*?\*\//g, '').replace(/--[^\n]*/g, '').trim().toUpperCase();
    const key = Object.keys(replies).find((k) => text.startsWith(k));
    const reply = key ? replies[key] : [];
    return [reply, undefined];
  };
  return {
    query: vi.fn(async (q: string | { sql: string }) => answer(typeof q === 'string' ? q : q.sql)),
    beginTransaction: vi.fn(async () => undefined),
    commit: vi.fn(async () => undefined),
    rollback: vi.fn(async () => undefined),
    release: vi.fn(),
    destroy: vi.fn(),
    end: vi.fn(async () => undefined),
  };
}

const REPLIES = {
  BEGIN: ok(IN_TRANS | AUTOCOMMIT),
  'START TRANSACTION': ok(IN_TRANS | AUTOCOMMIT),
  UPDATE: ok(IN_TRANS | AUTOCOMMIT),
  INSERT: ok(AUTOCOMMIT),
  COMMIT: ok(AUTOCOMMIT),
  ROLLBACK: ok(AUTOCOMMIT),
  'SET AUTOCOMMIT': ok(0),
  SELECT: [{ a: 1 }],
};

function stubDriver(conn: ReturnType<typeof fakeConnection>) {
  const createConnection = vi.fn(async () => conn);
  const pool = { getConnection: vi.fn(async () => conn), on: vi.fn(), end: vi.fn(async () => undefined) };
  const createPool = vi.fn(() => pool);
  vi.spyOn(mysqlAdapter as never as { load: () => unknown }, 'load').mockReturnValue({ createConnection, createPool });
  return { createConnection, createPool, pool };
}

let stamp = 0;
const cs = () => `mysql://u:p@h:3306/demo_a?stamp=${Date.now()}-${stamp++}`;

afterEach(() => {
  vi.restoreAllMocks();
});

describe('mysql adapter · pooled release', () => {
  it('returns a connection that only ran autocommitted statements to the pool', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.query(c, 'SELECT 1', []);
    await mysqlAdapter.query(c, 'INSERT INTO t VALUES (1)', []);
    await mysqlAdapter.release(c);
    expect(conn.release).toHaveBeenCalledTimes(1);
    expect(conn.destroy).not.toHaveBeenCalled();
  });

  it('destroys a connection released inside a transaction BEGIN opened as SQL', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.query(c, 'BEGIN', []);
    await mysqlAdapter.query(c, 'UPDATE t SET a = 2', []);
    await mysqlAdapter.release(c);
    expect(conn.destroy).toHaveBeenCalledTimes(1);
    expect(conn.release).not.toHaveBeenCalled();
  });

  it('destroys a connection released inside an adapter transaction', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.beginTransaction(c);
    await mysqlAdapter.release(c);
    expect(conn.destroy).toHaveBeenCalledTimes(1);
    expect(conn.release).not.toHaveBeenCalled();
  });

  it('returns it to the pool once the transaction was committed', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.query(c, 'BEGIN', []);
    await mysqlAdapter.query(c, 'UPDATE t SET a = 2', []);
    await mysqlAdapter.queryPositional!(c, 'COMMIT', []);
    await mysqlAdapter.release(c);
    expect(conn.release).toHaveBeenCalledTimes(1);
    expect(conn.destroy).not.toHaveBeenCalled();
  });

  it('destroys a connection left in autocommit = 0 — its next statement would open a transaction', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.query(c, 'SET autocommit = 0', []);
    await mysqlAdapter.release(c);
    expect(conn.destroy).toHaveBeenCalledTimes(1);
  });

  it('destroys a connection holding LOCK TABLES — table locks outlive the statement', async () => {
    const conn = fakeConnection({ ...REPLIES, LOCK: ok(AUTOCOMMIT) });
    stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, true);
    await mysqlAdapter.query(c, '/* keep */ -- note\n  LOCK TABLES t WRITE', []);
    await mysqlAdapter.release(c);
    expect(conn.destroy).toHaveBeenCalledTimes(1);
  });
});

describe('mysql adapter · dedicated connection and transaction state', () => {
  it('pooled: false opens its own connection and ends it on release', async () => {
    const conn = fakeConnection(REPLIES);
    const { createConnection, createPool } = stubDriver(conn);
    const c = await mysqlAdapter.acquire(cs(), {} as never, false);
    expect(createConnection).toHaveBeenCalledTimes(1);
    expect(createPool).not.toHaveBeenCalled();
    await mysqlAdapter.query(c, 'BEGIN', []);
    await mysqlAdapter.release(c);
    expect(conn.end).toHaveBeenCalledTimes(1);
    expect(conn.release).not.toHaveBeenCalled();
  });

  it('reads the transaction state off the server status of each OK packet', async () => {
    const conn = fakeConnection(REPLIES);
    stubDriver(conn);
    const state = (c: unknown) => (mysqlAdapter as never as { transactionState(c: unknown): string }).transactionState(c);
    const c = await mysqlAdapter.acquire(cs(), {} as never, false);
    expect(state(c)).toBe('unknown');
    await mysqlAdapter.query(c, 'INSERT INTO t VALUES (1)', []);
    expect(state(c)).toBe('idle');
    await mysqlAdapter.query(c, 'START TRANSACTION', []);
    expect(state(c)).toBe('open');
    await mysqlAdapter.query(c, 'SELECT 1', []);
    expect(state(c)).toBe('open');
    await mysqlAdapter.query(c, 'ROLLBACK', []);
    expect(state(c)).toBe('idle');
    await mysqlAdapter.beginTransaction(c);
    expect(state(c)).toBe('open');
    await mysqlAdapter.commitTransaction(c);
    expect(state(c)).toBe('idle');
    // autocommit off: a SELECT may open a transaction the client never hears about.
    await mysqlAdapter.query(c, 'SET autocommit = 0', []);
    expect(state(c)).toBe('unknown');
    await mysqlAdapter.release(c);
  });
});

/**
 * Review 2026-12-13 (B1): an editor session holds a dedicated connection
 * (createConnection) for minutes. When the server drops it while idle — KILL,
 * wait_timeout, a restart — mysql2 emits 'error' on it with no command to
 * fail, and with no listener Node throws: the whole API process went down.
 */
describe('mysql adapter · a dedicated connection that dies while idle', () => {
  it('does not take the process down', async () => {
    const { EventEmitter } = await import('node:events');
    const conn = Object.assign(new EventEmitter(), fakeConnection(REPLIES));
    stubDriver(conn as never);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const c = await mysqlAdapter.acquire(cs(), {} as never, false);
    const lost = Object.assign(new Error('Connection lost: The server closed the connection.'), { code: 'PROTOCOL_CONNECTION_LOST', fatal: true });
    expect(() => (c as InstanceType<typeof EventEmitter>).emit('error', lost)).not.toThrow();
    await mysqlAdapter.release(c);
  });
});

/**
 * 2026-12-07: DATE and DATETIME came back shifted by the API server's time
 * zone (`2024-01-15` as `2024-01-15T07:00:00.000Z`): mysql2 builds a JS Date
 * in local time, and the editor serialises it in UTC. The shifted text then
 * failed to write back (grid Save, data migrate). The engine's own text is
 * what the editor shows and writes back.
 */
describe('mysql adapter · dates and times are the engine text', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('asks mysql2 for date strings and exact big integers on pooled and dedicated connections', async () => {
    const configs: Record<string, unknown>[] = [];
    const conn = fakeConnection({});
    const driver = {
      createPool: vi.fn((config: Record<string, unknown>) => {
        configs.push(config);
        return { on: vi.fn(), getConnection: async () => conn, end: async () => undefined };
      }),
      createConnection: vi.fn(async (config: Record<string, unknown>) => {
        configs.push(config);
        return { ...conn, on: vi.fn() };
      }),
    };
    vi.spyOn(mysqlAdapter as never as { load: () => unknown }, 'load').mockReturnValue(driver);
    const cs = `mysql://u:p@h:3306/dates_${Date.now()}`;
    await mysqlAdapter.acquire(cs, {}, true);
    await mysqlAdapter.acquire(cs, {}, false);
    expect(configs).toHaveLength(2);
    for (const config of configs) expect(config).toMatchObject({ dateStrings: true, supportBigNumbers: true });
  });
});

/**
 * 2026-12-25: since mysql2 3.27 a MySQL 8 server that has not cached the
 * account refuses a sign-in without TLS unless `allowPublicKeyRetrieval` is
 * set. Fox sets it for this machine only: over a network the key can be
 * swapped and the password read.
 */
describe('mysql adapter · signing in to MySQL 8 without TLS', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const refusal = () => Object.assign(new Error('… set `allowPublicKeyRetrieval` to `true` …'), { code: 'PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED' });
  const at = (host: string) => `mysql://u:p@${host}:3306/keys_${stamp++}`;

  async function configsFor(uri: string): Promise<Record<string, unknown>[]> {
    const { createConnection, createPool } = stubDriver(fakeConnection({}));
    await mysqlAdapter.acquire(uri, {}, true);
    await mysqlAdapter.acquire(uri, {}, false);
    return [...createPool.mock.calls, ...createConnection.mock.calls].map((c) => (c as unknown[])[0] as Record<string, unknown>);
  }

  it.each(['localhost', 'LOCALHOST', '127.0.0.1', '127.8.9.1', '[::1]'])('fetches the server key from %s', async (host) => {
    const configs = await configsFor(at(host));
    expect(configs).toHaveLength(2);
    for (const config of configs) expect(config.allowPublicKeyRetrieval).toBe(true);
  });

  it.each(['db.example.com', '10.0.0.5', '128.0.0.1', '127.0.0.1.example.com', 'localhost.example.com', '[2001:db8::1]'])(
    'never fetches it from %s',
    async (host) => {
      const configs = await configsFor(at(host));
      expect(configs).toHaveLength(2);
      for (const config of configs) expect(config).not.toHaveProperty('allowPublicKeyRetrieval');
    }
  );

  it('leaves a URL that decides for itself alone', async () => {
    for (const config of await configsFor(`${at('127.0.0.1')}?allowPublicKeyRetrieval=false`)) {
      expect(config).not.toHaveProperty('allowPublicKeyRetrieval');
    }
  });

  it.each([true, false])('says to turn on TLS when the driver refuses (pooled: %s)', async (pooled) => {
    const { createConnection, pool } = stubDriver(fakeConnection({}));
    createConnection.mockRejectedValue(refusal());
    pool.getConnection.mockRejectedValue(refusal());
    const failed = mysqlAdapter.acquire(at('db.example.com'), {}, pooled);
    await expect(failed).rejects.toMatchObject({
      message: expect.stringContaining('Turn on TLS'),
      code: 'PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED',
    });
    await expect(failed).rejects.not.toThrow(/allowPublicKeyRetrieval/);
  });

  it('passes other errors through unchanged', async () => {
    const { createConnection } = stubDriver(fakeConnection({}));
    const denied = Object.assign(new Error('Access denied'), { code: 'ER_ACCESS_DENIED_ERROR' });
    createConnection.mockRejectedValue(denied);
    await expect(mysqlAdapter.acquire(at('db.example.com'), {}, false)).rejects.toBe(denied);
  });

  it('opens a new pool when TLS is turned on for the same URL', async () => {
    const { createPool } = stubDriver(fakeConnection({}));
    const uri = at('db.example.com');
    await mysqlAdapter.acquire(uri, {}, true);
    await mysqlAdapter.acquire(uri, { ssl: { enabled: true } }, true);
    expect(createPool).toHaveBeenCalledTimes(2);
  });

  it('opens a new pool when the certificate check is turned on for the same URL', async () => {
    const { createPool } = stubDriver(fakeConnection({}));
    const uri = at('db.example.com');
    await mysqlAdapter.acquire(uri, { ssl: { enabled: true } }, true);
    await mysqlAdapter.acquire(uri, { ssl: { enabled: true, rejectUnauthorized: true } }, true);
    await mysqlAdapter.acquire(uri, { ssl: { enabled: true, rejectUnauthorized: true, ca: 'OTHER' } }, true);
    expect(createPool).toHaveBeenCalledTimes(3);
  });

  it.each([true, false])('checks the server name along with the certificate (pooled: %s)', async (pooled) => {
    const { createConnection, createPool } = stubDriver(fakeConnection({}));
    const sslOf = async (ssl: { enabled: boolean; rejectUnauthorized?: boolean }) => {
      await mysqlAdapter.acquire(at('db.example.com'), { ssl }, pooled);
      return ((pooled ? createPool : createConnection).mock.lastCall as unknown as [{ ssl: unknown }])[0].ssl;
    };
    expect(await sslOf({ enabled: true, rejectUnauthorized: true })).toMatchObject({ rejectUnauthorized: true, verifyIdentity: true });
    expect(await sslOf({ enabled: true })).toMatchObject({ rejectUnauthorized: false, verifyIdentity: false });
  });
});
