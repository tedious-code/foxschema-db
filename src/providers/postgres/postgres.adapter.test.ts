import { describe, it, expect, vi, afterEach } from 'vitest';
import { EventEmitter } from 'node:events';
import { postgresAdapter } from './postgres.adapter.js';
import { redshiftAdapter } from '../redshift/redshift.adapter.js';

/**
 * A pool with no 'error' listener kills the whole process.
 *
 * `pg` emits 'error' on the POOL (not on a query) when an *idle* client fails:
 * a server restart, a failover, or an administrator terminating the backend
 * (SQLSTATE 57P01). Node treats an unhandled 'error' event on an EventEmitter
 * as a throw, so a single reseeded database took the entire API process down —
 * observed as the UI going 502 mid-run with no message.
 *
 * postgres, cockroachdb and yugabytedb all share the pg adapter, and redshift
 * has its own copy, so both are covered here.
 */

/** Minimal stand-in for pg.Pool: an EventEmitter, which is what pg's is. */
class FakePool extends EventEmitter {
  connect = vi.fn(async () => ({ release: vi.fn() }));
  end = vi.fn(async () => undefined);
}

function stubDriver(adapter: unknown, pool: FakePool) {
  // `load()` resolves the real `pg` package; swap it for a factory we control.
  const a = adapter as { load: () => unknown; pools: { clear?: () => void } };
  // Must be constructible: the adapter calls `new pg.Pool(...)`.
  const PoolCtor = class {
    constructor() {
      return pool as unknown as object;
    }
  };
  return vi.spyOn(a, 'load').mockReturnValue({ Pool: PoolCtor });
}

describe.each([
  ['postgres', postgresAdapter],
  ['redshift', redshiftAdapter],
])('%s adapter pool error handling', (name, adapter) => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('attaches an error listener so an idle-client failure cannot crash the process', async () => {
    const pool = new FakePool();
    stubDriver(adapter, pool);

    // Unique connection string per test so the pool cache does not hand back
    // a pool created by an earlier case.
    const cs = `postgresql://u:p@localhost:5432/db_${name}_${Date.now()}`;
    await (adapter as never as {
      acquire: (cs: string, o: unknown, p: boolean) => Promise<unknown>;
    }).acquire(cs, {}, true);

    expect(pool.listenerCount('error')).toBeGreaterThan(0);
  });

  it('survives the exact 57P01 that killed the API', async () => {
    const pool = new FakePool();
    stubDriver(adapter, pool);
    const cs = `postgresql://u:p@localhost:5432/db_${name}_57p01_${Date.now()}`;
    await (adapter as never as {
      acquire: (cs: string, o: unknown, p: boolean) => Promise<unknown>;
    }).acquire(cs, {}, true);

    const err = Object.assign(new Error('terminating connection due to administrator command'), {
      code: '57P01',
      severity: 'FATAL',
    });

    // Without a listener this line throws (that is the bug). It must not.
    expect(() => pool.emit('error', err)).not.toThrow();
  });

  it('reports the failure rather than swallowing it', async () => {
    const spy = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const pool = new FakePool();
    stubDriver(adapter, pool);
    const cs = `postgresql://u:p@localhost:5432/db_${name}_log_${Date.now()}`;
    await (adapter as never as {
      acquire: (cs: string, o: unknown, p: boolean) => Promise<unknown>;
    }).acquire(cs, {}, true);

    pool.emit('error', new Error('terminating connection due to administrator command'));

    expect(spy).toHaveBeenCalled();
    const logged = spy.mock.calls.flat().join(' ');
    expect(logged).toContain('terminating connection due to administrator command');
  });
});

/**
 * P0-9 (2026-12-07): an editor session runs a transaction across requests, so
 * it needs a connection of its own. `pooled: false` was ignored — the caller
 * got a pool client back, and its release() handed the client, transaction
 * and locks included, to the next caller (Utilities, schema load).
 */
describe.each([
  ['postgres', postgresAdapter],
  ['redshift', redshiftAdapter],
])('%s adapter dedicated connections and release', (name, adapter) => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  type Acquire = { acquire: (cs: string, o: unknown, p: boolean) => Promise<any>; release: (c: unknown) => Promise<void> };
  const a = adapter as never as Acquire & { transactionState?: (c: unknown) => string };

  function stubWithClient(pool: FakePool) {
    const clients: any[] = [];
    const ClientCtor = class extends EventEmitter {
      connect = vi.fn(async () => undefined);
      end = vi.fn(async () => undefined);
      release = vi.fn();
      constructor() {
        super();
        clients.push(this);
      }
    };
    const PoolCtor = class {
      constructor() {
        return pool as unknown as object;
      }
    };
    vi.spyOn(adapter as never as { load: () => unknown }, 'load').mockReturnValue({ Pool: PoolCtor, Client: ClientCtor });
    return clients;
  }

  it('opens a client of its own for pooled: false and ends it on release', async () => {
    const pool = new FakePool();
    const clients = stubWithClient(pool);
    const cs = `postgresql://u:p@localhost:5432/db_${name}_dedicated_${Date.now()}`;

    const conn = await a.acquire(cs, {}, false);
    expect(pool.connect).not.toHaveBeenCalled();
    expect(clients).toHaveLength(1);
    expect(conn).toBe(clients[0]);
    expect(conn.listenerCount('error')).toBeGreaterThan(0);

    await a.release(conn);
    expect(clients[0].end).toHaveBeenCalledTimes(1);
    expect(clients[0].release).not.toHaveBeenCalled();
  });

  it('destroys a pooled client released inside a transaction instead of reusing it', async () => {
    const inTx = { release: vi.fn(), getTransactionStatus: () => 'T' };
    const aborted = { release: vi.fn(), getTransactionStatus: () => 'E' };
    const idle = { release: vi.fn(), getTransactionStatus: () => 'I' };
    await a.release(inTx);
    await a.release(aborted);
    await a.release(idle);
    expect(inTx.release).toHaveBeenCalledWith(true);
    expect(aborted.release).toHaveBeenCalledWith(true);
    expect(idle.release).toHaveBeenCalledWith();
  });

  it('reports the transaction state pg tracks from the wire', () => {
    expect(a.transactionState?.({ getTransactionStatus: () => 'I' })).toBe('idle');
    expect(a.transactionState?.({ getTransactionStatus: () => 'T' })).toBe('open');
    expect(a.transactionState?.({ getTransactionStatus: () => 'E' })).toBe('failed');
    expect(a.transactionState?.({})).toBe('unknown');
  });
});

/**
 * 2026-12-07 (found on MySQL and Oracle; pg did the same): `date` and
 * zoneless `timestamp` came back shifted by the API server's time zone —
 * pg builds a JS Date in local time and the editor serialises it in UTC, so
 * `2024-01-15 10:20:30` read as `2024-01-15T17:20:30.000Z` and wrote back
 * seven hours off. They are read as PostgreSQL's text; `timestamptz` is an
 * instant and stays a Date.
 */
describe.each([
  ['postgres', postgresAdapter],
  ['redshift', redshiftAdapter],
])('%s adapter dates and times', (name, adapter) => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('reads date and timestamp as text, on pooled and dedicated connections', async () => {
    const configs: any[] = [];
    const ClientCtor = class extends EventEmitter {
      connect = vi.fn(async () => undefined);
      end = vi.fn(async () => undefined);
      constructor(config: unknown) {
        super();
        configs.push(config);
      }
    };
    const pool = new FakePool();
    const PoolCtor = class {
      constructor(config: unknown) {
        configs.push(config);
        return pool as unknown as object;
      }
    };
    const defaultParser = (text: string) => new Date(text);
    vi.spyOn(adapter as never as { load: () => unknown }, 'load').mockReturnValue({
      Pool: PoolCtor,
      Client: ClientCtor,
      types: { getTypeParser: () => defaultParser },
    });
    const a = adapter as never as { acquire: (cs: string, o: unknown, p: boolean) => Promise<unknown> };
    const cs = `postgresql://u:p@localhost:5432/db_${name}_dates_${Date.now()}`;
    await a.acquire(cs, {}, true);
    await a.acquire(cs, {}, false);
    expect(configs).toHaveLength(2);
    for (const config of configs) {
      const parse = (oid: number, text: string) => config.types.getTypeParser(oid, 'text')(text);
      expect(parse(1082, '2024-01-15')).toBe('2024-01-15');
      expect(parse(1114, '2024-01-15 10:20:30.123456')).toBe('2024-01-15 10:20:30.123456');
      expect(parse(1184, '2024-01-15 10:20:30+00')).toBeInstanceOf(Date);
    }
  });
});
