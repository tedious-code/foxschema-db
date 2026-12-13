/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { oracleAdapter } from './oracle.adapter.js';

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
    expect(optionsOfCall(execute, 0)).toEqual({ outFormat: OUT_FORMAT_OBJECT, autoCommit: true });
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
    const getConnection = vi.fn(async () => ({ close: vi.fn() }));
    (oracleAdapter as any).driver = { OUT_FORMAT_OBJECT: 4002, CLOB: 2017, getConnection };
    await oracleAdapter.acquire('h:1521/FREEPDB1', { username: 'u', password: 'p', timeout: { connectMs: 7_000 } } as any, false);
    expect(getConnection).toHaveBeenCalledWith(expect.objectContaining({ connectTimeout: 7 }));
  });
});
