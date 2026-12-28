/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * SQLite and DuckDB keep one open handle per file for the life of the process.
 * A deleted or replaced file (a restore) went on being read through the old
 * handle. Both adapters run the same cases here, against real files.
 */
import { createRequire } from 'node:module';
import { copyFileSync, existsSync, mkdtempSync, renameSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { DriverAdapter } from '@foxschema/sql';
import { duckDbAdapter } from '../providers/duckDb/duckdb.adapter.js';
import { sqliteAdapter } from '../providers/sqlLite/sqlLite.adapter.js';
import { SharedFileHandles } from './shared-file-handles.js';

const require = createRequire(import.meta.url);
const dir = mkdtempSync(join(tmpdir(), 'fox-shared-file-handles-'));

afterAll(async () => {
  await Promise.all([sqliteAdapter.closeAll(), duckDbAdapter.closeAll()]);
  rmSync(dir, { recursive: true, force: true });
});

/** Write a database holding one value, with a connection the adapter knows nothing about. */
type MakeFile = (path: string, value: string) => Promise<void>;

function sqliteFile(journalMode: 'DELETE' | 'WAL'): MakeFile {
  return async (path, value) => {
    const Database = require('better-sqlite3');
    const db = new Database(path);
    db.pragma(`journal_mode = ${journalMode}`);
    db.exec(`CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('${value}')`);
    db.close();
  };
}

const duckDbFile: MakeFile = async (path, value) => {
  const { DuckDBInstance } = require('@duckdb/node-api');
  const instance = await DuckDBInstance.create(path);
  const conn = await instance.connect();
  await conn.run(`CREATE TABLE t AS SELECT '${value}' AS v`);
  conn.closeSync();
  instance.closeSync();
};

const engines: { name: string; adapter: DriverAdapter; makeFile: MakeFile }[] = [
  { name: 'sqlite', adapter: sqliteAdapter, makeFile: sqliteFile('DELETE') },
  { name: 'sqlite-wal', adapter: sqliteAdapter, makeFile: sqliteFile('WAL') },
  { name: 'duckdb', adapter: duckDbAdapter, makeFile: duckDbFile },
];

describe.each(engines)('$name: a file changed behind the cached handle', ({ name, adapter, makeFile }) => {
  let n = 0;
  /** A live database holding 'old', and a backup beside it holding 'new'. */
  async function files(): Promise<{ live: string; backup: string }> {
    const live = join(dir, `${name}-${++n}.db`);
    const backup = `${live}.backup`;
    await makeFile(live, 'old');
    await makeFile(backup, 'new');
    // The two are written within one clock tick on a coarse file system.
    utimesSync(live, new Date(2026, 0, 1), new Date(2026, 0, 1));
    return { live, backup };
  }
  const values = async (handle: unknown): Promise<unknown[]> =>
    (await adapter.query<{ v: unknown }>(handle, 'SELECT v FROM t', [])).map((row) => row.v);
  async function readOnce(path: string): Promise<unknown[]> {
    const handle = await adapter.acquire(path, {}, true);
    try {
      return await values(handle);
    } finally {
      await adapter.release(handle);
    }
  }

  // Windows refuses to delete or rename over a file that is open.
  const unixIt = it.skipIf(process.platform === 'win32');

  unixIt('reads the new file after a replacement', async () => {
    const { live, backup } = await files();
    expect(await readOnce(live)).toEqual(['old']);
    renameSync(backup, live);
    expect(await readOnce(live)).toEqual(['new']);
  });

  it('reads the new content after a copy over the same file', async () => {
    const { live, backup } = await files();
    expect(await readOnce(live)).toEqual(['old']);
    copyFileSync(backup, live);
    expect(await readOnce(live)).toEqual(['new']);
  });

  unixIt('fails while the file is gone, without creating one, and recovers when it is back', async () => {
    const { live, backup } = await files();
    expect(await readOnce(live)).toEqual(['old']);
    rmSync(live);
    await expect(readOnce(live)).rejects.toThrow(/no longer exists/);
    await expect(readOnce(live)).rejects.toThrow(/no longer exists/);
    await expect(adapter.acquire(live, {}, false)).rejects.toThrow();
    expect(existsSync(live)).toBe(false);
    renameSync(backup, live);
    expect(await readOnce(live)).toEqual(['new']);
  });

  unixIt('leaves a handle in use open until its last user releases it', async () => {
    const { live, backup } = await files();
    const first = await adapter.acquire(live, {}, true);
    const second = await adapter.acquire(live, {}, true);
    expect(second).toBe(first);
    await adapter.beginTransaction(first);
    await adapter.query(first, "INSERT INTO t VALUES ('mine')", []);

    // A restore must take SQLite's side files with it: a `-wal` left behind is
    // replayed over the new file, by any program that opens it.
    for (const suffix of ['-wal', '-shm']) rmSync(live + suffix, { force: true });
    renameSync(backup, live);
    expect(await readOnce(live)).toEqual(['new']);

    await adapter.release(second);
    expect(await values(first)).toEqual(['old', 'mine']);
    await adapter.commitTransaction(first);
    await adapter.release(first);
    await expect(values(first)).rejects.toThrow();
    expect(await readOnce(live)).toEqual(['new']);
  });

  it('keeps sharing one handle while it is in use, though the file is written to', async () => {
    const { live } = await files();
    const first = await adapter.acquire(live, {}, true);
    await adapter.query(first, "INSERT INTO t VALUES ('more')", []);
    utimesSync(live, new Date(), new Date());
    const second = await adapter.acquire(live, {}, true);
    expect(second).toBe(first);
    await adapter.release(first);
    await adapter.release(second);
    expect(await readOnce(live)).toEqual(['old', 'more']);
  });

  it('keeps the cached handle while the file is unchanged', async () => {
    const { live } = await files();
    const first = await adapter.acquire(live, {}, true);
    await adapter.release(first);
    const second = await adapter.acquire(live, {}, true);
    expect(second).toBe(first);
    await adapter.release(second);
  });
});

describe('handles that depend on each other', () => {
  it('duckdb: an editor session keeps the instance it shares open', async () => {
    const live = join(dir, 'duckdb-session.db');
    await duckDbFile(live, 'old');
    const session = await duckDbAdapter.acquire(live, {}, false);
    await duckDbAdapter.beginTransaction(session);
    await duckDbAdapter.query(session, "INSERT INTO t VALUES ('mine')", []);
    utimesSync(live, new Date(2026, 0, 1), new Date(2026, 0, 1));

    const shared = await duckDbAdapter.acquire(live, {}, true);
    expect(shared.instance).toBe(session.instance);
    await duckDbAdapter.release(shared);
    await duckDbAdapter.commitTransaction(session);
    await duckDbAdapter.release(session);
  });

  it('sqlite: a released handle left in a transaction is not closed by a write to the file', async () => {
    const live = join(dir, 'sqlite-open-tx.db');
    await sqliteFile('DELETE')(live, 'old');
    const first = await sqliteAdapter.acquire(live, {}, true);
    await sqliteAdapter.beginTransaction(first);
    await sqliteAdapter.release(first);
    utimesSync(live, new Date(2026, 0, 1), new Date(2026, 0, 1));
    const second = await sqliteAdapter.acquire(live, {}, true);
    expect(second).toBe(first);
    await sqliteAdapter.rollbackTransaction(second);
    await sqliteAdapter.release(second);
  });

  it.each([
    ['sqlite', sqliteAdapter],
    ['duckdb', duckDbAdapter],
  ] as [string, DriverAdapter][])('%s: :memory: keeps its one handle and its rows', async (_name, adapter) => {
    const first = await adapter.acquire(':memory:', {}, true);
    await adapter.query(first, 'CREATE TABLE kept (id INTEGER)', []);
    await adapter.release(first);
    const second = await adapter.acquire(':memory:', {}, true);
    expect(second).toBe(first);
    expect(await adapter.query(second, 'SELECT * FROM kept', [])).toEqual([]);
    await adapter.release(second);
  });
});

describe('a handle nobody uses', () => {
  const MINUTE = 60 * 1000;
  type Handle = { path: string; closed: boolean; busy?: boolean };
  let handles: SharedFileHandles<Handle>;
  let n = 0;
  const newFile = () => {
    const path = join(dir, `idle-${++n}.db`);
    writeFileSync(path, 'x');
    return path;
  };
  const once = async (path: string) => {
    const handle = await handles.acquire(path);
    handles.release(handle);
    return handle;
  };

  beforeEach(() => {
    vi.useFakeTimers();
    handles = new SharedFileHandles<Handle>({
      open: (path) => ({ path, closed: false }),
      close: (handle) => void (handle.closed = true),
      inTransaction: (handle) => handle.busy === true,
    });
  });
  afterEach(async () => {
    await handles.closeAll();
    vi.useRealTimers();
  });

  it('is closed after ten minutes, counted from its last use', async () => {
    const path = newFile();
    const handle = await once(path);
    vi.advanceTimersByTime(8 * MINUTE);
    expect(await once(path)).toBe(handle);
    vi.advanceTimersByTime(8 * MINUTE);
    expect(handle.closed).toBe(false);
    vi.advanceTimersByTime(3 * MINUTE);
    expect(handle.closed).toBe(true);
    // Opened again when it is next wanted, and nothing keeps ticking until then.
    expect((await once(path)).closed).toBe(false);
    vi.advanceTimersByTime(12 * MINUTE);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('is closed within a minute or so once its file is gone', async () => {
    const path = newFile();
    const handle = await once(path);
    rmSync(path);
    vi.advanceTimersByTime(MINUTE);
    expect(handle.closed).toBe(true);
  });

  it('stays open while it is used, in a transaction, or an in-memory database', async () => {
    const used = await handles.acquire(newFile());
    const busy = await once(newFile());
    busy.busy = true;
    const memory = await once(':memory:');
    vi.advanceTimersByTime(60 * MINUTE);
    expect([used.closed, busy.closed, memory.closed]).toEqual([false, false, false]);
    handles.release(used);
    vi.advanceTimersByTime(11 * MINUTE);
    expect(used.closed).toBe(true);
  });

  it('does not let a path whose file has gone be opened, after the handle was closed too', async () => {
    const path = newFile();
    await once(path);
    vi.advanceTimersByTime(12 * MINUTE);
    rmSync(path);
    await expect(handles.acquire(path)).rejects.toThrow(/no longer exists/);
    writeFileSync(path, 'back');
    expect((await once(path)).closed).toBe(false);
  });

  it('is closed on request, or when its last user is done', async () => {
    const path = newFile();
    const idle = await once(path);
    handles.closeFile(path);
    expect(idle.closed).toBe(true);
    const used = await handles.acquire(path);
    handles.closeFile(path);
    expect(used.closed).toBe(false);
    handles.release(used);
    expect(used.closed).toBe(true);
  });
});

it('duckdb does not create a database where a closed one was deleted', async () => {
  const live = join(dir, 'duckdb-closed-then-deleted.db');
  await duckDbFile(live, 'old');
  await duckDbAdapter.release(await duckDbAdapter.acquire(live, {}, true));
  duckDbAdapter.closeFile(live);
  rmSync(live);
  await expect(duckDbAdapter.acquire(live, {}, true)).rejects.toThrow(/no longer exists/);
  expect(existsSync(live)).toBe(false);
});
