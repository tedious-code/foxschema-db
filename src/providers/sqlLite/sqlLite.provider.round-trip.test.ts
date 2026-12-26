/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * P1 (2026-12-07): a SQLite table migrated to an empty database did not come
 * out the same. A UNIQUE constraint's internal `sqlite_autoindex_*` index was
 * read as an ordinary index and emitted as `CREATE UNIQUE INDEX
 * sqlite_autoindex_…` ("object name reserved for internal use"), and a
 * function default came back without the parentheses SQLite requires
 * (`DEFAULT datetime('now')` is a syntax error). This loads a real file,
 * generates the CREATE, runs it on a second file and compares again.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CompareModule, SqlGeneratorModule } from '@foxschema/sql';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { SqliteProvider } from './sqlLite.provider.js';

type Db = { exec(sql: string): void; close(): void };
const Database = createRequire(import.meta.url)('better-sqlite3') as new (path: string) => Db;

const stamp = `${process.pid}-${Date.now()}`;
const sourcePath = join(tmpdir(), `fox-sqlite-rt-src-${stamp}.db`);
const targetPath = join(tmpdir(), `fox-sqlite-rt-tgt-${stamp}.db`);

beforeAll(() => {
  const db = new Database(sourcePath);
  db.exec(`
    CREATE TABLE customers (
      id INTEGER PRIMARY KEY,
      email TEXT UNIQUE,
      code TEXT,
      region TEXT,
      created_at TEXT DEFAULT (datetime('now')),
      score INTEGER DEFAULT (1 + 2),
      status TEXT DEFAULT 'new',
      ratio REAL DEFAULT -1.5,
      touched TEXT DEFAULT CURRENT_TIMESTAMP,
      UNIQUE (code, region)
    );
    CREATE INDEX idx_customers_region ON customers (region);
  `);
  db.close();
  new Database(targetPath).close();
});

afterAll(async () => {
  await ConnectionFactory.closeAll().catch(() => undefined);
  rmSync(sourcePath, { force: true });
  rmSync(targetPath, { force: true });
});

describe('SQLite UNIQUE constraints and function defaults survive a migration', () => {
  it('reads the autoindexes as constraints and keeps defaults renderable', async () => {
    const [customers] = await new SqliteProvider().getTables({ database: sourcePath }, 'main');
    const auto = customers!.indices.filter((i) => i.name.startsWith('sqlite_autoindex_'));
    expect(auto).toHaveLength(2);
    expect(auto.every((i) => i.constraint && i.unique)).toBe(true);
    expect(customers!.indices.find((i) => i.name === 'idx_customers_region')?.constraint).toBeFalsy();

    const def = Object.fromEntries(customers!.columns.map((c) => [c.name, c.defaultValue]));
    expect(def).toMatchObject({
      created_at: "(datetime('now'))",
      score: '(1 + 2)',
      status: "'new'",
      ratio: '-1.5',
      touched: 'CURRENT_TIMESTAMP',
    });
  });

  it('the generated CREATE runs on an empty database and the next compare is clean', async () => {
    const provider = new SqliteProvider();
    const source = await provider.getTables({ database: sourcePath }, 'main');
    const empty = await provider.getTables({ database: targetPath }, 'main');
    const compare = new CompareModule();

    const first = await compare.compare(source, empty, { source: 'sqlite', target: 'sqlite' });
    const steps = new SqlGeneratorModule().generateMigrationPlan(first.tables.filter((t) => t.status !== 'UNCHANGED'), 'sqlite');
    const statements = steps.flatMap((s) => s.statements).filter((s) => !s.trim().startsWith('--'));
    expect(statements.some((s) => /INDEX\b.*sqlite_autoindex/i.test(s))).toBe(false);

    const db = new Database(targetPath);
    try {
      for (const sql of statements) db.exec(sql);
    } finally {
      db.close();
    }

    const migrated = await provider.getTables({ database: targetPath }, 'main');
    const second = await compare.compare(source, migrated, { source: 'sqlite', target: 'sqlite' });
    expect(second.tables.filter((t) => t.status !== 'UNCHANGED').map((t) => t.tableName)).toEqual([]);
  });
});

it('gives two foreign keys to one parent different names', async () => {
  const path = join(tmpdir(), `fox-sqlite-rt-fk-${stamp}.db`);
  const db = new Database(path);
  db.exec(`
    CREATE TABLE users (id INTEGER PRIMARY KEY);
    CREATE TABLE posts (
      id INTEGER PRIMARY KEY,
      made_by INTEGER REFERENCES users (id),
      seen_by INTEGER REFERENCES users (id)
    );
  `);
  db.close();
  try {
    const provider = new SqliteProvider();
    const posts = (await provider.getTables({ database: path }, 'main')).find((t) => t.name === 'posts')!;
    expect(new Set(posts.foreignKeys.map((f) => f.name)).size).toBe(2);
    expect(posts.foreignKeys.map((f) => f.name)).toContain('fk_posts_users');
  } finally {
    rmSync(path, { force: true });
  }
});
