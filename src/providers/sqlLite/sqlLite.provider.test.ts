/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * P0-11 (2026-12-07): SQLite lets a view be created over a column that does
 * not exist, and `PRAGMA table_info(view)` then throws "no such column". One
 * such view made the whole database impossible to load — snapshot, compare
 * and browse all answered 500 — so the user could not even see the view to
 * drop it.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createRequire } from 'node:module';
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { SqliteProvider } from './sqlLite.provider.js';

const dbPath = join(tmpdir(), `fox-sqlite-provider-${process.pid}-${Date.now()}.db`);

beforeAll(() => {
  const Database = createRequire(import.meta.url)('better-sqlite3') as new (path: string) => {
    exec(sql: string): void;
    close(): void;
  };
  const db = new Database(dbPath);
  db.exec(`
    CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);
    CREATE VIEW v_names AS SELECT id, name FROM customers;
    CREATE VIEW v_tier AS SELECT id, tier FROM customers;
  `);
  db.close();
});

afterAll(async () => {
  await ConnectionFactory.closeAll().catch(() => undefined);
  rmSync(dbPath, { force: true });
});

describe('SqliteProvider.loadSchema with a broken view', () => {
  it('still loads the database, and keeps the broken view with no columns', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    try {
      const schema = await new SqliteProvider().loadSchema({ database: dbPath }, 'main');

      expect(Object.keys(schema.tables)).toEqual(['customers']);
      expect(Object.keys(schema.views['v_names']![0]!.columns)).toEqual(['id', 'name']);
      const broken = schema.views['v_tier']![0]!;
      expect(broken.columns).toEqual({});
      expect(broken.definition).toMatch(/SELECT id, tier FROM customers/);
      expect(String(warn.mock.calls[0]?.[0])).toMatch(/v_tier.*no such column: tier/);
    } finally {
      warn.mockRestore();
    }
  });
});
