/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * `sys.sql_modules.definition` is NULL for a view created WITH ENCRYPTION, for
 * everyone, and for any view when the user lacks VIEW DEFINITION. One such view
 * used to fail the load of the whole schema, even for sa.
 */
import { afterEach, expect, it, vi } from 'vitest';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { SqlServerProvider } from './sqlserver.provider.js';

afterEach(() => vi.restoreAllMocks());

it('loads a schema with a view whose text cannot be read', async () => {
  vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async (_provider: string, _options: unknown, sql: string) =>
    sql.includes('FROM sys.views v')
      ? [
          { view_name: 'v_hidden', definition: null },
          { view_name: 'v_open', definition: 'CREATE VIEW dbo.v_open AS SELECT 1 AS n' },
        ]
      : []) as never);

  const objects = await new SqlServerProvider().getTables({ database: 'd1' } as never, 'dbo');

  expect(objects.map((o) => [o.objectType, o.name, o.definition])).toEqual([
    ['VIEW', 'v_hidden', ''],
    ['VIEW', 'v_open', 'SELECT 1 AS n'],
  ]);
});
