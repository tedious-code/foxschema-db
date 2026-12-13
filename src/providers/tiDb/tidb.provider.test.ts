/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * TiDB declares `information_schema.STATISTICS.NON_UNIQUE` as a VARCHAR, so
 * mysql2 hands back the string "0" where MySQL gives the number 0. Reading it
 * with `=== 0` turned every TiDB UNIQUE index into a plain one: the migration
 * emitted `CREATE INDEX` (duplicates then went in) and Index Advisor offered
 * "safe" drop SQL for products.sku, customers.email, categories.slug.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { MysqlProvider } from '../mysql/mysql.provider.js';
import { TiDbProvider } from './tidb.provider.js';

type Row = Record<string, unknown>;

function mockCatalog(nonUnique: { slug: unknown; name: unknown }) {
  const statistics: Row[] = [
    { TABLE_NAME: 'categories', INDEX_NAME: 'PRIMARY', NON_UNIQUE: nonUnique.slug, COLUMN_NAME: 'id', SEQ_IN_INDEX: 1 },
    { TABLE_NAME: 'categories', INDEX_NAME: 'slug', NON_UNIQUE: nonUnique.slug, COLUMN_NAME: 'slug', SEQ_IN_INDEX: 1 },
    { TABLE_NAME: 'categories', INDEX_NAME: 'idx_name', NON_UNIQUE: nonUnique.name, COLUMN_NAME: 'name', SEQ_IN_INDEX: 1 },
  ];
  vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async (_provider: string, _options: unknown, sql: string) => {
    if (sql.includes('information_schema.TABLES')) return [{ TABLE_NAME: 'categories', TABLE_TYPE: 'BASE TABLE' }];
    if (sql.includes('information_schema.COLUMNS'))
      return ['id', 'slug', 'name'].map((c, i) => ({
        TABLE_NAME: 'categories',
        COLUMN_NAME: c,
        COLUMN_TYPE: c === 'id' ? 'int' : 'varchar(80)',
        IS_NULLABLE: 'NO',
        COLUMN_DEFAULT: null,
        EXTRA: '',
        COLUMN_KEY: '',
        ORDINAL_POSITION: i + 1,
        COLLATION_NAME: null,
      }));
    if (sql.includes('information_schema.STATISTICS')) return statistics;
    return [];
  }) as never);
}

afterEach(() => vi.restoreAllMocks());

describe('TiDB index uniqueness (NON_UNIQUE comes back as a string)', () => {
  it('reads NON_UNIQUE "0" as a unique index', async () => {
    mockCatalog({ slug: '0', name: '1' });
    const schema = await new TiDbProvider().loadSchema({ dialect: 'tidb', database: 'demo_a' } as never, 'demo_a');
    const byName = Object.fromEntries(schema.tables.categories.indexes.map((i) => [i.name, i.uniqueRule]));
    expect(byName).toEqual({ PRIMARY: 'P', slug: 'U', idx_name: 'D' });
    expect(schema.tables.categories.uniqueConstraints).toEqual([{ name: 'slug', columns: ['slug'] }]);
  });

  it('hands the unique flag through to the table model the utilities read', async () => {
    mockCatalog({ slug: '0', name: '1' });
    const [table] = await new TiDbProvider().getTables({ dialect: 'tidb', database: 'demo_a' } as never, 'demo_a');
    const slug = table.indices?.find((i) => i.name === 'slug');
    expect(slug?.unique).toBe(true);
    expect(table.indices?.find((i) => i.name === 'idx_name')?.unique).toBe(false);
  });

  it('still reads MySQL numeric NON_UNIQUE (0 / 1) the same way', async () => {
    mockCatalog({ slug: 0, name: 1 });
    const schema = await new MysqlProvider().loadSchema({ dialect: 'mysql', database: 'demo_a' } as never, 'demo_a');
    const byName = Object.fromEntries(schema.tables.categories.indexes.map((i) => [i.name, i.uniqueRule]));
    expect(byName).toEqual({ PRIMARY: 'P', slug: 'U', idx_name: 'D' });
  });
});
