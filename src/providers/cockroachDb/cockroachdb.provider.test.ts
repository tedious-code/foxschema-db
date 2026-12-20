/**
 * P2 (2026-12-07): CockroachDB listed `crdb_internal` as a schema. Its system
 * schemas (crdb_internal, pg_extension, information_schema, pg_catalog) are
 * catalog views, not user schemas, and must not appear in the schema list.
 *
 * P2: CockroachDB writes every relation in a stored view fully qualified with
 * the database (`FROM foxdb.demo_a.products`), so the generated
 * `CREATE VIEW … AS SELECT … FROM foxdb.demo_b.products` pointed back at the
 * source database. The database qualifier is dropped on read.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { CockroachDbProvider } from './cockroachdb.provider.js';

afterEach(() => vi.restoreAllMocks());

describe('CockroachDB schema list', () => {
  it('hides the system schemas', async () => {
    // what information_schema.schemata returns on CockroachDB 24, minus the SQL filter
    const all = ['crdb_internal', 'information_schema', 'pg_catalog', 'pg_extension', 'public', 'sales'];
    vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async () =>
      all.map((schema_name) => ({ schema_name }))) as never);
    const schemas = await new CockroachDbProvider().listSchemas({ dialect: 'cockroachdb' } as never);
    expect(schemas).toEqual(['public', 'sales']);
  });
});

describe('CockroachDB view definitions', () => {
  it('drop the database qualifier, but not inside string literals', async () => {
    vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async (_p: string, _o: unknown, sql: string) => {
      if (/AS view_name/.test(sql)) {
        return [{
          view_name: 'v_low_stock',
          definition: `SELECT p.id, 'foxdb.demo_a.x' AS note FROM foxdb.demo_a.products AS p JOIN "foxdb".demo_a."Order Lines" AS l ON l.pid = p.id`,
        }];
      }
      return [];
    }) as never);
    const tables = await new CockroachDbProvider().getTables({ dialect: 'cockroachdb', database: 'foxdb' } as never, 'demo_a');
    const view = tables.find((t) => t.name === 'v_low_stock');
    expect(view?.definition).toBe(
      `SELECT p.id, 'foxdb.demo_a.x' AS note FROM demo_a.products AS p JOIN demo_a."Order Lines" AS l ON l.pid = p.id`
    );
  });
});
