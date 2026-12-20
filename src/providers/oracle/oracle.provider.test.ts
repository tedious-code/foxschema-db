/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * P1 (2026-12-07): Oracle columns did not migrate as they were. Every
 * identity came back GENERATED ALWAYS (BY DEFAULT was hard-coded away),
 * `VARCHAR2(50 CHAR)` became `VARCHAR2(200)` — byte semantics, from
 * DATA_LENGTH — and `NVARCHAR2(20)` became `NVARCHAR2(40)`, because
 * DATA_LENGTH counts bytes and a national character takes two.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { OracleProvider } from './oracle.provider.js';

type Row = Record<string, unknown>;

const col = (over: Row): Row => ({
  TABLE_NAME: 'ORDERS', COLUMN_ID: 1, DATA_PRECISION: null, DATA_SCALE: null, NULLABLE: 'Y',
  DATA_DEFAULT: null, IDENTITY_COLUMN: 'NO', COLLATION: 'USING_NLS_COMP', CHAR_LENGTH: 0, CHAR_USED: null,
  DEFAULT_ON_NULL: 'NO', GENERATION_TYPE: null, ...over,
});

const columns: Row[] = [
  col({ COLUMN_NAME: 'ID_DEFAULT', DATA_TYPE: 'NUMBER', DATA_LENGTH: 22, IDENTITY_COLUMN: 'YES', GENERATION_TYPE: 'BY DEFAULT', DATA_DEFAULT: '"DEMO"."ISEQ$$_1".nextval' }),
  col({ COLUMN_NAME: 'ID_ALWAYS', DATA_TYPE: 'NUMBER', DATA_LENGTH: 22, IDENTITY_COLUMN: 'YES', GENERATION_TYPE: 'ALWAYS' }),
  col({ COLUMN_NAME: 'ID_ON_NULL', DATA_TYPE: 'NUMBER', DATA_LENGTH: 22, IDENTITY_COLUMN: 'YES', GENERATION_TYPE: 'BY DEFAULT', DEFAULT_ON_NULL: 'YES' }),
  col({ COLUMN_NAME: 'NAME_CHAR', DATA_TYPE: 'VARCHAR2', DATA_LENGTH: 200, CHAR_LENGTH: 50, CHAR_USED: 'C' }),
  col({ COLUMN_NAME: 'CODE_BYTE', DATA_TYPE: 'VARCHAR2', DATA_LENGTH: 10, CHAR_LENGTH: 10, CHAR_USED: 'B' }),
  col({ COLUMN_NAME: 'FLAG_CHAR', DATA_TYPE: 'CHAR', DATA_LENGTH: 4, CHAR_LENGTH: 1, CHAR_USED: 'C' }),
  col({ COLUMN_NAME: 'NOTE_N', DATA_TYPE: 'NVARCHAR2', DATA_LENGTH: 40, CHAR_LENGTH: 20, CHAR_USED: 'C' }),
  col({ COLUMN_NAME: 'MARK_N', DATA_TYPE: 'NCHAR', DATA_LENGTH: 2, CHAR_LENGTH: 1, CHAR_USED: 'C' }),
  col({ COLUMN_NAME: 'HASH', DATA_TYPE: 'RAW', DATA_LENGTH: 16 }),
];

function mockCatalog() {
  vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async (_p: string, _o: unknown, sql: string) => {
    if (/FROM ALL_TABLES/.test(sql)) return [{ TABLE_NAME: 'ORDERS', TABLESPACE_NAME: null }];
    if (/ALL_TAB_COLUMNS/.test(sql) && !/ALL_VIEWS/.test(sql)) return columns;
    return [];
  }) as never);
}

afterEach(() => vi.restoreAllMocks());

describe('Oracle columns are read exactly as declared', () => {
  it('keeps identity BY DEFAULT / BY DEFAULT ON NULL, CHAR length semantics and national character lengths', async () => {
    mockCatalog();
    const [orders] = await new OracleProvider().getTables({ dialect: 'oracle' } as never, 'DEMO');
    const byName = Object.fromEntries(orders!.columns.map((c) => [c.name, c]));

    expect(byName.ID_DEFAULT).toMatchObject({ identity: true, identityGeneration: 'BY DEFAULT', defaultValue: undefined });
    expect(byName.ID_ALWAYS).toMatchObject({ identity: true, identityGeneration: 'ALWAYS' });
    expect(byName.ID_ON_NULL).toMatchObject({ identity: true, identityGeneration: 'BY DEFAULT ON NULL' });

    expect(byName.NAME_CHAR!.type).toBe('VARCHAR2(50 CHAR)');
    expect(byName.CODE_BYTE!.type).toBe('VARCHAR2(10)');
    expect(byName.FLAG_CHAR!.type).toBe('CHAR(1 CHAR)');
    expect(byName.NOTE_N!.type).toBe('NVARCHAR2(20)');
    expect(byName.MARK_N!.type).toBe('NCHAR(1)');
    expect(byName.HASH!.type).toBe('RAW(16)');
  });
});

describe('Oracle sequences have no known start', () => {
  // ALL_SEQUENCES has no start column. Reporting MIN_VALUE as the start made a
  // descending sequence (MINVALUE -999, starts at MAXVALUE -1) start at -999 on
  // the target, and an Oracle-vs-PostgreSQL compare show a false START diff.
  it('leaves start undefined instead of copying MIN_VALUE', async () => {
    mockCatalog();
    const base = ConnectionFactory.executeQuery as unknown as { getMockImplementation(): (...a: unknown[]) => Promise<Row[]> };
    const inner = base.getMockImplementation();
    vi.spyOn(ConnectionFactory, 'executeQuery').mockImplementation((async (p: string, o: unknown, sql: string, ...rest: unknown[]) => {
      if (/FROM ALL_SEQUENCES/.test(sql)) {
        return [{ SEQUENCE_NAME: 'DESC_SEQ', MIN_VALUE: '-999', MAX_VALUE: '-1', INCREMENT_BY: '-1', CYCLE_FLAG: 'N', CACHE_SIZE: '20' }];
      }
      return inner(p, o, sql, ...rest);
    }) as never);
    const tables = await new OracleProvider().getTables({ dialect: 'oracle' } as never, 'DEMO');
    const seq = tables.find((t) => t.name === 'DESC_SEQ');
    expect(seq?.objectType).toBe('SEQUENCE');
    expect(seq?.sequence).toMatchObject({ increment: '-1', minValue: '-999', maxValue: '-1', cycle: false, cache: 20 });
    expect(seq?.sequence?.start).toBeUndefined();
  });
});
