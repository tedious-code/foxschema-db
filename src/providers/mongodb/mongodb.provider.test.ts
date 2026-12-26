/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * A MongoDB database as the tables the explorer lists. Before this provider,
 * testing a MongoDB connection or loading its schema failed: "No provider
 * registered for dialect: mongodb".
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ConnectionOptions } from '@foxschema/sql';
import { DriverDetector } from '../../cores/driver-detector.js';
import { dbCircuitBreaker } from '../../cores/circuit-breaker.js';
import { ConnectionModule } from '../../modules/connection.module.js';
import { getRegisteredProvider } from '../provider-registry.js';
import { mongoDbAdapter } from './mongodb.adapter.js';

type FieldList = { f: { k: string; t: string }[] };

/** Collections by name: their kind and sampled fields, or the error reading them gives. */
type Fake = Record<string, { type?: string; docs: FieldList[] | Error }>;

const option = { host: '127.0.0.1', port: 27017, database: 'shop' } as ConnectionOptions;

function stubDriver(fake: Fake = {}, connect: () => Promise<void> = async () => undefined, needsLogin = false) {
  const asked: string[] = [];
  const db = (name: string) => ({
    command: async (cmd: Record<string, unknown>) => {
      asked.push(`${name}:${Object.keys(cmd)[0]}`);
      // Answered before login, as a real server does.
      if (cmd.ping) return { ok: 1 };
      if (cmd.buildInfo) return { version: '7.0.14' };
      if (needsLogin) throw Object.assign(new Error('Command listDatabases requires authentication'), { code: 13 });
      return { ok: 1, databases: [{ name: 'admin' }, { name: 'crm' }] };
    },
    listCollections: () => ({
      toArray: async () => {
        asked.push(`${name}:listCollections`);
        return Object.entries(fake).map(([n, c]) => ({ name: n, type: c.type ?? 'collection' }));
      },
    }),
    collection: (n: string) => ({
      aggregate: () => ({
        toArray: async () => {
          const docs = fake[n]!.docs;
          if (docs instanceof Error) throw docs;
          return docs;
        },
      }),
    }),
  });
  (mongoDbAdapter as any).mod = {
    MongoClient: vi.fn(function (this: any) {
      this.connect = connect;
      this.close = async () => undefined;
      this.db = db;
    }),
  };
  return asked;
}

const doc = (fields: Record<string, string>): FieldList => ({
  f: Object.entries(fields).map(([k, t]) => ({ k, t })),
});

describe('MongoDB schema provider', () => {
  beforeEach(() => {
    // The optional driver is not installed for unit tests; the adapter is stubbed.
    vi.spyOn(DriverDetector, 'ensureDriver').mockImplementation(() => undefined as never);
  });
  afterEach(async () => {
    await mongoDbAdapter.closeAll();
    (mongoDbAdapter as any).mod = undefined;
    dbCircuitBreaker.resetAll();
    vi.restoreAllMocks();
  });

  it('tests a connection and reports the server version', async () => {
    stubDriver();
    await expect(new ConnectionModule().testConnection('mongodb', option)).resolves.toEqual({
      success: true,
      version: '7.0.14',
    });
  });

  it("fails the test with the driver's own reason", async () => {
    stubDriver({}, async () => {
      throw new Error('connect ECONNREFUSED 127.0.0.1:27017');
    });
    await expect(new ConnectionModule().testConnection('mongodb', option)).rejects.toThrow(
      'connect ECONNREFUSED 127.0.0.1:27017'
    );
  });

  it('fails when the server requires a login and none was given', async () => {
    stubDriver({}, undefined, true);
    await expect(new ConnectionModule().testConnection('mongodb', option)).rejects.toThrow('requires authentication');
  });

  it('lists the databases, with the connection’s own even before it holds data', async () => {
    stubDriver();
    expect(await getRegisteredProvider('mongodb').listSchemas!(option)).toEqual(['admin', 'crm', 'shop']);
  });

  it('lists collections with the fields and types the sampled documents hold', async () => {
    const asked = stubDriver({
      users: {
        docs: [
          doc({ _id: 'objectId', name: 'string', age: 'int' }),
          doc({ _id: 'objectId', name: 'null', age: 'double', city: 'string' }),
        ],
      },
      adults: { type: 'view', docs: [] },
      'system.views': { docs: [] },
    });
    const tables = await getRegisteredProvider('mongodb').getTables!(option, 'crm');

    expect(asked).toContain('crm:listCollections');
    expect(tables.map((t) => [t.name, t.storeType, t.objectType])).toEqual([
      ['adults', 'view', 'TABLE'],
      ['users', 'collection', 'TABLE'],
    ]);
    expect(tables[1]!.columns.map((c) => [c.name, c.type, c.nullable])).toEqual([
      ['_id', 'objectId', false],
      ['name', 'string', true],
      ['age', 'mixed', false],
      ['city', 'string', true],
    ]);
  });

  it('declares no primary key: the row editor binds text, which would retype a stored number', async () => {
    stubDriver({ users: { docs: [doc({ _id: 'objectId', age: 'int' })] } });
    const [users] = await getRegisteredProvider('mongodb').getTables!(option, 'shop');
    expect(users!.primaryKey).toBeUndefined();
  });

  it('keeps listing when the server refuses one collection, but not when the connection drops', async () => {
    const refused = Object.assign(new Error('not authorized'), { code: 13 });
    stubDriver({ secret: { docs: refused }, users: { docs: [doc({ _id: 'objectId' })] } });
    const tables = await getRegisteredProvider('mongodb').getTables!(option, 'shop');
    expect(tables.map((t) => [t.name, t.columns.length])).toEqual([
      ['secret', 0],
      ['users', 1],
    ]);

    await mongoDbAdapter.closeAll();
    stubDriver({ users: { docs: new Error('connection 3 closed') } });
    await expect(getRegisteredProvider('mongodb').getTables!(option, 'shop')).rejects.toThrow('closed');
  });
});
