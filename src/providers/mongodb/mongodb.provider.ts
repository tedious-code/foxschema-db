/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * MongoDB schema browsing: collections as tables, their fields as columns.
 *
 * Without this, testing a MongoDB connection and loading its schema both
 * failed with "No provider registered for dialect: mongodb", although the SQL
 * editor could already query the same server through the adapter.
 *
 * It is a browsing aid, not a catalog: MongoDB has no schema, so a
 * collection's columns are the top-level fields of its first documents. Schema
 * compare and history stay refused for MongoDB (`schemaCompareSupport`).
 *
 * No primary key is reported, although `_id` is one. A key turns on row
 * editing in the grid, which binds every value as text: saving `31` over a
 * stored number would leave a string there.
 */
import { ConnectionFactory } from '../../cores/connection-factory.js';
import {
  dbSchemaToTableSchemas,
  errorMessage,
  type ConnectionOptions,
  type DbColumn,
  type DbSchema,
  type DbTable,
  type SchemaProvider,
  type TableSchema,
} from '@foxschema/sql';
import { mongoDbAdapter } from './mongodb.adapter.js';

const DIALECT = 'mongodb';

/**
 * The databases this login can see. Any login may ask, but a server that
 * requires one refuses it without: `ping` and `buildInfo` are answered before
 * login, so a test built on them passed with the password missing.
 */
const LIST_DATABASES = { listDatabases: 1, nameOnly: true, authorizedDatabases: true };

/** Documents read per collection to find its fields. */
const SAMPLE_DOCS = 100;
/** Collections sampled at a time. */
const BATCH = 10;
const SAMPLE_TIMEOUT_MS = 10_000;

/** One document as its top-level field names and BSON types. */
interface FieldList {
  f: { k: string; t: string }[];
}

/**
 * The server turns each document into names and types, so no stored value is
 * read, however large the documents are.
 */
const FIELDS_PIPELINE = [
  { $limit: SAMPLE_DOCS },
  {
    $project: {
      _id: 0,
      f: {
        $map: { input: { $objectToArray: '$$ROOT' }, in: { k: '$$this.k', t: { $type: '$$this.v' } } },
      },
    },
  },
];

/** The columns a sample shows, in the order the fields first appear. */
function columnsFromSample(docs: readonly FieldList[]): DbColumn[] {
  const fields = new Map<string, { types: Set<string>; present: number }>();
  for (const doc of docs) {
    for (const { k, t } of doc.f) {
      const field = fields.get(k) ?? { types: new Set<string>(), present: 0 };
      if (t !== 'null') {
        field.types.add(t);
        field.present += 1;
      }
      fields.set(k, field);
    }
  }
  return [...fields].map(([name, { types, present }]) => ({
    name,
    type: types.size > 1 ? 'mixed' : ([...types][0] ?? 'null'),
    nullable: present < docs.length,
  }));
}

/** The fields of one collection; none when the server refuses this collection alone. */
async function sampleColumns(db: any, name: string): Promise<DbColumn[]> {
  try {
    const cursor = db.collection(name).aggregate(FIELDS_PIPELINE, { maxTimeMS: SAMPLE_TIMEOUT_MS });
    return columnsFromSample(await cursor.toArray());
  } catch (error) {
    // The server answers a refusal with a numeric code (not authorized, a view
    // whose pipeline is broken, too slow). Anything else is the connection.
    if (typeof (error as { code?: unknown })?.code === 'number') return [];
    throw error;
  }
}

export class MongoDbProvider implements SchemaProvider {
  readonly provider = DIALECT;

  /** Run `fn` on the database `schema` names, else the connection's own. */
  private async withDb<T>(
    options: ConnectionOptions,
    schema: string,
    fn: (db: any, database: string) => Promise<T>
  ): Promise<T> {
    const connection = await ConnectionFactory.create(DIALECT, options);
    try {
      await mongoDbAdapter.setCurrentSchema(connection, schema);
      return await fn(connection.client.db(connection.database), connection.database);
    } finally {
      await ConnectionFactory.close(DIALECT, connection);
    }
  }

  async testConnection(options: ConnectionOptions): Promise<boolean> {
    try {
      return await this.withDb(options, 'admin', async (db) => (await db.command(LIST_DATABASES)).ok === 1);
    } catch (error) {
      throw new Error(errorMessage(error));
    }
  }

  async detectVersion(options: ConnectionOptions): Promise<string> {
    return this.withDb(options, '', async (db) => String((await db.command({ buildInfo: 1 })).version));
  }

  async listSchemas(options: ConnectionOptions): Promise<string[]> {
    const own = await this.withDb(options, '', async (_db, database) => database);
    const listed: { databases: { name: string }[] } = await this.withDb(options, 'admin', (db) =>
      db.command(LIST_DATABASES)
    );
    // MongoDB lists a database only once it holds data.
    const names = new Set([own, ...listed.databases.map((d) => d.name)]);
    return [...names].sort((a, b) => a.localeCompare(b));
  }

  async getTables(options: ConnectionOptions, schema: string): Promise<TableSchema[]> {
    return dbSchemaToTableSchemas(await this.loadSchema(options, schema));
  }

  async loadSchema(options: ConnectionOptions, schema: string): Promise<DbSchema> {
    return this.withDb(options, schema, async (db) => {
      const listed: { name: string; type?: string }[] = await db
        .listCollections({}, { nameOnly: true, authorizedCollections: true })
        .toArray();
      const collections = listed
        .filter((c) => !c.name.startsWith('system.'))
        .sort((a, b) => a.name.localeCompare(b.name));

      const tables: Record<string, DbTable> = {};
      const columns: Record<string, DbColumn[]> = {};
      for (let i = 0; i < collections.length; i += BATCH) {
        await Promise.all(
          collections.slice(i, i + BATCH).map(async (c) => {
            columns[c.name] = await sampleColumns(db, c.name);
          })
        );
      }
      for (const c of collections) {
        tables[c.name] = {
          name: c.name,
          columns: Object.fromEntries(columns[c.name]!.map((col) => [col.name, col])),
          primaryKey: [],
          foreignKeys: [],
          uniqueConstraints: [],
          indexes: [],
          storeType: c.type ?? 'collection',
        };
      }

      return {
        tables,
        columns,
        functions: {},
        procedures: {},
        triggers: {},
        sequences: {},
        userTypes: {},
        primaryKeys: {},
        foreignKeys: {},
        views: {},
        uniqueConstraints: {},
        indexes: {},
        indexColumns: {},
      };
    });
  }
}
