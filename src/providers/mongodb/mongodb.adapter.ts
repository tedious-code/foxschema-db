import { type ConnectionOptions, type DriverAdapter, parseSqlSubset, subsetValue } from '@foxschema/sql';
import { credentialedCacheKey } from '../../cores/pool-cache.js';
import { connectTimeoutMs } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';

/**
 * MongoDB behind the SQL editor.
 *
 * Mongo does not speak SQL — the driver takes MQL documents — so every
 * statement is parsed by `parseSqlSubset` and carried out as a collection
 * operation. The subset is small on purpose: anything it cannot represent
 * exactly is refused rather than approximated, because a predicate quietly
 * dropped from a DELETE empties a collection.
 *
 * A collection is a "table" and a document field is a "column". That mapping
 * is honest for the data-migrate case, which only ever addresses a single
 * table by equality on key columns.
 *
 * Transactions are no-ops. Mongo has them, but only on a replica set — a
 * standalone server rejects `startTransaction`, and quietly running a
 * migration unwrapped is better than failing every standalone deployment.
 * `executeDataMigrateOps` already reports per-op results, so a partial run is
 * visible rather than silent.
 */
/** The text of an ObjectId, as a SELECT shows `_id`. */
const OBJECT_ID_HEX = /^[0-9a-f]{24}$/i;

/**
 * Defence in depth behind `parseSqlSubset` / `subsetValue`, which refuse these
 * already. A field whose dotted segment starts with `$` is an operator to
 * MongoDB (`$comment`, `$expr` matched every document; `$where` ran
 * JavaScript). A non-scalar value in a filter is an operator document
 * (`{"$ne": null}` matched every document). A stored INSERT / SET value may be
 * a nested document or array — data migrate copies them — but never one with
 * a `$` key at any depth.
 */
function refuseOperatorField(column: string): void {
  if (column.split('.').some((segment) => segment.startsWith('$'))) {
    throw new Error(
      `MongoDB: field names may not start with \`$\` (\`${column}\`): MongoDB reads them as query operators.`
    );
  }
}

function isScalar(value: unknown): boolean {
  return (
    value === null ||
    value === undefined ||
    ['string', 'number', 'boolean', 'bigint'].includes(typeof value) ||
    value instanceof Date ||
    ArrayBuffer.isView(value)
  );
}

/** A filter value: scalars only. */
function refuseNonScalar(column: string, value: unknown): unknown {
  if (!isScalar(value)) {
    throw new Error(
      `MongoDB: the WHERE value for "${column}" is ${Array.isArray(value) ? 'an array' : 'an object'}; ` +
        'only scalar values (text, number, boolean, date or NULL) are matched, so none is read as a query operator.'
    );
  }
  return value;
}

/** A stored value: scalars, arrays and plain documents with no `$` key at any depth. */
function refuseOperatorDocument(column: string, value: unknown, depth = 0): unknown {
  if (isScalar(value)) return value;
  if (depth >= 100) throw new Error(`MongoDB: the value for "${column}" nests deeper than 100 levels.`);
  if (Array.isArray(value)) {
    for (const item of value) refuseOperatorDocument(column, item, depth + 1);
    return value;
  }
  const proto = typeof value === 'object' ? Object.getPrototypeOf(value) : undefined;
  if (proto !== Object.prototype && proto !== null) {
    throw new Error(`MongoDB: the value for "${column}" is not a plain document, array or scalar.`);
  }
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (key.startsWith('$')) {
      throw new Error(
        `MongoDB: the value for "${column}" holds the key \`${key}\`; ` +
          'a stored document may not carry a key starting with `$` (a query operator).'
      );
    }
    refuseOperatorDocument(column, item, depth + 1);
  }
  return value;
}

class MongoDbAdapter implements DriverAdapter {
  readonly dialect = 'mongodb';
  readonly packageName = 'mongodb';

  private clients = new Map<string, any>();
  private mod: any;

  private load(): any {
    if (this.mod) return this.mod;
    this.mod = requireDriver(this.packageName, this.dialect);
    return this.mod;
  }

  async acquire(connectionString: string, options: ConnectionOptions, _pooled: boolean): Promise<any> {
    const { MongoClient } = this.load();
    const database = options.database || options.schema || 'test';
    const key = credentialedCacheKey({
      connectionString,
      username: options.username || '',
      password: options.password || '',
      database,
    });
    let entry = this.clients.get(key);
    if (!entry) {
      const client = new MongoClient(connectionString, {
        serverSelectionTimeoutMS: connectTimeoutMs(options, 10_000),
      });
      await client.connect();
      entry = { client, database };
      this.clients.set(key, entry);
    }
    // Return a per-acquire handle. setCurrentSchema mutates `database` on the
    // handle; sharing the cached object would leave later acquires pointed at
    // whichever database the previous caller switched to.
    return { client: entry.client, database: entry.database };
  }

  async release(_connection: any): Promise<void> {
    // Clients are pooled by the driver and reused; closing happens in closeAll.
  }

  async query<T = Record<string, unknown>>(
    connection: any,
    sql: string,
    params: readonly unknown[]
  ): Promise<T[]> {
    const parsed = parseSqlSubset(sql);
    if (!parsed.ok) {
      // Refuse, with the reason. Never fall back to "run something similar".
      throw new Error(`MongoDB: ${parsed.error}`);
    }
    const intent = parsed.intent;
    const columns =
      intent.kind === 'select'
        ? [...(intent.columns === '*' ? [] : intent.columns), ...intent.where.map((w) => w.column)]
        : intent.kind === 'insert'
          ? intent.assignments.map((a) => a.column)
          : intent.kind === 'update'
            ? [...intent.set.map((s) => s.column), ...intent.where.map((w) => w.column)]
            : intent.where.map((w) => w.column);
    columns.forEach(refuseOperatorField);
    type Pair = { column: string; value: Parameters<typeof subsetValue>[0] };
    /** A value a filter matches on: scalar only. */
    const matchOf = (p: Pair) => refuseNonScalar(p.column, subsetValue(p.value, params));
    /** A value INSERT / SET stores: may be a document, never one with a `$` key. */
    const storedOf = (p: Pair) =>
      refuseOperatorDocument(p.column, subsetValue(p.value, params, { document: true }));
    const db = connection.client.db(connection.database);
    const collection = db.collection(intent.table);
    const filter = (
      pairs: ReadonlyArray<{ column: string; value: any }>,
      /** Writes must not send `{ field: null }` — Mongo matches missing fields. */
      refuseNull: boolean
    ): Record<string, unknown> => {
      const out: Record<string, unknown> = {};
      for (const p of pairs) {
        const v = matchOf(p);
        if (refuseNull && (v === null || v === undefined)) {
          throw new Error(
            `MongoDB: refusing a ${intent.kind} whose WHERE binds NULL for "${p.column}" ` +
              `(MongoDB matches missing fields as null).`
          );
        }
        out[p.column] = this.matchValue(p.column, v);
      }
      return out;
    };

    switch (intent.kind) {
      case 'select': {
        // Mongo adds _id to every projection unless told not to; return only
        // the columns the SELECT names.
        const projection =
          intent.columns === '*'
            ? undefined
            : {
                ...Object.fromEntries(intent.columns.map((c) => [c, 1])),
                ...(intent.columns.includes('_id') ? {} : { _id: 0 }),
              };
        // `limit(0)` means "no limit" to Mongo. An empty page (past the end of
        // the reader's own LIMIT) must return nothing, not the collection.
        if (intent.limit === 0) return [] as T[];
        let cursor = collection.find(filter(intent.where, false), { projection });
        if (intent.offset) cursor = cursor.skip(intent.offset);
        if (intent.limit !== undefined) cursor = cursor.limit(intent.limit);
        const docs = await cursor.toArray();
        // _id is a BSON ObjectId — the grid and the diff both want text.
        return docs.map((d: Record<string, unknown>) => ({
          ...d,
          ...(d._id !== undefined ? { _id: String(d._id) } : {}),
        })) as T[];
      }
      case 'insert': {
        const doc: Record<string, unknown> = {};
        for (const a of intent.assignments) doc[a.column] = storedOf(a);
        const res = await collection.insertOne(doc);
        return [{ insertedId: String(res.insertedId), rowCount: 1 }] as T[];
      }
      case 'update': {
        const set: Record<string, unknown> = {};
        for (const s of intent.set) set[s.column] = storedOf(s);
        const res = await collection.updateMany(filter(intent.where, true), { $set: set });
        return [{ rowCount: res.modifiedCount, matched: res.matchedCount }] as T[];
      }
      case 'delete': {
        const res = await collection.deleteMany(filter(intent.where, true));
        return [{ rowCount: res.deletedCount }] as T[];
      }
    }
  }

  /**
   * A WHERE value as Mongo should match it. A SELECT shows `_id` as text (see
   * the select case), so the same text must find the document again: match
   * the ObjectId it came from as well as a string `_id` with that value.
   * Still exact equality, on either representation.
   */
  private matchValue(column: string, value: unknown): unknown {
    if (column !== '_id' || typeof value !== 'string' || !OBJECT_ID_HEX.test(value)) return value;
    const { ObjectId } = this.load();
    return { $in: [new ObjectId(value), value] };
  }

  // Standalone Mongo rejects transactions; see the class comment.
  async beginTransaction(_connection: any): Promise<void> {}
  async commitTransaction(_connection: any): Promise<void> {}
  async rollbackTransaction(_connection: any): Promise<void> {}

  async setCurrentSchema(connection: any, schema: string): Promise<void> {
    if (schema?.trim()) connection.database = schema.trim();
  }

  async closeAll(): Promise<void> {
    const entries = [...this.clients.values()];
    this.clients.clear();
    await Promise.all(entries.map((e) => e.client.close().catch(() => undefined)));
  }
}

export const mongoDbAdapter = new MongoDbAdapter();
