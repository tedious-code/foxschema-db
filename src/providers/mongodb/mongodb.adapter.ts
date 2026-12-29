import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter, parseSqlSubset, subsetValue } from '@foxschema/sql';
import { BoundedPoolCache, credentialedCacheKey } from '../../cores/pool-cache.js';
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

/**
 * Dotted field names are paths into nested documents, on every clause.
 *
 * UPDATE's `$set`, a SELECT projection and a WHERE filter already read
 * `address.city` as the `city` field of the `address` document — that is
 * MongoDB's own reading. INSERT used to store it as one literal key named
 * `address.city`, which none of those could then find. These helpers make
 * INSERT build the nested document and SELECT return the value under the name
 * the reader wrote.
 */
function refuseOverlappingPaths(columns: readonly string[]): void {
  for (const a of columns) {
    for (const b of columns) {
      if (a !== b && !b.startsWith(`${a}.`)) continue;
      if (a === b && columns.indexOf(a) === columns.lastIndexOf(a)) continue;
      throw new Error(
        a === b
          ? `MongoDB: INSERT names "${a}" twice.`
          : `MongoDB: INSERT names both "${a}" and "${b}"; one would overwrite the other.`
      );
    }
  }
}

/** Set `value` at the dotted `path` of `doc`, creating the documents on the way. */
function setPath(doc: Record<string, unknown>, path: string, value: unknown): void {
  const segments = path.split('.');
  let target = doc;
  for (const [i, segment] of segments.entries()) {
    const last = i === segments.length - 1;
    if (!last && Object.hasOwn(target, segment)) {
      target = target[segment] as Record<string, unknown>;
      continue;
    }
    // defineProperty, not assignment: a `__proto__` segment must become a
    // field, never the document's prototype.
    Object.defineProperty(target, segment, {
      value: last ? value : {},
      enumerable: true,
      writable: true,
      configurable: true,
    });
    if (!last) target = target[segment] as Record<string, unknown>;
  }
}

/** The value at a dotted `path`, through arrays the way a MongoDB projection reads them. */
function valueAt(value: unknown, segments: readonly string[]): unknown {
  if (segments.length === 0) return value;
  if (Array.isArray(value)) return value.map((item) => valueAt(item, segments));
  if (value === null || typeof value !== 'object') return undefined;
  const [head, ...rest] = segments;
  return Object.hasOwn(value, head!) ? valueAt((value as Record<string, unknown>)[head!], rest) : undefined;
}

/**
 * An ordered insertMany stops at the first row that fails and keeps the rows
 * before it. The driver's error (E11000 …) did not say that, so a reader saw
 * a failure and assumed nothing went in. Says how many did, and carries their
 * ids. Any other error is returned unchanged.
 */
function partialInsertError(error: unknown, total: number): unknown {
  const e = error as {
    message?: string;
    insertedCount?: number;
    insertedIds?: Record<string, unknown>;
    writeErrors?: Array<{ index?: number }> | { index?: number };
  };
  if (typeof e?.insertedCount !== 'number') return error;
  const first = Array.isArray(e.writeErrors) ? e.writeErrors[0] : e.writeErrors;
  const failedRow = (first?.index ?? e.insertedCount) + 1;
  const out = new Error(
    `MongoDB: ${e.insertedCount} of ${total} rows inserted before row ${failedRow} failed: ${e.message ?? String(error)}`,
    { cause: error }
  );
  return Object.assign(out, { insertedIds: Object.values(e.insertedIds ?? {}).map(String) });
}

class MongoDbAdapter implements DriverAdapter {
  readonly dialect = 'mongodb';
  readonly packageName = 'mongodb';

  private clients = new BoundedPoolCache<any>((client) => client.close().catch(() => undefined));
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
    const client = await this.clients.acquire(key, async () => {
      const client = new MongoClient(connectionString, {
        serverSelectionTimeoutMS: connectTimeoutMs(options, 10_000),
      });
      try {
        await client.connect();
      } catch (error) {
        // It goes on watching for the server until it is closed.
        await client.close().catch(() => undefined);
        throw error;
      }
      return client;
    });
    // Return a per-acquire handle. setCurrentSchema mutates `database` on the
    // handle; sharing the cached object would leave later acquires pointed at
    // whichever database the previous caller switched to.
    return { client, database };
  }

  async release(connection: any): Promise<void> {
    // Kept for the next caller, or closed if it was evicted meanwhile. Marked,
    // so releasing one handle twice does not let go of another caller's.
    if (!connection || connection.released) return;
    connection.released = true;
    await this.clients.release(connection.client);
  }

  async query<T = Record<string, unknown>>(
    connection: any,
    sql: string,
    params: readonly unknown[],
    _maxRows?: number,
    budget?: ReadBudget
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
          ? intent.rows.flatMap((row) => row.map((a) => a.column))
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
        let docs: Record<string, unknown>[] = [];
        if (budget) {
          for await (const doc of cursor) {
            if (!budget.take(doc)) break;
            docs.push(doc);
          }
        } else {
          docs = await cursor.toArray();
        }
        // _id is a BSON ObjectId — the grid and the diff both want text.
        const withTextId = (d: Record<string, unknown>) => ({
          ...d,
          ...(d._id !== undefined ? { _id: String(d._id) } : {}),
        });
        if (intent.columns === '*') return docs.map(withTextId) as T[];
        // A named column comes back under the name the SELECT used: Mongo
        // answers `address.city` as `{ address: { city } }`.
        const columns = intent.columns;
        return docs.map((d: Record<string, unknown>) => {
          const doc = withTextId(d);
          return Object.fromEntries(columns.map((c) => [c, valueAt(doc, c.split('.')) ?? null]));
        }) as T[];
      }
      case 'insert': {
        const docs = intent.rows.map((row) => {
          refuseOverlappingPaths(row.map((a) => a.column));
          const doc: Record<string, unknown> = {};
          for (const a of row) setPath(doc, a.column, storedOf(a));
          return doc;
        });
        if (docs.length === 1) {
          const res = await collection.insertOne(docs[0]);
          return [{ insertedId: String(res.insertedId), rowCount: 1 }] as T[];
        }
        // One ordered insertMany: the rows land in order, and a failure stops
        // at the row that failed (the error names it).
        let res: { insertedCount: number; insertedIds?: Record<string, unknown> };
        try {
          res = await collection.insertMany(docs);
        } catch (error) {
          throw partialInsertError(error, docs.length);
        }
        const ids = Object.values(res.insertedIds ?? {}).map(String);
        return [{ rowCount: res.insertedCount, insertedIds: ids }] as T[];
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
    await this.clients.clear();
  }
}

export const mongoDbAdapter = new MongoDbAdapter();
