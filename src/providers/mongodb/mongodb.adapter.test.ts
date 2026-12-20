/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { mongoDbAdapter } from './mongodb.adapter.js';

describe('mongodb adapter handle isolation', () => {
  afterEach(async () => {
    await mongoDbAdapter.closeAll();
    vi.restoreAllMocks();
  });

  it('setCurrentSchema does not poison the next acquire for the same credential', async () => {
    const connect = vi.fn(async () => undefined);
    const close = vi.fn(async () => undefined);
    const MongoClient = vi.fn(function (this: any) {
      this.connect = connect;
      this.close = close;
      this.db = vi.fn();
    });
    // Force the lazy loader to use our stub instead of the real driver.
    (mongoDbAdapter as any).mod = { MongoClient };

    const first = await mongoDbAdapter.acquire(
      'mongodb://localhost:27017',
      { database: 'prod' } as any,
      true
    );
    expect(first.database).toBe('prod');
    await mongoDbAdapter.setCurrentSchema(first, 'staging');
    expect(first.database).toBe('staging');

    const second = await mongoDbAdapter.acquire(
      'mongodb://localhost:27017',
      { database: 'prod' } as any,
      true
    );
    // Same pooled client, but the cached database name must still be prod.
    expect(second.database).toBe('prod');
    expect(second.client).toBe(first.client);
    expect(connect).toHaveBeenCalledTimes(1);
  });
});

describe('mongodb adapter · paging', () => {
  /** A collection whose cursor records skip/limit, over `docs`. */
  function fakeConnection(docs: Record<string, unknown>[]) {
    const calls: string[] = [];
    const find = vi.fn(() => {
      let skip = 0;
      let limit = 0;
      const cursor = {
        skip: (n: number) => (calls.push(`skip ${n}`), (skip = n), cursor),
        limit: (n: number) => (calls.push(`limit ${n}`), (limit = n), cursor),
        toArray: async () => docs.slice(skip, limit === 0 ? undefined : skip + limit),
      };
      return cursor;
    });
    const connection = { database: 'app', client: { db: () => ({ collection: () => ({ find }) }) } };
    return { connection, calls, find };
  }

  const docs = Array.from({ length: 5 }, (_, i) => ({ n: i }));

  it('skips by OFFSET, as the editor pages it', async () => {
    const { connection, calls } = fakeConnection(docs);
    const rows = await mongoDbAdapter.query(connection, 'SELECT * FROM items LIMIT 2 OFFSET 3', []);
    expect(rows).toEqual([{ n: 3 }, { n: 4 }]);
    expect(calls).toEqual(['skip 3', 'limit 2']);
  });

  it('reads nothing for an empty page — limit(0) would read the whole collection', async () => {
    const { connection, find } = fakeConnection(docs);
    expect(await mongoDbAdapter.query(connection, 'SELECT * FROM items LIMIT 0 OFFSET 200', [])).toEqual([]);
    expect(find).not.toHaveBeenCalled();
  });
});

describe('mongodb adapter · what reaches the driver', () => {
  /** An ObjectId stand-in: equal by hex, like the driver's. */
  class FakeObjectId {
    constructor(readonly hex: string) {}
  }

  /** Records every find / updateMany / deleteMany filter and options. */
  function recorder() {
    const seen: { op: string; filter: unknown; options?: unknown }[] = [];
    const collection = {
      find: vi.fn((filter: unknown, options: unknown) => {
        seen.push({ op: 'find', filter, options });
        const cursor = { skip: () => cursor, limit: () => cursor, toArray: async () => [] };
        return cursor;
      }),
      updateMany: vi.fn(async (filter: unknown) => (seen.push({ op: 'update', filter }), { modifiedCount: 1, matchedCount: 1 })),
      deleteMany: vi.fn(async (filter: unknown) => (seen.push({ op: 'delete', filter }), { deletedCount: 1 })),
    };
    (mongoDbAdapter as any).mod = { ObjectId: FakeObjectId };
    const connection = { database: 'app', client: { db: () => ({ collection: () => collection }) } };
    return { connection, seen };
  }

  afterEach(() => {
    (mongoDbAdapter as any).mod = undefined;
  });

  const HEX = '6ae7032fc09a938c301ec0ec';

  it.each([
    ['update', `UPDATE people SET plan = 'gold' WHERE _id = '${HEX}'`],
    ['delete', `DELETE FROM people WHERE _id = '${HEX}'`],
    ['find', `SELECT * FROM people WHERE _id = '${HEX}'`],
  ])('matches the _id a SELECT showed as the ObjectId it came from (%s)', async (op, sql) => {
    const { connection, seen } = recorder();
    await mongoDbAdapter.query(connection, sql, []);
    expect(seen).toEqual([expect.objectContaining({ op, filter: { _id: { $in: [new FakeObjectId(HEX), HEX] } } })]);
  });

  it('leaves an _id that is not ObjectId text, and other columns, as they are', async () => {
    const { connection, seen } = recorder();
    await mongoDbAdapter.query(connection, `DELETE FROM people WHERE _id = 'ana' AND ref = '${HEX}'`, []);
    expect(seen[0]!.filter).toEqual({ _id: 'ana', ref: HEX });
  });

  it('projects only the columns a SELECT names', async () => {
    const { connection, seen } = recorder();
    await mongoDbAdapter.query(connection, 'SELECT name, plan FROM people', []);
    await mongoDbAdapter.query(connection, 'SELECT _id, name FROM people', []);
    await mongoDbAdapter.query(connection, 'SELECT * FROM people', []);
    expect(seen.map((s) => (s.options as { projection?: unknown }).projection)).toEqual([
      { name: 1, plan: 1, _id: 0 },
      { _id: 1, name: 1 },
      undefined,
    ]);
  });
});

/**
 * Verified live on 2026-12-07: `DELETE … WHERE $comment = 'x'` and
 * `WHERE name = ?` with `{"$ne": null}` each deleted every document, and
 * `$where` ran server-side JavaScript. Nothing operator-shaped may reach the
 * driver — not as a field name, not as a bound value — in any clause.
 */
describe('mongodb adapter · no operator reaches the driver', () => {
  function writer() {
    const calls: string[] = [];
    const collection = {
      find: vi.fn(() => {
        calls.push('find');
        const cursor = { skip: () => cursor, limit: () => cursor, toArray: async () => [] };
        return cursor;
      }),
      insertOne: vi.fn(async () => (calls.push('insertOne'), { insertedId: 'x' })),
      updateMany: vi.fn(async () => (calls.push('updateMany'), { modifiedCount: 1, matchedCount: 1 })),
      deleteMany: vi.fn(async () => (calls.push('deleteMany'), { deletedCount: 1 })),
    };
    (mongoDbAdapter as any).mod = { ObjectId: class {} };
    const connection = { database: 'app', client: { db: () => ({ collection: () => collection }) } };
    return { connection, calls, collection };
  }

  afterEach(() => {
    (mongoDbAdapter as any).mod = undefined;
  });

  it.each([
    ["DELETE FROM people WHERE $comment = 'x'"],
    ['DELETE FROM people WHERE $expr = TRUE'],
    ["DELETE FROM people WHERE $where = 'sleep(1500) || false'"],
    ['DELETE FROM people WHERE "$expr" = TRUE'],
    ["DELETE FROM people WHERE a.$where = 'x'"],
    ["UPDATE people SET plan = 'x' WHERE $comment = 'x'"],
    ['UPDATE people SET $expr = 1 WHERE name = \'a\''],
    ["INSERT INTO people ($expr, name) VALUES (1, 'x')"],
    ["SELECT * FROM people WHERE $where = 'sleep(1500) || false'"],
  ])('refuses a $ field name: %s', async (sql) => {
    const { connection, calls } = writer();
    await expect(mongoDbAdapter.query(connection, sql, [])).rejects.toThrow(/may not start with `\$`/);
    expect(calls).toEqual([]);
  });

  it.each([
    ['DELETE WHERE', 'DELETE FROM people WHERE name = ?', [{ $ne: null }]],
    ['DELETE WHERE $gt', 'DELETE FROM people WHERE name = ?', [{ $gt: '' }]],
    ['DELETE WHERE _id', 'DELETE FROM people WHERE _id = ?', [{ $exists: true }]],
    ['DELETE WHERE array', 'DELETE FROM people WHERE name = ?', [['a', 'b']]],
    ['DELETE WHERE plain object', 'DELETE FROM people WHERE name = ?', [{ first: 'a' }]],
    ['UPDATE WHERE', "UPDATE people SET plan = 'x' WHERE name = ?", [{ $ne: null }]],
    ['SELECT WHERE', 'SELECT * FROM people WHERE name = ?', [{ $regex: '.*' }]],
  ])('refuses an object bound into a filter (%s)', async (_label, sql, params) => {
    const { connection, calls } = writer();
    await expect(mongoDbAdapter.query(connection, sql, params)).rejects.toThrow(/scalar/);
    expect(calls).toEqual([]);
  });

  it.each([
    ['UPDATE SET', "UPDATE people SET plan = ? WHERE name = 'a'", [{ $gt: '' }]],
    ['UPDATE SET nested', "UPDATE people SET plan = ? WHERE name = 'a'", [{ tier: { $inc: 1 } }]],
    ['INSERT', 'INSERT INTO people (name, plan) VALUES (?, ?)', ['a', { $expr: 1 }]],
    ['INSERT inside an array', 'INSERT INTO people (name, tags) VALUES (?, ?)', ['a', [{ $where: 'x' }]]],
  ])('refuses a stored value with a $ key (%s)', async (_label, sql, params) => {
    const { connection, calls } = writer();
    await expect(mongoDbAdapter.query(connection, sql, params)).rejects.toThrow(/key starting with `\$`/);
    expect(calls).toEqual([]);
  });

  it('stores a nested document and an array as written — data migrate copies them', async () => {
    const { connection, collection } = writer();
    const address = { city: 'Oslo', geo: { lat: 59.9, lon: 10.7 } };
    const tags = ['a', { kind: 'b' }];
    await mongoDbAdapter.query(connection, 'INSERT INTO people (name, address, tags) VALUES (?, ?, ?)', ['ana', address, tags]);
    await mongoDbAdapter.query(connection, 'UPDATE people SET address = ?, tags = ? WHERE name = ?', [address, tags, 'ana']);
    expect(collection.insertOne).toHaveBeenCalledWith({ name: 'ana', address, tags });
    expect(collection.updateMany).toHaveBeenCalledWith({ name: 'ana' }, { $set: { address, tags } });
  });

  it('still writes scalar parameters', async () => {
    const { connection, calls } = writer();
    await mongoDbAdapter.query(connection, 'DELETE FROM people WHERE name = ?', ['a']);
    await mongoDbAdapter.query(connection, 'UPDATE people SET plan = ?, at = ? WHERE name = ?', ['gold', new Date(0), 'a']);
    await mongoDbAdapter.query(connection, 'INSERT INTO people (name, n, ok) VALUES (?, ?, ?)', ['b', 2, true]);
    expect(calls).toEqual(['deleteMany', 'updateMany', 'insertOne']);
  });
});

describe('mongodb adapter · writes', () => {
  function fakeCollection(docs: Record<string, unknown>[] = []) {
    const collection = {
      insertOne: vi.fn(async (doc: Record<string, unknown>) => (docs.push(doc), { insertedId: `id${docs.length}` })),
      insertMany: vi.fn(async (many: Record<string, unknown>[]) => {
        docs.push(...many);
        return { insertedCount: many.length, insertedIds: Object.fromEntries(many.map((_, i) => [i, `m${i}`])) };
      }),
      updateMany: vi.fn(async () => ({ modifiedCount: 1, matchedCount: 1 })),
      find: vi.fn(() => {
        const cursor = { skip: () => cursor, limit: () => cursor, toArray: async () => docs };
        return cursor;
      }),
    };
    const connection = { database: 'app', client: { db: () => ({ collection: () => collection }) } };
    return { connection, collection, docs };
  }

  it('inserts every row of a multi-row INSERT in one insertMany', async () => {
    const { connection, collection, docs } = fakeCollection();
    const rows = await mongoDbAdapter.query(connection, "INSERT INTO people (name, age) VALUES ('Ana', 30), (?, ?)", ['Bo', 41]);
    expect(collection.insertMany).toHaveBeenCalledTimes(1);
    expect(docs).toEqual([
      { name: 'Ana', age: 30 },
      { name: 'Bo', age: 41 },
    ]);
    expect(rows).toEqual([{ rowCount: 2, insertedIds: ['m0', 'm1'] }]);
  });

  it('stores a dotted field as a nested path, the way UPDATE, SELECT and WHERE address it', async () => {
    const { connection, docs } = fakeCollection();
    await mongoDbAdapter.query(connection, "INSERT INTO people (name, address.city, address.zip) VALUES ('Ana', 'Oslo', '0150')", []);
    expect(docs).toEqual([{ name: 'Ana', address: { city: 'Oslo', zip: '0150' } }]);
  });

  it('refuses an INSERT whose dotted fields collide', async () => {
    const { connection, collection } = fakeCollection();
    await expect(
      mongoDbAdapter.query(connection, "INSERT INTO people (address, address.city) VALUES ('x', 'Oslo')", [])
    ).rejects.toThrow(/address.*address\.city/);
    expect(collection.insertOne).not.toHaveBeenCalled();
  });

  it('reads a dotted column back under the name the SELECT used', async () => {
    const { connection, collection } = fakeCollection([{ _id: 'a1', name: 'Ana', address: { city: 'Oslo' } }]);
    const rows = await mongoDbAdapter.query(connection, 'SELECT name, address.city FROM people WHERE address.city = ?', ['Oslo']);
    expect(collection.find).toHaveBeenCalledWith(
      { 'address.city': 'Oslo' },
      { projection: { name: 1, 'address.city': 1, _id: 0 } }
    );
    expect(rows).toEqual([{ name: 'Ana', 'address.city': 'Oslo' }]);
  });

  it('says how many rows went in when an ordered insertMany stops at a row', async () => {
    const { connection, collection } = fakeCollection();
    const failure = Object.assign(new Error('E11000 duplicate key error collection: app.people index: _id_'), {
      name: 'MongoBulkWriteError',
      insertedCount: 1,
      insertedIds: { 0: 'a1' },
      writeErrors: [{ index: 1, errmsg: 'E11000 duplicate key error' }],
    });
    collection.insertMany.mockRejectedValueOnce(failure);
    const error = (await mongoDbAdapter
      .query(connection, "INSERT INTO people (name) VALUES ('Ana'), ('Bo'), ('Cy')", [])
      .catch((e: unknown) => e)) as Error & { insertedIds?: string[] };
    expect(error.message).toMatch(/^MongoDB: 1 of 3 rows inserted before row 2 failed: E11000/);
    // What was written, for a caller that reports it.
    expect(error.insertedIds).toEqual(['a1']);
  });

  it('returns _id only when the SELECT names it (SELECT * always has it)', async () => {
    const { connection, collection } = fakeCollection([{ _id: 'a1', name: 'Ana' }]);
    expect(await mongoDbAdapter.query(connection, 'SELECT _id, name FROM people', [])).toEqual([{ _id: 'a1', name: 'Ana' }]);
    expect(collection.find).toHaveBeenLastCalledWith({}, { projection: { _id: 1, name: 1 } });
    expect(await mongoDbAdapter.query(connection, 'SELECT name FROM people', [])).toEqual([{ name: 'Ana' }]);
    expect(await mongoDbAdapter.query(connection, 'SELECT * FROM people', [])).toEqual([{ _id: 'a1', name: 'Ana' }]);
  });
});

