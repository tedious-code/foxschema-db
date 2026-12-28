/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Redis, MongoDB and ClickHouse clients: a bounded number of them, and none
 * left behind by a connection that failed.
 */
import { afterEach, describe, expect, it } from 'vitest';
import type { DriverAdapter } from '@foxschema/sql';
import { clickHouseAdapter } from '../providers/clickHouse/clickhouse.adapter.js';
import { mongoDbAdapter } from '../providers/mongodb/mongodb.adapter.js';
import { redisAdapter } from '../providers/redis/redis.adapter.js';

/** A driver whose clients only record whether they are open. */
class FakeClient {
  static all: FakeClient[] = [];
  static failing = false;
  isReady = false;
  closed = false;

  constructor(readonly options: any) {
    FakeClient.all.push(this);
  }
  on() {
    return this;
  }
  async connect() {
    if (FakeClient.failing) throw new Error('connection refused');
    this.isReady = true;
  }
  async close() {
    this.closed = true;
  }
  quit = this.close;
  disconnect = this.close;
}

class FakeMongoClient extends FakeClient {
  constructor(_url: string, options: any) {
    super(options);
  }
}

const createClient = (options: any) => new FakeClient(options);
const engines: { name: string; adapter: DriverAdapter; module: unknown; connects: boolean }[] = [
  { name: 'redis', adapter: redisAdapter, module: { createClient }, connects: true },
  { name: 'mongodb', adapter: mongoDbAdapter, module: { MongoClient: FakeMongoClient }, connects: true },
  { name: 'clickhouse', adapter: clickHouseAdapter, module: { createClient }, connects: false },
];

describe.each(engines)('$name clients', ({ adapter, module, connects }) => {
  const open = () => FakeClient.all.filter((client) => !client.closed);
  const acquire = (i: number) => adapter.acquire('proto://host', { database: `d${i}` }, true);
  const start = () => {
    FakeClient.all = [];
    FakeClient.failing = false;
    (adapter as any).mod = module;
  };
  afterEach(async () => {
    await adapter.closeAll();
    (adapter as any).mod = undefined;
  });

  it('keeps a bounded number, however many connections are used', async () => {
    start();
    for (let i = 0; i < 40; i++) await adapter.release(await acquire(i));
    expect(FakeClient.all).toHaveLength(40);
    expect(open()).toHaveLength(16);
    await adapter.release(await acquire(39));
    expect(FakeClient.all).toHaveLength(40);
  });

  it('does not close one that is still being used', async () => {
    start();
    const held = await acquire(0);
    const client = FakeClient.all[0]!;
    for (let i = 1; i < 40; i++) await acquire(i);
    expect(client.closed).toBe(false);
    await adapter.release(held);
    expect(client.closed).toBe(true);
    await adapter.release(held);
    expect(open()).toHaveLength(39);
  });

  it.runIf(connects)('closes one whose connection fails, and tries again next time', async () => {
    start();
    FakeClient.failing = true;
    await expect(acquire(1)).rejects.toThrow('connection refused');
    expect(open()).toEqual([]);
    FakeClient.failing = false;
    await acquire(1);
    expect(open()).toHaveLength(1);
  });
});

describe('redis reconnecting', () => {
  it('gives up on a first connection that fails, and retries one that was up', async () => {
    FakeClient.all = [];
    (redisAdapter as any).mod = {
      createClient: (options: any) => {
        const client = new FakeClient(options);
        const refused = new Error('refused');
        const connect = client.connect.bind(client);
        client.connect = async () => {
          expect(options.socket.reconnectStrategy(0, refused)).toBe(refused);
          await connect();
        };
        return client;
      },
    };
    await redisAdapter.acquire('redis://host', {}, true);
    const { reconnectStrategy } = FakeClient.all[0]!.options.socket;
    expect([0, 1, 20].map((retries) => reconnectStrategy(retries, new Error('dropped')))).toEqual([50, 100, 2_000]);
    await redisAdapter.closeAll();
    (redisAdapter as any).mod = undefined;
  });
});
