import { describe, expect, it, vi } from 'vitest';
import {
  BoundedPoolCache,
  credentialedCacheKey,
  nonSecretFingerprint,
  tlsPoolKey,
} from './pool-cache.js';

describe('tlsPoolKey', () => {
  it('keeps plain, unchecked and checked connections to one URL apart', () => {
    const keys = [
      {},
      { ssl: { enabled: true } },
      { ssl: { enabled: true, rejectUnauthorized: true } },
      { ssl: { enabled: true, rejectUnauthorized: true, ca: 'A' } },
    ].map((options) => tlsPoolKey('postgresql://u@h/d', options));
    expect(new Set(keys).size).toBe(4);
  });

  it('gives an unset and a switched-off check the same key: both are unchecked', () => {
    expect(tlsPoolKey('x', { ssl: { enabled: true, rejectUnauthorized: false } })).toBe(tlsPoolKey('x', { ssl: { enabled: true } }));
  });
});

describe('nonSecretFingerprint / credentialedCacheKey', () => {
  it('fingerprints stably without echoing the secret', () => {
    const a = nonSecretFingerprint('secret-a');
    const b = nonSecretFingerprint('secret-b');
    expect(a).toMatch(/^[0-9a-f]+$/);
    expect(a).not.toBe(b);
    expect(a).not.toContain('secret');
    expect(nonSecretFingerprint('secret-a')).toBe(a);
  });

  it('partitions Oracle-style keys by username and password', () => {
    const base = {
      connectionString: 'db.example:1521/ORCL',
      username: 'demo_a',
    };
    const correct = credentialedCacheKey({ ...base, password: 'right' });
    const wrongPw = credentialedCacheKey({ ...base, password: 'wrong' });
    const otherUser = credentialedCacheKey({
      ...base,
      username: 'demo_b',
      password: 'right',
    });
    expect(correct).not.toBe(wrongPw);
    expect(correct).not.toBe(otherUser);
    expect(correct).toContain('db.example:1521/ORCL');
    expect(correct).not.toContain('right');
  });

  it('partitions ClickHouse-style keys by database and credentials', () => {
    const url = 'http://ch:8123';
    const dbA = credentialedCacheKey({
      connectionString: url,
      username: 'default',
      password: 'p',
      database: 'analytics',
    });
    const dbB = credentialedCacheKey({
      connectionString: url,
      username: 'default',
      password: 'p',
      database: 'staging',
    });
    const otherUser = credentialedCacheKey({
      connectionString: url,
      username: 'reader',
      password: 'p',
      database: 'analytics',
    });
    expect(dbA).not.toBe(dbB);
    expect(dbA).not.toBe(otherUser);
  });
});

describe('BoundedPoolCache', () => {
  it('reuses existing pools and refreshes LRU order', async () => {
    const dispose = vi.fn(async () => {});
    const cache = new BoundedPoolCache<{ id: number }>(dispose, { maxPools: 2, idleTtlMs: 60_000 });
    const a = await cache.getOrCreate('a', () => ({ id: 1 }));
    const a2 = await cache.getOrCreate('a', () => ({ id: 99 }));
    expect(a2).toBe(a);
    expect(cache.size()).toBe(1);
    expect(dispose).not.toHaveBeenCalled();
  });

  it('evicts oldest when over maxPools', async () => {
    const disposed: string[] = [];
    const cache = new BoundedPoolCache<{ key: string }>(
      async (p) => {
        disposed.push(p.key);
      },
      { maxPools: 2, idleTtlMs: 60_000 }
    );
    await cache.getOrCreate('a', () => ({ key: 'a' }));
    await cache.getOrCreate('b', () => ({ key: 'b' }));
    await cache.getOrCreate('c', () => ({ key: 'c' }));
    expect(cache.size()).toBe(2);
    expect(disposed).toContain('a');
    expect(cache.peek('a')).toBeUndefined();
    expect(cache.peek('b')).toBeDefined();
    expect(cache.peek('c')).toBeDefined();
  });

  it('clear disposes all pools', async () => {
    const dispose = vi.fn(async () => {});
    const cache = new BoundedPoolCache<object>(dispose, { maxPools: 8, idleTtlMs: 60_000 });
    await cache.getOrCreate('a', () => ({}));
    await cache.getOrCreate('b', () => ({}));
    await cache.clear();
    expect(cache.size()).toBe(0);
    expect(dispose).toHaveBeenCalledTimes(2);
  });

  it('dedupes concurrent getOrCreate for the same key', async () => {
    const dispose = vi.fn(async () => {});
    const cache = new BoundedPoolCache<{ id: number }>(dispose, { maxPools: 4, idleTtlMs: 60_000 });
    let creates = 0;
    const create = () =>
      new Promise<{ id: number }>((resolve) => {
        creates += 1;
        setTimeout(() => resolve({ id: creates }), 20);
      });

    const [a, b, c] = await Promise.all([
      cache.getOrCreate('x', create),
      cache.getOrCreate('x', create),
      cache.getOrCreate('x', create),
    ]);
    expect(creates).toBe(1);
    expect(a).toBe(b);
    expect(b).toBe(c);
    expect(cache.size()).toBe(1);
    expect(dispose).not.toHaveBeenCalled();
  });
});

describe('BoundedPoolCache · acquire and release', () => {
  type Client = { key: string };
  const setup = (opts: { maxPools?: number; idleTtlMs?: number }) => {
    const disposed: string[] = [];
    const cache = new BoundedPoolCache<Client>((c) => void disposed.push(c.key), { idleTtlMs: 60_000, ...opts });
    return { disposed, cache, get: (key: string) => cache.acquire(key, () => ({ key })) };
  };

  it('evicts an unused client before one in use, however old that is', async () => {
    const { disposed, cache, get } = setup({ maxPools: 2 });
    await get('held');
    await cache.release(await get('free'));
    await get('new');
    expect(disposed).toEqual(['free']);
  });

  it('disposes an evicted client only when its last user lets go', async () => {
    const { disposed, cache, get } = setup({ maxPools: 1 });
    const first = await get('a');
    expect(await get('a')).toBe(first);
    await get('b');
    expect(cache.size()).toBe(1);
    await cache.release(first);
    expect(disposed).toEqual([]);
    await cache.release(first);
    expect(disposed).toEqual(['a']);
    await cache.release(first);
    expect(disposed).toEqual(['a']);
  });

  it('does not take a client in use for an idle one', async () => {
    const { disposed, cache, get } = setup({ idleTtlMs: 0 });
    const held = await get('a');
    await get('b');
    expect(disposed).toEqual([]);
    await cache.release(held);
    await get('c');
    expect(disposed).toEqual(['a']);
  });

  it('never hands out a client that was disposed while others were being made', async () => {
    const cache = new BoundedPoolCache<{ disposed: boolean }>((c) => void (c.disposed = true), { maxPools: 1 });
    const keys = ['a', 'b', 'a', 'c', 'd'];
    const clients = await Promise.all(keys.map((key) => cache.acquire(key, async () => ({ disposed: false }))));
    expect(clients.map((c) => c.disposed)).toEqual(keys.map(() => false));
    for (const client of clients) await cache.release(client);
    // Made at the same time, they were all let in; the next acquire puts that right.
    const last = await cache.acquire('e', () => ({ disposed: false }));
    expect(clients.every((c) => c.disposed)).toBe(true);
    expect(last.disposed).toBe(false);
  });

  it('clear disposes held clients too, once', async () => {
    const { disposed, cache, get } = setup({ maxPools: 1 });
    const a = await get('a');
    await get('b');
    await cache.clear();
    await cache.release(a);
    expect(disposed.sort()).toEqual(['a', 'b']);
  });
});
