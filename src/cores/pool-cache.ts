/**
 * Bounded connection-pool registry for driver adapters.
 *
 * Keys may embed credentials (connection strings) — they live only in
 * server/process memory and must never be logged. Eviction calls `dispose`
 * so idle pools do not grow without bound across many credentials.
 */
import { type ConnectionOptions, nonSecretFingerprint } from '@foxschema/sql';

// Re-exported so `@foxschema/db` keeps exporting it; the one copy lives in `@foxschema/sql`.
export { nonSecretFingerprint };

export type PoolDispose<T> = (pool: T) => void | Promise<void>;

const DEFAULT_MAX_POOLS = 16;
const DEFAULT_IDLE_TTL_MS = 10 * 60 * 1000;


/**
 * Cache key for adapters whose connection string omits username/password/database
 * (Oracle Easy Connect, ClickHouse HTTP URL). Including a password fingerprint
 * prevents wrong-password reuse of an existing authenticated pool/client.
 */
export function credentialedCacheKey(parts: {
  connectionString: string;
  username?: string;
  password?: string;
  database?: string;
}): string {
  const u = parts.username ?? '';
  const db = parts.database ?? '';
  const pw = nonSecretFingerprint(parts.password ?? '');
  return `${parts.connectionString}|u:${u}|db:${db}|pw:${pw}`;
}

/**
 * Cache key for adapters whose connection string does not say whether TLS is on
 * or the certificate is checked (MySQL family, Redshift): a connection opened
 * without the check must never serve a caller who asked for it.
 */
export function tlsPoolKey(connectionString: string, options: Pick<ConnectionOptions, 'ssl'>): string {
  const ssl = options.ssl;
  if (!ssl?.enabled) return connectionString;
  if (ssl.rejectUnauthorized !== true) return `${connectionString}|tls`;
  return `${connectionString}|tls-verified|ca:${nonSecretFingerprint(ssl.ca ?? '')}`;
}

interface PoolEntry<T> {
  pool: T;
  lastUsed: number;
  /** Callers between {@link BoundedPoolCache.acquire} and release. */
  holders: number;
}

export class BoundedPoolCache<T> {
  private readonly entries = new Map<string, PoolEntry<T>>();
  /** Pools with a holder, evicted ones included: those are disposed at the last release. */
  private readonly held = new Map<T, PoolEntry<T>>();
  /** In-flight creations so concurrent getOrCreate for the same key share one pool. */
  private readonly pending = new Map<string, Promise<T>>();
  private readonly maxPools: number;
  private readonly idleTtlMs: number;
  private readonly dispose: PoolDispose<T>;

  constructor(
    dispose: PoolDispose<T>,
    opts?: { maxPools?: number; idleTtlMs?: number }
  ) {
    this.dispose = dispose;
    this.maxPools = opts?.maxPools ?? DEFAULT_MAX_POOLS;
    this.idleTtlMs = opts?.idleTtlMs ?? DEFAULT_IDLE_TTL_MS;
  }

  size(): number {
    return this.entries.size;
  }

  /** Touch + return an existing pool, or undefined. */
  peek(key: string): T | undefined {
    void this.evictExpiredSync();
    const hit = this.entries.get(key);
    if (!hit) return undefined;
    hit.lastUsed = Date.now();
    // Refresh insertion order for LRU.
    this.entries.delete(key);
    this.entries.set(key, hit);
    return hit.pool;
  }

  /** Get existing pool or create one, enforcing max size + idle TTL. */
  async getOrCreate(key: string, create: () => T | Promise<T>): Promise<T> {
    await this.evictExpired();
    const existing = this.peek(key);
    if (existing !== undefined) return existing;

    const inflight = this.pending.get(key);
    if (inflight) return inflight;

    const createPromise = (async () => {
      try {
        // Another waiter may have finished while we were scheduling.
        const raced = this.peek(key);
        if (raced !== undefined) return raced;

        while (this.entries.size >= this.maxPools) {
          await this.evictOldest();
        }

        const again = this.peek(key);
        if (again !== undefined) return again;

        const pool = await create();
        const winner = this.entries.get(key);
        if (winner) {
          // Duplicate create (should be rare); keep the stored pool, dispose ours.
          await Promise.resolve(this.dispose(pool));
          winner.lastUsed = Date.now();
          return winner.pool;
        }
        this.entries.set(key, { pool, lastUsed: Date.now(), holders: 0 });
        return pool;
      } finally {
        this.pending.delete(key);
      }
    })();

    this.pending.set(key, createPromise);
    return createPromise;
  }

  /**
   * {@link getOrCreate}, for a client that has no pool of its own: it is not
   * disposed while held. Each acquire needs one {@link release}.
   */
  async acquire(key: string, create: () => T | Promise<T>): Promise<T> {
    for (;;) {
      const pool = await this.getOrCreate(key, create);
      const entry = this.entries.get(key);
      // Evicted between those two lines: disposed already, so get another.
      if (entry?.pool !== pool) continue;
      entry.holders += 1;
      this.held.set(pool, entry);
      return pool;
    }
  }

  async release(pool: T): Promise<void> {
    const entry = this.held.get(pool);
    if (!entry) return;
    entry.holders -= 1;
    entry.lastUsed = Date.now();
    if (entry.holders > 0) return;
    this.held.delete(pool);
    if (![...this.entries.values()].includes(entry)) await this.dispose(pool);
  }

  async clear(): Promise<void> {
    const pools = new Set([...[...this.entries.values()].map((e) => e.pool), ...this.held.keys()]);
    this.entries.clear();
    this.held.clear();
    await Promise.all([...pools].map((p) => Promise.resolve(this.dispose(p))));
  }

  private evictExpiredSync(): string[] {
    const now = Date.now();
    const stale: string[] = [];
    for (const [key, e] of this.entries) {
      if (e.holders === 0 && now - e.lastUsed >= this.idleTtlMs) stale.push(key);
    }
    return stale;
  }

  private async evictExpired(): Promise<void> {
    for (const key of this.evictExpiredSync()) {
      await this.evictKey(key);
    }
  }

  private async evictOldest(): Promise<void> {
    const unused = [...this.entries].find(([, entry]) => entry.holders === 0);
    const oldest = unused?.[0] ?? this.entries.keys().next().value;
    if (oldest === undefined) return;
    await this.evictKey(oldest);
  }

  private async evictKey(key: string): Promise<void> {
    const hit = this.entries.get(key);
    if (!hit) return;
    this.entries.delete(key);
    if (hit.holders === 0) await Promise.resolve(this.dispose(hit.pool));
  }
}

/** Dispose helper used by most Node pool drivers (`end` or `close`). */
export async function disposePoolEndOrClose(pool: {
  end?: () => unknown;
  close?: ((cb?: () => void) => unknown) | (() => unknown);
}): Promise<void> {
  if (typeof pool.end === 'function') {
    await pool.end();
    return;
  }
  if (typeof pool.close === 'function') {
    const close = pool.close.bind(pool);
    await new Promise<void>((resolve) => {
      try {
        const ret = close(() => resolve());
        if (ret && typeof (ret as Promise<void>).then === 'function') {
          void (ret as Promise<void>).then(() => resolve()).catch(() => resolve());
        } else if (close.length === 0) {
          resolve();
        }
      } catch {
        resolve();
      }
    });
  }
}
