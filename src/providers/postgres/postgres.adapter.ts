import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { assertSafeIdentifier } from '../../cores/sql-identifier.js';
import { BoundedPoolCache, disposePoolEndOrClose } from '../../cores/pool-cache.js';
import { guardClientErrors, guardPoolErrors } from '../../cores/pool-error-guard.js';
import { connectTimeoutMs } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';

/** What a pg client's last ReadyForQuery said about its transaction. */
export function pgTransactionState(connection: any): 'idle' | 'open' | 'failed' | 'unknown' {
  const status = typeof connection?.getTransactionStatus === 'function' ? connection.getTransactionStatus() : null;
  if (status === 'I') return 'idle';
  if (status === 'T') return 'open';
  if (status === 'E') return 'failed';
  return 'unknown';
}

/** node-postgres (pg) adapter — connection pooling via pg.Pool. */
class PostgresAdapter implements DriverAdapter {
  readonly dialect = 'postgres';
  readonly packageName = 'pg';

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  private clientConfig(connectionString: string, options: ConnectionOptions): Record<string, unknown> {
    return {
      connectionString,
      connectionTimeoutMillis: connectTimeoutMs(options, 10_000),
      ssl: options.ssl?.enabled
        ? {
            rejectUnauthorized: options.ssl.rejectUnauthorized ?? false,
            ca: options.ssl.ca,
            cert: options.ssl.cert,
            key: options.ssl.key,
          }
        : false,
    };
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<any> {
    // A dedicated connection (migration, an editor session) holds a transaction
    // across calls. A pool client would go back to the pool on release with
    // that transaction — and its locks — still open, for the next caller.
    if (!pooled) {
      const pg = this.load();
      const client = guardClientErrors(new pg.Client(this.clientConfig(connectionString, options)), 'postgres');
      await client.connect();
      client.__dedicated = true;
      return client;
    }
    const pool = await this.pools.getOrCreate(connectionString, () => {
      const pg = this.load();
      const pool = new pg.Pool({
        ...this.clientConfig(connectionString, options),
        max: options.pool?.max ?? 10,
        min: options.pool?.min ?? 1,
        idleTimeoutMillis: options.pool?.idleTimeoutMs ?? 30000,
      });
      return guardPoolErrors(pool, 'postgres');
    });
    // pg's pool does NOT reset a client on release: one released inside a
    // transaction (a `BEGIN;` sent as SQL whose COMMIT never ran) stays in it,
    // and the next queries on it fail with "current transaction is aborted".
    // release() destroys such a client instead of returning it.
    // The pool's guard covers idle connections; a checked-out client emits
    // `'error'` on itself, and an unhandled one takes the process down.
    return guardClientErrors(await pool.connect(), 'postgres');
  }

  async release(connection: any): Promise<void> {
    if (!connection) return;
    if (connection.__dedicated) {
      await connection.end();
      return;
    }
    // Inside a transaction, or in an aborted one: never hand it to the next
    // caller. `release(true)` closes it and the pool opens a fresh one.
    if (this.transactionState(connection) === 'open' || this.transactionState(connection) === 'failed') {
      connection.release(true);
      return;
    }
    connection.release();
  }

  /** pg reads ReadyForQuery's status byte: I idle, T in a transaction, E in a failed one. */
  transactionState(connection: any): 'idle' | 'open' | 'failed' | 'unknown' {
    return pgTransactionState(connection);
  }

  async query<T = Record<string, unknown>>(connection: any, sql: string, params: readonly unknown[]): Promise<T[]> {
    const result = await connection.query(sql, params as unknown[]);
    return result.rows as T[];
  }

  /**
   * `rowMode: 'array'` makes pg hand back arrays plus a field list, so a join
   * with two `id` columns keeps both. The default object mode cannot: the row
   * object has one `id` key and the earlier column is lost.
   */
  async queryPositional(connection: any, sql: string, params: readonly unknown[]) {
    const result = await connection.query({
      text: sql,
      values: params as unknown[],
      rowMode: 'array',
    });
    return {
      columns: (result.fields ?? []).map((f: { name: string }) => f.name),
      rows: (result.rows ?? []) as unknown[][],
    };
  }

  async beginTransaction(connection: any): Promise<void> {
    await this.query(connection, 'BEGIN', []);
  }

  async commitTransaction(connection: any): Promise<void> {
    await this.query(connection, 'COMMIT', []);
  }

  async rollbackTransaction(connection: any): Promise<void> {
    await this.query(connection, 'ROLLBACK', []);
  }

  async setCurrentSchema(connection: any, schema: string): Promise<void> {
    // Interpolated into SQL (can't be parameterized) — must be a safe identifier
    await this.query(connection, `SET search_path TO ${assertSafeIdentifier(schema, 'schema')}`, []);
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const postgresAdapter = new PostgresAdapter();
