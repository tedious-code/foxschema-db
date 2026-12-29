import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { assertSafeIdentifier } from '../../cores/sql-identifier.js';
import { BoundedPoolCache, disposePoolEndOrClose, tlsPoolKey } from '../../cores/pool-cache.js';
import { guardClientErrors, guardPoolErrors } from '../../cores/pool-error-guard.js';
import { connectTimeoutMs } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';
import { pgRowCount, pgTransactionState, readPgBatches, pgTypesKeepingZonelessText } from '../postgres/postgres.adapter.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';

class RedshiftAdapter implements DriverAdapter {
  readonly dialect = 'redshift';
  readonly packageName = 'pg';

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<any> {
    const ssl = options.ssl?.enabled ? { rejectUnauthorized: options.ssl.rejectUnauthorized ?? false } : false;
    // Dedicated (migration, editor session): its own client, ended on release,
    // so a transaction it holds never reaches the pool. See postgres.adapter.
    if (!pooled) {
      const pg = this.load();
      const client = guardClientErrors(
        new pg.Client({
          connectionString,
          connectionTimeoutMillis: connectTimeoutMs(options, 10_000),
          ssl,
          types: pgTypesKeepingZonelessText(pg),
        }),
        'redshift'
      );
      await client.connect();
      client.__dedicated = true;
      return client;
    }
    const pool = await this.pools.getOrCreate(tlsPoolKey(connectionString, options), () => {
      const pg = this.load();
      const pool = new pg.Pool({
        connectionString,
        max: options.pool?.max ?? 5,
        min: options.pool?.min ?? 1,
        idleTimeoutMillis: options.pool?.idleTimeoutMs ?? 30000,
        connectionTimeoutMillis: connectTimeoutMs(options, 10_000),
        ssl,
        types: pgTypesKeepingZonelessText(pg),
      });
      return guardPoolErrors(pool, 'redshift');
    });
    // The pool's guard covers idle connections; a checked-out client emits
    // `'error'` on itself, and an unhandled one takes the process down.
    return guardClientErrors(await pool.connect(), 'redshift');
  }

  async release(connection: any): Promise<void> {
    if (!connection) return;
    if (connection.__dedicated) {
      await connection.end();
      return;
    }
    // A client still in (or aborted inside) a transaction is closed, not reused.
    const state = pgTransactionState(connection);
    if (state === 'open' || state === 'failed') {
      connection.release(true);
      return;
    }
    connection.release();
  }

  transactionState(connection: any): 'idle' | 'open' | 'failed' | 'unknown' {
    return pgTransactionState(connection);
  }

  async query<T = Record<string, unknown>>(connection: any, sql: string, params: readonly unknown[]): Promise<T[]> {
    const result = await connection.query(sql, params as unknown[]);
    this.affected.record(connection, pgRowCount(result));
    return result.rows as T[];
  }

  /** pg's `rowCount` of the last statement on this client (cores/affected-rows.ts). */
  affectedRows(connection: any): number | undefined {
    return this.affected.read(connection);
  }

  /**
   * `rowMode: 'array'` makes pg hand back arrays plus a field list, so a join
   * with two `id` columns keeps both. The default object mode cannot: the row
   * object has one `id` key and the earlier column is lost.
   */
  async queryPositional(
    connection: any,
    sql: string,
    params: readonly unknown[],
    maxRows?: number,
    budget?: ReadBudget
  ) {
    const config = { text: sql, values: params as unknown[], rowMode: 'array' };
    if (budget) {
      let read: any;
      let rows: unknown[][] = [];
      const options = { batchSize: Infinity, maxRows, budget };
      for await (const batch of readPgBatches<unknown[]>(connection, config, options, (r) => (read = r))) rows = batch;
      this.affected.record(connection, pgRowCount(read));
      return { columns: (read?.fields ?? []).map((f: { name: string }) => f.name), rows };
    }
    const result = await connection.query(config);
    this.affected.record(connection, pgRowCount(result));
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
    await this.query(connection, `SET search_path TO ${assertSafeIdentifier(schema, 'schema')}`, []);
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const redshiftAdapter = new RedshiftAdapter();
