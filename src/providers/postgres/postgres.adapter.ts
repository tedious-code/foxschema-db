import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { assertSafeIdentifier } from '../../cores/sql-identifier.js';
import { BoundedPoolCache, disposePoolEndOrClose } from '../../cores/pool-cache.js';
import { guardClientErrors, guardPoolErrors } from '../../cores/pool-error-guard.js';
import { connectTimeoutMs } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';
import { batchesOfRowEvents, type BatchReadOptions } from '../../cores/row-batches.js';

/** What a pg client's last ReadyForQuery said about its transaction. */
export function pgTransactionState(connection: any): 'idle' | 'open' | 'failed' | 'unknown' {
  const status = typeof connection?.getTransactionStatus === 'function' ? connection.getTransactionStatus() : null;
  if (status === 'I') return 'idle';
  if (status === 'T') return 'open';
  if (status === 'E') return 'failed';
  return 'unknown';
}

/** pg type OIDs with no time zone: `date` (1082) and `timestamp` (1114). */
const PG_ZONELESS_TEMPORAL = new Set([1082, 1114]);

/**
 * pg's type parsers, except `date` and `timestamp`, which stay PostgreSQL's
 * text. pg turns them into a JS Date in the API server's local time, and the
 * editor serialises that in UTC: `2024-01-15 10:20:30` read as
 * `2024-01-15T17:20:30.000Z` on a UTC-7 server, and a grid Save or data
 * migrate wrote the shifted value back. Neither has a zone, so the text is
 * the value. `timestamptz` is an instant and stays a Date. Given per client
 * (pg's `types` option), so no other pg user in the process changes.
 */
export function pgTypesKeepingZonelessText(pg: any): { getTypeParser(oid: number, format?: string): unknown } {
  return {
    getTypeParser: (oid: number, format?: string) =>
      PG_ZONELESS_TEMPORAL.has(oid) ? (text: string) => text : pg.types.getTypeParser(oid, format),
  };
}

/** pg's count for the statement: the last result's when one query held several. */
export function pgRowCount(result: any): number | undefined {
  const last = Array.isArray(result) ? result[result.length - 1] : result;
  return typeof last?.rowCount === 'number' ? last.rowCount : undefined;
}

/**
 * One statement on a pg client, a batch of rows at a time. `config` is pg's
 * own query config (`text`, `values`, `types`, `rowMode`). `onResult` gets
 * pg's result, without its rows, when the statement ends.
 */
export function readPgBatches<T>(
  client: any,
  config: Record<string, unknown>,
  options: BatchReadOptions,
  onResult?: (result: any) => void
): AsyncGenerator<T[]> {
  const socket = client.connection.stream;
  return batchesOfRowEvents<T>(
    {
      start(row, end) {
        // With a `row` listener and no callback, pg keeps no rows itself.
        const { Query } = requireDriver('pg', 'postgres');
        const query = new Query(config);
        query.on('row', row);
        query.on('error', (error: unknown) => end(error));
        query.on('end', (result: any) => {
          onResult?.(result);
          end();
        });
        client.query(query);
      },
      pause: () => socket.pause(),
      resume: () => socket.resume(),
    },
    options
  );
}

/** node-postgres (pg) adapter — connection pooling via pg.Pool. */
class PostgresAdapter implements DriverAdapter {
  readonly dialect = 'postgres';
  readonly packageName = 'pg';

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  private clientConfig(connectionString: string, options: ConnectionOptions): Record<string, unknown> {
    return {
      connectionString,
      types: pgTypesKeepingZonelessText(this.load()),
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
    this.affected.record(connection, pgRowCount(result));
    return result.rows as T[];
  }

  readBatches<T = Record<string, unknown>>(
    connection: any,
    sql: string,
    params: readonly unknown[],
    options: BatchReadOptions
  ): AsyncGenerator<T[]> {
    return readPgBatches<T>(connection, { text: sql, values: params }, options, (result) =>
      this.affected.record(connection, pgRowCount(result))
    );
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
    if (maxRows !== undefined || budget) {
      const options = { batchSize: maxRows ?? Infinity, maxRows, budget };
      let result: any;
      let rows: unknown[][] = [];
      const batches = readPgBatches<unknown[]>(connection, config, options, (r) => (result = r));
      for await (const batch of batches) rows = rows.concat(batch);
      this.affected.record(connection, pgRowCount(result));
      return { columns: (result?.fields ?? []).map((f: { name: string }) => f.name), rows };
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
    // Interpolated into SQL (can't be parameterized) — must be a safe identifier
    await this.query(connection, `SET search_path TO ${assertSafeIdentifier(schema, 'schema')}`, []);
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const postgresAdapter = new PostgresAdapter();
