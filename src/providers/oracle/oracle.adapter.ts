import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import {
  BoundedPoolCache,
  credentialedCacheKey,
  disposePoolEndOrClose,
} from '../../cores/pool-cache.js';
import { connectTimeoutSeconds } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';

/**
 * `inTransaction` is set by beginTransaction and cleared by commit/rollback.
 * Outside one, every statement commits on its own (see `query`).
 */
type OracleHandle =
  | { _type: 'pool'; pool: any; conn: any; inTransaction?: boolean }
  | { _type: 'tx'; conn: any; inTransaction?: boolean };

/**
 * Oracle adapter via oracledb. Requires Oracle Instant Client to be installed
 * and ORACLE_HOME / LD_LIBRARY_PATH set (or thick mode initialized).
 * Bind variables use positional :1, :2, … syntax as written by the provider.
 */
class OracleAdapter implements DriverAdapter {
  readonly dialect = 'oracle';
  readonly packageName = 'oracledb';

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<OracleHandle> {
    const oracledb = this.load();
    oracledb.outFormat = oracledb.OUT_FORMAT_OBJECT;
    // Return CLOBs as plain strings, not Lob stream objects. DBMS_METADATA.GET_DDL
    // (used for view definitions) returns a CLOB; without this it stringifies to
    // "[object Object]" and the view body is lost.
    oracledb.fetchAsString = [oracledb.CLOB];

    if (!pooled) {
      const conn = await oracledb.getConnection({
        user: options.username || '',
        password: options.password || '',
        connectString: connectionString,
        // As the pool has: an unreachable listener must not hold an editor
        // session or a migration for the OS TCP timeout.
        connectTimeout: connectTimeoutSeconds(options, 15_000),
      });
      return { _type: 'tx', conn };
    }

    // Key pools by user, connect string, AND password fingerprint. Oracle's
    // Easy Connect string (host:port/service) carries no username/password —
    // those are passed separately. Username alone was not enough: a later
    // request with the same user@service but a wrong/rotated password reused
    // the authenticated pool (auth bypass / stale credentials).
    const poolKey = credentialedCacheKey({
      connectionString,
      username: options.username || '',
      password: options.password || '',
    });
    const pool = await this.pools.getOrCreate(poolKey, () =>
      oracledb.createPool({
        user: options.username || '',
        password: options.password || '',
        connectString: connectionString,
        poolMax: options.pool?.max ?? 10,
        poolMin: options.pool?.min ?? 1,
        poolTimeout: Math.ceil((options.pool?.idleTimeoutMs ?? 60000) / 1000),
        connectTimeout: connectTimeoutSeconds(options, 15_000),
      })
    );
    const conn = await pool.getConnection();
    return { _type: 'pool', pool, conn };
  }

  async release(handle: OracleHandle): Promise<void> {
    if (!handle) return;
    try {
      if (handle._type === 'pool') {
        await handle.conn.close();
      } else {
        await handle.conn.close();
      }
    } catch { /* ignore */ }
  }

  async query<T = Record<string, unknown>>(handle: OracleHandle, sql: string, params: readonly unknown[]): Promise<T[]> {
    const conn: any = handle._type === 'pool' ? handle.conn : handle.conn;
    // node-oracledb defaults autoCommit to false, and release() closes the
    // connection, which rolls back. Without this every write made outside an
    // explicit transaction (editor, grid Save, Data Peek) reported success and
    // was then lost. Inside beginTransaction … commit/rollback the caller
    // decides, so the statement must not commit itself.
    const result = await conn.execute(sql, params as any[], {
      outFormat: this.load().OUT_FORMAT_OBJECT,
      autoCommit: !handle.inTransaction,
    });
    return (result.rows ?? []) as T[];
  }

  async beginTransaction(handle: OracleHandle): Promise<void> {
    // Oracle auto-begins a transaction on DML; no explicit BEGIN is sent. The
    // flag only stops `query` from committing each statement on its own.
    handle.inTransaction = true;
  }

  async commitTransaction(handle: OracleHandle): Promise<void> {
    try {
      await handle.conn.commit();
    } finally {
      handle.inTransaction = false;
    }
  }

  async rollbackTransaction(handle: OracleHandle): Promise<void> {
    try { await handle.conn.rollback(); } catch { /* ignore */ }
    handle.inTransaction = false;
  }

  async setCurrentSchema(handle: OracleHandle, schema: string): Promise<void> {
    await this.query(handle, `ALTER SESSION SET CURRENT_SCHEMA = "${schema.toUpperCase()}"`, []);
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const oracleAdapter = new OracleAdapter();
