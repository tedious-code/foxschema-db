import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import {
  BoundedPoolCache,
  credentialedCacheKey,
  disposePoolEndOrClose,
} from '../../cores/pool-cache.js';
import { connectTimeoutSeconds } from '../../cores/timeouts.js';
import { driverRequire, requireDriver } from '../../cores/driver-loader.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';
import { exactNumberFromText } from '../../cores/exact-integers.js';

/**
 * `inTransaction` is set by beginTransaction and cleared by commit/rollback.
 * Outside one, every statement commits on its own (see `query`).
 */
type OracleHandle =
  | { _type: 'pool'; pool: any; conn: any; inTransaction?: boolean }
  | { _type: 'tx'; conn: any; inTransaction?: boolean };

const pad = (n: number, width = 2) => String(n).padStart(width, '0');

/** The fields a zoneless value was read from, on the Date the driver made of them. */
const STORED = Symbol('stored date fields');

/**
 * Keep the stored fields of a zoneless value on its Date.
 *
 * The driver builds that Date in the server's own time zone, where the hour
 * that daylight saving skips does not exist: 02:30 became 03:30, on screen and
 * in rows copied to another database. The driver offers no setting for this,
 * so its date factory is wrapped. If a release moves it, dates are read as
 * they were before.
 */
export function keepStoredFields(util: any): void {
  const make = util?.makeDate;
  if (typeof make !== 'function' || make[STORED]) return;
  const wrapped = (useLocal: boolean, ...fields: number[]) => {
    const date = make(useLocal, ...fields);
    if (useLocal) Object.defineProperty(date, STORED, { value: fields });
    return date;
  };
  (wrapped as any)[STORED] = true;
  util.makeDate = wrapped;
}

/**
 * A zoneless DATE or TIMESTAMP as its wall-clock text.
 *
 * Thin mode decodes these into a JS Date built from local-time fields, and
 * `toISOString()` (the editor's serialisation) then shifted them by the API
 * server's offset — `2024-01-15 00:00:00` showed as `2024-01-15T07:00:00.000Z`
 * on a UTC-7 server. The local fields are what was stored. Thin mode keeps
 * milliseconds only, so a TIMESTAMP's digits past the third are not here.
 */
function wallClockText(value: Date | null, withFraction: boolean): string | null {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) return value as null;
  const [year, month, day, hour, minute, second, ms] = ((value as any)[STORED] as number[] | undefined) ?? [
    value.getFullYear(), value.getMonth() + 1, value.getDate(),
    value.getHours(), value.getMinutes(), value.getSeconds(), value.getMilliseconds(),
  ];
  const text = `${pad(year!, 4)}-${pad(month!)}-${pad(day!)} ${pad(hour!)}:${pad(minute!)}:${pad(second!)}`;
  return withFraction && ms! > 0 ? `${text}.${pad(ms!, 3)}` : text;
}

/** Rows per round trip when the size of a result is limited. */
const CURSOR_ROWS = 100;

/** The rows of an open cursor, up to `maxRows` and `budget`. Closes it. */
async function readCursor(cursor: any, maxRows = Infinity, budget: ReadBudget): Promise<unknown[][]> {
  const rows: unknown[][] = [];
  try {
    while (rows.length < maxRows) {
      const count = Math.min(CURSOR_ROWS, maxRows - rows.length);
      const batch: unknown[][] = await cursor.getRows(count);
      for (const row of batch) {
        if (!budget.take(row)) return rows;
        rows.push(row);
      }
      if (batch.length < count) break;
    }
    return rows;
  } finally {
    await cursor.close();
  }
}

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
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    try {
      keepStoredFields(driverRequire('oracledb/lib/util.js'));
    } catch {
      /* moved in this release: see keepStoredFields */
    }
    return this.driver;
  }

  /**
   * Read a NUMBER past 2^53 as its digits (`exactNumberFromText`), and DATE
   * and TIMESTAMP as wall-clock text (`wallClockText`). Zoned
   * timestamps are instants and stay Dates, which serialise correctly in UTC.
   * Per statement: fetchAsString cannot do it — thin mode ignores the session
   * format and returns `Date.toString()`.
   *
   * The session's NLS_DATE_FORMAT is left alone: the user's own SQL may rely on
   * `'01-JAN-24'`. Fox's writes name the format instead (TO_DATE /
   * TO_TIMESTAMP in the grid and data migrate, rowDml `boundValue`).
   */
  private fetchTypeHandler(oracledb: any) {
    return (meta: { dbType: unknown }): { type?: unknown; converter: (value: any) => unknown } | undefined => {
      if (meta.dbType === oracledb.DB_TYPE_NUMBER) return { type: oracledb.STRING, converter: exactNumberFromText };
      if (meta.dbType === oracledb.DB_TYPE_DATE) return { converter: (v: Date | null) => wallClockText(v, false) };
      if (meta.dbType === oracledb.DB_TYPE_TIMESTAMP) return { converter: (v: Date | null) => wallClockText(v, true) };
      return undefined;
    };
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

  async query<T = Record<string, unknown>>(
    handle: OracleHandle,
    sql: string,
    params: readonly unknown[],
    maxRows?: number
  ): Promise<T[]> {
    const result = await this.execute(handle, sql, params, this.load().OUT_FORMAT_OBJECT, maxRows);
    return (result.rows ?? []) as T[];
  }

  /** Rows as arrays, so a join of two tables with an `id` each keeps both. */
  async queryPositional(
    handle: OracleHandle,
    sql: string,
    params: readonly unknown[],
    maxRows?: number,
    budget?: ReadBudget
  ) {
    const result = await this.execute(handle, sql, params, this.load().OUT_FORMAT_ARRAY, maxRows, budget !== undefined);
    return {
      columns: ((result.metaData ?? []) as { name: string }[]).map((column) => column.name),
      rows: result.resultSet && budget
        ? await readCursor(result.resultSet, maxRows, budget)
        : ((result.rows ?? []) as unknown[][]),
    };
  }

  /** With `maxRows` the driver stops fetching there and closes the cursor. */
  private async execute(
    handle: OracleHandle,
    sql: string,
    params: readonly unknown[],
    outFormat: unknown,
    maxRows = 0,
    /** A query answers with an open cursor (`resultSet`) instead of its rows. */
    resultSet = false
  ): Promise<any> {
    // node-oracledb defaults autoCommit to false, and release() closes the
    // connection, which rolls back. Without this every write made outside an
    // explicit transaction (editor, grid Save, Data Peek) reported success and
    // was then lost. Inside beginTransaction … commit/rollback the caller
    // decides, so the statement must not commit itself.
    const oracledb = this.load();
    const result = await handle.conn.execute(sql, params as any[], {
      outFormat,
      maxRows,
      resultSet,
      autoCommit: !handle.inTransaction,
      fetchTypeHandler: this.fetchTypeHandler(oracledb),
    });
    this.affected.record(handle, result.rowsAffected);
    return result;
  }

  /** oracledb's `rowsAffected` of the last DML on this handle (cores/affected-rows.ts). */
  affectedRows(handle: OracleHandle): number | undefined {
    return this.affected.read(handle);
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
