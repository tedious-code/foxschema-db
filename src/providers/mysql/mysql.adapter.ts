import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { BoundedPoolCache, disposePoolEndOrClose, tlsPoolKey } from '../../cores/pool-cache.js';
import { guardClientErrors, guardPoolErrors } from '../../cores/pool-error-guard.js';
import { connectTimeoutMs } from '../../cores/timeouts.js';
import { requireDriver } from '../../cores/driver-loader.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';
import { batchesOfRowEvents, type BatchReadOptions } from '../../cores/row-batches.js';
import { mysqlConnectError, mysqlKeyRetrieval } from './mysql.key-retrieval.js';

/** OK-packet server status bits (MySQL `SERVER_STATUS_*`). */
const SERVER_STATUS_IN_TRANS = 1;
const SERVER_STATUS_AUTOCOMMIT = 2;

/**
 * What Fox knows about a connection's session, kept on the connection object.
 *
 * mysql2 keeps no transaction flag. Every OK packet (BEGIN, COMMIT, DML, DDL,
 * SET) carries the server status, so the last one seen says whether a
 * transaction is open and whether autocommit is on. A SELECT carries none and
 * changes neither — except under autocommit = 0, where it opens a transaction
 * the client never hears about.
 */
interface SessionFlags {
  /** Server status of the last OK packet; undefined until one arrives. */
  status?: number;
  /** Opened with beginTransaction (mysql2 runs START TRANSACTION internally). */
  adapterTx?: boolean;
  /** Ran a statement whose locks outlive it: LOCK TABLES, FLUSH … WITH READ LOCK, XA START. */
  holdsLocks?: boolean;
}

const SESSION = Symbol('foxMysqlSession');

/** Statements that leave locks (or an XA branch) on the session after they return. */
const SESSION_LOCK =
  /^\s*(?:lock\s+(?:tables?|instance)\b|flush\s+tables?\b[^;]*\bwith\s+read\s+lock\b|xa\s+(?:start|begin)\b)/i;

/** `sql` without the whitespace and comments in front of its first keyword. */
function stripLeadingComments(sql: string): string {
  let i = 0;
  while (i < sql.length) {
    if (/\s/.test(sql[i]!)) { i++; continue; }
    if (sql.startsWith('/*', i)) {
      const end = sql.indexOf('*/', i + 2);
      if (end < 0) return '';
      i = end + 2;
      continue;
    }
    if (sql.startsWith('--', i) || sql[i] === '#') {
      const end = sql.indexOf('\n', i);
      if (end < 0) return '';
      i = end + 1;
      continue;
    }
    break;
  }
  return sql.slice(i);
}

function sessionOf(connection: any): SessionFlags {
  return (connection[SESSION] ??= {});
}

/** The OK-packet header mysql2 returned, if any — the last one for a CALL. */
function okHeader(rows: unknown): { serverStatus?: number; affectedRows?: number } | undefined {
  const last = Array.isArray(rows) ? rows[rows.length - 1] : rows;
  if (last && typeof last === 'object' && !Array.isArray(last) && typeof (last as any).serverStatus === 'number') {
    return last as { serverStatus: number };
  }
  return undefined;
}

/** What a statement read in batches reported besides its rows. */
interface MysqlReadResult {
  /** The columns of its first result set; empty for a write. */
  fields: { name: string }[];
  /** Its last OK packet, when it sent one: a write, or the end of a CALL. */
  header?: unknown;
}

/**
 * One statement on a mysql2 promise connection, a batch of rows at a time.
 * `config` is mysql2's own query options. A CALL can return several result
 * sets: the rows are those of the first. `onResult` runs when it has ended.
 */
export function readMysqlBatches<T>(
  connection: any,
  config: Record<string, unknown>,
  options: BatchReadOptions,
  onResult?: (result: MysqlReadResult) => void
): AsyncGenerator<T[]> {
  // The callback connection under mysql2's promise wrapper: only it has row events.
  const core = connection.connection;
  return batchesOfRowEvents<T>(
    {
      start(row, end) {
        const result: MysqlReadResult = { fields: [] };
        let firstSet: number | undefined;
        let over = false;
        const finish = (error?: unknown) => {
          // mysql2 emits `end` after `error` too.
          if (over) return;
          over = true;
          core.removeListener('error', finish);
          if (error === undefined) onResult?.(result);
          end(error);
        };
        // A connection lost mid-read is reported on the connection, not the query.
        core.once('error', finish);
        const query = core.query(config);
        query.on('fields', (fields: { name: string }[] | undefined) => {
          if (fields && result.fields.length === 0) result.fields = fields;
        });
        query.on('result', (value: unknown, set?: number) => {
          // An OK packet comes without a result-set number.
          if (set === undefined) result.header = value;
          else if (set === (firstSet ??= set)) row(value as T);
        });
        query.on('error', finish);
        query.on('end', () => finish());
      },
      pause: () => core.pause(),
      resume: () => core.resume(),
    },
    options
  );
}

/**
 * MySQL / MariaDB adapter — connection pooling via mysql2's promise API.
 * MariaDB speaks the same wire protocol, so the same driver and adapter serve
 * both dialects (the dialect id differs only for settings/labels).
 */
class MysqlAdapter implements DriverAdapter {
  readonly dialect = 'mysql';
  readonly packageName = 'mysql2';

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    // mysql2/promise exposes createPool returning promise-based connections
    this.driver = requireDriver(this.packageName, 'mysql/mariadb', { specifier: 'mysql2/promise' });
    return this.driver;
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<any> {
    try {
      return await this.open(connectionString, options, pooled);
    } catch (error) {
      throw mysqlConnectError(error);
    }
  }

  private async open(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<any> {
    const mysql = this.load();

    const ssl = options.ssl?.enabled
      ? {
          rejectUnauthorized: options.ssl.rejectUnauthorized ?? false,
          // mysql2 checks who signed the certificate but not whose it is, so
          // any server with a valid certificate would get the password.
          verifyIdentity: options.ssl.rejectUnauthorized === true,
          ca: options.ssl.ca,
          cert: options.ssl.cert,
          key: options.ssl.key,
        }
      : undefined;

    // `dateStrings`: DATE, DATETIME and TIMESTAMP come back as the server's
    // text (`2024-01-15`, `2024-01-15 10:20:30.123456`). mysql2's default builds
    // a JS Date in the API server's local time, which the editor serialised in
    // UTC — `2024-01-15` read as `2024-01-15T07:00:00.000Z` on a UTC-7 server —
    // and a grid Save or data migrate could not write that back.
    // `supportBigNumbers`: a BIGINT past 2^53 comes back as its digits, not
    // rounded; every smaller one stays a number.
    // Dedicated connection for transactions (migrations) so BEGIN/COMMIT isn't
    // interleaved with other pooled work; pooled connections for reads.
    if (!pooled) {
      const conn = await mysql.createConnection({
        ...mysqlKeyRetrieval({ uri: connectionString }),
        uri: connectionString,
        ssl,
        connectTimeout: connectTimeoutMs(options, 10_000),
        multipleStatements: false,
        dateStrings: true,
        supportBigNumbers: true,
      });
      // Tag so release() knows to fully close it instead of returning to a pool.
      conn.__dedicated = true;
      // An editor session holds this connection idle for minutes. Dropped then
      // (KILL, wait_timeout, a restart), mysql2 emits 'error' with no command to
      // fail; unheard, Node throws and the API process dies. The session's next
      // statement still fails and says the connection is gone.
      guardClientErrors(conn, 'mysql');
      return conn;
    }

    // A pasted URL is the same with TLS on or off. Keyed by it alone, turning TLS
    // on would get the old pool back, and the same refusal; turning the
    // certificate check on would get connections made without it.
    const pool = await this.pools.getOrCreate(tlsPoolKey(connectionString, options), () =>
      guardPoolErrors(
        mysql.createPool({
          ...mysqlKeyRetrieval({ uri: connectionString }),
          uri: connectionString,
          ssl,
          connectionLimit: options.pool?.max ?? 10,
          connectTimeout: connectTimeoutMs(options, 10_000),
          waitForConnections: true,
          multipleStatements: false,
          dateStrings: true,
          supportBigNumbers: true,
        }),
        'mysql'
      )
    );
    return pool.getConnection();
  }

  async release(connection: any): Promise<void> {
    if (!connection) return;
    if (connection.__dedicated) {
      await connection.end();
      return;
    }
    // mysql2's pool does not reset a released connection: one handed back in a
    // transaction, with autocommit off, or holding table locks stays that way
    // for the next borrower. Destroy it; the pool opens a fresh one, and the
    // server rolls back what the closed session left open.
    if (this.sessionIsDirty(connection) && typeof connection.destroy === 'function') {
      connection.destroy();
      return;
    }
    if (typeof connection.release === 'function') connection.release();
  }

  private sessionIsDirty(connection: any): boolean {
    const s = sessionOf(connection);
    if (s.adapterTx || s.holdsLocks) return true;
    if (s.status === undefined) return false;
    return (s.status & SERVER_STATUS_IN_TRANS) !== 0 || (s.status & SERVER_STATUS_AUTOCOMMIT) === 0;
  }

  /** Record what `sql` and its reply say about the session. */
  private observe(connection: any, sql: string, rows: unknown): void {
    const s = sessionOf(connection);
    const header = okHeader(rows);
    this.affected.record(connection, header?.affectedRows);
    if (header) {
      s.status = header.serverStatus;
      if ((header.serverStatus! & SERVER_STATUS_IN_TRANS) === 0) s.adapterTx = false;
    }
    if (SESSION_LOCK.test(stripLeadingComments(sql))) s.holdsLocks = true;
  }

  /**
   * From the last OK packet: `open` while the server reports a transaction,
   * `idle` when it reports none with autocommit on. `unknown` before any OK
   * packet, and with autocommit off (a SELECT may have opened one silently).
   */
  transactionState(connection: any): 'idle' | 'open' | 'failed' | 'unknown' {
    if (!connection) return 'unknown';
    const s = sessionOf(connection);
    if (s.adapterTx) return 'open';
    if (s.status === undefined) return 'unknown';
    if ((s.status & SERVER_STATUS_IN_TRANS) !== 0) return 'open';
    return (s.status & SERVER_STATUS_AUTOCOMMIT) !== 0 ? 'idle' : 'unknown';
  }

  /** mysql2's `affectedRows` from the last statement's OK packet (cores/affected-rows.ts). */
  affectedRows(connection: any): number | undefined {
    return this.affected.read(connection);
  }

  async query<T = Record<string, unknown>>(connection: any, sql: string, params: readonly unknown[]): Promise<T[]> {
    const [rows] = await connection.query(sql, params as unknown[]);
    this.observe(connection, sql, rows);
    return rows as T[];
  }

  readBatches<T = Record<string, unknown>>(
    connection: any,
    sql: string,
    params: readonly unknown[],
    options: BatchReadOptions
  ): AsyncGenerator<T[]> {
    return readMysqlBatches<T>(connection, { sql, values: params }, options, ({ header }) =>
      this.observe(connection, sql, header)
    );
  }

  /**
   * `rowsAsArray` makes mysql2 return arrays plus field metadata, so a join
   * that selects `id` from two tables keeps both columns instead of collapsing
   * them onto one key of a row object.
   */
  async queryPositional(
    connection: any,
    sql: string,
    params: readonly unknown[],
    maxRows?: number,
    budget?: ReadBudget
  ) {
    const config = { sql, values: params as unknown[], rowsAsArray: true };
    if (maxRows !== undefined || budget) {
      const options = { batchSize: maxRows ?? Infinity, maxRows, budget };
      let result: MysqlReadResult | undefined;
      let kept: unknown[][] = [];
      const batches = readMysqlBatches<unknown[]>(connection, config, options, (r) => (result = r));
      for await (const batch of batches) kept = kept.concat(batch);
      this.observe(connection, sql, result?.header);
      return { columns: (result?.fields ?? []).map((f) => f.name), rows: kept };
    }
    const [rows, fields] = await connection.query(config);
    this.observe(connection, sql, rows);
    return {
      columns: ((fields ?? []) as { name: string }[]).map((f) => f.name),
      rows: (rows ?? []) as unknown[][],
    };
  }

  async beginTransaction(connection: any): Promise<void> {
    await connection.beginTransaction();
    sessionOf(connection).adapterTx = true;
  }

  async commitTransaction(connection: any): Promise<void> {
    await connection.commit();
    this.endAdapterTx(connection);
  }

  async rollbackTransaction(connection: any): Promise<void> {
    await connection.rollback();
    this.endAdapterTx(connection);
  }

  private endAdapterTx(connection: any): void {
    const s = sessionOf(connection);
    s.adapterTx = false;
    if (s.status !== undefined) s.status &= ~SERVER_STATUS_IN_TRANS;
  }

  async setCurrentSchema(connection: any, schema: string): Promise<void> {
    // MySQL/MariaDB pin the active database with USE; identifier can't be a param.
    await connection.query(`USE \`${schema.replace(/`/g, '``')}\``);
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const mysqlAdapter = new MysqlAdapter();
