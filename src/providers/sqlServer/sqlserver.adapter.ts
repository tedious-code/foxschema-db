import type { ReadBudget } from '../../cores/read-budget.js';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { BoundedPoolCache, disposePoolEndOrClose } from '../../cores/pool-cache.js';
import { guardPoolErrors } from '../../cores/pool-error-guard.js';
import { buildMssqlPoolConfig } from './sqlserver.config.js';
import { requireDriver } from '../../cores/driver-loader.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';

/**
 * `dedicated` marks a handle that owns its pool (one connection). `established`
 * is set once that connection has answered a statement; a connection opened
 * after that sets `replaced` — the session the caller was holding, and any
 * transaction on it, is gone. `session` is the tedious connection, kept to
 * read its transaction state; `spid` its server session id.
 */
type DedicatedState = { dedicated?: boolean; established?: boolean; replaced?: boolean; session?: any; spid?: number };
type MssqlHandle =
  | ({ _type: 'pool'; pool: any } & DedicatedState)
  | ({ _type: 'tx'; pool: any; tx: any } & DedicatedState);

/** What a statement on a replaced dedicated connection fails with. */
export const MSSQL_SESSION_REPLACED =
  'The connection was lost: SQL Server closed the session and the driver reconnected, ' +
  'so the transaction and settings on it are gone.';

/**
 * Close a shared-pool connection that comes back inside a transaction.
 *
 * mssql's ConnectionPool hands each Request whichever connection is free and
 * takes it back without resetting it, so a batch like `BEGIN TRAN; UPDATE …`
 * with no COMMIT returned its connection with the transaction — and its locks
 * — open for the next borrower to commit or block on. tedious sets
 * `inTransaction` from the server's ENVCHANGE tokens (TDS 7.2+, mssql's
 * default 7.4). Closing ends the session, so SQL Server rolls the transaction
 * back; the pool's validate-on-acquire drops the closed connection and opens
 * a fresh one. Only the shared pool: a dedicated one-connection pool belongs
 * to a session that keeps its transaction across requests on purpose.
 */
function closeConnectionsReleasedInTransaction(pool: any): void {
  if (!pool || typeof pool.release !== 'function') return;
  const release = pool.release.bind(pool);
  pool.release = (connection: any) => {
    if (connection?.inTransaction === true && !connection.closed) {
      try { connection.close(); } catch { /* the pool drops it either way */ }
    }
    return release(connection);
  };
}

/** Words that make a statement change rows; without one, no count is reported. */
const MSSQL_DML = /\b(?:INSERT|UPDATE|DELETE|MERGE)\b/i;

/**
 * The statement's own affected-row count from mssql's `rowsAffected`.
 *
 * One entry per statement the server ran, triggers included: an UPDATE of 2
 * rows with an audit trigger reports `[2, 0, 2]` — the trigger's statements
 * first, the UPDATE's own count last (checked live). The last entry is the
 * statement's. A `DECLARE @x int = 1` reports `[1]` and changed nothing, so a
 * statement with no INSERT / UPDATE / DELETE / MERGE reports no count. A batch
 * of several writes reports its last one's (the editor sends one statement at
 * a time). Empty (DDL, `SET NOCOUNT ON`) is no count.
 */
function mssqlRowsAffected(result: any, sql: string): number | undefined {
  const counts = result?.rowsAffected;
  if (!Array.isArray(counts) || counts.length === 0 || !MSSQL_DML.test(sql)) return undefined;
  const last = counts[counts.length - 1];
  return typeof last === 'number' ? last : undefined;
}

const pad = (n: number, width = 2) => String(n).padStart(width, '0');

/**
 * A zoneless SQL Server temporal as the text SQL Server shows.
 *
 * mssql reads date, datetime, datetime2, smalldatetime and time in UTC
 * (useUTC), so the UTC fields are the stored value; the editor serialised the
 * Date as `2024-03-05T00:00:00.000Z`. datetime2 and time keep their digits
 * past the millisecond on tedious' `nanosecondsDelta`, so all `scale` digits
 * are written. datetimeoffset is an instant and stays a Date.
 */
function mssqlTemporalText(value: unknown, declaration: string, scale: number | undefined): unknown {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) return value;
  const date = `${pad(value.getUTCFullYear(), 4)}-${pad(value.getUTCMonth() + 1)}-${pad(value.getUTCDate())}`;
  if (declaration === 'date') return date;
  let clock = `${pad(value.getUTCHours())}:${pad(value.getUTCMinutes())}:${pad(value.getUTCSeconds())}`;
  if (declaration === 'datetime') {
    clock += `.${pad(value.getUTCMilliseconds(), 3)}`;
  } else if (declaration === 'datetime2' || declaration === 'time') {
    const digits = scale ?? 7;
    if (digits > 0) {
      const ns = Number((value as { nanosecondsDelta?: unknown }).nanosecondsDelta) || 0;
      const ticks = Math.round(value.getUTCMilliseconds() * 10_000 + ns * 1e7);
      clock += `.${pad(ticks, 7).slice(0, digits)}`;
    }
  }
  return declaration === 'time' ? clock : `${date} ${clock}`;
}

const MSSQL_ZONELESS = new Set(['date', 'datetime', 'datetime2', 'smalldatetime', 'time']);

type MssqlColumnMeta = { name: string; index?: number; scale?: number; type?: { declaration?: string } };

/** Column metadata as a list in result order, from either of mssql's shapes. */
function mssqlColumns(meta: unknown): MssqlColumnMeta[] {
  if (Array.isArray(meta)) return meta as MssqlColumnMeta[];
  if (meta && typeof meta === 'object') {
    return (Object.values(meta) as MssqlColumnMeta[]).sort((a, b) => (a.index ?? 0) - (b.index ?? 0));
  }
  return [];
}

/** Rewrite zoneless temporal cells as text, in place (`mssqlTemporalText`). */
function zonelessTemporalsAsText(rows: unknown, meta: unknown, positional: boolean): void {
  if (!Array.isArray(rows) || rows.length === 0) return;
  const temporal = mssqlColumns(meta)
    .map((c, i) => ({ c, i }))
    .filter(({ c }) => MSSQL_ZONELESS.has(String(c.type?.declaration ?? '').toLowerCase()));
  if (temporal.length === 0) return;
  for (const row of rows) {
    if (!row || typeof row !== 'object') continue;
    for (const { c, i } of temporal) {
      const key: string | number = positional ? i : c.name;
      const cells = row as Record<string | number, unknown>;
      cells[key] = mssqlTemporalText(cells[key], String(c.type!.declaration).toLowerCase(), c.scale);
    }
  }
}

/**
 * SQL Server adapter via mssql. mssql's Request objects are created per-query
 * from a pool or transaction — there is no persistent "connection" object to
 * hold between calls. We wrap a pool/transaction in a tagged handle instead.
 *
 * Azure SQL is the same driver and the same code; only the dialect name (for
 * errors and the registry) and the TLS default differ — Azure requires
 * encryption, an on-premises server does not by default.
 */
export class MssqlAdapter implements DriverAdapter {
  readonly packageName = 'mssql';

  constructor(
    readonly dialect: 'sqlserver' | 'azuresql',
    private readonly encryptDefault: boolean
  ) {}

  private pools = new BoundedPoolCache<any>(disposePoolEndOrClose);
  private driver: any;
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  private buildConfig(options: ConnectionOptions): Record<string, unknown> {
    return buildMssqlPoolConfig(options, { encryptDefault: this.encryptDefault });
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<MssqlHandle> {
    const mssql = this.load();
    // mssql has no connection object to hold: a Request runs on whichever
    // pooled connection is free. A dedicated caller (migration, an editor
    // session) needs every statement on ONE session — BEGIN TRAN, the UPDATE
    // and the ROLLBACK — so it gets a pool of exactly one connection, closed
    // on release. A connection opened after the session is established means
    // the driver quietly replaced a dropped one: the transaction did not
    // survive that.
    //
    // Not every connect is a replacement: mssql's connect() opens a test
    // connection and destroys it before the pool exists (12.x), and the
    // session's own connection is only opened by the first request. So the
    // session is established by running one statement — after it, the next
    // connect is a replacement.
    if (!pooled) {
      const handle: MssqlHandle = { _type: 'pool', pool: null, dedicated: true };
      const base = this.buildConfig(options);
      const created = new mssql.ConnectionPool({
        ...base,
        pool: { max: 1, min: 1, idleTimeoutMillis: 2_147_483_647 },
        beforeConnect: (tedious: any) => {
          if (handle.established) handle.replaced = true;
          handle.session = tedious;
        },
      });
      guardPoolErrors(created, this.dialect);
      await created.connect();
      handle.pool = created;
      try {
        const probe = await new mssql.Request(created).batch('SELECT @@SPID AS spid');
        const spid = Number(probe?.recordset?.[0]?.spid);
        if (Number.isFinite(spid)) handle.spid = spid;
      } catch (error) {
        try { await created.close(); } catch { /* already gone */ }
        throw error;
      }
      handle.established = true;
      return handle;
    }
    const pool = await this.pools.getOrCreate(connectionString, async () => {
      const created = new mssql.ConnectionPool(this.buildConfig(options));
      guardPoolErrors(created, this.dialect);
      closeConnectionsReleasedInTransaction(created);
      await created.connect();
      return created;
    });
    return { _type: 'pool', pool };
  }

  async release(handle: any): Promise<void> {
    // An adapter transaction nobody committed or rolled back holds its
    // connection (mssql's Transaction keeps it checked out) until it ends:
    // roll it back, or the connection — and its locks — is never returned.
    if (handle?._type === 'tx' && handle.tx) {
      try { await handle.tx.rollback(); } catch { /* already finalized or aborted */ }
      handle._type = 'pool';
      handle.tx = undefined;
    }
    // Shared pool connections are managed by the pool (one left in a
    // transaction is closed on its way back, closeConnectionsReleasedInTransaction).
    // A dedicated handle owns its pool: closing it ends the session, and SQL
    // Server rolls back whatever was left open.
    if (handle?.dedicated && handle.pool) {
      try { await handle.pool.close(); } catch { /* already gone */ }
    }
  }

  /**
   * A dedicated handle's transaction state, from tedious: it follows the
   * server's begin/commit/rollback ENVCHANGE tokens, so it sees `BEGIN TRAN`
   * sent as SQL, `SET IMPLICIT_TRANSACTIONS ON` followed by DML, and a
   * rollback XACT_ABORT forced. `unknown` on the shared pool, where no
   * connection belongs to the handle.
   */
  transactionState(handle: any): 'idle' | 'open' | 'failed' | 'unknown' {
    const tedious = handle?.dedicated ? handle.session : undefined;
    if (!tedious || typeof tedious.inTransaction !== 'boolean') return 'unknown';
    return tedious.inTransaction ? 'open' : 'idle';
  }

  /**
   * Refuse to run on a dedicated handle whose session is gone. Checked before
   * the request: the pool would otherwise validate the dead connection away
   * and open a fresh one, and this statement would run there — outside the
   * transaction the caller believes it is in.
   */
  private assertSameSession(handle: MssqlHandle): void {
    if (!handle.dedicated) return;
    const tedious = handle.session;
    if (handle.established && tedious && (tedious.closed === true || tedious.hasError === true)) handle.replaced = true;
    if (handle.replaced) throw new Error(MSSQL_SESSION_REPLACED);
  }

  /**
   * True when `sql` goes to a dedicated session as a batch (tedious
   * `execSqlBatch`) rather than through sp_executesql (`execSql`, which
   * Request.query() always uses, parameters or not).
   *
   * sp_executesql is a nested scope: `BEGIN TRAN` alone fails on return with
   * "Transaction count after EXECUTE indicates a mismatching number of BEGIN
   * and COMMIT statements", and a SET, a USE or a #temp table ends with the
   * call. On a session the statement must act on the session, as it does in
   * SSMS. Statements with parameters need sp_executesql, and the shared pool
   * keeps it so one borrower's SET never reaches the next.
   */
  private runsAsBatch(handle: MssqlHandle, params: readonly unknown[]): boolean {
    return handle.dedicated === true && params.length === 0;
  }

  async query<T = Record<string, unknown>>(handle: MssqlHandle, sql: string, params: readonly unknown[]): Promise<T[]> {
    this.assertSameSession(handle);
    const mssql = this.load();
    const req = handle._type === 'tx'
      ? new mssql.Request(handle.tx)
      : new mssql.Request(handle.pool);

    if (this.runsAsBatch(handle, params)) {
      const result = await req.batch(sql);
      this.affected.record(handle, mssqlRowsAffected(result, sql));
      zonelessTemporalsAsText(result.recordset, result.recordset?.columns, false);
      return (result.recordset ?? []) as T[];
    }

    // SQL Server uses named parameters @p0, @p1, …; providers write queries this way.
    params.forEach((value, i) => req.input(`p${i}`, value));

    const result = await req.query(sql);
    this.affected.record(handle, mssqlRowsAffected(result, sql));
    zonelessTemporalsAsText(result.recordset, result.recordset?.columns, false);
    // A statement that returns no rows (KILL, UPDATE STATISTICS, DML) has no
    // recordset: that is an empty result, not a failure.
    return (result.recordset ?? []) as T[];
  }

  /** mssql's `rowsAffected` of the last request on this handle (cores/affected-rows.ts). */
  affectedRows(handle: MssqlHandle): number | undefined {
    return this.affected.read(handle);
  }

  /**
   * `arrayRowMode` makes mssql return arrays plus a column list, so a join
   * selecting `id` from two tables keeps both rather than collapsing them onto
   * one key of a row object.
   */
  async queryPositional(
    handle: MssqlHandle,
    sql: string,
    params: readonly unknown[],
    maxRows = Infinity,
    budget?: ReadBudget
  ) {
    this.assertSameSession(handle);
    const mssql = this.load();
    const req = handle._type === 'tx'
      ? new mssql.Request(handle.tx)
      : new mssql.Request(handle.pool);
    req.arrayRowMode = true;
    const batch = this.runsAsBatch(handle, params);
    if (!batch) params.forEach((value, i) => req.input(`p${i}`, value));

    if (budget) {
      // Events instead of a list, so the rows past the budget are never held.
      // The promise still settles when the statement ends, but without its error.
      req.stream = true;
      let sets = 0;
      let columns: MssqlColumnMeta[] = [];
      const rows: unknown[][] = [];
      const errors: unknown[] = [];
      req.on('recordset', (meta: unknown) => {
        if (++sets === 1) columns = mssqlColumns(meta);
      });
      req.on('row', (row: unknown[]) => {
        if (sets === 1 && rows.length < maxRows && budget.take(row)) rows.push(row);
      });
      req.on('error', (error: unknown) => errors.push(error));
      const ended = batch ? await req.batch(sql) : await req.query(sql);
      // The last one, as the promise rejects with when it is not streaming.
      if (errors.length > 0) throw errors.at(-1);
      this.affected.record(handle, mssqlRowsAffected(ended, sql));
      zonelessTemporalsAsText(rows, columns, true);
      return { columns: columns.map((c) => c.name), rows };
    }

    const result = batch ? await req.batch(sql) : await req.query(sql);
    this.affected.record(handle, mssqlRowsAffected(result, sql));
    // `columns` is [[{name}, …]] — one entry per recordset. batch() does not
    // return it; the recordset carries the same list.
    const meta = mssqlColumns(result.columns?.[0] ?? result.recordset?.columns);
    zonelessTemporalsAsText(result.recordset, meta, true);
    return {
      columns: meta.map((c) => c.name),
      rows: (result.recordset ?? []) as unknown as unknown[][],
    };
  }

  async beginTransaction(handle: MssqlHandle): Promise<void> {
    this.assertSameSession(handle);
    const mssql = this.load();
    const tx = new mssql.Transaction((handle as any).pool);
    await tx.begin();
    (handle as any)._type = 'tx';
    (handle as any).tx = tx;
  }

  async commitTransaction(handle: MssqlHandle): Promise<void> {
    if (handle._type === 'tx') await handle.tx.commit();
    (handle as any)._type = 'pool';
    (handle as any).tx = undefined;
  }

  async rollbackTransaction(handle: MssqlHandle): Promise<void> {
    if (handle._type === 'tx') {
      try { await handle.tx.rollback(); } catch { /* ignore if already finalized */ }
    }
    (handle as any)._type = 'pool';
    (handle as any).tx = undefined;
  }

  async setCurrentSchema(_handle: MssqlHandle, _schema: string): Promise<void> {
    // Schemas are part of the object qualifier (schema.object), not a session variable.
    // Migration DDL is expected to be already schema-qualified.
  }

  async closeAll(): Promise<void> {
    await this.pools.clear();
  }
}

export const sqlServerAdapter = new MssqlAdapter('sqlserver', false);
