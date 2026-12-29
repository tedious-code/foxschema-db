import type { ReadBudget } from '../../cores/read-budget.js';
import { mkdirSync } from 'node:fs';
import { resolve, sep } from 'node:path';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { coerceBigints } from '../../cores/exact-integers.js';
import { requireDriver } from '../../cores/driver-loader.js';
import { assertSafeEmbeddedDatabasePath } from '../../cores/embedded-db-guard.js';
import { sliceBatches, type BatchReadOptions } from '../../cores/row-batches.js';
import { SharedFileHandles } from '../../cores/shared-file-handles.js';

/**
 * The one folder DuckDB SQL may write to or read from: where the Backup panel
 * exports to. `FOX_DUCKDB_BACKUP_DIR`, or `./backups` (the panel's default
 * folder) resolved against the server's working directory. Read when a
 * connection opens. Created when a backup runs (`ensureBackupDir`).
 */
export function duckDbBackupDir(): string {
  return resolve(process.env.FOX_DUCKDB_BACKUP_DIR || 'backups');
}

/** `ResultType.QUERY_RESULT` of the driver, which is loaded only when a connection opens. */
const QUERY_RESULT = 3;

/** The statement the Backup panel runs: `EXPORT DATABASE '<folder>/<name>' …`. */
const EXPORT_DATABASE = /^\s*EXPORT\s+DATABASE\b/i;

/**
 * Create the backups folder before an EXPORT DATABASE writes into it.
 *
 * DuckDB creates the export's own folder but not its parent, so on a default
 * install — where nothing had made `./backups` — every backup failed with
 * "Failed to create directory". Only this one configured folder is created,
 * never a path taken from the SQL, and DuckDB's allowed_directories still
 * decides where the export may go.
 */
function ensureBackupDir(dir: string): void {
  try {
    // eslint-disable-next-line security/detect-non-literal-fs-filename -- the operator's FOX_DUCKDB_BACKUP_DIR (or ./backups), never a path from SQL
    mkdirSync(dir, { recursive: true });
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(
      `The DuckDB backups folder ${dir} does not exist and could not be created (${reason}). ` +
        'Create it on the server, or set FOX_DUCKDB_BACKUP_DIR to a folder the server can write, and restart it.'
    );
  }
}

function sqlLiteral(text: string): string {
  return `'${text.replace(/'/g, "''")}'`;
}

interface DuckHandle {
  instance: any;
  conn: any;
  /** The backups folder the instance was opened with (its allowed_directories). */
  backupDir: string;
  /**
   * Set on a connection of its own, closed on release: the shared handle whose
   * instance it runs on, which must stay open as long.
   */
  sharedHandle?: DuckHandle;
}

/**
 * DuckDB adapter via @duckdb/node-api (async). DuckDB is embedded like SQLite —
 * the "connection string" is a file path (or ':memory:'). One instance +
 * connection is cached per path; different files (e.g. a source and target DB)
 * get independent handles. A file that changed is opened again
 * (cores/shared-file-handles.ts).
 *
 * getRowObjects() returns BIGINT columns as JS bigint; introspection code
 * expects plain numbers/strings, so query() coerces bigint to Number.
 */
class DuckDbAdapter implements DriverAdapter {
  readonly dialect = 'duckdb';
  readonly packageName = '@duckdb/node-api';

  private shared = new SharedFileHandles<DuckHandle>({
    open: (path) => this.open(path),
    close: (handle) => {
      try { handle.conn?.closeSync?.(); } catch { /* ignore */ }
      try { handle.instance?.closeSync?.(); } catch { /* ignore */ }
    },
  });
  private api: any;

  private load(): any {
    if (this.api) return this.api;
    this.api = requireDriver(this.packageName, this.dialect, { unwrapDefault: false });
    return this.api;
  }

  async acquire(connectionString: string, _options: ConnectionOptions, pooled: boolean): Promise<DuckHandle> {
    assertSafeEmbeddedDatabasePath(connectionString);
    const shared = await this.shared.acquire(connectionString);
    if (pooled) return shared;
    // A dedicated caller (an editor session, a migration) holds a transaction
    // across calls; on the shared connection a BEGIN would take every other
    // caller into it. A second connection on the same instance has its own
    // transaction, and the instance-wide settings (the external-access lock
    // below) apply to it as they do to the first.
    try {
      return {
        instance: shared.instance,
        conn: await shared.instance.connect(),
        backupDir: shared.backupDir,
        sharedHandle: shared,
      };
    } catch (error) {
      this.shared.release(shared);
      throw error;
    }
  }

  private async open(connectionString: string): Promise<DuckHandle> {
    const { DuckDBInstance } = this.load();
    const instance = await DuckDBInstance.create(connectionString);
    const conn = await instance.connect();
    const backupDir = duckDbBackupDir();
    // Disable host filesystem / external file-reader access (`read_text`,
    // `read_csv`, `ATTACH`, `COPY ... TO/FROM`, extension installs) at the
    // DuckDB engine layer and lock configuration so user SQL cannot re-enable
    // it to read FoxSchema's internal DB or encryption key.
    //
    // One folder stays reachable: the backups folder, so the Backup panel's
    // EXPORT DATABASE can write there. DuckDB refuses `..` escapes and
    // siblings that only share a name prefix, and the lock below stops SQL
    // widening the list.
    await conn.run(`SET allowed_directories = [${sqlLiteral(backupDir + sep)}]`);
    await conn.run('SET enable_external_access = false');
    await conn.run('SET lock_configuration = true');
    return { instance, conn, backupDir };
  }

  async release(handle: DuckHandle): Promise<void> {
    if (!handle) return;
    if (!handle.sharedHandle) {
      this.shared.release(handle);
      return;
    }
    // A dedicated connection closes now, which rolls back what it left open.
    // Cleared so a second release cannot let go of the instance twice.
    const shared = handle.sharedHandle;
    handle.sharedHandle = undefined;
    try { handle.conn?.closeSync?.(); } catch { /* ignore */ }
    this.shared.release(shared);
  }

  async query<T = Record<string, unknown>>(
    handle: DuckHandle,
    sql: string,
    params: readonly unknown[],
    maxRows?: number
  ): Promise<T[]> {
    if (EXPORT_DATABASE.test(sql)) ensureBackupDir(handle.backupDir);
    if (maxRows !== undefined) {
      // Run, not streamed: the statement is complete whatever is read of it.
      const rows: T[] = [];
      const result = await handle.conn.run(sql, params.length ? params : undefined);
      for await (const chunk of result.yieldRowObjects()) {
        for (const row of chunk) if (rows.length < maxRows) rows.push(coerceBigints(row as object) as T);
        if (rows.length >= maxRows) break;
      }
      return rows;
    }
    const reader = params.length
      ? await handle.conn.runAndReadAll(sql, params as unknown[])
      : await handle.conn.runAndReadAll(sql);
    return reader.getRowObjects().map(coerceBigints) as T[];
  }

  /** Rows as arrays, so a join of two tables with an `id` each keeps both. */
  async queryPositional(
    handle: DuckHandle,
    sql: string,
    params: readonly unknown[],
    maxRows = Infinity,
    budget?: ReadBudget
  ) {
    if (EXPORT_DATABASE.test(sql)) ensureBackupDir(handle.backupDir);
    // Run, not streamed: the statement is complete whatever is read of it.
    const result = await handle.conn.run(sql, params.length ? params : undefined);
    const rows: unknown[][] = [];
    read: for await (const chunk of result) {
      // A row at a time: a chunk is 2,048 rows, too many to convert at once if they are large.
      for (let i = 0; i < chunk.rowCount; i += 1) {
        if (rows.length >= maxRows) break read;
        const row = coerceBigints(chunk.getRowValues(i) as unknown[]);
        if (budget?.take(row) === false) break read;
        rows.push(row);
      }
    }
    // DDL names a column too ("Success") but has no rows to put under it.
    const isQuery = result.returnType === QUERY_RESULT;
    return { columns: isQuery || rows.length > 0 ? (result.columnNames() as string[]) : [], rows };
  }

  async *readBatches<T = Record<string, unknown>>(
    handle: DuckHandle,
    sql: string,
    params: readonly unknown[],
    options: BatchReadOptions
  ): AsyncGenerator<T[]> {
    if (options.maxRows !== undefined && options.maxRows <= options.batchSize) {
      yield* sliceBatches(await this.query<T>(handle, sql, params, options.maxRows), options);
      return;
    }
    if (EXPORT_DATABASE.test(sql)) ensureBackupDir(handle.backupDir);
    const stream = await this.startStream(handle, sql, params);
    try {
      const result = stream?.result ?? (await handle.conn.run(sql, params.length ? params : undefined));
      const { batchSize, maxRows = Infinity } = options;
      let batch: T[] = [];
      let kept = 0;
      for await (const chunk of result.yieldRowObjects()) {
        for (const row of chunk) {
          if (kept >= maxRows) break;
          kept += 1;
          batch.push(coerceBigints(row as object) as T);
          if (batch.length < batchSize) continue;
          yield batch;
          batch = [];
        }
        if (kept >= maxRows) break;
      }
      if (batch.length > 0) yield batch;
    } finally {
      if (stream?.close) stream.conn.closeSync();
    }
  }

  /**
   * Start a SELECT as a stream, or return undefined when the statement must
   * run whole on `handle`: it writes, or it needs what only the shared
   * connection has. The next statement on a connection ends its stream, so a
   * shared one is never streamed on; another connection of the same instance
   * reads instead, which does not see the shared one's temporary objects,
   * variables, or what its open transaction has not committed.
   */
  private async startStream(
    handle: DuckHandle,
    sql: string,
    params: readonly unknown[]
  ): Promise<{ result: any; conn: any; close: boolean } | undefined> {
    const close = !handle.sharedHandle;
    let conn = handle.conn;
    if (close) {
      const before = await this.sessionState(handle);
      // Outside a transaction every statement is one of its own, with a new id.
      if (before.own > 0n || before.tx === (await this.sessionState(handle)).tx) return undefined;
      conn = await handle.instance.connect();
      try {
        const schema = `"${before.schema.replace(/"/g, '""')}"`;
        await conn.run(`SET schema=${sqlLiteral(schema)}`);
      } catch {
        conn.closeSync();
        return undefined;
      }
    }
    try {
      const statement = await conn.prepare(sql);
      if (statement.statementType === this.load().StatementType.SELECT) {
        if (params.length) statement.bind(params);
        return { result: await statement.stream(), conn, close };
      }
    } catch {
      // Several statements, or an error: run whole, for its rows or its own message.
    }
    if (close) conn.closeSync();
    return undefined;
  }

  private async sessionState(handle: DuckHandle): Promise<{ tx: unknown; schema: string; own: bigint }> {
    const reader = await handle.conn.runAndReadAll(
      `SELECT txid_current() AS tx, current_schema() AS schema,
         (SELECT count(*) FROM duckdb_tables() WHERE temporary)
         + (SELECT count(*) FROM duckdb_views() WHERE temporary AND NOT internal)
         + (SELECT count(*) FROM duckdb_functions() WHERE database_name = 'temp')
         + (SELECT count(*) FROM duckdb_variables()) AS own`
    );
    return reader.getRowObjects()[0];
  }

  async beginTransaction(handle: DuckHandle): Promise<void> {
    await handle.conn.run('BEGIN TRANSACTION');
  }

  async commitTransaction(handle: DuckHandle): Promise<void> {
    await handle.conn.run('COMMIT');
  }

  async rollbackTransaction(handle: DuckHandle): Promise<void> {
    try { await handle.conn.run('ROLLBACK'); } catch { /* ignore */ }
  }

  async setCurrentSchema(handle: DuckHandle, schema: string): Promise<void> {
    // DuckDB is schema-aware; SET schema scopes unqualified names.
    if (schema) await handle.conn.run(`SET schema='${schema.replace(/'/g, "''")}'`);
  }

  closeFile(path: string): void {
    this.shared.closeFile(path);
  }

  async closeAll(): Promise<void> {
    await this.shared.closeAll();
  }
}

export const duckDbAdapter = new DuckDbAdapter();
