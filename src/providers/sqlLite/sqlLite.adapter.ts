import type { ReadBudget } from '../../cores/read-budget.js';
import { randomUUID } from 'node:crypto';
import { assertSafeSqliteSql, type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { requireDriver } from '../../cores/driver-loader.js';
import { assertSafeEmbeddedDatabasePath } from '../../cores/embedded-db-guard.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';
import { coerceBigints } from '../../cores/exact-integers.js';
import { sliceBatches, type BatchReadOptions } from '../../cores/row-batches.js';
import { SharedFileHandles } from '../../cores/shared-file-handles.js';

/**
 * SQLite adapter via better-sqlite3 (synchronous API, wrapped in Promises).
 * The "connection" is the open Database object; the file path is the
 * connection string (use ':memory:' for in-memory databases).
 * SQLite has no real connection pools — we cache one db handle per path, and
 * open it again when the file there changes (cores/shared-file-handles.ts).
 */
class SqliteAdapter implements DriverAdapter {
  readonly dialect = 'sqlite';
  readonly packageName = 'better-sqlite3';

  private shared = new SharedFileHandles<any>({
    open: (path) => this.open(path),
    close: (db) => {
      try { db.close(); } catch { /* ignore */ }
    },
    inTransaction: (db) => db.inTransaction === true,
  });
  private driver: any;
  private affected = new AffectedRowsLog();

  private load(): any {
    if (this.driver) return this.driver;
    this.driver = requireDriver(this.packageName, this.dialect);
    return this.driver;
  }

  /**
   * Read-write: the SQL editor runs user DDL/DML against SQLite too, and a
   * read-only handle fails those with "attempt to write a readonly
   * database". fileMustExist keeps a typo'd path from silently creating an
   * empty database instead of reporting that the file is missing.
   */
  private open(connectionString: string): any {
    const Database = this.load();
    const db = new Database(connectionString, { fileMustExist: true });
    db.pragma('trusted_schema = OFF');
    return db;
  }

  async acquire(connectionString: string, _options: ConnectionOptions, pooled: boolean): Promise<any> {
    assertSafeEmbeddedDatabasePath(connectionString);
    // A dedicated caller (an editor session, a migration) holds a transaction
    // across calls. On the cached handle, a `BEGIN` would put every other
    // caller — schema load, other tabs, other features — inside it. It gets a
    // handle of its own, closed on release; SQLite's file locks keep the two
    // apart like any two connections.
    if (!pooled) {
      const db = this.open(connectionString);
      db.__dedicated = true;
      return db;
    }
    return this.shared.acquire(connectionString);
  }

  async release(db: any): Promise<void> {
    if (!db) return;
    // The cached handle stays open for the next caller; a dedicated one closes
    // now. Closing rolls back a transaction still open on it.
    if (!db.__dedicated) {
      this.shared.release(db);
    } else if (db.open) {
      try { db.close(); } catch { /* ignore */ }
    }
  }

  /** better-sqlite3 asks the engine directly (sqlite3_get_autocommit). */
  transactionState(db: any): 'idle' | 'open' | 'unknown' {
    if (typeof db?.inTransaction !== 'boolean') return 'unknown';
    return db.inTransaction ? 'open' : 'idle';
  }

  async query<T = Record<string, unknown>>(
    db: any,
    sql: string,
    params: readonly unknown[],
    maxRows?: number
  ): Promise<T[]> {
    assertSafeSqliteSql(sql);
    const stmt = db.prepare(sql);
    // better-sqlite3 splits the API by statement kind: `.all()` throws
    // "This statement does not return data. Use run() instead" for anything
    // that isn't a SELECT-like read. `stmt.reader` tells us which to call.
    if (!stmt.reader) {
      this.affected.record(db, stmt.run(...params)?.changes);
      return [] as T[];
    }
    this.affected.record(db, undefined);
    return this.rows<object>(stmt, params, maxRows) as T[];
  }

  /** Rows as arrays, so a join of two tables with an `id` each keeps both. */
  async queryPositional(db: any, sql: string, params: readonly unknown[], maxRows?: number, budget?: ReadBudget) {
    assertSafeSqliteSql(sql);
    const stmt = db.prepare(sql);
    if (!stmt.reader) {
      this.affected.record(db, stmt.run(...params)?.changes);
      return { columns: [], rows: [] };
    }
    this.affected.record(db, undefined);
    const columns = stmt.columns().map((column: { name: string }) => column.name) as string[];
    return { columns, rows: this.rows<unknown[]>(stmt.raw(), params, maxRows, budget) };
  }

  /**
   * SQLite makes all of a statement's changes before it returns the first row,
   * so stopping early still leaves a RETURNING statement complete.
   */
  private rows<T extends object>(stmt: any, params: readonly unknown[], maxRows = Infinity, budget?: ReadBudget): T[] {
    const rows: T[] = [];
    // Read integers as bigint, or the driver rounds one past 2^53.
    for (const row of stmt.safeIntegers(true).iterate(...params)) {
      const cells = coerceBigints(row as T);
      if (budget?.take(cells) === false || rows.push(cells) >= maxRows) break;
    }
    return rows;
  }

  /**
   * A cursor left open between batches would refuse every other statement on
   * this handle, and keep writers out of the file for as long as the reader
   * takes. So SQLite copies the result into a temporary table first, which it
   * keeps in a file of its own, and the batches are read from there.
   */
  async *readBatches<T = Record<string, unknown>>(
    db: any,
    sql: string,
    params: readonly unknown[],
    options: BatchReadOptions
  ): AsyncGenerator<T[]> {
    assertSafeSqliteSql(sql);
    const { batchSize, maxRows = Infinity } = options;
    const stmt = db.prepare(sql);
    if (maxRows <= batchSize || !stmt.reader || !stmt.readonly) {
      yield* sliceBatches(await this.query<T>(db, sql, params, options.maxRows), options);
      return;
    }
    const names: string[] = stmt.columns().map((column: { name: string }) => column.name);
    const table = `temp."fox_read_${randomUUID()}"`;
    // Columns with no type, so every value is stored exactly as it was read.
    const columns = names.map((_, i) => `c${i}`).join(', ');
    try {
      let copied = true;
      try {
        db.exec(`CREATE TABLE ${table} (${columns})`);
        db.prepare(`INSERT INTO ${table} ${sql}`).run(...params);
      } catch {
        // Not a query an INSERT can take (PRAGMA, EXPLAIN), or one that fails:
        // run it as it is, for its rows or its own error.
        copied = false;
      }
      if (!copied) {
        yield* sliceBatches(await this.query<T>(db, sql, params), options);
        return;
      }
      this.affected.record(db, undefined);
      const page = db.prepare(`SELECT * FROM ${table} WHERE rowid > ? ORDER BY rowid LIMIT ?`).raw().safeIntegers(true);
      for (let at = 0; at < maxRows; at += batchSize) {
        const rows: unknown[][] = page.all(at, Math.min(batchSize, maxRows - at));
        if (rows.length === 0) return;
        yield rows.map((row) => coerceBigints(Object.fromEntries(names.map((name, i) => [name, row[i]])))) as T[];
        if (rows.length < batchSize) return;
      }
    } finally {
      if (db.open) db.exec(`DROP TABLE IF EXISTS ${table}`);
    }
  }

  /** better-sqlite3's `changes` of the last write on this handle (cores/affected-rows.ts). */
  affectedRows(db: any): number | undefined {
    return this.affected.read(db);
  }

  async beginTransaction(db: any): Promise<void> {
    db.prepare('BEGIN').run();
  }

  async commitTransaction(db: any): Promise<void> {
    db.prepare('COMMIT').run();
  }

  async rollbackTransaction(db: any): Promise<void> {
    try { db.prepare('ROLLBACK').run(); } catch { /* ignore */ }
  }

  async setCurrentSchema(_db: any, _schema: string): Promise<void> {
    // SQLite has no schema namespaces within a single file — no-op.
  }

  closeFile(path: string): void {
    this.shared.closeFile(path);
  }

  async closeAll(): Promise<void> {
    await this.shared.closeAll();
  }
}

export const sqliteAdapter = new SqliteAdapter();
