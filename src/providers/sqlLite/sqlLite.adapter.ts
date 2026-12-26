import { assertSafeSqliteSql, type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { requireDriver } from '../../cores/driver-loader.js';
import { assertSafeEmbeddedDatabasePath } from '../../cores/embedded-db-guard.js';
import { AffectedRowsLog } from '../../cores/affected-rows.js';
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

  async query<T = Record<string, unknown>>(db: any, sql: string, params: readonly unknown[]): Promise<T[]> {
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
    return stmt.all(...params) as T[];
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

  async closeAll(): Promise<void> {
    await this.shared.closeAll();
  }
}

export const sqliteAdapter = new SqliteAdapter();
