import { mkdirSync } from 'node:fs';
import { resolve, sep } from 'node:path';
import { type ConnectionOptions, type DriverAdapter } from '@foxschema/sql';
import { requireDriver } from '../../cores/driver-loader.js';
import { assertSafeEmbeddedDatabasePath } from '../../cores/embedded-db-guard.js';

/**
 * The one folder DuckDB SQL may write to or read from: where the Backup panel
 * exports to. `FOX_DUCKDB_BACKUP_DIR`, or `./backups` (the panel's default
 * folder) resolved against the server's working directory. Read when a
 * connection opens. Created when a backup runs (`ensureBackupDir`).
 */
export function duckDbBackupDir(): string {
  return resolve(process.env.FOX_DUCKDB_BACKUP_DIR || 'backups');
}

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
  /** A connection of its own on the shared instance, closed on release. */
  dedicated?: boolean;
}

/**
 * DuckDB adapter via @duckdb/node-api (async). DuckDB is embedded like SQLite —
 * the "connection string" is a file path (or ':memory:'). One instance +
 * connection is cached per path; different files (e.g. a source and target DB)
 * get independent handles.
 *
 * getRowObjects() returns BIGINT columns as JS bigint; introspection code
 * expects plain numbers/strings, so query() coerces bigint to Number.
 */
class DuckDbAdapter implements DriverAdapter {
  readonly dialect = 'duckdb';
  readonly packageName = '@duckdb/node-api';

  private handles = new Map<string, Promise<DuckHandle>>();
  private api: any;

  private load(): any {
    if (this.api) return this.api;
    this.api = requireDriver(this.packageName, this.dialect, { unwrapDefault: false });
    return this.api;
  }

  async acquire(connectionString: string, options: ConnectionOptions, pooled: boolean): Promise<DuckHandle> {
    const shared = await this.sharedHandle(connectionString, options);
    if (pooled) return shared;
    // A dedicated caller (an editor session, a migration) holds a transaction
    // across calls; on the shared connection a BEGIN would take every other
    // caller into it. A second connection on the same instance has its own
    // transaction, and the instance-wide settings (the external-access lock
    // below) apply to it as they do to the first.
    return { instance: shared.instance, conn: await shared.instance.connect(), backupDir: shared.backupDir, dedicated: true };
  }

  private async sharedHandle(connectionString: string, _options: ConnectionOptions): Promise<DuckHandle> {
    assertSafeEmbeddedDatabasePath(connectionString);
    let pending = this.handles.get(connectionString);
    if (!pending) {
      const { DuckDBInstance } = this.load();
      pending = (async () => {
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
      })();
      this.handles.set(connectionString, pending);
      pending.catch(() => {
        if (this.handles.get(connectionString) === pending) {
          this.handles.delete(connectionString);
        }
      });
    }
    return pending;
  }

  async release(handle: DuckHandle): Promise<void> {
    // The shared handle is cached and closed in closeAll(). A dedicated
    // connection closes now, which rolls back what it left open.
    if (handle?.dedicated) {
      try { handle.conn?.closeSync?.(); } catch { /* ignore */ }
    }
  }

  async query<T = Record<string, unknown>>(handle: DuckHandle, sql: string, params: readonly unknown[]): Promise<T[]> {
    if (EXPORT_DATABASE.test(sql)) ensureBackupDir(handle.backupDir);
    const reader = params.length
      ? await handle.conn.runAndReadAll(sql, params as unknown[])
      : await handle.conn.runAndReadAll(sql);
    return reader.getRowObjects().map(coerceBigints) as T[];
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

  async closeAll(): Promise<void> {
    const pending = Array.from(this.handles.values());
    this.handles.clear();
    await Promise.all(
      pending.map(async (p) => {
        try {
          const h = await p;
          h.conn?.closeSync?.();
          h.instance?.closeSync?.();
        } catch { /* ignore */ }
      })
    );
  }
}

/**
 * Coerce driver bigint for JSON / grid use.
 * Safe integers stay numbers (introspection + small PKs). Values beyond
 * Number.MAX_SAFE_INTEGER stay digit strings so Peek / result-grid
 * UPDATE/DELETE WHERE clauses are not silently rounded to the wrong key.
 */
export function coerceDriverBigint(v: bigint): number | string {
  const asNumber = Number(v);
  return Number.isSafeInteger(asNumber) ? asNumber : v.toString();
}

/** Shallow-coerce bigint values in a row object for callers that expect JSON-ish cells. */
function coerceBigints(row: Record<string, unknown>): Record<string, unknown> {
  let hasBig = false;
  for (const k in row) if (typeof row[k] === 'bigint') { hasBig = true; break; }
  if (!hasBig) return row;
  const out: Record<string, unknown> = {};
  for (const k in row) {
    const v = row[k];
    out[k] = typeof v === 'bigint' ? coerceDriverBigint(v) : v;
  }
  return out;
}

export const duckDbAdapter = new DuckDbAdapter();
