/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * The one open handle per database file that the embedded engines (SQLite,
 * DuckDB) share between callers, kept only as long as it still reads the file
 * at its path. An open handle follows the file it opened, not the path: once
 * that file is deleted or replaced (a restore), it goes on reading the old one.
 */
import { statSync, type BigIntStats } from 'node:fs';

interface FileVersion {
  /** Which file this is. Changes when another file takes the path. */
  file: string;
  /** Changes when the same file is written to, by us or by anyone else. */
  content: string;
}

/** `gone`: nothing at the path. `unknown`: not a file on disk, or it cannot be read. */
function readFileVersion(path: string): FileVersion | 'gone' | 'unknown' {
  // `:memory:`, and DuckDB's named `:memory:x`.
  if (path === '' || path.startsWith(':memory:')) return 'unknown';
  let stat: BigIntStats;
  try {
    // bigint: a Windows file ID does not fit in a double.
    // eslint-disable-next-line security/detect-non-literal-fs-filename -- reads only the metadata of a path the caller has already passed through assertSafeEmbeddedDatabasePath
    stat = statSync(path, { bigint: true });
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    return code === 'ENOENT' || code === 'ENOTDIR' ? 'gone' : 'unknown';
  }
  // A Windows volume without file IDs reports 0 for every file. Creation time
  // only then: on some Linux file systems it is really the last change.
  const id = stat.ino === 0n ? `created:${stat.birthtimeNs}` : `${stat.ino}`;
  return { file: `${stat.dev}:${id}`, content: `${stat.size}:${stat.mtimeNs}` };
}

interface Entry<H> {
  /** Set once the open has finished. */
  handle?: H;
  opening: Promise<H>;
  /** The file as it was when the handle opened; `null` when it is not on disk. */
  version: FileVersion | null;
  /** Callers between acquire and release. */
  users: number;
  /** Another file has taken the path: close when the last user is done. */
  retired: boolean;
}

export interface SharedFileHandleDriver<H> {
  open(path: string): H | Promise<H>;
  /** Must not throw. Synchronous, so a file is closed before it is opened again. */
  close(handle: H): void;
  /** Whether a transaction is open on the handle, where the driver can say. */
  inTransaction?(handle: H): boolean;
}

export class SharedFileHandles<H extends object> {
  private readonly current = new Map<string, Entry<H>>();
  private readonly retired = new Set<Entry<H>>();
  private readonly byHandle = new WeakMap<H, Entry<H>>();

  constructor(private readonly driver: SharedFileHandleDriver<H>) {}

  /** The shared handle for `path`. Each acquire needs one {@link release}. */
  async acquire(path: string): Promise<H> {
    const cached = this.current.get(path);
    // No await between this check and counting the new user, so a handle
    // cannot be closed for being idle while a caller is being given it.
    const entry = cached && this.stillCurrent(path, cached) ? cached : this.open(path);
    entry.users += 1;
    try {
      return await entry.opening;
    } catch (error) {
      entry.users -= 1;
      throw error;
    }
  }

  release(handle: H): void {
    const entry = this.byHandle.get(handle);
    if (!entry || entry.users === 0) return;
    entry.users -= 1;
    if (entry.users === 0 && entry.retired) {
      this.retired.delete(entry);
      this.driver.close(handle);
    }
  }

  async closeAll(): Promise<void> {
    const entries = [...this.current.values(), ...this.retired];
    this.current.clear();
    this.retired.clear();
    await Promise.all(
      entries.map(async (entry) => {
        const handle = await entry.opening.catch(() => undefined);
        if (handle) this.driver.close(handle);
      })
    );
  }

  /** False when the caller must open the path again; the old handle is then dealt with. */
  private stillCurrent(path: string, entry: Entry<H>): boolean {
    if (!entry.version) return true;
    const now = readFileVersion(path);
    if (now === 'unknown') return true;
    if (now === 'gone') {
      // The entry stays, so this holds until a file is back: DuckDB would
      // otherwise create an empty database here, and a compare against it
      // would propose dropping everything.
      throw new Error('The database file no longer exists. It was deleted or moved after Fox Schema opened it.');
    }
    if (now.file !== entry.version.file) {
      this.current.delete(path);
      if (entry.users === 0 && entry.handle) {
        this.driver.close(entry.handle);
      } else {
        entry.retired = true;
        this.retired.add(entry);
      }
      return false;
    }
    if (now.content === entry.version.content) return true;
    // The same file, written to since. That is nearly always an ordinary
    // write, but a backup copied over the file looks the same, and neither
    // engine reliably notices one. Opening again is cheap, so do it whenever
    // nobody would lose anything; callers at work go on sharing the handle.
    if (entry.users > 0 || !entry.handle || this.driver.inTransaction?.(entry.handle)) return true;
    this.current.delete(path);
    this.driver.close(entry.handle);
    return false;
  }

  private open(path: string): Entry<H> {
    // Read before opening: if the file changes in between, the next acquire
    // sees a difference and opens again, rather than trusting a stale handle.
    const before = readFileVersion(path);
    const entry: Entry<H> = {
      opening: (async () => this.driver.open(path))(),
      version: typeof before === 'string' ? null : before,
      users: 0,
      retired: false,
    };
    this.current.set(path, entry);
    entry.opening.then(
      (handle) => {
        entry.handle = handle;
        this.byHandle.set(handle, entry);
        if (before === 'gone') {
          // DuckDB has just created the file.
          const created = readFileVersion(path);
          if (typeof created !== 'string') entry.version = created;
        }
      },
      () => {
        if (this.current.get(path) === entry) this.current.delete(path);
        this.retired.delete(entry);
      }
    );
    return entry;
  }
}
