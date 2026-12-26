import { ConnectionFactory } from '../../cores/connection-factory.js';
import { stripCreateViewHeader } from '../../cores/view-definition.js';
import { dbSchemaToTableSchemas, groupForeignKeyRows, errorMessage } from '@foxschema/sql';
import {
  type SchemaProvider,
  type ConnectionOptions,
  type DbSchema,
  type DbTable,
  type DbColumn,
  type DbTrigger,
  type DbView,
  type DbForeignKey,
  type DbIndex,
  type TableSchema,
} from '@foxschema/sql';

// sqlite_master / PRAGMA result shapes
interface SqliteMasterRaw { name: string; sql: string | null; tbl_name?: string; }
interface SqliteColRaw { cid: number; name: string; type: string; notnull: number; dflt_value: string | null; pk: number; }
interface SqliteIdxRaw { seq: number; name: string; unique: number; origin: string; partial: number; }
interface SqliteIdxColRaw { seqno: number; cid: number; name: string; }
interface SqliteFkRaw { id: number; seq: number; table: string; from: string; to: string | null; }

/** A default SQLite accepts without parentheses: a literal or a CURRENT_* keyword. */
function isBareDefault(text: string): boolean {
  if (/^(?:null|true|false|current_time|current_date|current_timestamp)$/i.test(text)) return true;
  if (/^[+\-.\deE]+$/.test(text) && Number.isFinite(Number(text))) return true;
  if (/^0x[0-9a-f]+$/i.test(text)) return true;
  if (/^x'[0-9a-f]*'$/i.test(text)) return true;
  // A string literal: quoted, and no lone quote inside once '' pairs are gone.
  return text.length >= 2 && text.startsWith("'") && text.endsWith("'") && !text.slice(1, -1).replaceAll("''", '').includes("'");
}

/**
 * `PRAGMA table_info.dflt_value` as it can be written back after `DEFAULT`.
 *
 * SQLite keeps the expression's text without the parentheses the column was
 * declared with: `DEFAULT (datetime('now'))` reads back as `datetime('now')`,
 * and `DEFAULT datetime('now')` is a syntax error. Anything that is not a
 * literal gets its parentheses back.
 */
function renderableDefault(raw: string | null): string | undefined {
  if (raw == null) return undefined;
  const text = raw.trim();
  return isBareDefault(text) ? text : `(${text})`;
}

/**
 * The index list with its UNIQUE-constraint entries in declaration order.
 *
 * `PRAGMA index_list` lists the newest index first, but SQLite numbers
 * `sqlite_autoindex_<table>_<n>` in the order the constraints appear in
 * CREATE TABLE. The generator declares them in the order they are read, so
 * reading them backwards swapped the names on the migrated table and the next
 * compare reported both as changed. Other indexes keep their places.
 */
function inConstraintOrder(list: SqliteIdxRaw[]): SqliteIdxRaw[] {
  const ordinal = (ix: SqliteIdxRaw) => Number(/_(\d+)$/.exec(ix.name)?.[1] ?? 0);
  const constraints = list.filter((ix) => ix.origin === 'u').sort((a, b) => ordinal(a) - ordinal(b));
  return list.map((ix) => (ix.origin === 'u' ? constraints.shift()! : ix));
}

export class SqliteProvider implements SchemaProvider {
  readonly provider = 'sqlite';

  async testConnection(options: ConnectionOptions): Promise<boolean> {
    try {
      await ConnectionFactory.executeQuery(this.provider, options, `SELECT 1`);
      return true;
    } catch (error) {
      throw new Error(errorMessage(error));
    }
  }

  /** SQLite has no schemas — returns the attached database names. */
  async listSchemas(options: ConnectionOptions): Promise<string[]> {
    const rows = await ConnectionFactory.executeQuery<{ name: string }>(
      this.provider,
      options,
      `PRAGMA database_list`
    );
    return rows.map((r) => r.name);
  }

  async getTables(options: ConnectionOptions, schema: string): Promise<TableSchema[]> {
    const dbSchema = await this.loadSchema(options, schema);
    return dbSchemaToTableSchemas(dbSchema);
  }

  async loadSchema(options: ConnectionOptions, _schema: string): Promise<DbSchema> {
    // SQLite has no schema namespaces — all objects are in one flat space.
    // We run all PRAGMA queries against the single open database.
    const exec = <T>(sql: string, params: readonly unknown[] = []) =>
      ConnectionFactory.executeQuery<T>(this.provider, options, sql, params);

    const [rawTables, rawViews, rawTriggers] = await Promise.all([
      exec<SqliteMasterRaw>(`SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`),
      exec<SqliteMasterRaw>(`SELECT name, sql FROM sqlite_master WHERE type = 'view' ORDER BY name`),
      exec<SqliteMasterRaw>(`SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger' ORDER BY tbl_name, name`),
    ]);

    const tables: Record<string, DbTable> = {};
    const columns: Record<string, DbColumn[]> = {};
    const functions: Record<string, never[]> = {}; // SQLite has no stored functions
    const procedures: Record<string, never[]> = {};
    const triggers: Record<string, DbTrigger[]> = {};
    const sequences: Record<string, never[]> = {};
    const userTypes: Record<string, never[]> = {};
    const primaryKeys: Record<string, never[]> = {};
    const foreignKeys: Record<string, DbForeignKey[]> = {};
    const uniqueConstraints: Record<string, never[]> = {};
    const indexes: Record<string, DbIndex[]> = {};
    const indexColumns: Record<string, never[]> = {};
    const views: Record<string, DbView[]> = {};

    // Bound PRAGMA fan-out so large DBs don't open N+1 storms serially forever.
    const PRAGMA_CONCURRENCY = 12;
    const qIdent = (name: string) => `"${name.replace(/"/g, '""')}"`;

    const mapPool = async <T, R>(items: T[], concurrency: number, fn: (item: T) => Promise<R>): Promise<R[]> => {
      if (items.length === 0) return [];
      const results = new Array<R>(items.length);
      let next = 0;
      const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
        while (next < items.length) {
          const i = next++;
          results[i] = await fn(items[i]!);
        }
      });
      await Promise.all(workers);
      return results;
    };

    type TableLoad = {
      name: string;
      colMap: Record<string, DbColumn>;
      colList: DbColumn[];
      pkCols: string[];
      fkList: DbForeignKey[];
      tableIdxs: DbIndex[];
    };

    const loadedTables = await mapPool(rawTables, PRAGMA_CONCURRENCY, async (t): Promise<TableLoad> => {
      const [rawCols, rawIdxList, rawFkList] = await Promise.all([
        exec<SqliteColRaw>(`PRAGMA table_info(${qIdent(t.name)})`),
        exec<SqliteIdxRaw>(`PRAGMA index_list(${qIdent(t.name)})`),
        exec<SqliteFkRaw>(`PRAGMA foreign_key_list(${qIdent(t.name)})`),
      ]);

      const pkCols = rawCols.filter((c) => c.pk > 0).sort((a, b) => a.pk - b.pk).map((c) => c.name);

      const colMap: Record<string, DbColumn> = {};
      const colList: DbColumn[] = [];
      for (const col of rawCols) {
        const mapped: DbColumn = {
          name: col.name,
          type: col.type || 'TEXT',
          nullable: col.notnull === 0 && col.pk === 0,
          defaultValue: renderableDefault(col.dflt_value),
          identity: col.type?.toUpperCase() === 'INTEGER' && pkCols.length === 1 && col.pk === 1,
        };
        colMap[col.name] = mapped;
        colList.push(mapped);
      }

      // `to` is NULL for `REFERENCES parent` with no column list — SQLite means
      // "the parent's PK". groupForeignKeyRows drops those, so the shared
      // resolver fills them from the real parent PK instead of emitting nulls.
      const orderedFks = [...rawFkList].sort((a, b) => a.id - b.id || a.seq - b.seq);
      const fkList: DbForeignKey[] = groupForeignKeyRows(orderedFks, (fk) => ({
        key: String(fk.id),
        name: `fk_${t.name}_${fk.table}`,
        table: t.name,
        column: fk.from,
        referencedSchema: '',
        referencedTable: fk.table,
        referencedColumn: fk.to,
      })).map((g) => g.fk);
      // A second key to the same parent needs a name of its own: PostgreSQL and
      // most others refuse two constraints with one name.
      const fkNames = new Set<string>();
      for (const fk of fkList) {
        const base = fk.name;
        if (fkNames.has(fk.name)) fk.name = `${base}_${fk.columns.join('_')}`;
        for (let n = 2; fkNames.has(fk.name); n++) fk.name = `${base}_${n}`;
        fkNames.add(fk.name);
      }

      const idxCandidates = inConstraintOrder(rawIdxList.filter((ix) => ix.origin !== 'pk'));
      const tableIdxs = await mapPool(idxCandidates, PRAGMA_CONCURRENCY, async (ix) => {
        const rawIdxCols = await exec<SqliteIdxColRaw>(`PRAGMA index_info(${qIdent(ix.name)})`);
        const ixCols = rawIdxCols.sort((a, b) => a.seqno - b.seqno).map((c) => c.name);
        // origin 'u': the internal index behind a UNIQUE constraint
        // (`sqlite_autoindex_<table>_<n>`). It is the constraint, not an index
        // anyone created — CREATE INDEX refuses its reserved name — so it is
        // flagged and the generator declares it in CREATE TABLE instead.
        const constraint = ix.origin === 'u' || undefined;
        return { name: ix.name, uniqueRule: ix.unique ? 'U' : 'D', columns: ixCols, constraint } satisfies DbIndex;
      });

      return { name: t.name, colMap, colList, pkCols, fkList, tableIdxs };
    });

    for (const t of loadedTables) {
      tables[t.name] = {
        name: t.name,
        columns: t.colMap,
        primaryKey: t.pkCols,
        foreignKeys: t.fkList,
        uniqueConstraints: [],
        indexes: t.tableIdxs,
      };
      columns[t.name] = t.colList;
      primaryKeys[t.name] = [];
      foreignKeys[t.name] = t.fkList;
      indexes[t.name] = t.tableIdxs;
    }

    // Views — also batched
    const loadedViews = await mapPool(rawViews, PRAGMA_CONCURRENCY, async (vw) => {
      // SQLite creates a view over a column that does not exist and only
      // complains when it is read: PRAGMA table_info then throws "no such
      // column". One such view must not make the whole database unloadable
      // (snapshot, compare and browse all failed) — keep it, with no columns,
      // so it can still be seen, compared and dropped.
      let rawVwCols: SqliteColRaw[] = [];
      try {
        rawVwCols = await exec<SqliteColRaw>(`PRAGMA table_info(${qIdent(vw.name)})`);
      } catch (error) {
        console.warn(`[sqlite] view ${vw.name} cannot be read, loaded without columns: ${errorMessage(error)}`);
      }
      const viewColumns: Record<string, DbColumn> = {};
      for (const col of rawVwCols) {
        viewColumns[col.name] = { name: col.name, type: col.type || 'TEXT', nullable: true, defaultValue: undefined };
      }
      return { name: vw.name, sql: vw.sql, viewColumns };
    });
    for (const vw of loadedViews) {
      (views[vw.name] ??= []).push({
        name: vw.name,
        schema: '',
        // sqlite_master.sql is the FULL "CREATE VIEW name AS <body>" text, but
        // `definition` holds only the query — see stripCreateViewHeader.
        definition: stripCreateViewHeader(vw.sql),
        columns: vw.viewColumns,
        indexes: [],
      });
    }

    // Triggers
    for (const trg of rawTriggers) {
      (triggers[trg.name] ??= []).push({ name: trg.name, schema: '', tableName: trg.tbl_name ?? '', event: '', timing: '', definition: trg.sql ?? '' });
    }

    return {
      tables, columns,
      functions: functions as Record<string, any[]>,
      procedures: procedures as Record<string, any[]>,
      triggers,
      sequences: sequences as Record<string, any[]>,
      userTypes: userTypes as Record<string, any[]>,
      primaryKeys: primaryKeys as Record<string, any[]>,
      foreignKeys,
      uniqueConstraints: uniqueConstraints as Record<string, any[]>,
      indexes,
      indexColumns: indexColumns as Record<string, any[]>,
      views,
    };
  }
}
