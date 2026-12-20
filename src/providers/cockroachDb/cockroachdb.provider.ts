import type { ConnectionOptions, DbSchema } from '@foxschema/sql';
import { ConnectionFactory } from '../../cores/connection-factory.js';
import { PostgresProvider } from '../postgres/postgres.provider.js';

/**
 * Catalog schemas CockroachDB serves in every database. `crdb_internal` is not
 * `pg_`-prefixed, so the PostgreSQL filter let it through to the schema list.
 */
const SYSTEM_SCHEMAS: ReadonlySet<string> = new Set(['crdb_internal', 'pg_extension', 'information_schema', 'pg_catalog']);

const escapeRegExp = (s: string): string => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/**
 * `sql` with the `<database>.` prefix removed from three-part names.
 *
 * CockroachDB stores a view fully qualified — `FROM foxdb.demo_a.products` —
 * so a definition read from one database names that database, and the view
 * created from it on another database read the source's tables (or failed
 * where the source database does not exist). With the prefix gone the
 * definition is `demo_a.products`, which the generator re-points at the target
 * schema like any PostgreSQL view.
 *
 * Only a name followed by another qualified part is touched (`db.schema.x`),
 * never one that is itself after a dot, and string literals are skipped.
 */
export function stripDatabaseQualifier(sql: string, database: string): string {
  if (!database) return sql;
  const forms = [escapeRegExp(`"${database.replace(/"/g, '""')}"`)];
  // An unquoted name folds to lowercase, so only a lowercase name appears bare.
  if (/^[a-z_][a-z0-9_$]*$/.test(database)) forms.push(escapeRegExp(database));
  const part = String.raw`(?:"(?:[^"]|"")+"|[A-Za-z_][\w$]*)`;
  const re = new RegExp(String.raw`'(?:[^']|'')*'|(?<![\w$."])(?:${forms.join('|')})\.(?=${part}\.)`, 'g');
  return sql.replace(re, (m) => (m.startsWith("'") ? m : ''));
}

/**
 * CockroachDB schema provider. CockroachDB is PostgreSQL wire- and
 * catalog-compatible — it serves `pg_catalog` / `information_schema` through the
 * same `pg` driver — so it reuses the Postgres provider. Overrides cover where
 * the catalogs diverge: the extra system schemas, and stored definitions that
 * name the database.
 */
export class CockroachDbProvider extends PostgresProvider {
  readonly provider = 'cockroachdb';

  async listSchemas(options: ConnectionOptions): Promise<string[]> {
    return (await super.listSchemas(options)).filter((s) => !SYSTEM_SCHEMAS.has(s.toLowerCase()));
  }

  async loadSchema(options: ConnectionOptions, schema: string): Promise<DbSchema> {
    const db = await super.loadSchema(options, schema);
    const database =
      options.database ||
      (await ConnectionFactory.executeQuery<{ db: string }>(this.provider, options, 'SELECT current_database() AS db'))[0]?.db ||
      '';
    const strip = (definition: string | undefined) => (definition ? stripDatabaseQualifier(definition, database) : definition);
    for (const list of Object.values(db.views)) for (const v of list) v.definition = strip(v.definition) ?? v.definition;
    for (const t of Object.values(db.tables)) if (t.definition) t.definition = strip(t.definition);
    for (const list of [...Object.values(db.functions), ...Object.values(db.procedures)]) {
      for (const r of list) if (r.definition) r.definition = strip(r.definition);
    }
    return db;
  }
}
