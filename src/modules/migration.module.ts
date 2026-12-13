import { ConnectionFactory } from '../cores/connection-factory.js';
import { getAdapter } from '../providers/adapter-registry.js';
import {
  dialectSupportsTransactionalDdlRollback,
  implicitCommitEndsTransaction,
  statementCommitsImplicitly,
} from './dialect-transaction-support.js';
import { type ConnectionOptions, type DriverAdapter, errorMessage } from '@foxschema/sql';
import type { MigrationEvent, MigrationStepRef } from '@foxschema/sql';
import type { MigrationStep } from '@foxschema/sql';

export type { MigrationEvent };

/** What a step whose statements are all comments reports instead of SUCCESS. */
export const NOTHING_RAN =
  'Nothing ran: every statement in this step is a comment. Review the change — it may need doing by hand.';

const stepRef = (step: MigrationStep): MigrationStepRef => ({
  objectName: step.objectName,
  objectType: step.objectType,
  action: step.action,
});

/**
 * Executes a migration plan on the target. Dialect-specific transaction handling
 * lives in the provider's DriverAdapter, so this orchestration stays generic.
 *
 * Default mode runs the whole plan in one transaction — a failure rolls
 * everything back (real rollback on Postgres/DB2/SQL Server/Azure SQL, which
 * support transactional DDL; on MySQL/MariaDB/Oracle each DDL statement
 * auto-commits as it runs, so prior steps stay applied regardless). Any
 * statement that commits implicitly — that DDL, or Db2's ADMIN_CMD REORG —
 * makes the steps before it permanent; a failed run then reports
 * `rolledBack: false` and names them in `committedSteps`, never "unchanged".
 *
 * continueOnError mode gives each step its own transaction instead of one big
 * one: a failed step only costs that step (rolled back on its own), and the
 * migration keeps going. This was tried first with per-step SAVEPOINTs inside a
 * single transaction — that works at the raw SQL level (verified live on
 * Postgres, DB2, and SQL Server via sqlcmd) but the `mssql` npm package's
 * Transaction wrapper unconditionally invalidates itself on the first query
 * error, regardless of the underlying SQL Server session's XACT_ABORT setting —
 * a driver-library limitation, not a protocol one — so it can't be recovered via
 * a savepoint through that driver. Per-step transactions sidestep this entirely
 * and work identically on every dialect with no per-dialect SQL.
 */
export class MigrationModule {
  async execute(
    dialect: string,
    option: ConnectionOptions,
    schema: string,
    steps: MigrationStep[],
    onEvent: (e: MigrationEvent) => void,
    opts?: { continueOnError?: boolean }
  ): Promise<void> {
    const adapter = getAdapter(dialect);
    // Dedicated (non-pooled) connection — it runs a transaction and must not be
    // returned to the shared pool in a mid-transaction state
    const conn = await ConnectionFactory.create(dialect, option, { pooled: false });

    try {
      if (opts?.continueOnError) {
        await this.executeContinueOnError(adapter, conn, dialect, schema, steps, onEvent);
      } else {
        await this.executeAtomic(adapter, conn, dialect, schema, steps, onEvent);
      }
    } finally {
      await ConnectionFactory.close(dialect, conn);
    }
  }

  /**
   * One statement as the driver is sent it — dialect-specific terminator and
   * comment normalization applied — or null when nothing would run.
   */
  private prepareStatement(dialect: string, raw: string): string | null {
    // Normalize terminators for single-statement driver execution:
    //  - drop a trailing SQL*Plus "/" (Oracle script terminator the driver rejects)
    //  - drop ONE trailing ";" — EXCEPT, on Oracle, for PL/SQL blocks / routine
    //    bodies ending in "END;" / "END name;", where the driver *requires* the
    //    semicolon (a bare "END" is ORA-06550). CREATE TABLE etc. end in ")".
    const isOracle = dialect.toLowerCase() === 'oracle';
    let sql = raw.trim().replace(/\n?\/\s*$/, '').trim();
    // Ends with END; or END <name>; — anchored at ;$ with only bounded
    // token/negated-class quantifiers, so it can't backtrack catastrophically.
    // eslint-disable-next-line security/detect-unsafe-regex -- false positive: anchored at ;$; [^"]* is a bounded negated class and the optional name requires a leading \s+
    const isPlSqlBlock = isOracle && /\bEND\b(?:\s+(?:"[^"]*"|\w+))?\s*;$/i.test(sql);
    if (!isPlSqlBlock) {
      sql = sql.replace(/;\s*$/, '');
    }
    sql = sql.trim();
    // Skip only statements that are ENTIRELY comments/blank (e.g. a generator
    // "-- review:" note). A real statement whose definition merely *starts* with
    // a comment line — common for routines/triggers whose stored body begins with
    // "-- ...\nCREATE FUNCTION/TRIGGER ..." — must still run, or it's silently
    // dropped from the migration.
    const hasExecutableSql = sql.split('\n').some((ln) => {
      const t = ln.trim();
      return t.length > 0 && !t.startsWith('--');
    });
    return hasExecutableSql ? sql : null;
  }

  /** The step's statements that would reach the driver, prepared. */
  private executableStatements(dialect: string, step: MigrationStep): string[] {
    return step.statements
      .map((raw) => this.prepareStatement(dialect, raw))
      .filter((sql): sql is string => sql !== null);
  }

  /** Default mode: the whole plan in one transaction, all-or-nothing. */
  private async executeAtomic(
    adapter: DriverAdapter,
    conn: any,
    dialect: string,
    schema: string,
    steps: MigrationStep[],
    onEvent: (e: MigrationEvent) => void
  ): Promise<void> {
    try {
      await adapter.beginTransaction(conn);
      if (schema?.trim()) await adapter.setCurrentSchema(conn, schema.trim());

      onEvent({ type: 'start', total: steps.length });

      // Steps whose work is permanent whatever ROLLBACK does: a statement that
      // commits implicitly (DDL on MySQL/Oracle/CockroachDB, Db2's ADMIN_CMD
      // REORG) commits everything run before it, and itself.
      const committed: MigrationStep[] = [];
      // Steps with work run since the last implicit commit — still undoable.
      let open: MigrationStep[] = [];
      // On MySQL/MariaDB/TiDB/CockroachDB an implicit commit also ends the
      // transaction, and everything after it autocommits.
      let transactionEnded = false;
      const commitOpen = () => {
        for (const s of open) if (!committed.includes(s)) committed.push(s);
        open = [];
      };

      try {
        for (const step of steps) {
          if (step.skipped) {
            onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'SKIPPED', error: step.skipped });
            continue;
          }
          const statements = this.executableStatements(dialect, step);
          if (statements.length === 0) {
            onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'SKIPPED', error: NOTHING_RAN });
            continue;
          }
          onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'RUNNING' });
          try {
            for (const sql of statements) {
              const commits = transactionEnded || statementCommitsImplicitly(dialect, sql);
              // The commit happens as the statement starts (MySQL, Oracle),
              // so the work before it is permanent even if it then fails.
              if (commits) commitOpen();
              await adapter.query(conn, sql, []);
              if (!open.includes(step)) open.push(step);
              if (commits) {
                commitOpen();
                if (implicitCommitEndsTransaction(dialect)) transactionEnded = true;
              }
            }
            onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'SUCCESS' });
          } catch (err) {
            const message = errorMessage(err);
            onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'FAILED', error: message });
            throw err;
          }
        }

        await adapter.commitTransaction(conn);
        onEvent({ type: 'done', success: true, rolledBack: false });
      } catch (err) {
        const message = errorMessage(err);
        let rolledBack = false;
        try {
          await adapter.rollbackTransaction(conn);
          // No-op adapters *and* MySQL/Oracle-family DDL auto-commit: ROLLBACK
          // does not undo earlier steps. Do not claim a clean undo — nor after
          // any statement that committed implicitly, on any engine.
          rolledBack = committed.length === 0 && dialectSupportsTransactionalDdlRollback(dialect);
        } catch (rollbackErr) {
          console.error('Rollback failed:', rollbackErr);
        }
        onEvent({
          type: 'done',
          success: false,
          rolledBack,
          error: message,
          ...(committed.length > 0 ? { committedSteps: committed.map(stepRef) } : {}),
        });
      }
    } catch (err) {
      // beginTransaction/setCurrentSchema itself failed, before any step ran.
      const message = errorMessage(err);
      onEvent({ type: 'done', success: false, rolledBack: false, error: message });
    }
  }

  /**
   * continueOnError mode: each step runs in its own transaction. A failed step
   * rolls back only itself (a fresh transaction per step, so there's nothing
   * shared to poison) and the run continues. The done event reports
   * `success: true` only when no step failed; otherwise `partial: true` — the
   * per-object FAILED and SKIPPED events say what did not apply.
   *
   * "Keep going" must not mean "lose data while the rest fails". Steps run in
   * plan order — the order the generator chose so that each one can run — and
   * a destructive step ({@link isDestructiveStep}: DROP TABLE, a column drop,
   * a view or routine dropped with no replacement) runs only while nothing has
   * failed; otherwise it is reported SKIPPED as held back. A pure removal that
   * nothing later in the plan relates to waits for the end, so a failure
   * anywhere holds it back ({@link continueOnErrorOrder}). A step whose text
   * names an object whose step failed or was not run (a view on the table
   * whose ADD COLUMN failed) is skipped too, rather than created broken.
   */
  private async executeContinueOnError(
    adapter: DriverAdapter,
    conn: any,
    dialect: string,
    schema: string,
    steps: MigrationStep[],
    onEvent: (e: MigrationEvent) => void
  ): Promise<void> {
    try {
      if (schema?.trim()) await adapter.setCurrentSchema(conn, schema.trim());
    } catch (err) {
      const message = errorMessage(err);
      onEvent({ type: 'done', success: false, rolledBack: false, error: message });
      return;
    }

    onEvent({ type: 'start', total: steps.length });

    const { order, destructive } = continueOnErrorOrder(steps);
    // The first step that failed, for the held-back sentence.
    let firstFailure: MigrationStep | null = null;
    let failed = 0;
    // Objects whose step failed or was not run: a later step naming one of
    // them depends on work that did not happen.
    const missing: { step: MigrationStep; name: string; heldBack?: boolean }[] = [];
    const skip = (step: MigrationStep, reason: string) =>
      onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'SKIPPED', error: reason });

    const run = async (step: MigrationStep) => {
      if (step.skipped) {
        skip(step, step.skipped);
        return;
      }
      const statements = this.executableStatements(dialect, step);
      if (statements.length === 0) {
        skip(step, NOTHING_RAN);
        return;
      }
      if (destructive.has(step) && firstFailure) {
        skip(
          step,
          `Held back: ${describeStep(step)} loses data, and ${describeStep(firstFailure)} failed, ` +
            'so it was not run. Fix that failure and run the migration again.',
        );
        missing.push({ step, name: bareName(step.objectName), heldBack: true });
        return;
      }
      const dependency = missing.find((m) => m.step !== step && namesObject(statements, m.name));
      if (dependency) {
        skip(step, dependencySentence(step, dependency));
        missing.push({ step, name: bareName(step.objectName) });
        return;
      }
      onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'RUNNING' });
      try {
        await adapter.beginTransaction(conn);
        for (const sql of statements) await adapter.query(conn, sql, []);
        await adapter.commitTransaction(conn);
        onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'SUCCESS' });
      } catch (err) {
        const message = errorMessage(err);
        onEvent({ type: 'object', objectName: step.objectName, objectType: step.objectType, action: step.action, status: 'FAILED', error: message });
        firstFailure ??= step;
        failed++;
        missing.push({ step, name: bareName(step.objectName) });
        try {
          await adapter.rollbackTransaction(conn);
        } catch (rollbackErr) {
          console.error(`Rollback of failed step ${step.objectName} failed:`, rollbackErr);
        }
      }
    };

    for (const step of order) await run(step);

    // Steps failed: the run applied part of the plan. Not a success (callers
    // record PARTIAL_SUCCESS from `partial`), and not a rollback either.
    onEvent(
      failed > 0
        ? { type: 'done', success: false, rolledBack: false, partial: true }
        : { type: 'done', success: true, rolledBack: false },
    );
  }
}

/** Why `step` was skipped: it names an object whose own step did not apply. */
function dependencySentence(step: MigrationStep, dependency: { step: MigrationStep; name: string; heldBack?: boolean }): string {
  const recreates =
    step.action === 'CREATE' &&
    dependency.step.action === 'DROP' &&
    dependency.step.objectType === step.objectType &&
    bareName(dependency.step.objectName).toLowerCase() === bareName(step.objectName).toLowerCase();
  if (recreates) {
    return (
      `Not run: it recreates ${dependency.name}, and ${describeStep(dependency.step)} ` +
      `${dependency.heldBack ? 'was held back' : 'did not apply'}, so ${dependency.name} is still there.`
    );
  }
  return `Not run: it uses ${dependency.name}, and ${describeStep(dependency.step)} did not apply.`;
}

/** `DROP TABLE orders`, for a sentence. */
function describeStep(step: MigrationStep): string {
  return `${step.action} ${step.objectType} ${step.objectName}`;
}

/** The object's own name, without schema or quotes: `"app"."Orders"` → `Orders`. */
function bareName(objectName: string): string {
  const last = objectName.split('.').at(-1) ?? objectName;
  return last.replace(/^["`[]|["`\]]$/g, '');
}

/** Object types whose DROP loses nothing a later CREATE in the same plan does not put back. */
const DEFINITION_ONLY_TYPES: ReadonlySet<string> = new Set(['VIEW', 'MQT', 'FUNCTION', 'PROCEDURE', 'TRIGGER', 'TYPE']);

/** `ALTER TABLE … DROP [COLUMN] c` / Oracle `DROP (c)` — not DROP CONSTRAINT/INDEX/DEFAULT/… */
const DROPS_A_COLUMN = /\bDROP\s+(?:COLUMN\b|\()/i;

/** SQL with its comments removed, so a review note naming a table is not a use of it. */
function withoutComments(sql: string): string {
  return sql.replace(/\/\*[\s\S]*?\*\//g, ' ').replace(/--[^\n]*/g, ' ');
}

/**
 * True when running `step` throws data away.
 *
 * DROP TABLE and DROP SEQUENCE always do (rows, the counter); so does a ROLE
 * drop (its grants), and any type this list does not know. A view, MQT,
 * routine, trigger or type dropped with a CREATE of the same name in the plan
 * is a drop-and-recreate, not a loss. An ALTER step loses data when one of its
 * statements drops a column.
 */
export function isDestructiveStep(step: MigrationStep, plan: readonly MigrationStep[]): boolean {
  if (step.action === 'ALTER') return step.statements.some((sql) => DROPS_A_COLUMN.test(withoutComments(sql)));
  if (step.action !== 'DROP') return false;
  if (!DEFINITION_ONLY_TYPES.has(step.objectType)) return true;
  const replaced = plan.some(
    (other) =>
      other.action === 'CREATE' &&
      other.objectType === step.objectType &&
      bareName(other.objectName).toLowerCase() === bareName(step.objectName).toLowerCase(),
  );
  return !replaced;
}

/**
 * The continueOnError run order: plan order, except that a pure removal
 * nothing later relates to is deferred to the end — so that a failure anywhere
 * in the run holds it back — and `destructive`, the steps that may run only
 * while nothing has failed.
 *
 * A pure removal is a destructive DROP (with the CREATE that recreates the
 * same object under the same name, which moves with it) or an ALTER whose
 * every statement only drops columns. It stays in place when a later step
 * that is not itself deferred
 *
 * - names its object, or is named by it (a view on the table, an FK to it);
 * - drops something, or reshapes existing structure (MODIFY, ALTER COLUMN …
 *   TYPE, DROP, RENAME; any ALTER of a view or routine): the plan may drop
 *   first exactly so that this can run — a child table whose foreign key
 *   points at a parent column being retyped (MySQL 3780), a view over a
 *   column being retyped (PostgreSQL, CockroachDB). For a table, only later
 *   table steps count.
 *
 * Limits: relations are read from names in the SQL text, not the catalog. A
 * foreign key is only seen through the reshaping rule, so a drop is kept in
 * place (run early, while nothing has failed) whenever a later table step
 * reshapes anything — the safe side for the plan, at the cost of running the
 * drop before later failures are known.
 */
export function continueOnErrorOrder(steps: readonly MigrationStep[]): {
  order: MigrationStep[];
  destructive: Set<MigrationStep>;
} {
  const destructive = new Set(steps.filter((step) => isDestructiveStep(step, steps)));
  const keyOf = (step: MigrationStep) => `${step.objectType}:${bareName(step.objectName).toLowerCase()}`;
  const deferred = new Set<MigrationStep>();
  // From the end, so a later removal that is itself deferred is no obstacle.
  for (let i = steps.length - 1; i >= 0; i--) {
    const step = steps[i]!;
    if (!destructive.has(step) || deferred.has(step) || !isPureRemoval(step)) continue;
    const recreated =
      step.action === 'DROP'
        ? steps.slice(i + 1).filter((other) => other.action === 'CREATE' && keyOf(other) === keyOf(step))
        : [];
    const unit = [step, ...recreated];
    const unitStatements = unit.flatMap((u) => u.statements);
    const name = bareName(step.objectName);
    const tableLike = !DEFINITION_ONLY_TYPES.has(step.objectType);
    const blocked = steps
      .slice(i + 1)
      .filter((other) => !deferred.has(other) && !unit.includes(other))
      .some(
        (other) =>
          namesObject(other.statements, name) ||
          namesObject(unitStatements, bareName(other.objectName)) ||
          ((!tableLike || other.objectType === 'TABLE') && reshapes(other)),
      );
    if (!blocked) for (const u of unit) deferred.add(u);
  }
  return {
    order: [...steps.filter((step) => !deferred.has(step)), ...steps.filter((step) => deferred.has(step))],
    destructive,
  };
}

/** A DROP, or an ALTER that only drops columns: removes, and puts nothing in place. */
function isPureRemoval(step: MigrationStep): boolean {
  if (step.action === 'DROP') return true;
  if (step.action !== 'ALTER') return false;
  const statements = step.statements.map(withoutComments).filter((sql) => sql.trim() !== '');
  return statements.length > 0 && statements.every((sql) => DROPS_A_COLUMN.test(sql) && !ADDS_OR_RESHAPES.test(sql));
}

/** Words in an ALTER TABLE statement that do more than drop a column. */
const ADDS_OR_RESHAPES = /\b(?:ADD|MODIFY|CHANGE|RENAME|ALTER\s+COLUMN|SET|TYPE)\b/i;

/** Words in an ALTER that change existing structure, rather than only add to it. */
const RESHAPING = /\b(?:DROP|MODIFY|CHANGE|RENAME|ALTER\s+COLUMN|TYPE)\b/i;

/**
 * True when `step` drops something or changes structure that already exists —
 * something an earlier drop may have had to make way for. Adding columns,
 * constraints or indexes does not.
 */
function reshapes(step: MigrationStep): boolean {
  if (step.action === 'DROP') return true;
  if (step.action !== 'ALTER') return false;
  if (step.objectType !== 'TABLE') return true;
  return step.statements.some((sql) => RESHAPING.test(withoutComments(sql).replace(/^\s*ALTER\s+TABLE\b/i, '')));
}

/** True when one of `statements` names `name` as a whole identifier (quoted or not). */
function namesObject(statements: readonly string[], name: string): boolean {
  if (!name) return false;
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const pattern = new RegExp(`(?:^|[^\\w$#])["\`[]?${escaped}["\`\\]]?(?![\\w$#])`, 'i');
  return statements.some((sql) => pattern.test(withoutComments(sql)));
}
