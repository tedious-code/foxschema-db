import { describe, it, expect, vi, beforeEach } from 'vitest';

// Mock the connection layer so execute() runs without a real database.
const queries: string[] = [];
// Set by a test to make the next query matching this substring throw once.
let failOn: string | null = null;
// Every query containing one of these substrings throws (not just once).
const failAlways: string[] = [];
const fakeAdapter = {
  beginTransaction: vi.fn(async () => {}),
  commitTransaction: vi.fn(async () => {}),
  rollbackTransaction: vi.fn(async () => {}),
  setCurrentSchema: vi.fn(async () => {}),
  query: vi.fn(async (_c: unknown, sql: string) => {
    queries.push(sql);
    if (failAlways.some((f) => sql.includes(f))) throw new Error(`simulated failure: ${sql}`);
    if (failOn && sql.includes(failOn)) {
      failOn = null; // only fail once, so a retried/next statement can succeed
      throw new Error(`simulated failure: ${sql}`);
    }
  }),
};

vi.mock('../providers/adapter-registry', () => ({ getAdapter: () => fakeAdapter }));
vi.mock('../cores/connection-factory', () => ({
  ConnectionFactory: { create: async () => ({}), close: async () => {} },
}));

import { MigrationModule } from './migration.module.js';
import type { MigrationStep } from '@foxschema/sql';

describe('MigrationModule.execute', () => {
  beforeEach(() => { queries.length = 0; failOn = null; failAlways.length = 0; vi.clearAllMocks(); });

  it('runs a statement whose body starts with comment lines (routine/trigger definitions)', async () => {
    const step: MigrationStep = {
      objectName: 'FN_TIER_PRIORITY', objectType: 'FUNCTION', action: 'CREATE',
      statements: ['-- added function\n-- second comment\nCREATE FUNCTION FN_TIER_PRIORITY() RETURNS INT AS BEGIN RETURN 1; END;'],
    };
    await new MigrationModule().execute('sqlserver', {}, 'demo_b', [step], () => {});
    // The comment-prefixed statement must actually be executed, not skipped.
    expect(queries.some((q) => /CREATE FUNCTION FN_TIER_PRIORITY/.test(q))).toBe(true);
  });

  it('skips a statement that is entirely comments (a generator review note)', async () => {
    const step: MigrationStep = {
      objectName: 'X', objectType: 'TABLE', action: 'ALTER',
      statements: ['-- review: cannot express this change', 'ALTER TABLE demo_b.x ADD y int;'],
    };
    await new MigrationModule().execute('sqlserver', {}, 'demo_b', [step], () => {});
    expect(queries.some((q) => /^--/.test(q))).toBe(false);
    expect(queries.some((q) => /ALTER TABLE demo_b\.x ADD y int/.test(q))).toBe(true);
  });

  it('without continueOnError, a failing step aborts and rolls back — later steps never run', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
      { objectName: 'GOOD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE good (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('sqlserver', {}, 'demo_b', steps, (e) => events.push(e));
    expect(queries.some((q) => /CREATE TABLE good/.test(q))).toBe(false);
    expect(fakeAdapter.rollbackTransaction).toHaveBeenCalledTimes(1);
    expect(fakeAdapter.commitTransaction).not.toHaveBeenCalled();
    expect(events.find((e) => e.type === 'done')).toMatchObject({ success: false, rolledBack: true });
  });

  it('continueOnError gives each step its own transaction, so a failure only rolls back that step', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
      { objectName: 'GOOD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE good (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('sqlserver', {}, 'demo_b', steps, (e) => events.push(e), { continueOnError: true });
    // The second step still runs and succeeds despite the first one failing.
    expect(queries.some((q) => /CREATE TABLE good/.test(q))).toBe(true);
    // One begin/commit pair for GOOD, one begin/rollback pair for BAD.
    expect(fakeAdapter.beginTransaction).toHaveBeenCalledTimes(2);
    expect(fakeAdapter.commitTransaction).toHaveBeenCalledTimes(1);
    expect(fakeAdapter.rollbackTransaction).toHaveBeenCalledTimes(1);
    // A step failed: the run applied part of the plan (O1, 2026-12-13).
    expect(events.find((e) => e.type === 'done')).toMatchObject({ success: false, rolledBack: false, partial: true });
    const objectEvents = events.filter((e) => e.type === 'object');
    expect(objectEvents.some((e) => e.objectName === 'BAD' && e.status === 'FAILED')).toBe(true);
    expect(objectEvents.some((e) => e.objectName === 'GOOD' && e.status === 'SUCCESS')).toBe(true);
  });

  it('continueOnError works the same way regardless of dialect (no dialect-specific SQL needed)', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
      { objectName: 'GOOD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE good (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('mysql', {}, 'demo_b', steps, (e) => events.push(e), { continueOnError: true });
    expect(queries.some((q) => /SAVEPOINT|SAVE TRANSACTION/.test(q))).toBe(false);
    expect(queries.some((q) => /CREATE TABLE good/.test(q))).toBe(true);
    expect(fakeAdapter.commitTransaction).toHaveBeenCalledTimes(1);
    expect(fakeAdapter.rollbackTransaction).toHaveBeenCalledTimes(1);
    expect(events.find((e) => e.type === 'done')).toMatchObject({ success: false, rolledBack: false, partial: true });
  });

  it('does not claim rollback for Redis even when rollbackTransaction resolves', async () => {
    // Redis adapters no-op begin/rollback; a resolved rollback must not mean undo.
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('redis', {}, '0', steps, (e) => events.push(e));
    expect(fakeAdapter.rollbackTransaction).toHaveBeenCalledTimes(1);
    expect(events.find((e) => e.type === 'done')).toMatchObject({ success: false, rolledBack: false });
  });

  it.each(['mysql', 'mariadb', 'tidb', 'oracle'])(
    'does not claim DDL rollback for %s (DDL auto-commits)',
    async (dialect) => {
      // Prior steps may already be committed; rolledBack:true would tell the UI
      // "target is unchanged" while CREATE/ALTER from earlier steps remain.
      failOn = 'CREATE TABLE bad';
      const steps: MigrationStep[] = [
        {
          objectName: 'OK',
          objectType: 'TABLE',
          action: 'CREATE',
          statements: ['CREATE TABLE ok (id int);'],
        },
        {
          objectName: 'BAD',
          objectType: 'TABLE',
          action: 'CREATE',
          statements: ['CREATE TABLE bad (id int);'],
        },
      ];
      const events: any[] = [];
      await new MigrationModule().execute(dialect, {}, 'demo_b', steps, (e) => events.push(e));
      expect(queries.some((q) => /CREATE TABLE ok/.test(q))).toBe(true);
      expect(fakeAdapter.rollbackTransaction).toHaveBeenCalledTimes(1);
      expect(events.find((e) => e.type === 'done')).toMatchObject({
        success: false,
        rolledBack: false,
      });
    }
  );

  // P0-6 (2026-12-07): a Db2 plan failed on a later statement and the UI said
  // "All changes were rolled back — the target is unchanged", while the DROP,
  // CREATE and ALTER before it were in SYSCAT. The plan's
  // CALL SYSPROC.ADMIN_CMD('REORG TABLE …') commits the unit of work.
  it('does not claim a rollback after a statement that commits implicitly (Db2 ADMIN_CMD REORG)', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'GONE', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE S.GONE'] },
      {
        objectName: 'ORDERS', objectType: 'TABLE', action: 'ALTER',
        statements: ['ALTER TABLE S.ORDERS DROP COLUMN NOTE', "CALL SYSPROC.ADMIN_CMD('REORG TABLE S.ORDERS')"],
      },
      { objectName: 'AFTER', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE S.AFTER (id int)'] },
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('db2', {}, 'S', steps, (e) => events.push(e));
    const done = events.find((e) => e.type === 'done');
    expect(done).toMatchObject({ success: false, rolledBack: false });
    // The REORG committed GONE and ORDERS; AFTER ran later and was rolled back.
    expect(done.committedSteps).toEqual([
      { objectName: 'GONE', objectType: 'TABLE', action: 'DROP' },
      { objectName: 'ORDERS', objectType: 'TABLE', action: 'ALTER' },
    ]);
  });

  it('still claims the rollback on Db2 when nothing committed implicitly', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'OK', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE ok (id int)'] },
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('db2', {}, 'S', steps, (e) => events.push(e));
    const done = events.find((e) => e.type === 'done');
    expect(done).toMatchObject({ success: false, rolledBack: true });
    expect(done.committedSteps).toBeUndefined();
  });

  it('names the steps whose DDL committed on an engine where DDL auto-commits', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'A', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE a (id int)'] },
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('mysql', {}, 'demo_b', steps, (e) => events.push(e));
    const done = events.find((e) => e.type === 'done');
    expect(done).toMatchObject({ success: false, rolledBack: false });
    expect(done.committedSteps).toEqual([{ objectName: 'A', objectType: 'TABLE', action: 'CREATE' }]);
  });

  it('counts DML after an implicit commit on MySQL — autocommit resumes once the transaction ends', async () => {
    failOn = 'CREATE TABLE bad';
    const steps: MigrationStep[] = [
      { objectName: 'A', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE a ADD c int'] },
      { objectName: 'A_DATA', objectType: 'TABLE', action: 'ALTER', statements: ['UPDATE a SET c = 1'] },
      { objectName: 'BAD', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE bad (id int);'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('mysql', {}, 'demo_b', steps, (e) => events.push(e));
    const done = events.find((e) => e.type === 'done');
    expect(done.committedSteps.map((s: any) => s.objectName)).toEqual(['A', 'A_DATA']);
  });

  it('keeps DML after an implicit commit undoable on Oracle — a new transaction starts', async () => {
    failOn = 'INSERT INTO bad';
    const steps: MigrationStep[] = [
      { objectName: 'A', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE a ADD c int'] },
      { objectName: 'A_DATA', objectType: 'TABLE', action: 'ALTER', statements: ['UPDATE a SET c = 1'] },
      { objectName: 'BAD', objectType: 'TABLE', action: 'ALTER', statements: ['INSERT INTO bad VALUES (1)'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('oracle', {}, 'DEMO', steps, (e) => events.push(e));
    const done = events.find((e) => e.type === 'done');
    expect(done.committedSteps.map((s: any) => s.objectName)).toEqual(['A']);
  });

  it('reports a step whose statements are all comments as nothing-ran, not success', async () => {
    const steps: MigrationStep[] = [
      {
        objectName: 'X', objectType: 'TABLE', action: 'ALTER',
        statements: ['-- review: cannot express this change', '-- another note'],
      },
    ];
    for (const continueOnError of [false, true]) {
      const events: any[] = [];
      await new MigrationModule().execute('postgres', {}, 'public', steps, (e) => events.push(e), { continueOnError });
      const last = events.filter((e) => e.type === 'object' && e.objectName === 'X').at(-1);
      expect(last.status, `continueOnError=${continueOnError}`).toBe('SKIPPED');
      expect(last.error).toMatch(/Nothing ran/);
    }
  });
});

// P0-11 (2026-12-07): with "Skip failures" on, a SQLite walk ran
// `DROP TABLE legacy_audit_log` (a table with rows) first, then every ADD
// COLUMN failed, and the views on those columns were created anyway — which
// then broke snapshot, compare and browse with "no such column". DuckDB: only
// the DROPs and CREATEs applied, every ALTER failed.
describe('MigrationModule.execute — continueOnError holds back destructive and dependent steps', () => {
  beforeEach(() => { queries.length = 0; failOn = null; failAlways.length = 0; vi.clearAllMocks(); });

  const walkPlan = (): MigrationStep[] => [
    { objectName: 'legacy_audit_log', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE "legacy_audit_log"'] },
    { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
    { objectName: 'v_customer_tier', objectType: 'VIEW', action: 'CREATE', statements: ['CREATE VIEW "v_customer_tier" AS SELECT id, tier FROM "customers"'] },
    { objectName: 'audit_events', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "audit_events" (id INTEGER)'] },
  ];

  const statusOf = (events: any[], name: string) =>
    events.filter((e) => e.type === 'object' && e.objectName === name).at(-1);

  it('does not run a DROP TABLE once an ALTER has failed, and says why', async () => {
    failAlways.push('ADD COLUMN "tier"');
    const events: any[] = [];
    await new MigrationModule().execute('sqlite', {}, 'main', walkPlan(), (e) => events.push(e), { continueOnError: true });

    expect(queries.some((q) => /DROP TABLE "legacy_audit_log"/.test(q))).toBe(false);
    expect(statusOf(events, 'legacy_audit_log')).toMatchObject({ status: 'SKIPPED' });
    expect(statusOf(events, 'legacy_audit_log').error).toMatch(/[Hh]eld back.*customers/);
    expect(statusOf(events, 'customers')).toMatchObject({ status: 'FAILED' });
    // Independent work still runs.
    expect(statusOf(events, 'audit_events')).toMatchObject({ status: 'SUCCESS' });
  });

  it('skips a view that reads the table whose ALTER failed instead of creating it broken', async () => {
    failAlways.push('ADD COLUMN "tier"');
    const events: any[] = [];
    await new MigrationModule().execute('sqlite', {}, 'main', walkPlan(), (e) => events.push(e), { continueOnError: true });

    expect(queries.some((q) => /CREATE VIEW "v_customer_tier"/.test(q))).toBe(false);
    expect(statusOf(events, 'v_customer_tier')).toMatchObject({ status: 'SKIPPED' });
    expect(statusOf(events, 'v_customer_tier').error).toMatch(/customers/);
  });

  it('runs destructive steps last, after everything else succeeded', async () => {
    const events: any[] = [];
    await new MigrationModule().execute('sqlite', {}, 'main', walkPlan(), (e) => events.push(e), { continueOnError: true });

    expect(queries.at(-1)).toMatch(/DROP TABLE "legacy_audit_log"/);
    expect(statusOf(events, 'legacy_audit_log')).toMatchObject({ status: 'SUCCESS' });
    for (const name of ['customers', 'v_customer_tier', 'audit_events']) {
      expect(statusOf(events, name)).toMatchObject({ status: 'SUCCESS' });
    }
  });

  it('holds back an ALTER that drops a column, but runs the ADDs of other steps', async () => {
    failAlways.push('CREATE TABLE "audit_events"');
    const steps: MigrationStep[] = [
      { objectName: 'orders', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "orders" DROP COLUMN "legacy_ref"'] },
      { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
      { objectName: 'audit_events', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "audit_events" (id INTEGER)'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('duckdb', {}, 'main', steps, (e) => events.push(e), { continueOnError: true });

    expect(queries.some((q) => /DROP COLUMN "legacy_ref"/.test(q))).toBe(false);
    expect(statusOf(events, 'orders')).toMatchObject({ status: 'SKIPPED' });
    expect(statusOf(events, 'customers')).toMatchObject({ status: 'SUCCESS' });
  });

  it('keeps a view drop that the plan replaces in place (drop and recreate)', async () => {
    const steps: MigrationStep[] = [
      { objectName: 'v_orders', objectType: 'VIEW', action: 'DROP', statements: ['DROP VIEW "v_orders"'] },
      { objectName: 'orders', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "orders" ADD COLUMN "note" TEXT'] },
      { objectName: 'v_orders', objectType: 'VIEW', action: 'CREATE', statements: ['CREATE VIEW "v_orders" AS SELECT id, note FROM "orders"'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('sqlite', {}, 'main', steps, (e) => events.push(e), { continueOnError: true });

    expect(queries).toEqual([
      'DROP VIEW "v_orders"',
      'ALTER TABLE "orders" ADD COLUMN "note" TEXT',
      'CREATE VIEW "v_orders" AS SELECT id, note FROM "orders"',
    ]);
  });

  it('moves a table recreated under the same name together with its DROP', async () => {
    const steps: MigrationStep[] = [
      { objectName: 'events', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE "events"'] },
      { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
      { objectName: 'events', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "events" (id INTEGER)'] },
    ];
    const events: any[] = [];
    await new MigrationModule().execute('clickhouse', {}, 'default', steps, (e) => events.push(e), { continueOnError: true });

    expect(queries).toEqual([
      'ALTER TABLE "customers" ADD COLUMN "tier" TEXT',
      'DROP TABLE "events"',
      'CREATE TABLE "events" (id INTEGER)',
    ]);
  });

  it('leaves the default all-or-nothing mode in plan order', async () => {
    const events: any[] = [];
    await new MigrationModule().execute('sqlite', {}, 'main', walkPlan(), (e) => events.push(e));
    expect(queries[0]).toMatch(/DROP TABLE "legacy_audit_log"/);
  });
});

// Review 2026-12-13 (B3): moving every destructive step to the end of a
// continueOnError run broke plans that worked in plan order. Plan order is
// kept; a destructive step runs only while nothing has failed, and only a pure
// removal nothing later in the plan relates to is deferred to the end.
describe('MigrationModule.execute — continueOnError keeps plans that work in plan order', () => {
  beforeEach(() => { queries.length = 0; failOn = null; failAlways.length = 0; vi.clearAllMocks(); });

  const statusOf = (events: any[], name: string) =>
    events.filter((e) => e.type === 'object' && e.objectName === name).at(-1);
  const run = async (dialect: string, steps: MigrationStep[]) => {
    const events: any[] = [];
    await new MigrationModule().execute(dialect, {}, 'demo', steps, (e) => events.push(e), { continueOnError: true });
    return events;
  };
  const indexOf = (pattern: RegExp) => queries.findIndex((q) => pattern.test(q));

  it('(a) an ALTER that drops one column and adds another runs before the view that reads the added column', async () => {
    const events = await run('postgres', [
      {
        objectName: 'customers', objectType: 'TABLE', action: 'ALTER',
        statements: ['ALTER TABLE "customers" DROP COLUMN "old_note"', 'ALTER TABLE "customers" ADD COLUMN "tier" TEXT'],
      },
      { objectName: 'v_tier', objectType: 'VIEW', action: 'CREATE', statements: ['CREATE VIEW "v_tier" AS SELECT id, tier FROM "customers"'] },
    ]);
    expect(indexOf(/ADD COLUMN "tier"/)).toBeLessThan(indexOf(/CREATE VIEW "v_tier"/));
    expect(statusOf(events, 'v_tier')).toMatchObject({ status: 'SUCCESS' });
  });

  it('(a) once something failed, that ALTER is held back as a whole and the view on it is skipped, not created broken', async () => {
    failAlways.push('CREATE TABLE "first"');
    const events = await run('postgres', [
      { objectName: 'first', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "first" (id INT)'] },
      {
        objectName: 'customers', objectType: 'TABLE', action: 'ALTER',
        statements: ['ALTER TABLE "customers" DROP COLUMN "old_note"', 'ALTER TABLE "customers" ADD COLUMN "tier" TEXT'],
      },
      { objectName: 'v_tier', objectType: 'VIEW', action: 'CREATE', statements: ['CREATE VIEW "v_tier" AS SELECT id, tier FROM "customers"'] },
    ]);
    expect(indexOf(/DROP COLUMN "old_note"/)).toBe(-1);
    expect(statusOf(events, 'customers')).toMatchObject({ status: 'SKIPPED' });
    expect(statusOf(events, 'customers').error).toMatch(/[Hh]eld back.*first/);
    expect(statusOf(events, 'v_tier')).toMatchObject({ status: 'SKIPPED' });
    expect(indexOf(/CREATE VIEW/)).toBe(-1);
  });

  it('(b) MySQL: DROP TABLE of a child whose FK points at a parent the plan alters still runs before that ALTER', async () => {
    const events = await run('mysql', [
      { objectName: 'old_child', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE `old_child`'] },
      { objectName: 'parent', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE `parent` MODIFY `id` BIGINT NOT NULL'] },
      { objectName: 'audit', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE `audit` (id INT)'] },
    ]);
    expect(indexOf(/DROP TABLE `old_child`/)).toBeLessThan(indexOf(/ALTER TABLE `parent`/));
    expect(statusOf(events, 'old_child')).toMatchObject({ status: 'SUCCESS' });
  });

  it('(b) CockroachDB: a removed view over a column the plan retypes is dropped before the ALTER', async () => {
    await run('cockroachdb', [
      { objectName: 'v_order_summary', objectType: 'VIEW', action: 'DROP', statements: ['DROP VIEW "v_order_summary"'] },
      { objectName: 'orders', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "orders" ALTER COLUMN "total" TYPE DECIMAL(12,2)'] },
    ]);
    expect(queries).toEqual(['DROP VIEW "v_order_summary"', 'ALTER TABLE "orders" ALTER COLUMN "total" TYPE DECIMAL(12,2)']);
  });

  it('P0-11 DuckDB shape: DROPs of removed tables wait; failed ALTERs hold them back; views on missing columns are skipped', async () => {
    failAlways.push('ADD COLUMN "tier"', 'ADD COLUMN "note"');
    const events = await run('duckdb', [
      { objectName: 'v_old', objectType: 'VIEW', action: 'DROP', statements: ['DROP VIEW "v_old"'] },
      { objectName: 'legacy_audit_log', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE "legacy_audit_log"'] },
      { objectName: 'categories', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "categories" (id INTEGER)'] },
      { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
      { objectName: 'orders', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "orders" ADD COLUMN "note" TEXT'] },
      { objectName: 'v_customer_orders', objectType: 'VIEW', action: 'CREATE', statements: ['CREATE VIEW "v_customer_orders" AS SELECT c.tier, o.note FROM "customers" c JOIN "orders" o ON o.cid = c.id'] },
    ]);
    expect(indexOf(/DROP TABLE "legacy_audit_log"/)).toBe(-1);
    expect(statusOf(events, 'legacy_audit_log').error).toMatch(/[Hh]eld back/);
    expect(statusOf(events, 'categories')).toMatchObject({ status: 'SUCCESS' });
    expect(statusOf(events, 'v_customer_orders')).toMatchObject({ status: 'SKIPPED' });
  });

  it('a table recreated under the same name is skipped with its held-back DROP, and says so — it does not "lose data"', async () => {
    failAlways.push('ADD COLUMN "tier"');
    const events = await run('clickhouse', [
      { objectName: 'events', objectType: 'TABLE', action: 'DROP', statements: ['DROP TABLE "events"'] },
      { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
      { objectName: 'events', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "events" (id INTEGER)'] },
    ]);
    const created = events.filter((e) => e.type === 'object' && e.objectName === 'events' && e.action === 'CREATE').at(-1);
    expect(created).toMatchObject({ status: 'SKIPPED' });
    expect(created.error).not.toMatch(/loses data/);
    expect(created.error).toMatch(/DROP TABLE events/);
    expect(queries.some((q) => /"events"/.test(q))).toBe(false);
  });

  it('O1: a run with FAILED steps does not report done success — it is partial', async () => {
    failAlways.push('ADD COLUMN "tier"');
    const events = await run('sqlite', [
      { objectName: 'customers', objectType: 'TABLE', action: 'ALTER', statements: ['ALTER TABLE "customers" ADD COLUMN "tier" TEXT'] },
      { objectName: 'audit', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "audit" (id INTEGER)'] },
    ]);
    expect(events.find((e) => e.type === 'done')).toMatchObject({ success: false, rolledBack: false, partial: true });
  });

  it('O1: a clean continueOnError run still reports success', async () => {
    const events = await run('sqlite', [
      { objectName: 'audit', objectType: 'TABLE', action: 'CREATE', statements: ['CREATE TABLE "audit" (id INTEGER)'] },
    ]);
    const done = events.find((e) => e.type === 'done');
    expect(done).toMatchObject({ success: true, rolledBack: false });
    expect(done.partial).toBeUndefined();
  });
});
