/**
 * Fox Schema (foxschema)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Whether ROLLBACK can undo work that already ran on a connection.
 *
 * Two questions, not one, and the answers differ for five engines:
 *
 * - **DML** — data-migrate INSERT/UPDATE/DELETE.
 * - **DDL** — schema Sync's MigrationModule: CREATE/ALTER/DROP.
 *
 * MySQL, MariaDB, TiDB, Oracle and CockroachDB roll back DML perfectly well
 * and cannot roll back DDL at all. Answering one question with the other is a
 * real bug in both directions: claim DDL rollback and the UI says "the target
 * is unchanged" over a half-migrated schema; deny DML rollback and it tells
 * someone their row changes are unconfirmed when the engine already undid them.
 *
 * ## Where each answer lives
 *
 * DML is the provider settings' `transactions` flag in `@foxschema/sql`, read
 * through `dialectHasTransactions`. That is where the browser reads it too —
 * the editor's One transaction and Data migrate's Transaction cannot import
 * this package — so it is declared there once rather than here a second time.
 *
 * DDL is declared in `@foxschema/sql` as `DDL_AUTOCOMMIT_DIALECTS`, the engines
 * whose DDL commits as it runs, and is only ever asked once DML has said yes. That is the invariant the old
 * one-row-per-dialect table had to be tested for: an adapter whose rollback
 * does nothing cannot undo DDL either. Here it cannot be written down wrong.
 *
 * It was two switch statements before that, one per question, both ending
 * `default: return true`. They were easy to confuse and duly were: the edit
 * adding CockroachDB matched the first switch, so the case landed under DML —
 * wrong — and DDL was left with the explanatory comment and no case, returning
 * false only by short-circuiting through that mistake.
 */
import { DDL_AUTOCOMMIT_DIALECTS, dialectHasTransactions } from '@foxschema/sql';

/**
 * Which statements commit implicitly, and the engines whose DDL does, live in
 * `@foxschema/sql` (modules/sql-text/implicit-commit.ts) so the browser's SQL
 * editor reads the same rule. Re-exported here for the callers that already
 * import them from this package.
 */
export {
  implicitCommitReason,
  implicitCommitEndsTransaction,
  statementCommitsImplicitly,
} from '@foxschema/sql';

/** What a dialect can undo. */
export interface RollbackSupport {
  /** ROLLBACK undoes INSERT/UPDATE/DELETE. */
  dml: boolean;
  /** ROLLBACK undoes CREATE/ALTER/DROP run earlier in the same transaction. */
  ddl: boolean;
}

/** What this dialect can undo. An engine nobody has described can undo both. */
export function rollbackSupport(dialect: string): RollbackSupport {
  const key = dialect.trim().toLowerCase();
  // No-op begin/rollback: the adapter resolves without doing anything, so a
  // caller must not report a rollback it never got. Neither kind is undone.
  const dml = dialectHasTransactions(key);
  return { dml, ddl: dml && !DDL_AUTOCOMMIT_DIALECTS.has(key) };
}

/** True when adapter.rollback can undo ordinary DML on this dialect. */
export function dialectSupportsTransactionalRollback(dialect: string): boolean {
  return rollbackSupport(dialect).dml;
}

/**
 * True when a failed multi-step schema migration can undo DDL already run in
 * the same transaction. Never true where DML rollback is not.
 */
export function dialectSupportsTransactionalDdlRollback(dialect: string): boolean {
  return rollbackSupport(dialect).ddl;
}

/** Exported for the table's own test; not part of the runtime contract. */
export const DDL_AUTOCOMMITS_TABLE: ReadonlySet<string> = DDL_AUTOCOMMIT_DIALECTS;
