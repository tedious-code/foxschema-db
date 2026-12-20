/**
 * How many rows the last statement on a connection changed, as its driver said.
 *
 * A write returns no result set, so its row array is empty; the count lives on
 * the driver's result object (pg `rowCount`, mysql2 `affectedRows`, mssql
 * `rowsAffected`, oracledb `rowsAffected`, better-sqlite3 `changes`). An
 * adapter records it here on every statement — and clears it when the driver
 * gave none, so a SELECT never reports the UPDATE before it — and
 * `ConnectionFactory.affectedRows` reads it back. Keyed weakly by the
 * connection (or handle) the statement ran on, so nothing outlives it.
 */
export class AffectedRowsLog {
  private readonly counts = new WeakMap<object, number>();

  record(connection: unknown, count: unknown): void {
    if (!connection || typeof connection !== 'object') return;
    if (typeof count === 'number' && Number.isFinite(count) && count >= 0) this.counts.set(connection, count);
    else this.counts.delete(connection);
  }

  read(connection: unknown): number | undefined {
    if (!connection || typeof connection !== 'object') return undefined;
    return this.counts.get(connection);
  }
}
