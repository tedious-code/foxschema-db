/**
 * What the engine writes to the console when a connection fails.
 *
 * Driver errors are logged where they happen (a connection test, a pool
 * dropping a client), straight to stderr, outside any logger that redacts.
 * Some carry the password: a driver quoting its DSN back (`Password=…;`), and
 * Node's URL parser, which keeps the whole connection URL on the error as
 * `input` when it cannot parse it — and `console.error(error)` prints it.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { EventEmitter } from 'node:events';
import { inspect } from 'node:util';
import { ConnectionFactory } from './connection-factory.js';
import { guardClientErrors, guardPoolErrors } from './pool-error-guard.js';
import { loggableError, redactCredentials } from './credential-redaction.js';
import { PostgresProvider } from '../providers/postgres/postgres.provider.js';
import { MysqlProvider } from '../providers/mysql/mysql.provider.js';

/** A URL parse error, as a driver building its connection string throws it. */
function urlError(): unknown {
  try {
    new URL('postgres://admin:UrlSecret99@db host:5432/prod');
  } catch (error) {
    return error;
  }
  throw new Error('expected the URL to be refused');
}

/** Everything `console.error` was given, as it would print. */
function printed(spy: { mock: { calls: unknown[][] } }): string {
  return spy.mock.calls.map((args: unknown[]) => args.map((a: unknown) => (typeof a === 'string' ? a : inspect(a))).join(' ')).join('\n');
}

afterEach(() => vi.restoreAllMocks());

describe('redactCredentials', () => {
  it('blanks URL passwords and password= pairs, keeping the rest readable', () => {
    expect(redactCredentials('connect to mysql://app:S3cret@10.0.0.5:3306/shop failed')).toBe(
      'connect to mysql://app:***@10.0.0.5:3306/shop failed'
    );
    expect(redactCredentials('Server=db;User Id=sa;Password=Hunter2;Encrypt=True;')).toBe(
      'Server=db;User Id=sa;Password=***;Encrypt=True;'
    );
    expect(redactCredentials('PWD=abc;UID=db2inst1')).toBe('PWD=***;UID=db2inst1');
    expect(redactCredentials('relation "orders" does not exist')).toBe('relation "orders" does not exist');
  });

  it('loggableError keeps the message and code of an error, never its connection URL', () => {
    const line = loggableError(urlError());
    expect(line).toContain('Invalid URL');
    expect(line).toContain('ERR_INVALID_URL');
    expect(line).not.toContain('UrlSecret99');
    expect(loggableError('Password=Hunter2;')).toBe('Password=***;');
  });
});

describe('connection failures written to the console', () => {
  it.each([
    ['postgres', () => new PostgresProvider()],
    ['mysql', () => new MysqlProvider()],
  ])('%s testConnection logs no password', async (_name, make) => {
    const spy = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    vi.spyOn(ConnectionFactory, 'executeQuery').mockRejectedValueOnce(urlError()).mockRejectedValueOnce(
      new Error('Access denied: Server=db;Password=Hunter2Secret;')
    );
    const provider = make();
    await expect(provider.testConnection({} as never)).rejects.toThrow();
    await expect(provider.testConnection({} as never)).rejects.toThrow();
    const out = printed(spy);
    expect(out).toContain('Invalid URL');
    expect(out).not.toContain('UrlSecret99');
    expect(out).not.toContain('Hunter2Secret');
  });

  it('a pool or client dropping logs no password', () => {
    const spy = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const pool = guardPoolErrors(new EventEmitter(), 'postgres');
    const client = guardClientErrors(new EventEmitter(), 'mysql');
    pool.emit('error', new Error('reconnect to postgres://admin:PoolSecret1@db/prod failed'));
    client.emit('error', new Error('lost mysql://app:ClientSecret2@db/shop'));
    const out = printed(spy);
    expect(out).toContain('admin:***@db');
    expect(out).not.toContain('PoolSecret1');
    expect(out).not.toContain('ClientSecret2');
  });
});
