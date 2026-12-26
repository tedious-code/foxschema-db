/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * MySQL 8 sign-in without TLS.
 *
 * MySQL 8's default `caching_sha2_password` needs, on the first sign-in after a
 * server start, either TLS or the server's RSA key to encrypt the password
 * with. Fetching that key in clear text lets anyone on the network path swap in
 * their own and read the password, so mysql2 (since 3.27) refuses unless
 * `allowPublicKeyRetrieval` is set. Traffic to this machine crosses no network,
 * so Fox allows it there and nowhere else.
 */
import { BlockList, isIP } from 'node:net';

const LOOPBACK = new BlockList();
LOOPBACK.addSubnet('127.0.0.0', 8, 'ipv4');
LOOPBACK.addAddress('::1', 'ipv6');

function isLoopback(host: string): boolean {
  if (host.toLowerCase() === 'localhost') return true;
  const family = isIP(host);
  return family !== 0 && LOOPBACK.check(host, family === 6 ? 'ipv6' : 'ipv4');
}

/** Where a mysql2 config points: `host` wins over `uri`, as it does in mysql2. */
export interface MysqlTarget {
  uri?: unknown;
  host?: unknown;
}

/**
 * The mysql2 option that lets a loopback target sign in without TLS; empty for
 * every other host. A URL that sets `allowPublicKeyRetrieval` itself is left
 * alone. Spread it before the caller's own options, so theirs win.
 */
export function mysqlKeyRetrieval(target: MysqlTarget): { allowPublicKeyRetrieval?: true } {
  let host = typeof target.host === 'string' ? target.host : '';
  if (typeof target.uri === 'string' && target.uri) {
    try {
      const url = new URL(target.uri);
      if (url.searchParams.has('allowPublicKeyRetrieval')) return {};
      host ||= decodeURIComponent(url.hostname).replace(/^\[(.*)\]$/, '$1');
    } catch {
      return {}; // not a URL: mysql2 reports that itself
    }
  }
  // mysql2 connects to localhost when no host is given.
  return isLoopback(host || 'localhost') ? { allowPublicKeyRetrieval: true } : {};
}

/**
 * mysql2's refusal in Fox's words: its own text names driver options a Fox user
 * cannot set. Any other error comes back as it is. `fix` says where TLS is turned
 * on, for a caller that is not a saved connection.
 */
export function mysqlConnectError(
  error: unknown,
  fix = 'Turn on TLS (SSL) for this connection and try again.'
): unknown {
  const code = (error as { code?: unknown } | null | undefined)?.code;
  if (code !== 'PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED') return error;
  return Object.assign(
    new Error(`This MySQL server needs an encrypted connection to check the password. ${fix}`, { cause: error }),
    { code }
  );
}
