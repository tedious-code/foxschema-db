/**
 * Fox Schema (@foxschema/db)
 * Copyright 2024-2026 Huy Phan <huyplb@gmail.com>
 * SPDX-License-Identifier: Apache-2.0
 *
 * Credentials out of text the engine writes to a log.
 *
 * Driver errors are logged where they happen — a connection test, a pool
 * dropping a client — straight to the console, outside any logger that could
 * redact. Some carry the password: a driver quoting its DSN back
 * (`Password=…;`, `PWD=…`), and Node's URL parser, which keeps the whole
 * connection URL on the error as `input` when it cannot parse it, which
 * `console.error(error)` prints in full.
 *
 * The rules match the server's `redactCredentials` for replies: they rewrite
 * the two shapes a secret appears in (URL userinfo and `key=value` pairs) and
 * leave all other text alone, so the message stays useful.
 */

const CENSOR = '***';

/** `scheme://user:secret@host` → `scheme://user:***@host`. The user stays: it says which account failed. */
const URL_USERINFO = /([a-z][a-z0-9+.-]*:\/\/)([^:/?#\s@]+):([^@\s]+)@/gi;

/** `password=secret`, `pwd=secret`, `passwd=secret` — ODBC, JDBC and Db2 DSNs. */
const KEY_VALUE = /\b(password|passwd|pwd)\s*=\s*([^;,&\s"')]+)/gi;

/** `text` with every URL password and `password=` value replaced by `***`. */
export function redactCredentials(text: string): string {
  return text.replace(URL_USERINFO, `$1$2:${CENSOR}@`).replace(KEY_VALUE, `$1=${CENSOR}`);
}

/**
 * One line to log for a thrown value: its name, code and message, redacted.
 * Never the error object itself, whose other properties (a URL error's
 * `input`, a driver's connection string) may hold the password.
 */
export function loggableError(error: unknown): string {
  if (!(error instanceof Error)) return redactCredentials(String(error));
  const code = (error as { code?: unknown }).code;
  const label = typeof code === 'string' || typeof code === 'number' ? `${error.name} [${code}]` : error.name;
  return redactCredentials(`${label}: ${error.message}`);
}
