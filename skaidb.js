'use strict';
// skaidb — Node.js driver. API modeled on node-postgres (`pg`).
// Pure standard library: `net` + `crypto`. No dependencies.
//
//   const { Client } = require('@skaidb/client');
//   const client = new Client({ host: 'localhost', port: 7000,
//                               user: 'skaidb', password: 'secret' });
//   await client.connect();
//   const res = await client.query('SELECT id, name FROM users WHERE id = $1', [1]);
//   console.log(res.rows);          // [ { id: 1, name: 'Ada' } ]
//   await client.end();

const net = require('net');
const tls = require('tls');
const fs = require('fs');
const crypto = require('crypto');
const { EventEmitter } = require('events');

const CONSISTENCY = { ONE: 0, QUORUM: 1, ALL: 2 };

// Prepared statements kept per connection, by SQL text. Below the 256 a
// server keeps per connection, so a statement that does not fit can still be
// prepared, run and closed.
const PREPARED_CACHE_MAX = 240;

// How the server refuses a prepare when the connection's statement table is
// full: "too many prepared statements (max 256); close some first".
const STATEMENT_TABLE_FULL = 'too many prepared statements';

// What every statement of a transaction is told once the connection that
// transaction was on is gone: nothing more of it is sent.
const LOST_IN_TRANSACTION = 'connection lost during a transaction';

// What a stream throws when it is resumed after transaction() closed the
// connection under it (its body left the stream open).
const STREAM_DROPPED = 'stream abandoned: the transaction that opened it ended while it was open, '
  + 'and its connection was closed';

// How long a connection may have been silent and still be written to without
// a look (see _look): long enough that statements sent back to back never
// wait for it, short enough that a connection the application comes back to
// after doing anything else is looked at.
const IDLE_LOOK_MS = 1;

// How much of an abandoned stream is worth reading out before dropping the
// connection instead. The server sends ~256 KB row chunks, so this is a few
// dozen of them: past that, transferring the remainder of a large scan costs
// more than the reconnect (TCP + TLS + SCRAM) that replaces the connection.
const DRAIN_BUDGET_BYTES = 8 * 1024 * 1024;

class SkaidbError extends Error {
  // Classifies a server reply. A code alone never authorizes replaying a write.
  get serverCode() {
    let msg = this.message;
    if (msg.startsWith('batch row ') && msg.endsWith(' rows applied before it)')) {
      if (!msg.endsWith(' (0 rows applied before it)')) return 'partial_write';
      msg = msg.slice(msg.indexOf(': ') + 2);
    }
    if (msg.includes('; rows of this statement that were written before that and stay: ') ||
        msg.includes('statement had already written part of its rows')) return 'partial_write';
    if (msg.startsWith('cluster error: ')) msg = msg.slice('cluster error: '.length);
    if (msg.startsWith('CAS outcome unknown:') ||
        msg.startsWith('COMMIT outcome unknown:') ||
        msg.startsWith('write outcome unknown:') ||
        msg.startsWith('write quorum not met: 0/')) return 'outcome_unknown';
    if (msg.startsWith('CAS partial outcome:')) return 'partial_write';
    if (msg.startsWith('write quorum not met:')) return 'under_replicated';
    if (msg.startsWith('CAS applied;') || msg.startsWith('search wait not met: the write is applied')) return 'applied';
    if (msg.includes('not applied; safe to retry') ||
        (msg.startsWith('COMMIT ') && msg.includes('nothing was applied'))) return 'not_applied';
    if (msg.startsWith('read quorum not met:') ||
        msg.startsWith('search incomplete:') ||
        msg.startsWith('the members do not have the same rows for this search yet')) return 'read_quorum';
    if (msg.startsWith('the search index is behind')) return 'search_index_behind';
    if (msg.startsWith('resource limit: scan budget exceeded') ||
        msg.startsWith('scan budget exceeded')) return 'scan_budget';
    if (msg.startsWith('unique violation:')) return 'duplicate_key';
    if (msg.startsWith('check violation:')) return 'check_violation';
    if (msg.startsWith("unsupported: search index '") &&
        msg.endsWith("' is not served yet: this member is confirming at start-up whether it is resyncing — retry shortly")) return 'not_ready';
    if (msg.startsWith('resyncing:') ||
        msg.startsWith('not ready:')) return 'not_ready';
    if (msg.startsWith('transaction conflict:')) return 'transaction_conflict';
  }
}

/**
 * The server refused a COMMIT because another writer changed a row the
 * transaction writes after its BEGIN. Nothing was applied, the transaction
 * is over and the connection is back in autocommit, still usable: running
 * the whole transaction again from BEGIN is safe, which is what
 * transaction() does. `message` is the server's message, unchanged.
 */
class TransactionConflictError extends SkaidbError {}

// PROTOCOL.md §6 rule 6: a conflict is recognised by this prefix and nothing
// else; the rest of the message may change.
const CONFLICT_PREFIX = 'transaction conflict:';

// Errors the server answered with (an Error frame): the statement failed and
// the member that sent it is fine. A pool tells them apart from transport
// failures, which count against a member's health.
const statementErrors = new WeakSet();
function statementError(msg) {
  const e = msg.startsWith(CONFLICT_PREFIX) ? new TransactionConflictError(msg) : new SkaidbError(msg);
  statementErrors.add(e);
  return e;
}

/**
 * transaction()'s arguments, checked before anything is sent (and, on a
 * pool, before a connection is checked out).
 */
function transactionArgs(body, opts) {
  if (typeof body !== 'function') throw new SkaidbError('transaction() takes the function to run');
  const { attempts = 3, begin = 'BEGIN' } = opts === undefined || opts === null ? {} : opts;
  if (!(attempts >= 1)) throw new SkaidbError('attempts must be >= 1');
  if (typeof begin !== 'string') throw new SkaidbError('begin must be the opening statement, a string');
  return { attempts, begin };
}

// ---- Value codec (§4 of PROTOCOL.md) --------------------------------------

class Reader {
  constructor(buf) { this.buf = buf; this.pos = 0; }
  take(n) {
    const end = this.pos + n;
    if (end > this.buf.length) throw new SkaidbError('truncated server message');
    const s = this.buf.subarray(this.pos, end);
    this.pos = end;
    return s;
  }
  u8() { return this.take(1)[0]; }
  u16() { const b = this.take(2); return b.readUInt16LE(0); }
  u32() { const b = this.take(4); return b.readUInt32LE(0); }
  i64() { return this.take(8).readBigInt64LE(0); }
  u64() { return this.take(8).readBigUInt64LE(0); }
  blob() { return Buffer.from(this.take(this.u32())); }
  text() { return this.blob().toString('utf8'); }
}

function safeInt(big) {
  return (big >= BigInt(Number.MIN_SAFE_INTEGER) && big <= BigInt(Number.MAX_SAFE_INTEGER))
    ? Number(big) : big; // BigInt only when it would lose precision
}

function decodeValue(r) {
  const tag = r.u8();
  switch (tag) {
    case 0: return null;
    case 1: return r.u8() !== 0;
    case 2: return safeInt(r.i64());
    case 3: return r.take(8).readDoubleLE(0);
    case 4: {                                   // Decimal -> string
      const mantissa = bytesToBigIntLE(r.take(16), true);
      const scale = r.u32();
      return decimalToString(mantissa, scale);
    }
    case 5: return r.text();
    case 6: return r.blob();                    // Bytes -> Buffer
    case 7: return formatUuid(r.take(16));      // Uuid -> canonical string
    case 8: return new Date(Number(r.i64()));   // Timestamp(ms) -> Date
    case 9: {                                   // Array
      const n = r.u32(); const out = [];
      for (let i = 0; i < n; i++) out.push(decodeValue(r));
      return out;
    }
    case 10: {                                  // Document -> object
      const n = r.u32(); const out = {};
      for (let i = 0; i < n; i++) { const k = r.text(); out[k] = decodeValue(r); }
      return out;
    }
    default: throw new SkaidbError(`unknown value tag ${tag}`);
  }
}

function bytesToBigIntLE(buf, signed) {
  let v = 0n;
  for (let i = buf.length - 1; i >= 0; i--) v = (v << 8n) | BigInt(buf[i]);
  if (signed && (buf[buf.length - 1] & 0x80)) v -= (1n << BigInt(8 * buf.length));
  return v;
}

function decimalToString(mantissa, scale) {
  if (scale === 0) return mantissa.toString();
  const neg = mantissa < 0n;
  let digits = (neg ? -mantissa : mantissa).toString().padStart(scale + 1, '0');
  const point = digits.length - scale;
  const s = digits.slice(0, point) + '.' + digits.slice(point);
  return neg ? '-' + s : s;
}

function formatUuid(b) {
  const h = Buffer.from(b).toString('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

// ---- Client-side parameter binding (§5, pg-style $1, $2 ...) ---------------

/**
 * Whether a number travels as an Int: integer-valued and within 64 bits.
 * -0 does not (Int has no negative zero), nor does an integer-valued number
 * past the range — 2^63, 1e21 — which is the Float it always was.
 */
function fitsInt64(n) {
  return Number.isInteger(n) && !Object.is(n, -0) && n >= -(2 ** 63) && n < 2 ** 63;
}

function quote(arg) {
  if (arg === null || arg === undefined) return 'NULL';
  switch (typeof arg) {
    case 'boolean': return arg ? 'TRUE' : 'FALSE';
    case 'number': {
      if (!Number.isFinite(arg)) throw new SkaidbError('cannot bind NaN/Infinity');
      // The literal the server reads as the value encodeInto() binds. An
      // Int digit for digit: past 2^53 the shortest text that reads back as
      // the same float names another integer. Anything else as a Float,
      // which to the server is a literal with a `.` or an exponent.
      if (fitsInt64(arg)) return BigInt(arg).toString();
      if (Object.is(arg, -0)) return '-0.0';
      const s = String(arg);
      return /[.e]/.test(s) ? s : s + '.0';
    }
    case 'bigint': return arg.toString();
    case 'string': return "'" + arg.replace(/'/g, "''") + "'";
  }
  if (arg instanceof Date) {
    if (Number.isNaN(arg.getTime())) throw new SkaidbError('cannot bind an invalid Date');
    return String(arg.getTime());
  }
  if (Buffer.isBuffer(arg)) return "'" + arg.toString('hex') + "'";
  throw new SkaidbError(`cannot bind value of type ${typeof arg}`);
}

/**
 * Rewrite pg-style `$N` placeholders to the positional `?` the server's
 * prepared statements use, returning the SQL and the parameters in wire
 * order. A parameter referenced twice is sent twice — `?` is positional and
 * has no way to say "the same one again".
 *
 * `$N` inside a string literal is left alone, same rule as bindParams.
 *
 * A `?` in the text is NOT a placeholder to this driver, but the server
 * would happily take it as one and then complain that the statement
 * "expects N parameters, got 0". So when values are given and the text
 * contains a bare `?` but no `$N` at all, the mistake is reported here,
 * before anything is sent.
 */
function toQmark(sql, params) {
  let out = '';
  const order = [];
  let inStr = false;
  let sawDollar = false, sawQmark = false;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    if (inStr) {
      out += ch;
      if (ch === "'") {
        if (sql[i + 1] === "'") { out += "'"; i++; } else inStr = false;
      }
      continue;
    }
    if (ch === "'") { inStr = true; out += ch; continue; }
    if (ch === '?') sawQmark = true;
    if (ch === '$' && /[0-9]/.test(sql[i + 1] || '')) {
      sawDollar = true;
      let j = i + 1, num = '';
      while (/[0-9]/.test(sql[j] || '')) { num += sql[j]; j++; }
      const idx = parseInt(num, 10) - 1;
      if (idx < 0 || idx >= params.length) throw new SkaidbError(`no parameter for $${num}`);
      order.push(params[idx]);
      out += '?';
      i = j - 1;
      continue;
    }
    out += ch;
  }
  if (params.length > 0 && sawQmark && !sawDollar) {
    throw new SkaidbError(
      "this driver uses $1, $2 … placeholders; '?' is not a placeholder");
  }
  return { sql: out, params: order };
}

/**
 * Encode a JS value as a TYPED skaidb value (tag + payload) — the inverse of
 * decodeValue. Arrays become Array and plain objects become Document, which
 * is the whole point of the prepared path: neither has a SQL literal form.
 */
function encodeValue(v) {
  const parts = [];
  encodeInto(v, parts);
  return Buffer.concat(parts);
}

function u32le(n) { const b = Buffer.alloc(4); b.writeUInt32LE(n >>> 0, 0); return b; }

function encodeInto(v, parts) {
  if (v === null || v === undefined) { parts.push(Buffer.from([0])); return; }
  if (typeof v === 'boolean') { parts.push(Buffer.from([1, v ? 1 : 0])); return; }
  if (typeof v === 'bigint') {
    if (v < -(1n << 63n) || v >= (1n << 63n)) throw new SkaidbError(`bigint ${v} does not fit a 64-bit integer`);
    const b = Buffer.alloc(8); b.writeBigInt64LE(v, 0);
    parts.push(Buffer.from([2]), b); return;
  }
  if (typeof v === 'number') {
    // -0 is an integer to JS but has no Int form: binding it as Int 0
    // would lose the sign, so it travels as the Float it is. So does an
    // integer-valued number no Int can hold.
    if (fitsInt64(v)) {
      const b = Buffer.alloc(8); b.writeBigInt64LE(BigInt(v), 0);
      parts.push(Buffer.from([2]), b); return;
    }
    if (!Number.isFinite(v)) throw new SkaidbError('cannot bind NaN/Infinity');
    const b = Buffer.alloc(8); b.writeDoubleLE(v, 0);
    parts.push(Buffer.from([3]), b); return;
  }
  if (typeof v === 'string') {
    const b = Buffer.from(v, 'utf8');
    parts.push(Buffer.from([5]), u32le(b.length), b); return;
  }
  if (Buffer.isBuffer(v)) {
    parts.push(Buffer.from([6]), u32le(v.length), v); return;
  }
  if (v instanceof Date) {
    if (Number.isNaN(v.getTime())) throw new SkaidbError('cannot bind an invalid Date');
    const b = Buffer.alloc(8); b.writeBigInt64LE(BigInt(v.getTime()), 0);
    parts.push(Buffer.from([8]), b); return;
  }
  if (Array.isArray(v)) {
    parts.push(Buffer.from([9]), u32le(v.length));
    for (const item of v) encodeInto(item, parts);
    return;
  }
  if (typeof v === 'object') {
    const keys = Object.keys(v);
    parts.push(Buffer.from([10]), u32le(keys.length));
    for (const k of keys) {
      const kb = Buffer.from(k, 'utf8');
      parts.push(u32le(kb.length), kb);
      encodeInto(v[k], parts);
    }
    return;
  }
  throw new SkaidbError(`cannot bind value of type ${typeof v}`);
}

/**
 * The request `stream()` sends. When the statement binds at least one value
 * it is OP_QUERY_STREAM_PARAMS (9): the SQL with `$N` rewritten to `?`, then
 * the typed parameter vector OP_EXECUTE carries, in `?` order. Otherwise it
 * is the original OP_QUERY_STREAM (5) with the SQL exactly as given, which
 * every server with streaming understands: `$N` is only rewritten when
 * values are given, as in query().
 */
function streamRequest(sql, values, consistency) {
  if (values !== undefined && values !== null && !Array.isArray(values)) {
    throw new SkaidbError('stream() values must be an array');
  }
  const q = values && values.length ? toQmark(sql, values) : { sql, params: [] };
  const body = Buffer.from(q.sql, 'utf8');
  const head = Buffer.allocUnsafe(6);
  head[0] = q.params.length ? 9 : 5; head[1] = consistency; head.writeUInt32LE(body.length, 2);
  if (q.params.length === 0) return Buffer.concat([head, body]);
  // The count is a u16 on the wire: refuse more as a SkaidbError rather than
  // let writeUInt16LE throw a RangeError. (query() learns the count from its
  // prepare reply, which could not match.)
  if (q.params.length > 0xffff) {
    throw new SkaidbError(`too many parameters: ${q.params.length} (a statement binds at most 65535)`);
  }
  const count = Buffer.allocUnsafe(2);
  count.writeUInt16LE(q.params.length, 0);
  const parts = [head, body, count];
  for (const p of q.params) { const v = encodeValue(p); parts.push(u32le(v.length), v); }
  return Buffer.concat(parts);
}

function bindParams(sql, params) {
  if (!params || params.length === 0) return sql;
  // Replace $N outside string literals.
  let out = '';
  let inStr = false;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    if (inStr) {
      out += ch;
      if (ch === "'") {
        if (sql[i + 1] === "'") { out += "'"; i++; } else inStr = false;
      }
      continue;
    }
    if (ch === "'") { inStr = true; out += ch; continue; }
    if (ch === '$' && /[0-9]/.test(sql[i + 1] || '')) {
      let j = i + 1, num = '';
      while (/[0-9]/.test(sql[j] || '')) { num += sql[j]; j++; }
      const idx = parseInt(num, 10) - 1;
      if (idx < 0 || idx >= params.length) throw new SkaidbError(`no parameter for $${num}`);
      out += quote(params[idx]);
      i = j - 1;
      continue;
    }
    out += ch;
  }
  return out;
}

// ---- the session database ----------------------------------------------------

/** The statement that enters database `name`: quoted, `""` for a quote inside. */
function useStatement(name) {
  return `USE "${name.replace(/"/g, '""')}"`;
}

// One identifier as the server lexes it, past any space and `--` comments:
// in double quotes (group 1), or a bare word (group 2). A comment runs to
// the end of its line and is matched whole, so that no word inside one is
// taken for a token.
const USE_TOKEN = /(?:\s|--[^\n]*(?:\n|$))*(?:"((?:[^"]|"")*)"|([\p{Alphabetic}_][\p{Alphabetic}\p{N}_]*))/uy;
// What may follow the last one: space and comments, with at most one `;`.
const USE_TAIL = /^(?:\s|--[^\n]*(?:\n|$))*;?(?:\s|--[^\n]*(?:\n|$))*$/u;

/**
 * The database `sql` enters when it is exactly one `USE [DATABASE] <name>`
 * statement — the name bare or in double quotes, an optional trailing `;` —
 * and null for anything else, which is left alone. The client keeps the
 * answer of a USE the server accepted, so a re-dialled connection goes back
 * into that database before anything else is sent on it.
 */
function usedDatabase(sql) {
  if (typeof sql !== 'string') return null;
  const words = [];
  let at = 0;
  for (;;) {
    USE_TOKEN.lastIndex = at;
    const m = USE_TOKEN.exec(sql);
    if (m === null) break;
    if (words.length === 3) return null;
    words.push(m[1] !== undefined ? m[1].replace(/""/g, '"') : m[2]);
    at = USE_TOKEN.lastIndex;
  }
  if (words.length < 2 || !USE_TAIL.test(sql.slice(at))) return null;
  // The server matches both words in any case, and quoted as well.
  if (words[0].toLowerCase() !== 'use') return null;
  // `USE database` enters a database of that name: the word is the keyword
  // only when a name follows it.
  if (words.length === 3 && words[1].toLowerCase() !== 'database') return null;
  return words[words.length - 1];
}

// ---- the session's settings ---------------------------------------------------

/**
 * `sql` without its `--` comments (each runs to the end of its line), a `--`
 * inside a double-quoted name or a single-quoted string left alone.
 */
function withoutLineComments(sql) {
  let out = '';
  let quote = null;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    if (quote !== null) {
      out += ch;
      if (ch === quote) quote = null;
    } else if (ch === '-' && sql[i + 1] === '-') {
      const eol = sql.indexOf('\n', i);
      if (eol < 0) break;
      out += '\n';
      i = eol;
    } else {
      out += ch;
      if (ch === '"' || ch === "'") quote = ch;
    }
  }
  return out;
}

/**
 * The words of `sql` when it is exactly one statement: its comments and an
 * optional trailing `;` gone, split at whitespace. null when there is no
 * statement, or a `;` is left outside a quoted name or string — more than
 * one statement, which the server refuses anyway.
 */
function statementWords(sql) {
  if (typeof sql !== 'string') return null;
  let text = withoutLineComments(sql).trim();
  if (text.endsWith(';')) text = text.slice(0, -1).trimEnd();
  if (text === '') return null;
  let quote = null;
  for (const ch of text) {
    if (quote !== null) { if (ch === quote) quote = null; }
    else if (ch === ';') return null;
    else if (ch === '"' || ch === "'") quote = ch;
  }
  return text.split(/\s+/u);
}

/**
 * The session setting `sql` makes when it is exactly one `SET CONSISTENCY …`,
 * `SET SCAN BUDGET …` or `SET SEARCH WAIT …` statement, as {kind, text}:
 * `kind` is `'consistency'`, `'scanBudget'` or `'searchWait'` and `text` the
 * statement to send again on a new connection — as written, comments gone —
 * or null when it clears the setting: its next word is DEFAULT, or for
 * `SET SEARCH WAIT` anything but ON (`OFF` turns it off as `DEFAULT` does;
 * there is no server-wide default to fall back to). null for anything else,
 * which is left alone. The statement is not read any further: what it sets
 * is the server's business, and only one the server accepted is kept.
 */
function sessionSetting(sql) {
  const words = statementWords(sql);
  if (words === null) return null;
  const word = (i) => (i < words.length ? words[i].toLowerCase() : '');
  if (word(0) !== 'set') return null;
  let kind;
  let next;
  if (word(1) === 'consistency') { kind = 'consistency'; next = 2; }
  else if (word(1) === 'scan' && word(2) === 'budget') { kind = 'scanBudget'; next = 3; }
  else if (word(1) === 'search' && word(2) === 'wait') {
    return { kind: 'searchWait', text: word(3) === 'on' ? words.join(' ') : null };
  }
  else return null;
  return { kind, text: word(next) === 'default' ? null : words.join(' ') };
}

/**
 * What `sql` does to a transaction when it is exactly one statement:
 * `'begin'` for one whose first word is BEGIN (`BEGIN`, `BEGIN TRANSACTION`,
 * `BEGIN ATOMIC …`), `'commit'` or `'rollback'` for exactly `COMMIT
 * [TRANSACTION]` or `ROLLBACK [TRANSACTION]`, and null for anything else.
 */
function transactionStatement(sql) {
  const words = statementWords(sql);
  if (words === null) return null;
  const first = words[0].toLowerCase();
  if (first === 'begin') return 'begin';
  if (first !== 'commit' && first !== 'rollback') return null;
  return words.length === 1 || (words.length === 2 && words[1].toLowerCase() === 'transaction') ? first : null;
}

// ---- result decoding (§3.2) -------------------------------------------------

/** A Rows body, also one set of ResultSets; `r` sits just past the tag. */
function readRows(r, rowMode) {
  const ncols = r.u32();
  const fields = [];
  for (let i = 0; i < ncols; i++) fields.push({ name: r.text() });
  const nrows = r.u32();
  const rows = [];
  for (let i = 0; i < nrows; i++) {
    const ncells = r.u32();
    const cells = [];
    for (let c = 0; c < ncells; c++) cells.push(decodeValue(new Reader(r.blob())));
    if (rowMode === 'array') rows.push(cells);
    else {
      const obj = {};
      for (let c = 0; c < ncells; c++) obj[fields[c].name] = cells[c];
      rows.push(obj);
    }
  }
  return { command: 'SELECT', rowCount: rows.length, rows, fields,
           columns: fields.map((f) => f.name) };
}

/**
 * A ResultSets body (a CALL whose body EMITted), `r` just past the tag. The
 * buffered path and a stream request both receive this frame, and both
 * decode it here: the LAST set (the call's final result) is the result's own
 * rows; every set, in emission order, is under `resultSets`.
 */
function readResultSets(r, rowMode) {
  const sets = [];
  const nsets = r.u32();
  for (let s = 0; s < nsets; s++) sets.push(readRows(r, rowMode));
  const last = sets[sets.length - 1] || { rows: [], fields: [], columns: [], rowCount: 0 };
  return { command: 'CALL', rowCount: last.rowCount, rows: last.rows, fields: last.fields,
           columns: last.columns, resultSets: sets };
}

// ---- Connection / Client (pg-style) ---------------------------------------

let nonceCounter = 0;

class Client {
  constructor(opts = {}) {
    this.host = opts.host || 'localhost';
    this.port = opts.port || 7000;
    // Seeds: ['h1', 'h2:7000', ...]. skaidb is leaderless, so any node
    // serves and a seed list is just "somewhere to land" — there is no
    // primary to discover. Shuffled per connect so many clients spread
    // across the cluster instead of stampeding the first entry.
    this.seeds = (opts.seeds && opts.seeds.length ? opts.seeds : [`${this.host}:${this.port}`])
      .map((s) => parseEndpoint(s, this.port));
    // Certificate login (wire mechanism EXTERNAL): the TLS client
    // certificate IS the credential and its Common Name the username, so
    // no password is sent. `user`, when given, only asserts the identity
    // (the server refuses a certificate mapped to a different role); left
    // out, the username is sent empty.
    const mech = String(opts.authMechanism === undefined ? 'scram' : opts.authMechanism).toLowerCase();
    if (!['scram', 'password', 'certificate', 'external', 'x509'].includes(mech)) {
      throw new SkaidbError(
        `unknown authMechanism ${opts.authMechanism} (use 'scram' or 'certificate')`);
    }
    this.authMechanism = ['certificate', 'external', 'x509'].includes(mech) ? 'certificate' : 'scram';
    this.user = opts.user || (this.authMechanism === 'certificate' ? '' : 'anonymous');
    this.password = opts.password || '';
    this.consistency = resolveConsistency(opts.consistency);
    this.connectTimeout = opts.connectTimeout || 10000;
    // TLS. A server with client_tls = required refuses plaintext outright,
    // so without this such a cluster is unreachable. Any of the three
    // options turns it on: tls, tlsCa, or tlsInsecure.
    this.tlsCa = opts.tlsCa || null;
    this.tlsInsecure = opts.tlsInsecure === true;
    // A client certificate (PEM paths) presented in the TLS handshake: what
    // a server that verifies clients needs, and the credential itself with
    // authMechanism 'certificate'. Either implies TLS.
    this.tlsClientCert = opts.tlsClientCert || null;
    this.tlsClientKey = opts.tlsClientKey || null;
    if ((this.tlsClientCert === null) !== (this.tlsClientKey === null)) {
      throw new SkaidbError('tlsClientCert and tlsClientKey go together');
    }
    if (this.authMechanism === 'certificate' && this.tlsClientCert === null) {
      throw new SkaidbError(
        "authMechanism 'certificate' needs a client certificate (tlsClientCert and tlsClientKey)");
    }
    this.tls = opts.tls === true || this.tlsCa !== null || this.tlsInsecure
      || this.tlsClientCert !== null;
    // SNI must match a SAN on the server certificate, which is usually not
    // the address you dialled — skaidb's own certs carry DNS:skaidb.
    this.tlsServerName = opts.tlsServerName || 'skaidb';
    // Session database, selected with USE right after the handshake — on
    // every dial, so it is also where a re-dialled connection goes back to.
    // A USE statement the server accepted moves it (see _noteSession).
    this.database = opts.database || null;
    // The session's settings, each as the statement that made it — the last
    // `SET CONSISTENCY …`, the last `SET SCAN BUDGET …` and the last
    // `SET SEARCH WAIT ON` the server accepted, null when there is none or
    // it was cleared (DEFAULT, or SEARCH WAIT OFF). They live on the
    // connection, so a new one is given them again, after the database and
    // before anything else is sent.
    this._settings = { consistency: null, scanBudget: null, searchWait: null };
    // A re-dial made for a USE statement does not enter the database that
    // statement leaves (`_leaving`, for the length of that dial). Until the
    // USE is answered the connection is then `_adrift`: in the server's
    // default database, not in the one the client holds.
    this._leaving = false;
    this._adrift = false;
    this._sock = null;
    this._buf = Buffer.alloc(0);
    this._waiters = [];       // queue of {resolve, reject} awaiting a frame
    this._frames = [];        // frames that arrived before a reader asked
    this._heard = 0;          // when the socket last said anything (performance.now())
    this._queryChain = Promise.resolve();
    this._closed = false;      // end() was called: terminal
    this._broken = false;      // transport died: recoverable on next statement
    this._reconnecting = false;
    this._prepared = new Map();
    // transaction() in progress: 'begin' until its opening statement is
    // answered, 'open' from then until the transaction ends, else null.
    this._txn = null;
    this._txnRollbackFailed = false;   // the last transaction()'s clean-up ROLLBACK did not go through
    // A transaction the application opened itself, with a BEGIN statement
    // the server accepted, noted the way a USE is: 'open' until its COMMIT
    // or ROLLBACK is answered; 'lost' once the connection it was on is gone,
    // until the application ends it with a COMMIT or ROLLBACK, neither of
    // which is sent then; else null. transaction() keeps its own (_txn).
    this._handTxn = null;
    // Streams that hold this connection or wait for it, each as {release,
    // dropped} (see stream()): transaction() takes the connection back from
    // the ones its body left open.
    this._streams = new Set();
    this._connected = null;    // 'host:port' reached by the last successful dial
    this._dialling = null;     // the connect() in flight, a promise
    // The pool that owns this client (see Pool): told each round trip's
    // latency, each transport failure and each write, and asked for the dial
    // order when the client re-dials. null outside a pool; the other _pool*
    // slots are the pool's bookkeeping.
    this._pool = null;
    this._poolEp = null;
    this._poolOut = false;
    this._poolAffinity = null;
  }

  /**
   * Connect, trying each seed until one connects AND authenticates — a node
   * that accepts TCP while unhealthy must not swallow the attempt.
   */
  connect() {
    // end() is terminal: there is nothing to dial for, and a connection made
    // now could not be used.
    if (this._closed) return Promise.reject(new SkaidbError('connection is closed'));
    // One dial at a time: a call made while one is running gets that dial's
    // outcome. Two of them would share the client's handshake state — each
    // login reading the other's frames — and leave both sockets open.
    if (this._dialling === null) {
      const done = () => { this._dialling = null; };
      this._dialling = this._connectVia(shuffle(this.seeds.slice()));
      this._dialling.then(done, done);
    }
    return this._dialling;
  }

  /**
   * Dial the endpoints of `order` ({host, port}) in turn until one connects
   * and authenticates. A pooled client reports each failed endpoint whose
   * failure says something about the member's health.
   */
  async _connectVia(order) {
    this._connected = null;
    // A connection this dial replaces — connect() called again on a client
    // that still has one — is closed, not left open on the server until the
    // process ends. A statement still waiting for its answer there is told.
    this._letGo(new SkaidbError('connection closed'));
    let last;
    let refused = null;
    for (const seed of order) {
      this.host = seed.host;
      this.port = seed.port;
      // An attempt that died mid-handshake leaves the client marked broken,
      // and a broken client refuses to read a frame: without the reset every
      // later endpoint failed with "connection lost".
      this._broken = false;
      try {
        await this._connectOne();
        this._connected = `${seed.host}:${seed.port}`;
        return;
      } catch (e) {
        last = e;
        if (statementErrors.has(e)) refused = e;
        if (this._pool !== null && memberFault(e)) this._pool._failed(`${seed.host}:${seed.port}`);
      }
    }
    // However the last attempt failed — refused, denied, timed out, or hung
    // up on mid-handshake, which marks the client broken — a dial that
    // failed leaves the client not connected: nothing is dialled outside
    // connect(), so a statement must not take "broken" for a connection
    // that was lost and dial by itself. (A statement's own re-dial that
    // fails says so itself and is tried again by the next one.)
    this._broken = false;
    // An endpoint that was reached, took the login and then refused the
    // session — the database to enter does not exist there, say — answered:
    // that answer is the error, as the server gave it, and not "no
    // reachable endpoint", which it was. The other seeds were still tried.
    if (refused !== null) throw refused;
    throw new SkaidbError(
      `no reachable endpoint in ${order.map((s) => `${s.host}:${s.port}`).join(', ')}: ${last && last.message}`);
  }

  /**
   * Let go of the socket, if there is one, and of everything read from it:
   * it is no longer the client's (its late events are ignored), whoever
   * waits for a frame from it is rejected with `err`, and it is destroyed.
   */
  _letGo(err) {
    const sock = this._sock;
    if (sock === null) return;
    // A transaction the application opened on it goes with it: a
    // connect() by hand must not let the rest of it run on the new one.
    if (this._handTxn === 'open') this._handTxn = 'lost';
    const waiting = this._waiters;
    this._sock = null;
    this._buf = Buffer.alloc(0);
    this._frames = [];
    this._waiters = [];
    for (const w of waiting) w.reject(err);
    sock.destroy();
  }

  _connectOne() {
    return new Promise((resolve, reject) => {
      let sock;
      let ready;                       // event that means "usable transport"
      if (this.tls) {
        const opts = {
          host: this.host,
          port: this.port,
          servername: this.tlsServerName,
        };
        if (this.tlsInsecure) {
          // Encrypts, but authenticates nothing: a man in the middle can
          // present any certificate. Development against a self-signed node
          // only — pass tlsCa for anything that matters.
          opts.rejectUnauthorized = false;
        } else if (this.tlsCa) {
          try {
            opts.ca = fs.readFileSync(this.tlsCa);
          } catch (e) {
            reject(new SkaidbError(`cannot read tlsCa ${this.tlsCa}: ${e.message}`));
            return;
          }
        }
        if (this.tlsClientCert) {
          try {
            opts.cert = fs.readFileSync(this.tlsClientCert);
          } catch (e) {
            reject(new SkaidbError(`cannot read tlsClientCert ${this.tlsClientCert}: ${e.message}`));
            return;
          }
          try {
            opts.key = fs.readFileSync(this.tlsClientKey);
          } catch (e) {
            reject(new SkaidbError(`cannot read tlsClientKey ${this.tlsClientKey}: ${e.message}`));
            return;
          }
        }
        sock = tls.connect(opts);
        ready = 'secureConnect';       // fires only after the TLS handshake
      } else {
        sock = net.createConnection({ host: this.host, port: this.port });
        ready = 'connect';
      }
      sock.setNoDelay(true);
      // One timer for the whole dial: the TCP connect, TLS, the login
      // handshake, Hello and USE. A peer that accepts the connection and
      // then says nothing would otherwise hold connect() — and a statement
      // that re-dials — for good. It ends with the attempt, however that
      // ends, so a failed connect leaves no timer behind.
      const to = setTimeout(() => {
        const e = new SkaidbError('connect timeout');
        // Mid-handshake the socket is the client's already: let go of it
        // before destroying it — its 'close' comes on a later tick, when
        // the next seed may be dialling — and fail the read the handshake
        // is waiting in.
        if (this._sock === sock) {
          const waiting = this._waiters;
          this._sock = null;
          this._buf = Buffer.alloc(0);
          this._frames = [];
          this._waiters = [];
          for (const w of waiting) w.reject(e);
        }
        sock.destroy();
        reject(e);
      }, this.connectTimeout);
      const onErr = (e) => { clearTimeout(to); reject(new SkaidbError(`connect failed: ${e.message}`)); };
      sock.once('error', onErr);
      sock.once(ready, () => {
        sock.removeListener('error', onErr);
        this._sock = sock;
        // A prepared id is an index on the connection that issued it: on
        // this one the same number is unknown, or names another statement.
        // So every dial starts with an empty cache — the re-dial of a lost
        // connection, and connect() called again by the application.
        this._prepared.clear();
        // Events from a socket that is no longer the client's are ignored.
        // _fail() destroys a socket and nulls the slot, but its 'close'
        // fires on a LATER tick — after a caller may already have re-dialled
        // through _ensureLive(). Without the guard that stale event marked
        // the fresh connection broken (and destroyed it), so the statement
        // right after an abandoned stream failed with "connection lost".
        sock.on('data', (d) => { if (this._sock === sock) this._onData(d); });
        sock.on('error', (e) => { if (this._sock === sock) this._fail(e); });
        // The peer's FIN is the end of the connection: no answer can come
        // after it. Acted on here, not at the 'close' that follows it only
        // once this side's half has been shut down too, a turn or two of
        // the event loop later — time in which a request would still be
        // written to a connection that is already gone.
        sock.on('end', () => { if (this._sock === sock) this._fail(new SkaidbError('connection closed')); });
        sock.on('close', () => { if (this._sock === sock) this._fail(new SkaidbError('connection closed')); });
        this._heard = performance.now();
        this._handshake()
          .then(() => this._sendHello())
          .then(() => this._enterSession())
          .then((v) => { clearTimeout(to); resolve(v); }, (e) => {
            clearTimeout(to);
            // A seed that fails the handshake (denied, a bad signature, a
            // protocol error) must not keep its socket: close it and drop
            // anything it left unread, so the next seed starts clean.
            // Without this every failed attempt leaked an open connection.
            if (this._sock === sock) {
              this._sock = null;
              this._buf = Buffer.alloc(0);
              this._frames = [];
              this._waiters = [];
            }
            sock.destroy();
            reject(e);
          });
      });
    });
  }

  /**
   * Put a connection that has just logged in into the client's session: its
   * database, then the consistency override, the scan budget and the search
   * wait the application set with statements of its own. A new connection
   * has none of them, and the statement that comes next must not run in
   * another database, at another consistency, without the limit it was
   * given or answer before its rows are searchable: if
   * the server refuses one of these, that error fails the dial, and with it
   * the statement.
   *
   * They go straight to the socket, not through query(): a reconnect runs
   * INSIDE the statement that triggered it, and query() would queue them
   * behind that very statement — a deadlock that hung every client with a
   * session database on its first statement after a lost connection.
   */
  async _enterSession() {
    const send = (sql) => this._doQuery(sql, this.consistency, 'object');
    // Not the database, when the statement this dial is for is a USE: it
    // says where the session goes, and the database it leaves may be one
    // that can no longer be entered — dropped while the client was away —
    // which would fail the dial, and with it the only statement that gets
    // the client out of there.
    this._adrift = this._leaving && this.database !== null;
    if (this.database && !this._leaving) await send(useStatement(this.database));
    if (this._settings.consistency !== null) await send(this._settings.consistency);
    if (this._settings.scanBudget !== null) await send(this._settings.scanBudget);
    if (this._settings.searchWait !== null) await send(this._settings.searchWait);
  }

  _onData(d) {
    this._heard = performance.now();
    this._buf = Buffer.concat([this._buf, d]);
    // Parse as many complete frames as available.
    for (;;) {
      if (this._buf.length < 4) return;
      const len = this._buf.readUInt32BE(0);
      if (this._buf.length < 4 + len) return;
      const frame = this._buf.subarray(4, 4 + len);
      this._buf = this._buf.subarray(4 + len);
      const w = this._waiters.shift();
      if (w) w.resolve(Buffer.from(frame));
      // No reader waiting yet: QUEUE the frame, never drop it. A streamed
      // result arrives as header + chunks + end, and the server can deliver
      // several of those in one TCP read while the client is still
      // processing the previous one. Dropping them silently truncated the
      // stream and then hung waiting for frames already thrown away.
      else this._frames.push(Buffer.from(frame));
    }
  }

  // A transport failure. The in-flight statement (if any) fails — it may
  // have executed, so retrying it here could duplicate a write — but the
  // connection is only marked BROKEN, not closed: the next statement calls
  // _ensureLive and transparently re-dials. end() is what makes a client
  // terminal.
  _fail(err) {
    if (this._broken) return;
    if (this._closed) {
      // end() was called, and now the connection is gone: a statement that
      // was in flight then and has not been answered will not be. It is
      // told so — nothing else would ever settle it.
      const waiting = this._waiters;
      this._waiters = [];
      for (const w of waiting) w.reject(new SkaidbError('connection is closed'));
      return;
    }
    this._broken = true;
    if (this._handTxn === 'open') this._handTxn = 'lost';
    // The socket's own error (ECONNRESET, EPIPE, ETIMEDOUT, a TLS alert) is
    // a plain Error: the caller gets a SkaidbError like for every other
    // lost connection, with that error as its `cause`.
    const e = err instanceof SkaidbError ? err
      : new SkaidbError(`connection lost: ${err instanceof Error ? err.message : String(err)}`, { cause: err });
    // Stop the transfer, not just the reader. The socket is in flowing
    // mode, so leaving it attached means the rest of an abandoned result
    // keeps arriving and `_onData` keeps pushing frames onto `_frames`
    // that nothing will ever read — an abandoned 500 MB export was
    // measured buffering 461 MB of it. The connection is already
    // unusable at this point, so there is nothing left to protect by
    // keeping it open, and a half-read stream is precisely the case
    // where the remaining bytes are worth refusing.
    try {
      if (this._sock) this._sock.destroy();
    } catch (_) { /* already gone */ }
    this._sock = null;
    while (this._waiters.length) this._waiters.shift().reject(e);
  }

  /**
   * A frame that cannot be placed in the protocol: after it we no longer
   * know where the next response starts, so the connection must not be
   * reused as-is. Marking it broken is the safe fallback to draining —
   * isUsable() turns false, so a pool discards it instead of handing the
   * desync to the next caller, and a directly held client re-dials in
   * _ensureLive() on its next statement. Returns the error to throw.
   */
  _desync(msg) {
    const e = new SkaidbError(msg);
    this._fail(e);
    return e;
  }

  /**
   * Look at a connection that has been idle, before a request is written on
   * it.
   *
   * A member restart, a failover or an idle timeout closes idle
   * connections, and the close reaches this client as an event of the
   * socket — which waits for the event loop. A request written before the
   * loop got to that event goes into a connection that is already dead: on
   * a real network the write even succeeds, only the read fails, and the
   * statement is lost to a connection that died minutes ago. So a
   * connection that has been silent for a moment is given a turn of the
   * event loop first: whatever its socket has to say — EOF, a reset — is
   * delivered, marks the client broken, and the caller re-dials (or, in a
   * transaction, reports the loss). It costs no round trip, and statements
   * sent back to back do not pay for it.
   *
   * Two setImmediate()s, not one: the first runs right after the I/O
   * callbacks of the turn in progress, which may have been collected before
   * the close arrived; between the first and the second lies a whole poll
   * for I/O.
   */
  async _look() {
    if (this._sock === null || this._broken || this._closed) return;
    if (performance.now() - this._heard >= IDLE_LOOK_MS) {
      await new Promise(setImmediate);
      await new Promise(setImmediate);
      if (this._sock === null || this._broken || this._closed) return;
      // Alive as of now: the pool's look at checkout and the look of the
      // statement that follows it are one.
      this._heard = performance.now();
    }
    // Between statements a server sends nothing, and every answer has been
    // read. Bytes waiting here were sent to nobody — and would be read as
    // the answer to the request that is about to go out, every later
    // statement then getting the answer of the one before it. Wherever
    // they came from, the stream is no longer at a request boundary: the
    // connection is dead, like one the peer closed.
    if (this._frames.length > 0 || this._buf.length > 0) {
      this._fail(new SkaidbError('connection lost: the server sent data nobody asked for'));
    }
  }

  /**
   * Re-dial if the transport died, before anything is prepared or sent.
   *
   * The prepared-statement cache MUST be cleared: an id is only valid on the
   * connection that created it, so reusing one after a reconnect would run a
   * different statement (or fail obscurely). Everything else is per-socket
   * scratch state and is reset with it.
   *
   * `leaving` says the statement about to be sent is a USE the client can
   * read: a connection dialled for it is given the session's settings but
   * not its database (see _enterSession).
   */
  async _ensureLive(leaving = false) {
    if (this._closed) throw new SkaidbError('connection is closed');
    if (this._reconnecting) return;
    await this._look();
    if (this._closed) throw new SkaidbError('connection is closed');   // ended during the look
    // A transaction lives on the connection its BEGIN went out on and died
    // with it. Sending the rest of it — and its COMMIT — on another
    // connection, where no transaction is open, would commit each statement
    // on its own: fail instead, sending nothing. This is the transaction
    // the application opened by hand, which stays lost until its COMMIT or
    // ROLLBACK (see _endLostTransaction), whatever was dialled since.
    if (this._handTxn === 'lost') throw new SkaidbError(LOST_IN_TRANSACTION);
    if (!this._broken) {
      // No connection, and none was lost: connect() was never called, has
      // not finished (the socket may exist, mid-handshake), or failed.
      // Nothing is dialled outside connect(), so say so instead of writing
      // to a socket that is not there or not ready.
      if (this._connected === null) throw new SkaidbError('not connected: await connect() first');
      return;
    }
    // … and this is transaction()'s own: no re-dial while it is open.
    if (this._txn === 'open') throw new SkaidbError(LOST_IN_TRANSACTION);
    this._reconnecting = true;
    try {
      // Pooled: the pool's current order (usable members first, the one
      // just lost last) instead of the seeds.
      const order = this._pool !== null ? this._pool._dialOrder(this._connected) : null;
      this._prepared.clear();
      this._txnRollbackFailed = false;   // whatever was open went with the old socket
      this._waiters = [];
      this._frames = [];
      this._buf = Buffer.alloc(0);
      try { if (this._sock) this._sock.destroy(); } catch (_) { /* already gone */ }
      this._sock = null;
      this._broken = false;
      this._leaving = leaving;
      if (order !== null) await this._connectVia(order);
      else await this.connect();     // re-runs seed failover + handshake + the session
    } catch (e) {
      this._broken = true;           // still down; the next call tries again
      throw e;
    } finally {
      this._leaving = false;
      this._reconnecting = false;
    }
  }

  /**
   * The USE a connection was dialled for (see _enterSession) was not
   * accepted: the connection is in the server's default database, the
   * client in one it could not re-enter. Nothing may run there, so the
   * connection is given up — the next statement dials again and goes back
   * into the client's database, or fails with that database's error, as it
   * did before the USE was tried.
   */
  _driftedOff() {
    if (!this._adrift) return;
    this._adrift = false;
    this._fail(new SkaidbError('connection closed: it was not in the session database'));
  }

  /**
   * The COMMIT or ROLLBACK (`kind`) that ends a transaction the application
   * opened by hand, when `sql` is one and the statement is not one of
   * transaction()'s own; else null.
   */
  _ending(sql) {
    if (this._txn !== null) return null;
    const kind = transactionStatement(sql);
    return kind === 'commit' || kind === 'rollback' ? kind : null;
  }

  /**
   * Whether the statement that ends a hand-written transaction (`kind`, see
   * _ending) finds it lost: then it is settled here, without the server.
   */
  _lostBefore(kind) {
    return kind !== null && this._handTxn === 'lost' && !this._closed;
  }

  /**
   * The application ends a transaction whose connection is gone. Nothing is
   * sent: the server discarded the transaction with the connection, so a
   * ROLLBACK has happened already and is answered as the server answers
   * one, and a COMMIT cannot happen — it says so. Either way the
   * transaction is over, and the next statement re-dials as usual.
   */
  _endLostTransaction(kind) {
    this._handTxn = null;
    if (kind === 'rollback') return { command: 'DDL', rowCount: null, rows: [], fields: [] };
    throw new SkaidbError(`${LOST_IN_TRANSACTION}: COMMIT was not sent and nothing was committed`);
  }

  /**
   * A COMMIT or ROLLBACK (`kind`, see _ending) failed with `e`: the error to
   * throw. The transaction is over whatever the server answered — a refused
   * COMMIT has ended it too — and equally when the connection went under
   * the statement. Under a COMMIT that leaves the outcome unknown: the
   * server may have committed before its answer went missing, and the
   * error says that instead of the bare connection error.
   */
  _endFailed(kind, e) {
    if (kind === null) return e;
    const open = this._handTxn !== null;
    this._handTxn = null;
    if (!open || kind !== 'commit' || statementErrors.has(e)) return e;
    return new SkaidbError(
      `connection lost under COMMIT: it is not known whether the transaction was committed (${e.message})`,
      { cause: e });
  }

  /**
   * Best-effort self-identification: fills the server's `drivers` table
   * `client_name`/`client_version`. An old server answers the unknown
   * opcode with an error frame, which is ignored — identity is telemetry,
   * never load-bearing.
   */
  async _sendHello() {
    try {
      let version = '0';
      try { version = require('./package.json').version; } catch (_) { /* vendored single-file */ }
      const name = Buffer.from('nodejs');
      const ver = Buffer.from(version);
      this._writeFrame(Buffer.concat([Buffer.from([8]), u32le(name.length), name, u32le(ver.length), ver]));
      await this._readFrame();
    } catch (_) { /* telemetry only */ }
  }

  _writeFrame(payload) {
    const head = Buffer.allocUnsafe(4);
    head.writeUInt32BE(payload.length, 0);
    this._sock.write(Buffer.concat([head, payload]));
  }

  _readFrame() {
    const queued = this._frames.shift();
    if (queued) return Promise.resolve(queued);
    // Never park a waiter on a socket that is already gone. _fail() rejects
    // the waiters that existed when the transport died and then goes quiet
    // (it returns early once _broken is set), so a waiter queued afterwards
    // would wait for a frame nobody will ever deliver: a stream drained
    // after a node died mid-scan hung here forever.
    if (this._broken) return Promise.reject(new SkaidbError('connection lost'));
    if (this._closed) return Promise.reject(new SkaidbError('connection is closed'));
    return new Promise((resolve, reject) => this._waiters.push({ resolve, reject }));
  }

  /**
   * Send one request and wait for the first frame of its answer. A pooled
   * client reports the round trip's latency to its pool, or the transport
   * failure that cut it short (a connection end()ed meanwhile is neither).
   */
  async _request(payload) {
    const started = performance.now();
    let frame;
    try {
      this._writeFrame(payload);
      frame = await this._readFrame();
    } catch (e) {
      if (this._pool !== null && this._connected !== null && this._broken && !this._closed) {
        this._pool._failed(this._connected);
      }
      throw e;
    }
    if (this._pool !== null && this._connected !== null) {
      this._pool._roundTrip(this, performance.now() - started);
    }
    return frame;
  }

  /**
   * The server accepted `sql`, sent as text: note what it did to the
   * session, which a re-dialled connection has to be given again. A USE
   * statement moved it to another database — a new connection starts in the
   * default one, where the next statement would find another table of the
   * same name. A SET CONSISTENCY, SET SCAN BUDGET or SET SEARCH WAIT
   * statement is the setting of its kind from now on, or clears it (DEFAULT;
   * SEARCH WAIT OFF) — a new connection reads at the request's own level,
   * with no limit on a scan, and its writes answer without waiting for
   * search.
   * A BEGIN opened a transaction, which lives on this connection alone
   * until a COMMIT or ROLLBACK ends it — unless it is transaction()'s own,
   * which that keeps track of itself.
   */
  _noteSession(sql) {
    const name = usedDatabase(sql);
    if (name !== null) { this.database = name; this._adrift = false; return; }
    const setting = sessionSetting(sql);
    if (setting !== null) { this._settings[setting.kind] = setting.text; return; }
    if (this._txn !== null) return;
    const kind = transactionStatement(sql);
    if (kind !== null) this._handTxn = kind === 'begin' ? 'open' : null;
  }

  /** A statement succeeded: a pool with read-your-writes remembers which member took a write. */
  _noteStatement(sql) {
    if (this._pool !== null && isWrite(sql)) this._pool._wrote(this);
  }

  async _handshake() {
    if (this.authMechanism === 'certificate') return this._handshakeCertificate();
    const clientNonce = `js${process.pid}.${nonceCounter++}`;
    this._writeFrame(authStartFrame(this.user, clientNonce));

    const r1 = new Reader(await this._readFrame());
    if (r1.u8() !== 11) throw new SkaidbError('bad handshake challenge');
    const salt = r1.blob();
    const iterations = r1.u32();
    const serverNonce = r1.text();

    const authMessage = Buffer.from(
      [this.user, clientNonce, serverNonce, salt.toString('hex'), String(iterations)].join('\0'),
      'utf8');
    const { proof, serverSignature } = scramProof(this.password, salt, iterations, authMessage);

    this._writeFrame(Buffer.concat([Buffer.from([12]), proof]));

    const serverSig = parseAuthOutcome(await this._readFrame());
    if (this.password && !crypto.timingSafeEqual(serverSig, serverSignature))
      throw new SkaidbError('server signature mismatch (mutual auth failed)');
  }

  /**
   * EXTERNAL: the TLS client certificate is the credential. AuthStart
   * carries the (possibly empty) username, an empty nonce and mechanism 2;
   * the server answers AuthOutcome at once. The outcome's signature is 32
   * zero bytes and is deliberately NOT verified: TLS authenticated the
   * server.
   */
  async _handshakeCertificate() {
    if (!this.tls || !this.tlsClientCert) {
      throw new SkaidbError('certificate authentication needs TLS with a client certificate');
    }
    this._writeFrame(authStartFrame(this.user, '', AUTH_MECHANISM.EXTERNAL));
    parseAuthOutcome(await this._readFrame());
  }

  // pg-style: query(text, [params]) or query({ text, values, consistency, rowMode })
  query(config, values) {
    let text, params, consistency = this.consistency, rowMode = 'object';
    if (typeof config === 'string') { text = config; params = values; }
    else {
      text = config.text; params = config.values || values;
      if (config.consistency !== undefined) consistency = resolveConsistency(config.consistency);
      if (config.rowMode) rowMode = config.rowMode;
    }
    // Serialize queries on this connection (one request/response in flight).
    const run = this._queryChain.then(async () => {
      // Recover a transport that died since the last statement, BEFORE
      // anything is prepared on it (a stale statement id is the hazard).
      const leaving = !(params && params.length) && usedDatabase(text) !== null;
      const ending = this._ending(text);
      try {
        await this._ensureLive(leaving);
      } catch (e) {
        if (this._lostBefore(ending)) return this._endLostTransaction(ending);
        throw e;
      }
      if (params && params.length) {
        // Server-side prepare so parameters travel as TYPED values; arrays
        // and documents have no SQL literal form. `$N` is rewritten to the
        // positional `?` the server expects.
        const q = toQmark(text, params);
        const p = await this._prepare(q.sql);
        if (p) {
          try {
            if (p.nparams !== q.params.length) {
              throw new SkaidbError(
                `statement expects ${p.nparams} parameters, got ${q.params.length}`);
            }
            return await this._doPrepared(this._idOf(p), q.params, consistency, rowMode);
          } finally {
            if (!p.cached) await this._closePrepared(p);
          }
        }
      }
      const sent = bindParams(text, params);
      try {
        const res = await this._doQuery(sent, consistency, rowMode);
        if (res.command === 'DDL') this._noteSession(sent);
        return res;
      } catch (e) {
        throw this._endFailed(ending, e);
      } finally {
        if (leaving) this._driftedOff();
      }
    }).then((res) => {
      this._noteStatement(text);
      return res;
    });
    this._queryChain = run.catch(() => {}); // keep the chain alive after errors
    return run;
  }

  async _doQuery(sql, consistency, rowMode) {
    if (this._closed) throw new SkaidbError('connection is closed');
    const body = Buffer.from(sql, 'utf8');
    const head = Buffer.allocUnsafe(6);
    head[0] = 1; head[1] = consistency; head.writeUInt32LE(body.length, 2);
    return this._roundtrip(Buffer.concat([head, body]), rowMode);
  }

  /**
   * Stream a result set: yields rows one at a time while holding a single
   * chunk, instead of buffering the whole set. For exports and large scans.
   *
   *   for await (const row of client.stream('SELECT ...')) { ... }
   *   for await (const row of client.stream('SELECT ... WHERE ts >= $1', [since])) { ... }
   *
   * `values` bind `$1, $2, …` exactly as query(text, values) binds them —
   * typed, arrays and objects included — and travel with the statement in
   * OP_QUERY_STREAM_PARAMS (server >= 0.330; an older one refuses it with
   * "server does not support parameterised streaming"). Without values the
   * request is the original OP_QUERY_STREAM, byte for byte, so a
   * parameterless stream works against every server. `opts` is
   * { values?, consistency?, rowMode? }: `opts.values` wins over the
   * argument, as `config.values` does in query(), and stream(sql, opts) —
   * the form from before stream() took values — is unchanged.
   *
   * Column names land on `client.stream.columns` once the header arrives.
   * A statement that produces no rows (UPDATE, DELETE, DDL) yields nothing;
   * `client.stream.command` then says `'MUTATION'` or `'DDL'` and
   * `client.stream.affected` holds a mutation's affected-row count
   * (`columns` is null). A row result sets `command` to `'SELECT'`. A CALL
   * whose body EMITs result sets is answered with all of them in one frame,
   * streamed or not: the stream then yields the rows query() would return
   * (the call's final result, the last set), `command` is `'CALL'`, and
   * `client.stream.resultSets` holds every set, in emission order, exactly
   * as query()'s `resultSets` does (null for every other statement). Those
   * slots live on the shared method, not on the iterator, so they describe
   * whichever stream started most recently — read them before starting
   * another.
   *
   * The connection is busy for the whole stream, and CLOSING the iterator is
   * what frees it. `break`, `return`, a throw out of the loop body and an
   * explicit `.return()` all close it, running the drain below so the socket
   * is left at a request boundary. An iterator that is merely dropped
   * half-read is closed by nobody — JavaScript has no finalizer that could
   * do it — and that connection stays busy for good, so always iterate to
   * the end or close it.
   */
  async *stream(sql, values, opts) {
    // stream(sql, opts), the call form from before values existed: only an
    // array (or nothing) is values, so any other second argument is still
    // read as the options it always was.
    if (opts === undefined && values !== undefined && values !== null && !Array.isArray(values)) {
      opts = values;
      values = undefined;
    }
    if (opts === undefined || opts === null) opts = {};
    const consistency = opts.consistency === undefined
      ? this.consistency : resolveConsistency(opts.consistency);
    const rowMode = opts.rowMode || 'object';
    // Built before the stream takes the connection: a value that cannot be
    // bound (`$3` with two values, a `?`, NaN) rejects without waiting
    // behind other statements or sending anything.
    const request = streamRequest(sql, opts.values || values, consistency);
    // Sent as text, and a USE the client can read: see _ensureLive.
    const leaving = request[0] === 5 && usedDatabase(sql) !== null;
    // Hold the query chain for the WHOLE stream rather than per frame, so
    // no other statement can interleave its frames with ours. Concurrency
    // choice: a query()/batch() call made meanwhile QUEUES behind the stream
    // instead of raising "connection busy" — the chain already gives every
    // other call that semantics, and a caller that reaches for the same
    // connection from two places expects serialization, not a failure it
    // has no way to retry against. The price is that an iterator nobody
    // ever closes wedges those queued calls; see the note above.
    let release;
    let streaming = false;      // a header arrived: frames are still coming
    const held = new Promise((r) => { release = r; });
    // What transaction() needs to take the connection back from a stream its
    // body left open: `release` lets the queue move on, and `dropped` tells
    // this generator, if it is ever resumed, that the connection is no longer
    // its to read — by then it may be a new one, carrying another
    // statement's reply.
    const me = { release, dropped: false };
    const done = () => { this._streams.delete(me); release(); };
    const prev = this._queryChain;
    this._queryChain = held;
    this._streams.add(me);
    await prev;
    try {
      if (me.dropped) throw new SkaidbError(STREAM_DROPPED);
      // Re-dial a transport that died since the last statement, exactly as
      // query() does. Without this the request goes into a dead socket and
      // the reply never comes.
      const ending = request[0] === 5 ? this._ending(sql) : null;
      let settled = false;      // a ROLLBACK of a lost transaction: answered here
      try {
        await this._ensureLive(leaving);
      } catch (e) {
        if (!this._lostBefore(ending)) throw e;
        this._endLostTransaction(ending);
        settled = true;
      }
      // This stream now owns the result slots: nothing stale from the
      // previous stream may describe it (a mutation has no columns).
      this.stream.columns = null;
      this.stream.command = null;
      this.stream.affected = null;
      this.stream.resultSets = null;
      if (settled) {
        this.stream.command = 'DDL';
        return;
      }
      let first;
      try {
        first = new Reader(await this._request(request));
      } catch (e) {
        throw this._endFailed(ending, e);
      }
      const tag = first.u8();
      if (tag === 3) {
        // One ordinary Error frame: the connection is at a request boundary.
        const msg = first.text();
        if (!msg.includes('unknown opcode')) throw this._endFailed(ending, statementError(msg));
        throw statementError(request[0] === 9            // OP_QUERY_STREAM_PARAMS
          ? `server does not support parameterised streaming (skaidb >= 0.330): ${msg}`
          : `server does not support streaming: ${msg}`);
      }
      this._noteStatement(sql);
      if (tag === 1) {                         // mutation: no rows, a count
        this.stream.command = 'MUTATION';
        this.stream.affected = safeInt(first.u64());
        return;
      }
      if (tag === 2) {
        this.stream.command = 'DDL';
        if (request[0] === 5) this._noteSession(sql);      // sent as text, exactly as given
        return;
      }
      if (tag === 8) {
        // ResultSets: a CALL whose body EMITted is answered with every set
        // in ONE frame, streamed or not — the frame query() receives,
        // decoded by the same code. The exchange is over (nothing to drain),
        // so this yields what query() calls the rows (the call's final
        // result) and puts every set under `resultSets`, as query() does.
        // The chain is let go first: a statement the loop body awaits runs
        // instead of queueing behind a generator that waits on that body.
        const res = readResultSets(first, rowMode);
        this.stream.command = 'CALL';
        this.stream.columns = res.columns;
        this.stream.resultSets = res.resultSets;
        done();
        for (const row of res.rows) yield row;
        return;
      }
      if (tag !== 5) throw this._desync(`unexpected response tag ${tag} to stream request`);
      streaming = true;
      const ncols = first.u32();
      const fields = [];
      for (let i = 0; i < ncols; i++) fields.push(first.text());
      this.stream.columns = fields;
      this.stream.command = 'SELECT';
      for (;;) {
        if (me.dropped) throw new SkaidbError(STREAM_DROPPED);
        const r = new Reader(await this._readFrame());
        const t = r.u8();
        if (t === 6) {
          const n = r.u32();
          for (let i = 0; i < n; i++) {
            const ncells = r.u32();
            const cells = [];
            for (let c = 0; c < ncells; c++) cells.push(decodeValue(new Reader(r.blob())));
            if (rowMode === 'array') yield cells;
            else {
              const o = {};
              for (let c = 0; c < fields.length; c++) o[fields[c]] = cells[c];
              yield o;
            }
            if (me.dropped) throw new SkaidbError(STREAM_DROPPED);
          }
        } else if (t === 7) {
          streaming = false;
          return;
        } else if (t === 3) {
          streaming = false;
          // Rows already yielded are valid; the statement failed partway.
          throw statementError(r.text());
        } else {
          throw this._desync(`unexpected frame tag ${t} in stream`);
        }
      }
    } finally {
      // Abandoned early (a `break`, a throw): the server is still sending.
      // Drain to RowsEnd, or the leftovers would be read as the reply to the
      // NEXT statement on this connection. A broken connection has nothing
      // to drain and nothing left to desync, so it is skipped; so is a
      // connection that was taken from this stream.
      if (streaming && !me.dropped && !this._closed && !this._broken) {
        try {
          let budget = DRAIN_BUDGET_BYTES;
          for (;;) {
            const f = await this._readFrame();
            const t = new Reader(f).u8();
            if (t === 7 || t === 3) break;       // RowsEnd / Error: at a boundary
            if (t !== 6) {                       // nothing else is legal here
              this._desync(`unexpected frame tag ${t} while draining stream`);
              break;
            }
            budget -= f.length;
            if (budget <= 0) {
              // The rest of this result set is big enough that reading it
              // out costs more than a reconnect does. Drop the connection
              // instead — the protocol allows either.
              this._desync('stream abandoned with too much data left to drain');
              break;
            }
          }
        } catch { /* connection is gone; nothing to drain */ }
      }
      if (leaving) this._driftedOff();
      done();
    }
  }

  /**
   * Make this connection's INSERT, UPDATE and DELETE outside a transaction
   * answer only once their rows are searchable (`on`), or answer as soon as
   * they are applied again (`!on`): `SET SEARCH WAIT ON` / `SET SEARCH WAIT
   * DEFAULT`, sent as a statement. It and a `SET SEARCH WAIT …` the
   * application sends itself are one setting: the client notes it, gives it
   * to a re-dialled connection and a pool takes it off before the next
   * borrower. Rejects with the server's error, and then nothing is noted.
   */
  async setSearchWait(on) {
    await this.query(on ? 'SET SEARCH WAIT ON' : 'SET SEARCH WAIT DEFAULT');
  }

  /**
   * Execute `sql` once per row in ONE round-trip. Rows autocommit
   * individually: a failure names the row and earlier rows stay applied, so
   * the statement must be idempotent. Returns the total affected count.
   * `opts.consistency` sets the level for this batch only (default: the
   * client's).
   */
  batch(sql, rows, opts = {}) {
    const consistency = opts.consistency === undefined
      ? this.consistency : resolveConsistency(opts.consistency);
    const run = this._queryChain.then(async () => {
      // Recover a transport that died since the last statement, BEFORE
      // anything is prepared on it (a stale statement id is the hazard).
      await this._ensureLive();
      if (!rows || rows.length === 0) return 0;
      const q = toQmark(sql, rows[0]);
      const p = await this._prepare(q.sql);
      if (!p) throw new SkaidbError('statement cannot be prepared, so it cannot be batched');
      try {
        const ordered = rows.map((r) => toQmark(sql, r).params);
        for (const r of ordered) {
          if (r.length !== p.nparams) {
            throw new SkaidbError(`batch row expects ${p.nparams} parameters, got ${r.length}`);
          }
        }
        const head = Buffer.allocUnsafe(10);
        head[0] = 7; head[1] = consistency;
        head.writeUInt32LE(this._idOf(p), 2); head.writeUInt32LE(ordered.length, 6);
        const parts = [head];
        for (const r of ordered) {
          const cnt = Buffer.alloc(2); cnt.writeUInt16LE(r.length, 0);
          parts.push(cnt);
          for (const v of r) { const b = encodeValue(v); parts.push(u32le(b.length), b); }
        }
        const res = await this._roundtrip(Buffer.concat(parts), 'object');
        this._noteStatement(sql);
        return res.rowCount || 0;
      } finally {
        if (!p.cached) await this._closePrepared(p);
      }
    });
    this._queryChain = run.catch(() => {});
    return run;
  }

  /**
   * Run `body` in a transaction on this connection and resolve to what it
   * returns: `begin` is sent, then `body(client)` is awaited — it gets this
   * client, so its statements go out on the same connection — then COMMIT.
   *
   *   const left = await client.transaction(async (tx) => {
   *     const { rows } = await tx.query('SELECT qty FROM stock WHERE id = $1', [7]);
   *     await tx.query('UPDATE stock SET qty = $2 WHERE id = $1', [7, rows[0].qty - 1]);
   *     return rows[0].qty - 1;
   *   });
   *
   * `opts` is { attempts = 3, begin = 'BEGIN' }. `begin` is the opening
   * statement, sent verbatim: plain BEGIN on a standalone server, BEGIN
   * ATOMIC or BEGIN ATOMIC PARTITION (col = literal) on a cluster.
   *
   * - `begin` fails: its error is thrown; the body never runs and nothing
   *   else is sent (without an open transaction each statement would
   *   autocommit on its own).
   * - The body throws: ROLLBACK is sent and the body's error is thrown
   *   unchanged, whatever the ROLLBACK itself answers. Never run again, even
   *   when that error is a conflict.
   * - COMMIT is refused with a TransactionConflictError: the whole
   *   transaction runs again from `begin`, at once (the other writer has
   *   already finished), until it has run `attempts` times in all; the last
   *   conflict is thrown. So the body must be safe to run more than once and
   *   should do nothing outside the database that a retry would repeat.
   * - COMMIT fails any other way: that error is thrown. No retry and no
   *   ROLLBACK — a failed COMMIT has ended the transaction.
   *
   * A connection lost while the transaction is open is not re-dialled: the
   * statement that finds it gone, the COMMIT included, fails with
   * `connection lost during a transaction` and nothing more is sent. A
   * stream the body opened must be finished or closed when the body ends:
   * one left open holds the connection, so instead of a COMMIT or ROLLBACK
   * that would wait behind it for good the connection is closed (the server
   * drops the transaction with it) and the body's error, or one saying the
   * stream was left open, is thrown. Nothing
   * else may use this client meanwhile — its statements would join the
   * transaction — and a second transaction() on it is refused until the
   * first has ended. `attempts` below 1 is refused before anything is sent.
   */
  async transaction(body, opts) {
    const { attempts, begin } = transactionArgs(body, opts);
    if (this._txn !== null) throw new SkaidbError('a transaction is already running on this connection');
    this._txnRollbackFailed = false;
    for (let attempt = 1; ; attempt++) {
      this._txn = 'begin';
      try {
        await this.query(begin);
        this._txn = 'open';
        let value;
        try {
          value = await body(this);
        } catch (e) {
          // A stream the body left open: no ROLLBACK can be sent, and
          // closing the connection is what rolls back.
          if (await this._dropOpenStreams()) throw e;
          // The clean-up never replaces the error it cleans up after: a
          // ROLLBACK with nothing open is itself an Error on servers before
          // 0.347, and on a lost connection it is not sent at all.
          try { await this.query('ROLLBACK'); } catch (_) { this._txnRollbackFailed = true; }
          throw e;
        }
        if (await this._dropOpenStreams()) {
          throw new SkaidbError('the transaction body left a stream open: COMMIT was not sent and the '
            + 'connection was closed (finish or close every stream inside the body)');
        }
        try {
          await this.query('COMMIT');
        } catch (e) {
          if (e instanceof TransactionConflictError && attempt < attempts) continue;
          throw e;
        }
        return value;
      } finally {
        this._txn = null;
      }
    }
  }

  /**
   * transaction(), its body done: a stream the body left open still holds
   * this connection, and the COMMIT or ROLLBACK would wait behind it for
   * good — an iterator nobody closes is closed by nobody — with the
   * transaction open on the server all the while. The connection is closed
   * instead, which is what makes the server drop the transaction: the
   * streams are told they lost it, and whatever was queued behind them
   * fails here, still inside the lost transaction, instead of running on
   * the next connection. Resolves to whether there was such a stream.
   */
  async _dropOpenStreams() {
    if (this._streams.size === 0) return false;
    this._fail(new SkaidbError('connection closed: a transaction ended with a stream still open'));
    for (const s of this._streams) { s.dropped = true; s.release(); }
    this._streams.clear();
    await this._queryChain;
    return true;
  }

  /**
   * Prepare `sql` on the SERVER, returning {id, nparams, cached}. Cached per
   * connection — a prepared id only means anything on the connection that
   * created it. Returns null when the server declines the statement kind
   * (DDL, session statements), so the caller falls back to text binding;
   * throws the server's error when it has no slot left for the statement.
   *
   * `cached` is false once the cache is full: the caller then closes the id
   * when the statement has run (_closePrepared), since nothing will use it
   * again and the server keeps at most 256 statements per connection.
   */
  async _prepare(sql) {
    const hit = this._prepared.get(sql);
    if (hit && hit.sock === this._sock) return hit;
    const body = Buffer.from(sql, 'utf8');
    const head = Buffer.allocUnsafe(5);
    head[0] = 2; head.writeUInt32LE(body.length, 1);
    const r = new Reader(await this._request(Buffer.concat([head, body])));
    const tag = r.u8();
    if (tag === 4) {
      const id = r.u32();
      const nparams = r.u16();
      // `sock` ties the id to the connection that issued it (see _idOf).
      const v = { id, nparams, cached: this._prepared.size < PREPARED_CACHE_MAX, sock: this._sock };
      if (v.cached) this._prepared.set(sql, v);
      return v;
    }
    if (tag === 3) {
      // An Error about the statement means "send it as text": a kind the
      // server does not prepare, a statement whose grammar takes no `?`
      // (the `?` form then fails to parse; a statement that is simply
      // malformed fails the same way as text, with the server's parse
      // error), a server without the opcode. A full statement table is
      // about the connection instead, and the statement can be prepared:
      // as text it would run with a Date as a number and a Buffer as a hex
      // string, so that refusal is the error.
      const msg = r.text();
      if (msg.startsWith(STATEMENT_TABLE_FULL)) throw statementError(msg);
      return null;
    }
    throw new SkaidbError(`unexpected prepare response tag ${tag}`);
  }

  /**
   * Free a prepared statement's slot on the server (OP_CLOSE). Best effort:
   * the answer — Ddl, or an Error for an id the server does not have — is
   * read and dropped, and a connection that is gone took its statements
   * with it: a close is only ever sent on the connection that issued the
   * id.
   */
  async _closePrepared(p) {
    if (this._closed || this._broken || p.sock !== this._sock) return;
    const req = Buffer.allocUnsafe(5);
    req[0] = 4; req.writeUInt32LE(p.id, 1);
    try { await this._request(req); } catch (_) { /* the connection went, and the statement with it */ }
  }

  /**
   * The id of prepared statement `p`, which means something only on the
   * connection that issued it: sent on another it would run whatever
   * statement has that number there.
   */
  _idOf(p) {
    if (p.sock !== this._sock) throw new SkaidbError('connection lost');
    return p.id;
  }

  /** Execute a prepared statement with TYPED parameters. */
  async _doPrepared(id, params, consistency, rowMode) {
    const head = Buffer.allocUnsafe(8);
    head[0] = 3; head[1] = consistency;
    head.writeUInt32LE(id, 2); head.writeUInt16LE(params.length, 6);
    const parts = [head];
    for (const p of params) {
      const v = encodeValue(p);
      parts.push(u32le(v.length), v);
    }
    return this._roundtrip(Buffer.concat(parts), rowMode);
  }

  async _roundtrip(request, rowMode) {
    if (this._closed) throw new SkaidbError('connection is closed');
    if (this._broken) throw new SkaidbError('connection lost');
    const r = new Reader(await this._request(request));
    const tag = r.u8();
    if (tag === 0) return readRows(r, rowMode);           // Rows
    if (tag === 8) return readResultSets(r, rowMode);     // ResultSets (a CALL with EMITs)
    if (tag === 1) {                            // Mutation
      const affected = r.u64();
      return { command: 'MUTATION', rowCount: safeInt(affected), rows: [], fields: [] };
    }
    if (tag === 2) return { command: 'DDL', rowCount: null, rows: [], fields: [] };
    if (tag === 3) throw statementError(r.text());
    throw new SkaidbError(`unknown response tag ${tag}`);
  }

  /**
   * Yield a stream's events as they arrive, forever.
   *
   * A dependency-free helper over the stream's log: it pages the log with
   * the keyset cursor and yields each event ({id, op, k, ts, doc}). `id` is
   * the position, an opaque STRING that sorts in log order — keep the last
   * one and pass it as `after` to resume exactly where you stopped, across
   * restarts. (It is not a number: `after: 0` would issue `WHERE id > 0`,
   * which no string id satisfies.)
   *
   * Stopping: `break` out of the loop, call `.return()` on the iterator, or
   * abort `signal`. Each ends the iteration promptly — within a tick when
   * the iterator is idle in its poll sleep, else as soon as the page fetch
   * in flight completes — and an aborted signal ends it cleanly (no error).
   *
   * This polls; for push delivery subscribe to `$stream/<db>/<name>` with
   * any MQTT client instead. The events are identical.
   *
   *   for await (const ev of client.subscribe('big_orders')) { ... }
   */
  subscribe(stream, { after = null, pollMs = 500, signal = null } = {}) {
    if (signal !== null && signal !== undefined
        && (typeof signal !== 'object' || typeof signal.aborted !== 'boolean')) {
      throw new SkaidbError('signal must be an AbortSignal');
    }
    // `state.wake` resolves the poll sleep early. An async generator that is
    // suspended in an `await` cannot see `.return()` until that await
    // settles, so the iterator's `return` is wrapped to wake the sleep
    // first; otherwise `return()` on an idle subscription waited out the
    // whole `pollMs`.
    const state = { stopped: false, wake: null };
    const gen = this._subscribe(stream, after, pollMs, signal || null, state);
    const finish = gen.return.bind(gen);
    gen.return = (value) => {
      state.stopped = true;
      if (state.wake) state.wake();
      return finish(value);
    };
    return gen;
  }

  async *_subscribe(stream, after, pollMs, signal, state) {
    const log = `_stream_${stream}`;
    const stop = () => state.stopped || (signal !== null && signal.aborted);
    let cur = after;
    while (!stop()) {
      const res = cur === null
        ? await this.query(`SELECT id, op, k, ts, doc FROM ${log} ORDER BY id LIMIT 500`)
        : await this.query(
            `SELECT id, op, k, ts, doc FROM ${log} WHERE id > $1 ORDER BY id LIMIT 500`, [cur]);
      if (stop()) return;                 // stopped while the page was in flight
      for (const row of res.rows) {
        if (stop()) return;               // aborted mid-page: the rest stays unread
        cur = row.id;
        yield row;
      }
      if (res.rows.length === 0) {
        await new Promise((resolve) => {
          const wake = () => {
            clearTimeout(timer);
            if (signal !== null) signal.removeEventListener('abort', wake);
            state.wake = null;
            resolve();
          };
          const timer = setTimeout(wake, pollMs);
          state.wake = wake;
          if (signal !== null) signal.addEventListener('abort', wake, { once: true });
        });
      }
    }
  }

  /** False once end() was called or a transport error broke the socket. */
  isUsable() {
    return !this._closed && !this._broken && this._sock !== null;
  }

  end() {
    this._closed = true;
    // Closed while checked out instead of released: the pool stops counting
    // it against its member.
    if (this._pool !== null && this._poolOut) this._pool._closedOut(this);
    // A stream that is still open holds the statement queue until it is
    // finished or closed, which may be never: let the queue go, so that
    // what waits behind it, and whatever comes later, is told the
    // connection is closed instead of waiting. The stream keeps reading
    // what the server sends it.
    for (const s of this._streams) s.release();
    return new Promise((resolve) => {
      if (!this._sock) return resolve();
      // The callback's argument is dropped: on a socket that was ended
      // before it is an "already finished" error, which is not a result.
      this._sock.end(() => resolve());
    });
  }
}

// ---- helpers --------------------------------------------------------------

/** `'host:port'`, or a bare host that takes `defaultPort`, as {host, port}. */
function parseEndpoint(s, defaultPort) {
  const t = String(s);
  const i = t.lastIndexOf(':');
  return i > 0 ? { host: t.slice(0, i), port: Number(t.slice(i + 1)) } : { host: t, port: defaultPort };
}

/** Fisher-Yates, in place; returns `arr`. */
function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}

function resolveConsistency(c) {
  if (c === undefined) return CONSISTENCY.QUORUM;
  if (typeof c === 'number') { if ([0, 1, 2].includes(c)) return c; throw new SkaidbError(`bad consistency ${c}`); }
  const v = CONSISTENCY[String(c).toUpperCase()];
  if (v === undefined) throw new SkaidbError(`bad consistency ${c}`);
  return v;
}
function encStr(s) {
  const b = Buffer.from(s, 'utf8');
  const head = Buffer.allocUnsafe(4); head.writeUInt32LE(b.length, 0);
  return Buffer.concat([head, b]);
}
function hmac(key, msg) { return crypto.createHmac('sha256', key).update(msg).digest(); }

// AuthStart's optional trailing mechanism byte (§2.4).
const AUTH_MECHANISM = { SCRAM: 0, GSSAPI: 1, EXTERNAL: 2 };

/**
 * AuthStart (tag 10). With no mechanism the byte is omitted, which every
 * server reads as SCRAM-SHA-256.
 */
function authStartFrame(user, clientNonce, mechanism) {
  const parts = [Buffer.from([10]), encStr(user), encStr(clientNonce)];
  if (mechanism !== undefined) parts.push(Buffer.from([mechanism]));
  return Buffer.concat(parts);
}

/**
 * AuthOutcome (tag 13): returns the 32-byte server signature of an Ok, and
 * throws with the server's reason for a Denied.
 */
function parseAuthOutcome(payload) {
  const r = new Reader(payload);
  if (r.u8() !== 13) throw new SkaidbError('bad handshake outcome');
  if (r.u8() !== 1) throw new SkaidbError(`authentication denied: ${r.text()}`);
  return Buffer.from(r.take(32));
}

/** SCRAM-SHA-256 (§2.1): the client proof and the expected server signature. */
function scramProof(password, salt, iterations, authMessage) {
  const salted = crypto.pbkdf2Sync(Buffer.from(password, 'utf8'), salt, iterations, 32, 'sha256');
  const clientKey = hmac(salted, Buffer.from('Client Key'));
  const storedKey = sha256(clientKey);
  const proof = xor(clientKey, hmac(storedKey, authMessage));
  const serverSignature = hmac(hmac(salted, Buffer.from('Server Key')), authMessage);
  return { salted, proof, serverSignature };
}

function sha256(b) { return crypto.createHash('sha256').update(b).digest(); }
function xor(a, b) { const o = Buffer.allocUnsafe(a.length); for (let i = 0; i < a.length; i++) o[i] = a[i] ^ b[i]; return o; }

// ---- connection pool ------------------------------------------------------
//
// The balancing rules are shared by every skaidb driver (PROTOCOL.md §6.1):
// policies, idle order, latency averages, health ejection with re-probe,
// discovery from SHOW ENDPOINTS and read-your-writes affinity.

// Leading keywords of statements that never write: everything else counts as
// a write for read-your-writes affinity (a read taken for a write only keeps
// the caller on its member a little longer).
const READ_KEYWORDS = new Set(['select', 'show', 'explain', 'describe', 'desc', 'values', 'with', 'use']);

/** Whether `sql` counts as a write: its first keyword, past whitespace, comments and `(`, is not a read. */
function isWrite(sql) {
  const s = String(sql);
  const n = s.length;
  let i = 0;
  while (i < n) {
    if (/\s/.test(s[i]) || s[i] === '(') i++;
    else if (s.startsWith('--', i)) { const j = s.indexOf('\n', i); i = j < 0 ? n : j + 1; }
    else if (s.startsWith('/*', i)) { const j = s.indexOf('*/', i + 2); i = j < 0 ? n : j + 2; }
    else break;
  }
  let j = i;
  while (j < n && (/\p{L}/u.test(s[j]) || s[j] === '_')) j++;
  return !READ_KEYWORDS.has(s.slice(i, j).toLowerCase());
}

/**
 * Whether a failed dial says something about the member's health. A refused
 * login is the caller's problem, not the member's — except a capacity
 * refusal, which is the member being full. Neither is a statement error (a
 * USE of a missing database) or a local certificate file that cannot be read.
 */
function memberFault(e) {
  if (statementErrors.has(e)) return false;
  const msg = String(e && e.message !== undefined ? e.message : e);
  if (msg.startsWith('authentication denied')) return msg.includes('too many connections:');
  if (msg.startsWith('cannot read ')) return false;
  return !msg.startsWith('server signature mismatch');
}

// Latency EWMA: the fastest of a member's first round trips seeds it (a round
// trip is only ever lengthened — by the member, the network or this process
// stalling — so a slow first statement cannot set it); then each round trip
// moves it 5% toward it, and no sample counts for more than 10x the larger of
// the current average and the ejection floor — one slow query does not eject
// a healthy member, a member that stays slow is ejected within a few dozen
// statements.
const EWMA_SEED_SAMPLES = 3;
const EWMA_WEIGHT = 0.05;
const EWMA_CLAMP = 10;
// Round trips a latency ejection's reason reports the slowest of.
const RECENT_SAMPLES = 10;
// Round trips a member (and at least one other) needs before its average
// can eject it.
const EWMA_MIN_SAMPLES = 10;
// least_latency: a member whose last round trip is older than this scores 0,
// so a lightly loaded pool keeps re-measuring every member instead of
// settling forever on whichever answered fastest once.
const STALE_SAMPLE_MS = 2000;
// How often the background timer checks for members due a re-probe.
const MAINTAIN_TICK_MS = 250;
// Discovery refresh while a listed member is not ready: a member is often
// `unreachable` or `resyncing` only for seconds (a peer's circuit breaker
// right after it restarts), and waiting a whole refresh interval to let it
// back in leaves the load on the others.
const REFRESH_NOT_READY_MS = 5000;
// Affinity keys kept before expired ones are swept out.
const AFFINITY_SWEEP_AT = 4096;
// Dials a checkout makes when member discovery keeps breaking the new
// connection (the member never answers it) before it gives up.
const CHECKOUT_ATTEMPTS = 3;

const POLICIES = ['random', 'round_robin', 'least_latency'];
const LISTED_STATES = ['ready', 'resyncing', 'unreachable'];

/** One member as the pool sees it. */
class Member {
  constructor(ep, seed) {
    this.host = ep.host;              // what the pool dials
    this.port = ep.port;
    this.key = `${ep.host}:${ep.port}`;
    this.seed = seed;                 // configured: discovery never drops it
    this.canonical = null;            // its own SHOW ENDPOINTS name
    this.listed = 'ready';            // ready | resyncing | unreachable | unlisted
    this.ewma = null;                 // round-trip average, milliseconds
    this.firsts = [];                 // round trips before the average is seeded
    this.recent = [];                 // the last RECENT_SAMPLES round trips
    this.samples = 0;
    this.lastSample = -Infinity;
    this.errors = 0;                  // consecutive transport failures
    this.ejectedUntil = null;         // null = admitted
    this.ejections = 0;
    this.readmittedAt = -Infinity;
    this.inUse = 0;
    this.probing = false;
  }

  /** Measure the member afresh (a re-admission, back to ready). */
  resetLatency() {
    this.ewma = null;
    this.firsts = [];
    this.recent = [];
    this.samples = 0;
  }
}

/** Endpoint order: host, then port numerically. */
function byEndpoint(a, b) {
  if (a.host !== b.host) return a.host < b.host ? -1 : 1;
  return a.port - b.port;
}

/**
 * A pool of skaidb connections, balanced across the cluster's members.
 *
 * `maxsize` bounds the connections kept IDLE, not the number checked out:
 * a burst creates extras and the surplus is closed on return. Every Client
 * option passes through, so pooled connections inherit TLS, the session
 * database and the default consistency; `seeds` (or `host`/`port`) name the
 * starting members. Every borrower gets the pool's own session — its
 * database (the server's default one without the option), no scan budget,
 * no consistency override, no transaction open: what a borrower changed
 * with statements of its own is undone when the connection comes back.
 *
 * Load balancing (milliseconds for every duration):
 *
 * - `loadBalancing` — `'random'` (default: each new connection dials the
 *   members in random order), `'round_robin'` (checkouts rotate over the
 *   members) or `'least_latency'` (of two members picked at random, the one
 *   with the lower latency average × checked-out connections).
 * - `idleOrder` — `'lifo'` (default: the most recently returned idle
 *   connection first) or `'fifo'` (the longest idle first, so every idle
 *   connection keeps getting used).
 * - `discover` — read the members from `SHOW ENDPOINTS` (server >= 0.327)
 *   when connections are first made to them and every `refreshInterval`
 *   after: members joining the cluster are added, members the server
 *   reports `resyncing` or `unreachable` get no new connections until they
 *   are `ready` again.
 * - Health ejection: a member with `ejectErrors` consecutive transport
 *   failures, or whose latency average is above `ejectLatencyFactor` times
 *   the other members' median and at least `ejectLatencyFloor` slower, gets
 *   no connections for `ejectBackoff` (doubling per repeat, up to
 *   `ejectBackoffMax`), then a background probe re-admits it. The last
 *   usable member is never ejected. The pool emits `'eject'`
 *   ({endpoint, reason}) and `'readmit'` ({endpoint}).
 * - `readYourWrites` — how long after a write checkouts with the same
 *   `affinity` go to the member that took it (the coordinator that
 *   acknowledged a write reads it back even at ONE). 0 (default) is off.
 *
 *     const pool = new Pool({ seeds: ['h1:7000', 'h2:7000'], database: 'app', maxsize: 8,
 *                             loadBalancing: 'least_latency', discover: true });
 *     const res = await pool.withConnection((c) => c.query('SELECT 1'));
 *     await pool.end();
 *
 * The probe/discovery timer is unref()'d, so it never keeps the process
 * alive, and stops when the pool ends.
 */
class Pool extends EventEmitter {
  constructor(opts = {}) {
    super();
    const {
      maxsize = 10,
      loadBalancing = 'random',
      idleOrder = 'lifo',
      discover = false,
      refreshInterval = 60000,
      readYourWrites = 0,
      ejectErrors = 3,
      ejectLatencyFactor = 3,
      ejectLatencyFloor = 50,
      ejectBackoff = 5000,
      ejectBackoffMax = 60000,
      ...clientOpts
    } = opts;
    if (maxsize < 1) throw new SkaidbError('maxsize must be >= 1');
    if (!POLICIES.includes(loadBalancing)) {
      throw new SkaidbError(
        `unknown loadBalancing ${loadBalancing} (use 'random', 'round_robin' or 'least_latency')`);
    }
    if (idleOrder !== 'lifo' && idleOrder !== 'fifo') {
      throw new SkaidbError(`unknown idleOrder ${idleOrder} (use 'lifo' or 'fifo')`);
    }
    if (!(ejectErrors >= 1)) throw new SkaidbError('ejectErrors must be >= 1');
    this.maxsize = maxsize;
    this._opts = clientOpts;
    this._policy = loadBalancing;
    this._fifo = idleOrder === 'fifo';
    this._discover = discover === true;
    this._refreshInterval = refreshInterval;
    this._ryw = readYourWrites;
    this._ejectErrors = ejectErrors;
    this._ejectFactor = ejectLatencyFactor;
    this._ejectFloor = ejectLatencyFloor;
    this._backoff = ejectBackoff;
    this._backoffMax = ejectBackoffMax;
    // The pool's own statements (probe, SHOW ENDPOINTS) give up after this
    // long: the driver has no read timeout, and a member that never answers
    // must not wedge a probe or a refresh for good.
    this._answerTimeout = clientOpts.connectTimeout || 10000;
    // The database every pooled connection is in — null for the one a new
    // connection starts in: one that a borrower left in another is put back
    // before the next borrower gets it (see _home).
    this._database = clientOpts.database || null;
    this._port = clientOpts.port || 7000;
    this._members = new Map();         // 'host:port' -> Member
    const seeds = clientOpts.seeds && clientOpts.seeds.length
      ? clientOpts.seeds : [`${clientOpts.host || 'localhost'}:${this._port}`];
    for (const s of seeds) {
      const m = new Member(parseEndpoint(s, this._port), true);
      if (!this._members.has(m.key)) this._members.set(m.key, m);
    }
    this._idle = [];
    this._rr = -1;
    this._affinity = new Map();        // affinity key -> {key, until}
    this._discoveryOff = false;
    this._nextRefresh = 0;
    this._refreshing = false;
    this._timer = null;
    this.closed = false;
  }

  // -- checkout / checkin --

  /**
   * Check out a usable connection: an idle one to the member the policy
   * picks, or a new one dialed to it (falling back to the other members).
   * `options.affinity` scopes read-your-writes — a user or session id; left
   * out, checkouts share one pool-wide key.
   */
  async acquire(options = {}) {
    const affinity = options && options.affinity !== undefined ? options.affinity : null;
    let broke = 0;            // new connections that did not outlive discovery
    for (;;) {
      if (this.closed) throw new SkaidbError('pool is closed');
      const target = this._pick(affinity);
      const { conn: idle, stale } = this._takeIdle(target);
      for (const c of stale) c.end().catch(() => {});
      let conn = idle;
      if (conn === null) {
        conn = new Client(this._opts);
        conn._pool = this;
        await conn._connectVia(this._order(target));
        conn._poolEp = conn._connected;
        await this._discoverThrough(conn);
      } else {
        // An idle one: what its socket has to say is heard first.
        await conn._look();
      }
      // A connection the server closed while it sat idle still looks fine
      // locally, so validate before handing it out; discard and try again.
      if (!conn.isUsable()) {
        await conn.end().catch(() => {});
        // A new one that discovery broke — a member that takes the login
        // and then never answers SHOW ENDPOINTS — is replaced only so many
        // times: each failure counts against the member, so with another
        // member to go to the next dial goes there, and without one this
        // would dial for good.
        if (idle === null && ++broke >= CHECKOUT_ATTEMPTS) {
          throw new SkaidbError('every new connection broke during member discovery');
        }
        continue;
      }
      const m = this._members.get(conn._poolEp);
      if (m) m.inUse++;
      conn._poolAffinity = affinity;
      conn._poolOut = true;
      return conn;
    }
  }

  /**
   * Return a connection, closing it if it is broken, its member is ejected,
   * not ready or gone, the pool is full, a transaction() may still be open
   * on it, a stream left open still holds it, or it cannot be put back
   * into the pool's own session.
   */
  async release(conn) {
    const m = this._members.get(conn._poolEp);
    if (conn._poolOut) {
      conn._poolOut = false;
      if (m && m.inUse > 0) m.inUse--;
    }
    // Released while its transaction() is still running, or after one whose
    // clean-up ROLLBACK did not go through: the transaction may still be
    // open on the connection, and the next caller must not inherit it.
    const settled = conn._txn === null && !conn._txnRollbackFailed;
    // A stream the borrower left open holds the connection until it is
    // finished or closed, which may be never: pooled, the next borrower's
    // statements would wait behind it. Such a connection is closed too.
    const keep = () => !this.closed && settled && conn.isUsable() && m && this._usable(m)
      && this._idle.length < this.maxsize && conn._streams.size === 0;
    // What the borrower did to the session is undone: the next borrower
    // gets the pool's own. A connection that cannot be put back is not
    // pooled.
    if (keep() && await this._home(conn) && keep()) {
      this._idle.push(conn);
      return;
    }
    await conn.end().catch(() => {});
  }

  /**
   * Put a connection that comes back into the session every borrower
   * starts in: no transaction open, the pool's database — its `database`
   * option, or without one the database every new connection starts in —
   * no scan budget, no search wait and no consistency override. The
   * client's notes say
   * what its borrower changed, and only that is sent, so a borrower that
   * changed nothing costs no round trip; the statements go through the
   * client like any other, which clears the notes with them. Resolves to
   * whether the connection is there: one of them failing (an older server
   * has no SET CONSISTENCY DEFAULT; the connection went) means it is not.
   */
  async _home(conn) {
    const send = (sql) => this._bounded(conn, conn.query(sql));
    const home = this._database === null ? 'default' : this._database;
    const away = () => conn.database !== this._database && !(this._database === null && conn.database === home);
    try {
      // A transaction opened with a BEGIN statement and never ended: the
      // next borrower's statements must not join it.
      if (conn._handTxn !== null) await send('ROLLBACK');
      if (away()) {
        await send(useStatement(home));
        // The pool's own way of saying it: a re-dial enters the option's
        // database, and none when the pool names none.
        if (!away()) conn.database = this._database;
      }
      if (conn._settings.scanBudget !== null) await send('SET SCAN BUDGET DEFAULT');
      if (conn._settings.searchWait !== null) await send('SET SEARCH WAIT DEFAULT');
      if (conn._settings.consistency !== null) await send('SET CONSISTENCY DEFAULT');
    } catch (_) {
      return false;
    }
    return conn._handTxn === null && !away() && conn._settings.scanBudget === null
      && conn._settings.searchWait === null && conn._settings.consistency === null;
  }

  /**
   * Run `fn` with a checked-out connection, returning it however fn ends:
   * `withConnection(fn)` or `withConnection({ affinity }, fn)`.
   */
  async withConnection(a, b) {
    const [options, fn] = typeof a === 'function' ? [b, a] : [a, b];
    const conn = await this.acquire(options);
    try {
      return await fn(conn);
    } finally {
      await this.release(conn);
    }
  }

  /**
   * Run `body` in a transaction on ONE checked-out connection, held for the
   * whole transaction and returned afterwards: Client's transaction() with
   * the same rules, `body` getting that connection. `opts` is
   * { attempts = 3, begin = 'BEGIN', affinity? }, `affinity` as in
   * acquire(). Bad arguments are refused before a connection is checked out.
   *
   *   await pool.transaction(async (tx) => { await tx.query('UPDATE ...'); });
   */
  async transaction(body, opts) {
    transactionArgs(body, opts);
    const conn = await this.acquire(opts);
    try {
      return await conn.transaction(body, opts);
    } finally {
      await this.release(conn);
    }
  }

  /**
   * The members as the pool sees them, for monitoring: `endpoint` (what the
   * pool dials), `canonical` (the member's own name, once discovered),
   * `state` (`ready`, `ejected`, `resyncing`, `unreachable`, `unlisted`),
   * `latencyMs` (the round-trip average, null until measured), `inUse`,
   * `idle` and `seed`.
   */
  members() {
    const idle = new Map();
    for (const c of this._idle) idle.set(c._poolEp, (idle.get(c._poolEp) || 0) + 1);
    return [...this._members.values()].sort(byEndpoint).map((m) => ({
      endpoint: m.key,
      canonical: m.canonical,
      state: m.ejectedUntil !== null ? 'ejected' : m.listed,
      latencyMs: m.ewma,
      inUse: m.inUse,
      idle: idle.get(m.key) || 0,
      seed: m.seed,
    }));
  }

  /** Close the pool and every idle connection. Checked-out ones close on release. */
  async end() {
    this.closed = true;
    if (this._timer !== null) {
      clearInterval(this._timer);
      this._timer = null;
    }
    const idle = this._idle;
    this._idle = [];
    await Promise.all(idle.map((c) => c.end().catch(() => {})));
  }

  // -- choosing a member --

  _usable(m) {
    return m.ejectedUntil === null && m.listed === 'ready';
  }

  /**
   * The member this checkout should go to, or null for "any" (the random
   * policy, or no usable member at all).
   */
  _pick(affinity) {
    if (this._ryw > 0) {
      const hit = this._affinity.get(affinity);
      if (hit !== undefined) {
        const m = this._members.get(hit.key);
        if (performance.now() >= hit.until || !m) this._affinity.delete(affinity);
        else if (this._usable(m)) return m;
      }
    }
    const usable = [...this._members.values()].filter((m) => this._usable(m));
    if (usable.length === 0 || this._policy === 'random') return null;
    if (this._policy === 'round_robin') {
      usable.sort(byEndpoint);
      this._rr = (this._rr + 1) % usable.length;
      return usable[this._rr];
    }
    if (usable.length === 1) return usable[0];
    const i = Math.floor(Math.random() * usable.length);
    let j = Math.floor(Math.random() * (usable.length - 1));
    if (j >= i) j++;
    return this._score(usable[i]) <= this._score(usable[j]) ? usable[i] : usable[j];
  }

  _score(m) {
    // A member never measured, or not lately, scores 0: it is tried and
    // measured.
    if (m.ewma === null || performance.now() - m.lastSample > STALE_SAMPLE_MS) return 0;
    return m.ewma * (m.inUse + 1);
  }

  /**
   * Remove and return an idle connection (to `target`, or to any usable
   * member), plus the idle connections found to belong to members that are
   * no longer usable, for the caller to close.
   */
  _takeIdle(target) {
    const n = this._idle.length;
    const stale = [];
    let found = -1;
    for (let k = 0; k < n; k++) {
      const i = this._fifo ? k : n - 1 - k;
      const m = this._members.get(this._idle[i]._poolEp);
      if (!m || !this._usable(m)) { stale.push(i); continue; }
      if (target === null || m === target) { found = i; break; }
    }
    const conn = found >= 0 ? this._idle[found] : null;
    const drop = new Set(stale);
    if (found >= 0) drop.add(found);
    const staleConns = stale.map((i) => this._idle[i]);
    if (drop.size) this._idle = this._idle.filter((_, i) => !drop.has(i));
    return { conn, stale: staleConns };
  }

  /**
   * Endpoints to dial, best first: `first`, the other usable members in
   * random order, then the rest (resyncing/unreachable before ejected,
   * soonest re-admission first), with `exclude` (a key) moved last — a dial
   * never has nowhere to go while any member is configured.
   */
  _order(first = null, exclude = null) {
    const all = [...this._members.values()];
    const usable = shuffle(all.filter((m) => m !== first && this._usable(m)));
    const rest = all.filter((m) => m !== first && !this._usable(m)).sort((a, b) =>
      (a.ejectedUntil !== null) - (b.ejectedUntil !== null)
      || (a.ejectedUntil || 0) - (b.ejectedUntil || 0));
    const order = (first !== null ? [first] : []).concat(usable, rest);
    const i = exclude === null ? -1 : order.findIndex((m) => m.key === exclude);
    if (i >= 0 && order.length > 1) order.push(order.splice(i, 1)[0]);
    return order.map((m) => ({ host: m.host, port: m.port }));
  }

  // -- what connections report --

  /** A pooled connection re-dialing: the pool's order, the member it lost last. */
  _dialOrder(exclude) {
    return this._order(null, exclude);
  }

  _roundTrip(conn, ms) {
    const key = conn._connected;
    if (key !== conn._poolEp) {
      // The connection re-dialed to another member mid-checkout.
      if (conn._poolOut) {
        const old = this._members.get(conn._poolEp);
        if (old && old.inUse > 0) old.inUse--;
        const now = this._members.get(key);
        if (now) now.inUse++;
      }
      conn._poolEp = key;
    }
    const m = this._members.get(key);
    if (!m) return;
    m.errors = 0;
    m.recent.push(ms);
    if (m.recent.length > RECENT_SAMPLES) m.recent.shift();
    if (m.ewma === null) {
      m.firsts.push(ms);
      if (m.firsts.length >= EWMA_SEED_SAMPLES) {
        m.ewma = Math.min(...m.firsts);
        m.firsts = [];
      }
    } else {
      const cap = EWMA_CLAMP * Math.max(m.ewma, this._ejectFloor);
      m.ewma += EWMA_WEIGHT * (Math.min(ms, cap) - m.ewma);
    }
    m.samples++;
    m.lastSample = performance.now();
    // Only a member still in rotation can be ejected for latency: round trips
    // finishing on connections checked out before an ejection must not eject
    // it again (and double its backoff).
    if (this._usable(m) && m.ewma !== null && m.samples >= EWMA_MIN_SAMPLES && this._ejectFactor > 0) {
      const others = [];
      for (const o of this._members.values()) {
        if (o !== m && this._usable(o) && o.ewma !== null && o.samples >= EWMA_MIN_SAMPLES) {
          others.push(o.ewma);
        }
      }
      if (others.length) {
        others.sort((x, y) => x - y);
        const median = others[(others.length - 1) >> 1];   // the lower middle when even
        if (m.ewma > this._ejectFactor * median && m.ewma - median > this._ejectFloor) {
          this._eject(m, `latency ${m.ewma.toFixed(1)} ms vs median ${median.toFixed(1)} ms; `
            + `slowest of the last ${m.recent.length} round trips ${Math.max(...m.recent).toFixed(1)} ms`);
        }
      }
    }
  }

  _failed(key) {
    const m = this._members.get(key);
    if (!m) return;
    m.errors++;
    if (m.errors >= this._ejectErrors && m.ejectedUntil === null) {
      this._eject(m, `${m.errors} consecutive connection failures`);
    }
  }

  _closedOut(conn) {
    if (!conn._poolOut) return;
    conn._poolOut = false;
    const m = this._members.get(conn._poolEp);
    if (m && m.inUse > 0) m.inUse--;
  }

  _wrote(conn) {
    if (!(this._ryw > 0) || !conn._poolOut) return;
    const now = performance.now();
    if (this._affinity.size >= AFFINITY_SWEEP_AT) {
      for (const [k, v] of this._affinity) if (v.until <= now) this._affinity.delete(k);
    }
    this._affinity.set(conn._poolAffinity, { key: conn._connected, until: now + this._ryw });
  }

  // -- ejection and re-admission --

  /**
   * Take `m` out of rotation and close its idle connections — unless it is
   * the last usable member: a slow or flaky member beats none.
   */
  _eject(m, reason) {
    let other = false;
    for (const o of this._members.values()) if (o !== m && this._usable(o)) { other = true; break; }
    if (!other) return;
    const now = performance.now();
    if (now - m.readmittedAt > this._backoffMax) m.ejections = 0;   // healthy for a while: start over
    m.ejections++;
    m.ejectedUntil = now + this._backoffFor(m);
    const idle = this._idle.filter((c) => c._poolEp === m.key);
    if (idle.length) {
      this._idle = this._idle.filter((c) => c._poolEp !== m.key);
      for (const c of idle) c.end().catch(() => {});
    }
    // Listeners run on the next tick: one that throws must not fail the
    // statement that happened to report the ejection.
    process.nextTick(() => this.emit('eject', { endpoint: m.key, reason }));
    this._ensureMaintainer();
  }

  _backoffFor(m) {
    return Math.min(this._backoff * 2 ** Math.max(m.ejections - 1, 0), this._backoffMax);
  }

  /**
   * Start the background timer: it re-probes ejected members and refreshes
   * discovery. unref()'d, so it never holds the process open; end() stops it.
   */
  _ensureMaintainer() {
    if (this._timer === null && !this.closed) {
      this._timer = setInterval(() => this._maintain(), MAINTAIN_TICK_MS);
      this._timer.unref();
    }
  }

  _maintain() {
    if (this.closed) return;
    const now = performance.now();
    for (const m of this._members.values()) {
      if (m.ejectedUntil !== null && now >= m.ejectedUntil && !m.probing) {
        m.probing = true;
        this._probe(m).catch(() => { m.probing = false; });
      }
    }
    if (this._discover && !this._discoveryOff && !this._refreshing && now >= this._nextRefresh) {
      this._refreshing = true;
      this._refresh().catch(() => {}).then(() => { this._refreshing = false; });
    }
  }

  /**
   * Dial `m` alone and run one statement: success re-admits it (the probe
   * connection joins the idle set), failure ejects it again for twice as long.
   */
  async _probe(m) {
    let conn = null;
    let ok = false;
    try {
      conn = new Client(this._opts);
      await conn._connectVia([{ host: m.host, port: m.port }]);
      await this._bounded(conn, conn.query('SHOW DATABASES'));
      ok = conn.isUsable();
    } catch (_) {
      ok = false;
    }
    m.probing = false;
    if (this.closed) ok = false;
    if (ok) {
      m.ejectedUntil = null;
      m.errors = 0;
      m.resetLatency();
      m.readmittedAt = performance.now();
      process.nextTick(() => this.emit('readmit', { endpoint: m.key }));
      if (this._members.get(m.key) === m && this._idle.length < this.maxsize) {
        conn._pool = this;
        conn._poolEp = m.key;
        this._idle.push(conn);
        conn = null;
      }
    } else {
      m.ejections++;
      m.ejectedUntil = performance.now() + this._backoffFor(m);
    }
    if (conn !== null) await conn.end().catch(() => {});
  }

  /**
   * `promise`, a statement the pool itself runs on `conn`, failing `conn`
   * (as a transport timeout) if no answer comes within the connect timeout.
   */
  async _bounded(conn, promise) {
    const timer = setTimeout(
      () => conn._fail(new SkaidbError('no answer within the connect timeout')), this._answerTimeout);
    timer.unref();
    try {
      return await promise;
    } finally {
      clearTimeout(timer);
    }
  }

  // -- discovery --

  /**
   * Run discovery on a freshly dialed connection when the member it reached
   * has not named itself yet (once per member, so seeds given as host names
   * are matched to the endpoints the server reports).
   */
  async _discoverThrough(conn) {
    if (!this._discover || this._discoveryOff) return;
    const m = this._members.get(conn._poolEp);
    if (!m || m.canonical !== null) return;
    this._ensureMaintainer();
    await this._listThrough(conn);
  }

  async _refresh() {
    let conn;
    try {
      conn = await this.acquire();
    } catch (_) {
      this._nextRefresh = performance.now() + this._refreshInterval;
      return;
    }
    try {
      await this._listThrough(conn);
    } finally {
      await this.release(conn);
    }
  }

  async _listThrough(conn) {
    let res;
    try {
      res = await this._bounded(conn, conn.query({ text: 'SHOW ENDPOINTS', rowMode: 'array' }));
    } catch (e) {
      // A server that predates the statement answers an Error: keep the seeds.
      if (statementErrors.has(e)) this._discoveryOff = true;
      return;
    }
    if (res.rows.length === 0) {
      // A standalone server: no ring to learn, so keep the seeds and stop asking.
      this._discoveryOff = true;
      return;
    }
    this._applyListing(conn._poolEp, res.rows);
    let interval = this._refreshInterval;
    for (const m of this._members.values()) {
      if (m.listed === 'resyncing' || m.listed === 'unreachable') {
        interval = Math.min(interval, REFRESH_NOT_READY_MS);
        break;
      }
    }
    this._nextRefresh = performance.now() + interval;
  }

  /** Fold a non-empty `SHOW ENDPOINTS` answer ([endpoint, state, local] rows) in. */
  _applyListing(dialed, rows) {
    const listed = new Map();
    for (const [endpoint, state, local] of rows) {
      listed.set(endpoint, state);
      if (local) {
        const me = this._members.get(dialed);
        if (me) me.canonical = endpoint;
      }
    }
    // A member reported under the name of one already known (a seed given
    // as a host name) is that member, not a new one.
    const byName = new Map();
    for (const m of this._members.values()) {
      if (m.canonical !== null && (!byName.has(m.canonical) || m.seed)) byName.set(m.canonical, m);
    }
    for (const [key, m] of [...this._members]) {
      if (m.canonical !== null && byName.get(m.canonical) !== m) this._members.delete(key);  // a seed's duplicate
    }
    const seen = new Set();
    for (const [endpoint, reported] of listed) {
      let m = byName.get(endpoint);
      if (!m) {
        const ep = parseEndpoint(endpoint, this._port);
        m = this._members.get(`${ep.host}:${ep.port}`);
        if (!m) {
          m = new Member(ep, false);
          this._members.set(m.key, m);
        }
        m.canonical = endpoint;
      }
      const state = LISTED_STATES.includes(reported) ? reported : 'ready';
      if (state === 'ready' && m.listed !== 'ready') {
        // Back in rotation: measured afresh, like a re-admission.
        m.resetLatency();
        m.errors = 0;
      }
      m.listed = state;
      seen.add(m);
    }
    for (const [key, m] of [...this._members]) {
      if (seen.has(m) || (m.seed && m.canonical === null)) continue;   // listed, or a seed not identified yet
      if (m.seed) m.listed = 'unlisted';   // configured, but no longer a member
      else this._members.delete(key);
    }
  }
}

module.exports = { Client, Pool, SkaidbError, TransactionConflictError, CONSISTENCY };

// The pure pieces (value codec, parameter binding, framing helpers), exposed
// for the driver's own unit tests. Not part of the supported API: anything
// under `_internal` may change between minor versions without notice.
module.exports._internal = {
  Reader, decodeValue, encodeValue, bindParams, toQmark, quote, usedDatabase, sessionSetting,
  transactionStatement,
  decimalToString, formatUuid, encStr, u32le, resolveConsistency,
  DRAIN_BUDGET_BYTES, AUTH_MECHANISM, authStartFrame, parseAuthOutcome, scramProof,
  parseEndpoint, isWrite, memberFault,
};
