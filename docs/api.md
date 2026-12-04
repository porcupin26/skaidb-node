# API reference

```js
const { Client, Pool, SkaidbError, TransactionConflictError, CONSISTENCY } = require('@skaidb/client');
```

Everything is exported from the package root. Types for TypeScript are in
[`skaidb.d.ts`](../skaidb.d.ts); see [types.md](types.md).

## `new Client(options?)`

| Option | Type | Default | Meaning |
|---|---|---|---|
| `host` | `string` | `'localhost'` | Host to dial when `seeds` is not given. |
| `port` | `number` | `7000` | Port to dial; also the port for a seed given without one. |
| `seeds` | `string[]` | — | `['h1:7000', 'h2:7000', 'h3']`. Overrides `host`/`port`. Shuffled on every connect. |
| `user` | `string` | `'anonymous'` (`''` with certificate login) | User name. With `authMechanism: 'certificate'` it only asserts the identity (must equal the certificate's CN). |
| `password` | `string` | `''` | Password. Empty means anonymous; mutual authentication is skipped. |
| `database` | `string` | — | The session database: entered with `USE` after every (re)connect. A `USE` statement sent later replaces it for this client ([reconnect](#reconnect)). |
| `consistency` | `'ONE' \| 'QUORUM' \| 'ALL' \| 0 \| 1 \| 2` | `'QUORUM'` | Default for every statement on this client. Names are case-insensitive. |
| `connectTimeout` | `number` (ms) | `10000` | Per seed, covering the whole dial: TCP connect, TLS, the login handshake, Hello and `USE`. A seed that takes longer — one that accepts the connection and then says nothing included — fails with `connect timeout` and the next is tried. |
| `tls` | `boolean` | `false` | TLS with the system trust store. |
| `tlsCa` | `string` (path) | — | PEM CA bundle to verify the server against. Implies `tls`. |
| `tlsInsecure` | `boolean` | `false` | TLS without certificate verification. Implies `tls`. Development only. |
| `tlsServerName` | `string` | `'skaidb'` | SNI and verification name; must match a SAN on the server certificate. |
| `tlsClientCert` | `string` (path) | — | PEM client certificate presented in the TLS handshake. Needs `tlsClientKey`; implies `tls`. |
| `tlsClientKey` | `string` (path) | — | PEM private key of `tlsClientCert`. |
| `authMechanism` | `'scram' \| 'certificate'` | `'scram'` | `'certificate'` logs in with the client certificate (wire mechanism EXTERNAL): its Common Name is the user and no password is sent. Needs `tlsClientCert`/`tlsClientKey`. |

The constructor only stores the configuration; nothing is dialled until
`connect()`. It throws `SkaidbError` for an unknown `authMechanism`, a
`tlsClientCert` without `tlsClientKey` (or the reverse), and
`authMechanism: 'certificate'` without a client certificate.

A statement on a client that has not connected — `connect()` not called,
not resolved yet, or failed, in whichever way — rejects with
`SkaidbError('not connected: await connect() first')` and sends nothing; so
does `transaction()`, whose body does not run.

Public fields after construction: `host`, `port` (the endpoint most recently
dialled), `seeds` (parsed to `{ host, port }`), `user`, `password`,
`consistency` (resolved to `0 | 1 | 2`), `connectTimeout`, `tls`, `tlsCa`,
`tlsInsecure`, `tlsServerName`, `tlsClientCert`, `tlsClientKey`,
`authMechanism` (`'scram'` or `'certificate'`), `database` (the session
database the client goes back into after a re-dial: the option's, or the
one last entered with a `USE` statement; `null` for the server's default).

### `client.connect(): Promise<void>`

Shuffles the seeds and tries each until one connects and authenticates.
Then sends the Hello frame (driver name `nodejs`, version = the package
version; ignored by servers that predate it) and `USE "<database>"` if
`database` was given. Rejects with `SkaidbError('no reachable endpoint in
<seeds>: <last error>')` when every seed failed; the last error is the
connection's (`connect failed: …`, `connect timeout`) or the handshake's
(`authentication denied: …`, `server signature mismatch (mutual auth
failed)`). When a seed was reached and logged in to, and then refused the
session — the `database` does not exist there — `connect()` rejects with
that statement error itself, the server's message unchanged: the endpoint
was reachable, and what it answered is the reason.

Called again on a client that still has a connection, it dials a new one
and closes the one it replaces; a statement that was waiting for its answer
there rejects with `connection closed`. A call made while a `connect()` is
still running starts no second dial: it settles as that one does. After
`end()` it rejects with `connection is closed` and dials nothing.

### `client.query(text, values?)` · `client.query(config, values?)`

`config = { text, values?, consistency?, rowMode? }`. `config.values` wins
over the second argument. Returns `Promise<QueryResult>`:

| Field | Meaning |
|---|---|
| `command` | `'SELECT'` (rows), `'MUTATION'` (INSERT/UPDATE/DELETE), `'DDL'` (CREATE/DROP/USE/…), `'CALL'` (a procedure that EMITs). |
| `rowCount` | Rows returned for `SELECT`/`CALL`, rows affected for `MUTATION`, `null` for `DDL`. |
| `rows` | Row objects keyed by column name; with `rowMode: 'array'`, cell arrays in column order. |
| `fields` | `[{ name }]`, one per column (empty for non-row statements). |
| `columns` | Column names in order; present for row-producing statements. |
| `resultSets` | Only for `'CALL'`: every emitted set in order, each a `QueryResult`, the call's own result last. `rows`/`fields`/`columns`/`rowCount` mirror that last set. |

Behaviour:

- Statements on one client are serialized in call order; a call made while
  another (or a stream) is in flight waits.
- A broken connection is re-dialled before the statement is sent
  ([reconnect](#reconnect)).
- A statement error rejects with `SkaidbError(<server message>)` and leaves
  the connection usable. A message that starts with `transaction conflict:`
  rejects with its subclass
  [`TransactionConflictError`](#transactionconflicterror).

#### Parameters

Placeholders are `$1, $2, …`. Rules:

- A placeholder may be used more than once; missing ones (`$3` with two
  values) throw `no parameter for $3` before anything is sent. Extra values
  are ignored.
- `$N` inside a single-quoted string literal is text, not a placeholder.
- `?` is **not** a placeholder. With values given, a statement that contains
  a bare `?` (outside string literals) and no `$N` at all rejects with
  `this driver uses $1, $2 … placeholders; '?' is not a placeholder` before
  anything is sent, instead of the server's puzzling `statement expects N
  parameters, got 0`.
- With one or more values the statement is **prepared on the server** and
  executed with typed bindings; see [types.md](types.md) for the mapping.
  The server's parameter count must equal the number of placeholders used
  (`statement expects N parameters, got M`).
- Prepared statements are cached per connection by SQL text (240 entries).
  An id means something only on the connection that issued it, so the cache
  is emptied on every dial — the re-dial of a lost connection, and
  `connect()` called again — and each statement is prepared afresh there. A
  statement the full cache has no room for is prepared, run and closed each
  time (one more round trip), so a connection never uses up the 256
  statements the server keeps for it.
- When the server refuses to prepare the statement (DDL, `USE`, other
  session statements), the driver falls back to interpolating the same
  values as **correctly quoted SQL literals**: strings with `'` doubled,
  numbers as is, booleans `TRUE`/`FALSE`, `null`/`undefined` → `NULL`, `Date`
  → epoch milliseconds, `Buffer` → hex string. Arrays and objects cannot be
  bound this way (`cannot bind value of type object`). Only a refusal that
  is about the statement falls back: if the server has no statement slot
  left on the connection (`too many prepared statements …`), the call
  rejects with that error rather than run a preparable statement with
  literals.

### `client.batch(sql, rows, opts?): Promise<number>`

`rows` is an array of parameter arrays for `$1, $2, …`. The statement is
prepared once and executed once per row in a **single round-trip**; the
result is the total affected count.

- Rows autocommit individually. On the first failing row the server rejects
  the call with a message naming the row index and how many rows applied
  before it; those rows stay applied. Use idempotent statements.
- Each row must bind exactly the statement's parameter count.
- Only preparable statements (`SELECT`/`INSERT`/`UPDATE`/`DELETE`, and
  `EXPLAIN` of those) can be batched; others reject with `statement cannot be
  prepared, so it cannot be batched`.
- `opts = { consistency? }`; the default is the client's consistency.
- The whole request must fit one 64 MiB frame; split very large batches.
- `rows = []` resolves to `0` without a round-trip.

### `client.transaction(body, opts?): Promise<T>`

`opts = { attempts?: number, begin?: string }` (defaults `3`, `'BEGIN'`).
Runs `body` in a transaction on this connection and resolves to what `body`
returns. `body` is called with the client itself and may be async; `begin`
is the opening statement, sent verbatim — `'BEGIN'` on a standalone server,
`'BEGIN ATOMIC'` or `'BEGIN ATOMIC PARTITION (col = literal)'` on a cluster.

1. `attempts` below 1 (or a `body` that is not a function, or a `begin`
   that is not a string) rejects with a `SkaidbError` before anything is
   sent.
2. `begin` is sent. If it fails, that error is thrown: `body` never runs
   and nothing else is sent — without an open transaction every statement
   would autocommit on its own.
3. `body(client)` is awaited.
4. If `body` throws: `ROLLBACK` is sent, any error from the `ROLLBACK`
   itself is dropped, and `body`'s error is thrown unchanged. It is never
   run again for that, even when the error is a
   `TransactionConflictError`.
5. Otherwise `COMMIT` is sent.
   - It succeeds: the call resolves to `body`'s value.
   - It is refused with a `TransactionConflictError` and fewer than
     `attempts` runs were made: back to step 2 — `body` runs again from the
     start, so it must be safe to run more than once and should do nothing
     outside the database that a retry would repeat.
   - It is refused with a `TransactionConflictError` on the last run: that
     error is thrown.
   - It fails any other way: that error is thrown. No retry and no
     `ROLLBACK`; a failed `COMMIT` has ended the transaction.
6. There is no sleep or backoff between runs: a refused `COMMIT` means the
   other writer has already finished, and the next run reads the rows as
   they are now.

While the transaction is open the client does not [reconnect](#reconnect):
a statement that finds the connection gone — one of `body`'s, or the
`COMMIT` — rejects with `connection lost during a transaction` and is not
sent, and neither is a `ROLLBACK`. A statement in flight when the
connection dies rejects with the usual `connection lost` / `connection
closed`. Neither is retried. If the connection dies while the `COMMIT` is in
flight, the client cannot know whether it was applied.

A stream opened in `body` must be finished or closed before `body` returns
or throws; a `for await` loop does so on every way out. If one is still
open then — it holds the connection, so the `COMMIT` or `ROLLBACK` could
only wait behind it — the client closes the connection instead, which makes
the server drop the transaction, and `transaction()` rejects: with `body`'s
own error if it threw, otherwise with `the transaction body left a stream
open: COMMIT was not sent and the connection was closed (finish or close
every stream inside the body)`. It is not retried. The stream rejects if it
is resumed, a statement that was queued behind it rejects with `connection
lost during a transaction`, and the next statement
[reconnects](#reconnect).

The transaction is the connection's: every statement sent on this client
until it ends is part of it, whoever sends it. A second `transaction()` on a
client that has one running — from inside `body` too — rejects with `a
transaction is already running on this connection` before anything is sent.
Use a `Pool` (`pool.transaction()`) for transactions that run concurrently.

#### A transaction written by hand

`BEGIN … COMMIT` sent with `query()` (or `stream()`) is a transaction to the
client as well. It notes a statement the server accepted whose first word
is `BEGIN` — `BEGIN`, `BEGIN TRANSACTION`, `BEGIN ATOMIC …`, as one statement
of its own, any case, an optional trailing `;`, `--` comments allowed — and
the statement that is exactly `COMMIT [TRANSACTION]` or `ROLLBACK
[TRANSACTION]`, which ends the transaction once it is answered, with
success or with an error (a refused `COMMIT` has ended it too). The
statements `transaction()` sends are not noted: it keeps track of its own.

While such a transaction is open the client does not
[reconnect](#reconnect) either:

- the statement under which the connection is lost rejects with the usual
  `connection lost` / `connection closed`;
- every later statement — `query()`, `batch()`, `stream()`, a `BEGIN` or a
  `USE` included — rejects with `connection lost during a transaction` and
  is sent nowhere, also after a `connect()` by hand: a new connection has
  no transaction open, and the rest of this one would commit statement by
  statement;
- the application ends it: `ROLLBACK` resolves as the server's would (`{
  command: 'DDL', … }`) without being sent, since the server dropped the
  transaction with the connection, and `COMMIT` rejects with `connection
  lost during a transaction: COMMIT was not sent and nothing was
  committed`. After either the next statement re-dials as usual, back into
  the session's database and settings;
- a connection that goes while the `COMMIT` itself is in flight leaves the
  outcome unknown, and the `COMMIT` rejects with `connection lost under
  COMMIT: it is not known whether the transaction was committed (<the
  connection error>)`, that error being the `cause`. One that goes under
  the `ROLLBACK` rejects it with the connection error; the transaction is
  over all the same.

### `client.stream(sql, values?, opts?)` → `AsyncGenerator<Row>`

`opts = { values?, consistency?, rowMode? }`. Yields the statement's rows
one at a time while holding a single server chunk in memory. The server
executes a plain `SELECT` page by page, and no scan budget applies to a
streamed page (server ≥ 0.330; `EXPLAIN` says whether a statement pages).

- `values` bind `$1, $2, …` by the [same rules as `query()`](#parameters):
  typed bindings, a placeholder may repeat, `$N` inside a string literal is
  text, extra values are ignored, and a placeholder without a value (`no
  parameter for $N`) or a bare `?` rejects before anything is sent.
  `opts.values` wins over the argument, as `config.values` does for
  `query()`; `stream(sql, opts)` is the call without values.
- With at least one value bound, the statement and its typed values travel
  in one request, `OP_QUERY_STREAM_PARAMS` (server ≥ 0.330), with no
  prepare round trip. Only the statement kinds that can be prepared take
  values, and there is no client-side quoting fallback. A server older than
  0.330 rejects it with `server does not support parameterised streaming
  (skaidb >= 0.330): …`, a statement error that leaves the connection
  usable.
- Without values (none given, `[]`, or none that the text references) the
  request is the original `OP_QUERY_STREAM` with the SQL exactly as given,
  which every server with streaming understands; one without streaming
  answers `server does not support streaming: …`.
- `client.stream.columns` holds the column names once the header has
  arrived. The slot is on the method, not the iterator, so it describes the
  stream started most recently; so do `command`, `affected` and
  `resultSets` below.
- A non-row statement (INSERT, DDL, USE) yields nothing. Afterwards
  `client.stream.command` is `'MUTATION'` or `'DDL'`,
  `client.stream.affected` holds a mutation's affected-row count (`null`
  otherwise) and `client.stream.columns` is `null`. A row result sets
  `command` to `'SELECT'`.
- An error before any row rejects like `query()` would. An error after some
  rows (a node dying mid-scan, a scan budget tripping) is thrown from the
  iteration after those rows, which are valid; the connection stays usable.
- A `CALL` whose body EMITs result sets is answered with all of them in one
  frame, streamed or not. The stream yields the rows `query()` would return
  (the call's final result, the last set), `client.stream.command` is
  `'CALL'`, `client.stream.columns` that set's columns, and
  `client.stream.resultSets` holds every set in emission order, each a
  `QueryResult` exactly as under `query()`'s `resultSets` (`null` for every
  other statement). Nothing is left to drain, and the connection is free
  before the first row is yielded.
- `query()`/`batch()` calls made while a stream is open queue behind it
  (except behind such a `CALL`, whose exchange is already over).

#### The abandon rule

The connection is busy for the whole stream. Closing the iterator frees it:
`break`, `return` out of the loop, a throw from the loop body, or an explicit
`iterator.return()`. On an early close the driver:

1. reads the remaining frames out, up to 8 MB, leaving the socket at a
   request boundary — the connection is reused; or
2. past 8 MB, drops the connection (`isUsable()` becomes false) because
   transferring the rest would cost more than a reconnect — the next
   statement re-dials transparently.

An iterator that is dropped half-read without being closed keeps the
connection busy, and every statement queued behind it waits — until the
client is ended, when they reject with `connection is closed`.
JavaScript offers no finalizer to rescue this. Always consume or close.

### `client.subscribe(name, opts?)` → `AsyncGenerator<StreamEvent>`

`opts = { after?: string | null, pollMs?: number, signal?: AbortSignal }`
(defaults `null`, `500`, none).
Yields the events of the stream `name` (created with `CREATE STREAM`) forever,
as `{ id, op, k, ts, doc }`: `id` is the log position, `op` the operation,
`k` the key, `ts` a `Date`, `doc` the document. It runs
`SELECT id, op, k, ts, doc FROM _stream_<name> [WHERE id > $after] ORDER BY id LIMIT 500`
repeatedly, sleeping `pollMs` when a page is empty. Persist the last `id` and
pass it as `after` to resume. Push delivery is available over MQTT on
`$stream/<db>/<name>` with identical events.

- `id` is an opaque **string** that sorts in log order, such as
  `"00000001789857620741-0000000000-0902800000000000000100"`, never a
  number: `after: 0` would issue `WHERE id > 0`, which no id satisfies, and
  the subscription would yield nothing.
- Stopping: `break` out of the `for await`, call `.return()` on the
  iterator, or abort `signal`. Each ends the iteration within a tick while
  the iterator is idle in its poll sleep (the sleep is woken, not waited
  out), or as soon as the page fetch in flight completes. An aborted
  `signal` ends the iteration cleanly, with no error; a signal that is
  already aborted yields nothing and sends nothing.

### `client.setSearchWait(on): Promise<void>`

Sends `SET SEARCH WAIT ON` (`on` true) or `SET SEARCH WAIT DEFAULT` (`on`
false). With it on, the connection's `INSERT`, `UPDATE` and `DELETE`
outside a transaction answer only once their rows are searchable through
the full-text search indexes on the members holding them, up to the
statement timeout; a write to a table with no search index does not wait.
A write whose wait fell short rejects with `cluster error: search wait not
met: the write is applied, but N of M members holding "t" confirmed it
searchable within the statement timeout (K needed)`: the write is applied,
so only an idempotent statement is safe to run again. The helper and a
`SET SEARCH WAIT …` statement sent through `query()` or `stream()` are one
setting: it is noted when the server accepts it and given back to a
re-dialled connection ([Reconnect](#reconnect)), and a pool takes it off
before the next borrower. Rejects with the server's error when the server
refuses it, and then nothing is noted.

### `client.isUsable(): boolean`

`true` while connected, `false` after `end()` or once a transport error broke
the socket (until the next statement reconnects it).

### `client.end(): Promise<void>`

Closes the connection. Terminal: any later statement rejects with
`connection is closed` — also one that was waiting behind a stream that is
still open on the client, which no longer holds the others up. A statement
that is in flight when `end()` is called still gets its answer if the
server sends one; if the connection closes first, it rejects with
`connection is closed`.

### Reconnect

A transport failure (socket error or close) rejects the in-flight statement
with `connection lost` or `connection closed` and marks the client broken.
When the socket reported an error of its own (a reset, a broken pipe, a TLS
alert) the message is `connection lost: <that error's message>` — for
example `connection lost: read ECONNRESET` — and the socket's error is the
`SkaidbError`'s `cause`.
The next `query()`, `batch()` or `stream()` first re-dials — the full seed
walk, handshake, Hello, `USE` and the session's settings — then runs (except while a
transaction is open — [`transaction()`](#clienttransactionbody-opts-promiset)'s,
or [one opened with a `BEGIN` statement](#a-transaction-written-by-hand) —
which fails instead). The prepared-statement cache
is cleared. The driver never re-runs the failed statement: it may have
executed on the server, and retrying a write could duplicate it. A protocol
desync (an unexpected frame) is handled the same way: the connection is
dropped rather than reused misaligned. So is data found waiting on an idle
connection: between statements a server sends nothing, so those bytes
answer no request, and the statement goes out on a new connection instead
of reading them as its reply.

A connection that the server closed while the client was idle — a member
restart, a failover, an idle timeout — is found out before the next request
is written, so the statement re-dials and runs instead of failing on a
connection that died minutes ago. The close reaches the client as an event
of the socket; a connection that has been silent for more than a
millisecond is therefore given a turn of the event loop before a request
goes out on it (and before a pool hands it out), which costs no round trip
and delivers a close that arrived while the application kept the event
loop busy. Statements sent back to back are not delayed.

The session database survives the re-dial. A new connection starts in the
server's default database, so before anything else is sent on it the client
re-enters the database it was in: the `database` option, or the one last
entered with a `USE` statement. A `USE [DATABASE] <name>` the server
accepted is noted when it goes through `query()` or `stream()` as one
statement of its own — the name bare or in double quotes, an optional
trailing `;`; text the client cannot read as exactly that is left alone, and
`client.database` says what it holds. If the database cannot be entered on
the new connection, the statement rejects with the server's error for the
`USE` (`database "app" does not exist`), a statement error like any other,
and is not sent: it never runs in another database.

A `USE` is how the client gets out of such a database. When the statement
that re-dials is itself a `USE` the client can read, the new connection is
not put into the old database first — only the session's settings are sent
— and the `USE`'s own answer decides where the session is. If the server
refuses that `USE` too, the client stays where it was: the connection,
which is in neither database, is given up, and the next statement dials
again and fails as before.

So do the session's settings. `SET CONSISTENCY { ONE | QUORUM | ALL }` (an
override for every statement on the connection), `SET SCAN BUDGET ROWS
<n> [BYTES <n>]` and `SET SEARCH WAIT ON` (also sent by
`setSearchWait(true)`) are state of the connection too, and a new one has
none of them. The client notes the last statement of each kind the server
accepted — sent through `query()` or `stream()` as one statement of its
own, any case, an optional trailing `;`, `--` comments allowed — and sends
it again on a new connection, after the `USE` and before the statement:
first the `SET CONSISTENCY`, then the `SET SCAN BUDGET`, then the `SET
SEARCH WAIT ON`. `SET … DEFAULT` (and `SET SEARCH WAIT OFF`) clears the
note, so a setting that was cleared is not sent again. A setting whose
connection was lost under it rejects with the connection error and is not
noted; the driver never sends it again by itself. If the
server refuses one of them on the new connection the statement rejects
with that error and is not sent: it never runs at another consistency or
without the limit the application set.

## `new Pool(options?)`

All `Client` options plus the pool's own. `seeds` (or `host`/`port`) name
the starting members; the other `Client` options apply to every connection.
An unknown `loadBalancing` or `idleOrder`, `maxsize < 1` or
`ejectErrors < 1` throws a `SkaidbError`.

| Option | Type | Default | Meaning |
|---|---|---|---|
| `maxsize` | `number` | `10` | Connections kept **idle**. Checking out beyond it opens extra connections; the surplus is closed when released. |
| `loadBalancing` | `'random' \| 'round_robin' \| 'least_latency'` | `'random'` | `'random'`: any idle connection; a new one dials the usable members in random order. `'round_robin'`: the next usable member in endpoint order. `'least_latency'`: of two usable members picked at random, the one with the lower `latency × (checked-out + 1)`; a member not measured, or not in the last 2 s, scores 0. |
| `idleOrder` | `'lifo' \| 'fifo'` | `'lifo'` | The most recently returned idle connection first, or the longest idle. |
| `discover` | `boolean` | `false` | Members from `SHOW ENDPOINTS` (server ≥ 0.327) on the first connection to each member and every `refreshInterval` after (every 5 s while one is `resyncing`/`unreachable`). |
| `refreshInterval` | `number` (ms) | `60000` | Between discovery refreshes. |
| `readYourWrites` | `number` (ms) | `0` (off) | After a write, checkouts with the same `affinity` go to the member that took it for this long. |
| `ejectErrors` | `number` | `3` | Consecutive transport failures that eject a member. |
| `ejectLatencyFactor` | `number` | `3` | Eject a member whose average is above this × the other usable members' median (`0` disables)… |
| `ejectLatencyFloor` | `number` (ms) | `50` | …and more than this above it. |
| `ejectBackoff` | `number` (ms) | `5000` | How long an ejection lasts, doubled per repeat. |
| `ejectBackoffMax` | `number` (ms) | `60000` | The backoff's cap; a member healthy this long after a re-admission starts over at `ejectBackoff`. |

| Member | Meaning |
|---|---|
| `pool.acquire(options?): Promise<Client>` | An idle connection to the member the policy picks, validated with `isUsable()` after its socket's pending events were heard (one the server closed while it sat idle is discarded and the next tried), or one freshly dialed to it — a failed dial falls through to the other usable members, then to the unusable ones. `options.affinity` (any value; a user or session id) scopes `readYourWrites`; without it checkouts share one pool-wide key. Rejects with `pool is closed` after `end()`, with `no reachable endpoint in …` when no member can be dialed, with the server's own error when a member was reached and refused the session (the pool's `database` does not exist), and with `every new connection broke during member discovery` when, with `discover`, three new connections in a row were lost to a member that takes the login and never answers `SHOW ENDPOINTS`. |
| `pool.release(conn): Promise<void>` | Returns a connection; closes it instead when it is broken, its member is ejected, not `ready` or gone, the pool is closed, `maxsize` idle connections already exist, a `transaction()` may still be open on it (one still running, or one whose `ROLLBACK` failed), or a stream the borrower opened on it was neither finished nor closed (it would keep the next borrower's statements waiting). Before it is pooled, a connection is put back into the pool's own session, the one every borrower starts in — the pool's `database` (without the option: `default`, where every new connection starts), no scan budget, no search wait, no consistency override, no transaction open: a transaction the borrower opened with a `BEGIN` statement and did not end gets `ROLLBACK`, a `USE` gets `USE "<the pool's database>"`, a `SET SCAN BUDGET` gets `SET SCAN BUDGET DEFAULT`, a `SET SEARCH WAIT ON` (or `setSearchWait(true)`) gets `SET SEARCH WAIT DEFAULT`, a `SET CONSISTENCY` gets `SET CONSISTENCY DEFAULT`, in that order and only the ones the borrower made necessary. If one of them fails (a server before 0.349 refuses `SET CONSISTENCY DEFAULT`) the connection is closed instead. |
| `pool.withConnection(fn)` · `pool.withConnection(options, fn)`: `Promise<T>` | `acquire(options)`, run `fn(conn)`, `release()` however `fn` ends. |
| `pool.transaction(body, opts?): Promise<T>` | [`client.transaction(body, opts)`](#clienttransactionbody-opts-promiset) on one checked-out connection: checked out once, held for every statement and every run, released however it ends. `body` gets that connection. `opts = { attempts?, begin?, affinity? }`, `affinity` as in `acquire()`. Bad arguments reject before a connection is checked out. |
| `pool.members(): PoolMember[]` | One entry per member, in endpoint order: `endpoint` (what the pool dials), `canonical` (the member's own name once discovered, else `null`), `state` (`'ready'`, `'ejected'`, `'resyncing'`, `'unreachable'`, `'unlisted'`), `latencyMs` (round-trip average, `null` until measured), `inUse`, `idle`, `seed`. |
| `pool.end(): Promise<void>` | Closes every idle connection and stops the probe/discovery timer; checked-out ones close on release. |
| `pool.maxsize`, `pool.closed` | The configured bound; whether `end()` was called. |

`Pool` is an `EventEmitter`. It emits `'eject'` with `{ endpoint, reason }`
when it takes a member out of rotation and `'readmit'` with `{ endpoint }`
when a probe lets it back in. Listeners run on a later tick.

### How the pool balances

The rules are shared by every skaidb driver
([PROTOCOL.md §6.1](https://skaidb.org/docs/PROTOCOL.html#61-balancing-a-pool-across-members)):

- **Latency.** Per member, an exponentially weighted average of request
  round trips (send to the first response frame). The fastest of the
  member's first three round trips seeds it: a round trip is only ever
  lengthened — by the member, the network or the client itself (an event
  loop blocked while the application starts, say) — so one or two slow
  first statements cannot set it. From then on each sample moves it 5 % of
  the way, and no sample counts for more than 10 × the larger of the
  average and `ejectLatencyFloor`. Until its average is seeded a member
  counts as not measured (`latencyMs` is `null`).
- **Ejection.** A member is ejected — no new connections, its idle ones
  closed — after `ejectErrors` consecutive transport failures (a failed
  dial, an I/O error mid-request, a capacity refusal; not a statement error
  or a login refused for its credentials), or when, with at least 10
  samples on it and on another usable member, its average is above
  `ejectLatencyFactor` × the median of the other usable members' averages
  (the lower middle when even) and more than `ejectLatencyFloor` above it.
  The last usable member is never ejected. A latency ejection's `reason`
  gives the member's average, the median it was compared with and the
  slowest of its last 10 round trips (`latency 516.3 ms vs median 0.2 ms;
  slowest of the last 10 round trips 900.0 ms`), which tells a slow member
  from one slow statement.
- **Re-admission.** When the backoff is up, a background timer
  (`unref()`'d, so it never keeps the process alive) dials the member alone
  and runs `SHOW DATABASES`: success re-admits it with a fresh average and
  its errors cleared, and the probe connection joins the idle set; failure
  ejects it again for twice as long. The pool's own statements (the probe,
  `SHOW ENDPOINTS`) give up after `connectTimeout`.
- **Discovery.** A listed endpoint the pool does not know becomes a member;
  a discovered member missing from a later listing is dropped; a seed is
  never dropped (a seed whose member left the ring is `unlisted`), and a
  seed given as a host name is matched to the endpoint the server reports
  rather than counted twice. A member that turns `ready` again starts with a
  fresh latency average. A server that answers `SHOW ENDPOINTS` with an
  error (older than the statement) or with no rows (a standalone server)
  turns discovery off and the seeds stay as they are. A member that does
  not answer it within `connectTimeout` costs the checkout that connection
  and counts as a transport failure of the member; after three such
  connections in a row the checkout rejects instead of dialling on.
- **Read-your-writes.** A statement counts as a write unless its first
  keyword (after whitespace, comments and opening parentheses) is `SELECT`,
  `SHOW`, `EXPLAIN`, `DESCRIBE`, `DESC`, `VALUES`, `WITH` or `USE`. After a
  write succeeds on a connection checked out under a key, checkouts under
  that key go to the same member until the window ends, unless it is
  ejected or not `ready`.

A connection checked out with `acquire()` is an ordinary `Client`: the same
serialization, streaming, transaction and reconnect rules apply — except that a pooled
connection re-dials in the pool's order (usable members first, the one it
just lost last) instead of walking the shuffled seeds.

## `SkaidbError`

`class SkaidbError extends Error`. Every error the driver raises — statement
errors carrying the server's message, protocol and codec errors, connection
and authentication errors, binding errors — is an instance. Node's own
socket errors are wrapped (`connect failed: <message>`).

## `TransactionConflictError`

`class TransactionConflictError extends SkaidbError`. A statement error
whose message starts with `transaction conflict:`, which is how the server
refuses a `COMMIT` when another writer changed a row the transaction writes
after its `BEGIN` (a standalone server ≥ 0.346.0). Only that prefix is
matched; `message` is the server's message, unchanged. Nothing was applied,
the transaction is over, and the connection is back in autocommit and stays
usable, so running the whole transaction again from `BEGIN` is safe —
[`transaction()`](#clienttransactionbody-opts-promiset) does.

It is raised wherever a statement error is: `query()` with or without
values, `batch()` and `stream()`. Code that catches `SkaidbError` keeps
catching it. Like every statement error it leaves the connection open, does
not trigger a reconnect and does not count against a pool member's health.

## `CONSISTENCY`

`{ ONE: 0, QUORUM: 1, ALL: 2 }`. Anywhere a consistency is accepted, a name
(any case) or one of these numbers works.

## Hello and the `drivers` table

After each successful handshake the driver identifies itself to the server
(`client_name = 'nodejs'`, `client_version = <package version>`), which
appears in the server's `drivers` table. A server without this opcode answers
with an error that the driver ignores.

## Wire protocol

The driver implements the binary protocol specified at
<https://skaidb.org/docs/PROTOCOL.html>: big-endian length-prefixed frames,
the four-frame SCRAM-SHA-256 handshake with mutual authentication, opcodes
`QUERY`, `PREPARE`, `EXECUTE`, `QUERY_STREAM`, `QUERY_STREAM_PARAMS`,
`EXECUTE_BATCH` and `HELLO`, and the self-describing value encoding.
