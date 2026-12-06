# OpenDB Node.js SDK

This addon calls OpenDB's own Rust database engine directly in process. The native
boundary uses the official `napi-rs/napi-rs` project's `napi-sys` 3.4.1, Node-API 8,
and handwritten Rust glue. It does not start a database server or a CLI.

Supports `:memory:`, `createIfMissing`, savepoints, `readSnapshot`, `pluck`/`raw`/`iterate`, `transactionFn`, ChaCha20-Poly1305 page encryption (`passphrase` or 32-byte `rawKey`), `busyTimeoutMs`, Zero-ETL Parquet/CSV/JSON queries, and Okapi BM25 FTS.

## Build and test

Use Rust stable and Node.js 22 or newer. This offline source profile supports
macOS and Linux; Windows is not yet supported by the SDK profile. The first
integration validation is on macOS ARM64.

```sh
cd bindings/node
node verify-vendor.cjs
node build.cjs
node --expose-gc --test ../../tests/bindings/node.test.cjs
```

No npm installation or crates.io download is needed. `build.cjs` invokes Cargo
only during compilation. Runtime uses the `.node` library. Keep `index.cjs`,
`worker.cjs`, and the platform's compiled `opendb.node` together.

Validation on macOS ARM64 with Node.js 26.13.0: release build and 10 integration
tests passed, along with Rust formatting, Clippy (`-D warnings`), vendored source
verification, and the runnable Node example. Tests cover i64 limits, REAL 1/-0,
transactions/reopen, handle types, getter reentry, huge sparse parameter arrays,
shared-memory rejection, cross-worker Rust cancellation, event-loop progress,
worker startup failure, garbage-collected resource release, and synchronous/worker
backup with exact value preservation, independent writes, FIFO, overwrite refusal,
and transaction rejection without discarding staged changes.

## Synchronous API

```js
const { Database, AsyncDatabase, float } = require('./bindings/node');
const db = Database.create('app.odb', { passphrase: 'secret', busyTimeoutMs: 500 });
db.exec('CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION)');
const insert = db.prepare('INSERT INTO users VALUES (?, ?, ?)');
insert.run(9007199254740993n, 'Peter', float(1));
console.log(db.prepare('SELECT * FROM users').all());
insert.close();
db.close();
```

`Database.open(path)` and `new Database(path)` open an existing file. Explicitly
close connections; native finalizers release resources if an object is collected,
but collection time is not deterministic. Closing rolls back an active transaction.
Statements can be closed independently. A statement keeps its JS database alive;
using it after either is closed throws. `transaction(fn)` accepts only synchronous
callbacks, commits on success, and rolls back on exceptions. `begin`, `commit`,
`rollback`, `checkpoint`, and `inTransaction` are also available.

`db.backup(destination)` validates the committed database and publishes a durable
standalone copy. It refuses to overwrite an existing destination and rejects an
active transaction without discarding its staged changes. Source and backup can
be reopened and modified independently. A failure after publication can leave the
destination present; check that destination before retrying with a new path.
The worker API exposes `await db.backup(destination)` in the same FIFO command
queue. Backup has no AbortSignal option; its publication/error semantics are those
of the Rust engine.

`execute(sql, parameters)` returns `{columns, rows, affectedRows, accessPath?}`.
Rows are arrays and preserve duplicate column labels. `statement.all(...params)`
returns objects and rejects duplicate labels; use aliases or array rows for those
queries. `statement.get(...)` returns the first object or `undefined`.
`statement.parameterCount` is a number. Prepared parameters are positional.

| JavaScript input | OpenDB value | JavaScript result |
| --- | --- | --- |
| `bigint` within signed i64 | Integer | `bigint`, always exact |
| Safe integer `number` | Integer | `bigint` |
| Nonintegral finite `number` | Float | `number` |
| `float(1)`, `float(-0)` | Float, including integral values | `number` |
| `null` | NULL | `null` |
| `boolean` | Boolean | `boolean` |
| `string` | Text | `string`, including embedded NUL |
| `Buffer`, `Uint8Array` | Blob, copied | independently owned `Buffer` |

Unsafe integer Numbers, out of range BigInts, nonfinite floats, `undefined`,
other typed arrays, and SharedArrayBuffer-backed blobs are rejected. Copy shared
memory into a private Buffer before calling this API. Native type tags distinguish
database and statement handles. A panic is contained at the native boundary and
poisons the affected connection; close it and reopen the file.
Parameter arrays are limited to 256 entries before native allocation or worker
serialization, matching the engine's SQL parameter limit.

## Worker API and cancellation

```js
const { AsyncDatabase } = require('./bindings/node');
const db = await AsyncDatabase.open('app.odb');
const controller = new AbortController();
try {
  console.log(await db.query('SELECT * FROM users', [], {signal: controller.signal}));
} finally {
  await db.close();
}
```

`AsyncDatabase` owns a dedicated Node worker. Native SQL runs there, leaving the
main event loop available. Commands on a connection execute in FIFO order.
`execute`, `exec`, `prepare`, prepared `run/execute/all/get`, transaction commands,
and `close` return promises. Use explicit `begin/commit/rollback` in async code and
avoid interleaving unrelated work in a transaction. The worker owns the connection
and prepared handles; no raw Rust pointers are sent through worker messages.

`query` accepts SELECT only and supports cooperative cancellation through a real
Rust cancellation token shared by the addon across workers. `AbortSignal` cancels
queued or running reads. `ODB_CANCELLED` is the stable cancellation error code.
An abort received before the promise settles discards an already computed read
result as well. Invalid signal objects reject the promise before allocating a
cancellation token.
Writes have no cancellation signal: a transaction commit is not interrupted by
terminating a worker. `close` queues behind pending work and then stops the worker.

Results are currently materialized. The cancellable SELECT path enforces the
engine defaults (16 MiB and 100,000 retained rows) in addition to its batch limits.
Use filtering, aggregation, and LIMIT for larger datasets. A future cursor API
will expose batches without collecting a full result. The synchronous API blocks
its calling thread; use `AsyncDatabase` for potentially long operations.

Errors have messages and `code` values such as `ODB_INVALID`, `ODB_IO`,
`ODB_LOCKED`, `ODB_CORRUPT`, `ODB_UNSUPPORTED`, `ODB_CANCELLED`, and `ODB_PANIC`.
Engine SQL support and file locking constraints apply unchanged.

## Vendored dependency

`vendor/provenance.json` pins the official source tree and each original Git blob
hash. Original source and MIT license are preserved verbatim. The adapted manifest
removes registry dependencies unused by the supported Unix direct-linking profile;
`dyn-symbols` and Windows are not part of that supported profile. The original
manifest is retained as `Cargo.toml.upstream`. The verification script checks all
original files and the adapted manifest. The native source is independently
workspace-scoped so the core's safe Rust lint policy remains unchanged.
