# persist-queue

[![CI](https://github.com/peter-wangxu/persist-queue-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/peter-wangxu/persist-queue-rs/actions/workflows/ci.yml)

A thread-safe, disk-persistent queue for Rust — a faithful port of the Python
[`persist-queue`](https://github.com/peter-wangxu/persist-queue) library.

Every queue type, constructor option and method of the Python API has a Rust
counterpart, and the on-disk formats are identical, so a Rust process and a
Python process can share the same queue directory or database file (use a
serializer that exists in both languages: `json`, `msgpack` or `cbor`).

## Queue types

| Python                                | Rust                                   | Storage            | Feature   |
|---------------------------------------|----------------------------------------|--------------------|-----------|
| `Queue`                               | [`Queue`]                              | chunk files        | —         |
| `AsyncQueue`                          | [`AsyncQueue`]                         | chunk files        | `async`   |
| `SQLiteQueue` / `FIFOSQLiteQueue`     | [`SQLiteQueue`] / [`FIFOSQLiteQueue`]  | SQLite             | `sqlite`  |
| `FILOSQLiteQueue`                     | [`FILOSQLiteQueue`]                    | SQLite             | `sqlite`  |
| `UniqueQ`                             | [`UniqueQ`]                            | SQLite             | `sqlite`  |
| `PriorityQueue`                       | [`PriorityQueue`]                      | SQLite             | `sqlite`  |
| `SQLiteAckQueue` / `FIFOSQLiteAckQueue` | [`SQLiteAckQueue`] / [`FIFOSQLiteAckQueue`] | SQLite     | `sqlite`  |
| `FILOSQLiteAckQueue`                  | [`FILOSQLiteAckQueue`]                 | SQLite             | `sqlite`  |
| `UniqueAckQ`                          | [`UniqueAckQ`]                         | SQLite             | `sqlite`  |
| `AsyncSQLiteQueue` (+FILO/Unique)     | [`AsyncSQLiteQueue`] (+FILO/Unique)    | SQLite             | `async`   |
| `PDict`                               | [`PDict`]                              | SQLite             | `sqlite`  |
| `MySQLQueue`                          | [`MySQLQueue`]                         | MySQL              | `mysql`   |

## Installation

```toml
[dependencies]
persist-queue = "0.1"            # default: sqlite + bincode
```

Requires Rust 1.89 or later (checked by the `msrv` CI job).

Feature flags:

| Feature   | Enables                                                     |
|-----------|-------------------------------------------------------------|
| `sqlite`  | every SQLite-backed queue and `PDict` (default)             |
| —         | the Python-compatible `Json` serializer is always available      |
| `bincode` | the default serializer (default)                            |
| `msgpack` | the Python-compatible `MsgPack` serializer                  |
| `cbor`    | the Python-compatible `Cbor` serializer                     |
| `async`   | `AsyncQueue` and the async SQLite queues (pulls in Tokio)   |
| `mysql`   | `MySQLQueue`                                                |
| `all`     | everything above                                            |

## Quick start

```rust
use persist_queue::{Error, Queue};

let q = Queue::new("mypath")?;          // creates mypath/{info,q00000}
q.put("a")?;
q.put("b")?;
let a: String = q.get()?;               // blocks until an item is available
q.task_done()?;                         // persists that "a" was consumed
q.join();                               // waits for every item to be task_done'd
```

```rust
use persist_queue::SQLiteQueue;

let q = SQLiteQueue::new("mypath")?;    // creates mypath/data.db
q.put("str1")?;
let id = q.put("str2")?;                // Some(row id)
let s: String = q.get()?;
```

```rust
use persist_queue::SQLiteAckQueue;

let q = SQLiteAckQueue::new("jobs")?;
q.put("resize")?;
let item = q.get_raw::<String>()?;      // item is now "in flight"
q.ack(item.pqid)?;                      // done — or nack() / ack_failed()
```

```rust
use persist_queue::{AsyncQueue, AsyncSQLiteQueue};

# async fn demo() -> persist_queue::Result<()> {
let q = AsyncQueue::new("mypath").await?;
q.put("a").await?;
let a: String = q.get().await?;

let q = AsyncSQLiteQueue::new("async.db").await?;
q.put("b").await?;
let b: String = q.get().await?;
# Ok(())
# }
```

## API mapping

Python's `block` / `timeout` keyword arguments become separate methods, and
the `Empty` / `Full` exceptions become `Error::Empty` / `Error::Full`:

| Python                                     | Rust                                              |
|--------------------------------------------|---------------------------------------------------|
| `q.get()`                                  | `q.get()?`                                        |
| `q.get(timeout=1.0)`                       | `q.get_timeout(Duration::from_secs(1))?`          |
| `q.get(block=False)` / `get_nowait()`      | `q.try_get()?`                                    |
| `q.put(item)` / `put_nowait(item)`         | `q.put(&item)?` / `q.try_put(&item)?`             |
| `q.qsize()` / `q.empty()` / `q.full()`     | `q.len()` / `q.is_empty()` / `q.is_full()`        |
| `q.get(raw=True)` → `{'pqid', 'data', …}`  | `q.get_raw()?` → `RawItem { pqid, timestamp, data }` |
| `q.get(id=7)`                              | `q.get_by_id(7)?`                                 |
| `q.update(item, id=7)`                     | `q.update(7, &item)?`                             |
| `q.ack(item)` / `q.ack(id=7)`              | `q.ack_value(&item)?` / `q.ack(7)?`               |
| `q.task_done()`                            | `q.task_done()?`                                  |
| `q.join()`                                 | `q.join()`                                        |
| `pd[key] = value` / `pd[key]` / `del pd[key]` | `pd.insert(key, &value)?` / `pd.get(key)?` / `pd.remove(key)?` |

Items are typed at the call site rather than at the queue: anything that
implements `serde::Serialize` can be put, and the caller picks the target
type when getting (`let s: String = q.get()?;`) — the same freedom `pickle`
gives Python.

### Constructors

Python keyword arguments map onto builders:

```rust
use persist_queue::SQLiteQueue;
use std::time::Duration;

// SQLiteQueue(path, name='jobs', multithreading=True, auto_commit=False)
let q = SQLiteQueue::builder("mypath")
    .name("jobs")?                 // validates the table-name suffix
    .multithreading(true)
    .timeout(Duration::from_secs(30))
    .auto_commit(false)
    .build()?;
```

```rust
// Queue(path, maxsize=100, chunksize=10, tempdir='/tmp', autosave=True)
let q = persist_queue::Queue::builder("mypath")
    .maxsize(100)
    .chunksize(10)
    .tempdir("/tmp")
    .autosave(true)
    .build()?;
```

```rust
// MySQLQueue(host, user, passwd, db_name, name='email', port=3307)
let q = persist_queue::MySQLQueue::builder("db.example.com", "user", "secret", "app")
    .name("email")?
    .port(3307)
    .build()?;
```

## Serializers

The queue is generic over a `Serializer`. The default is [`Bincode`], which
takes the place of Python's `pickle`: compact, fast and able to round-trip
any serde type. To share a queue with Python, pick a serializer that both
languages implement:

```rust
use persist_queue::serializers::Json;
use persist_queue::SQLiteQueue;

let q = SQLiteQueue::builder_with("shared", Json).build()?;
q.put(&"written by Rust")?;
```

```python
# Python, reading the same table
from persistqueue import SQLiteQueue
from persistqueue.serializers import json
q = SQLiteQueue('shared', serializer=json)
print(q.get())   # written by Rust
```

| Rust          | Python module                  | Stream framing                      |
|---------------|--------------------------------|-------------------------------------|
| `Bincode`     | *(replaces `pickle`)*          | 4-byte LE length prefix + body      |
| `Json`        | `persistqueue.serializers.json`| one `json.dumps(v) + "\n"` per line |
| `MsgPack`     | `persistqueue.serializers.msgpack` | 4-byte LE length prefix + body  |
| `Cbor`        | `persistqueue.serializers.cbor2`   | 4-byte LE length prefix + body  |

`Json` reproduces Python's `json.dumps` defaults byte for byte (`", "` /
`": "` separators, `ensure_ascii=True`), so even the `info` file of a file
queue is interchangeable. `MsgPack` encodes structs as maps (like Python
dicts) rather than positional arrays, for the same reason.

All three serializers are verified in both directions (Python writes → Rust
reads, Rust writes → Python reads) for both the file queue and the SQLite
queues, with strings, integers, floats, bools, `None`/`null`, arrays and
objects. One asymmetry to know about: Python's msgpack decoder returns
tuples for arrays (`use_list=False`), so a list written by Rust comes back
as a tuple in Python.

Implement the [`Serializer`] trait to plug in your own format.

## Behavior notes (inherited from Python)

These are deliberate, to keep the two implementations interchangeable:

* A file `Queue` dropped with unsaved tail positions does **not** flush them
  (at-least-once delivery); call `task_done()` or use `autosave(true)`.
* `task_done()` called more often than `put()` returns `Error::TaskDoneTooMany`.
* `UniqueQ::put` returns `Ok(None)` when an equal item is already queued.
* With `auto_commit=false`, a `FILOSQLiteQueue` serves rows oldest-first
  (Python's FILO class inherits the FIFO `_SQL_SELECT_WHERE`), and after a
  restart it serves the newest row first (the cursor is initialised from the
  FILO head select).
* `SQLiteAckQueue::ack(id)` returns `Some(id)` even when no such row exists;
  the `UPDATE` simply matches nothing.
* `UniqueAckQ` keeps a `UNIQUE (data)` constraint over the whole table, so an
  acked value cannot be re-queued until `clear_acked_data` removes its row.
* The async SQLite queues follow Python's `async_sqlqueue`: the database file
  is the path itself, tables are `queue` / `filo_queue` / `unique_queue`
  without a `_<name>` suffix, and with `auto_commit=false` a fetched row is
  deleted immediately while only the commit is deferred to `task_done()`.

## Examples

See [`examples/`](examples):

```sh
cargo run --example file_queue
cargo run --example sqlite_queue
cargo run --example ack_queue
cargo run --example priority_queue
cargo run --example pdict
cargo run --features async --example async_queue
```

## Testing

```sh
cargo test --all-features
```

The MySQL tests need a server; point them at one with
`PERSIST_QUEUE_MYSQL_URL=mysql://user:pass@host:3306/db` (they are skipped
otherwise).

CI (`.github/workflows/ci.yml`) runs on every push and pull request:

| Job         | What it does                                                                 |
|-------------|------------------------------------------------------------------------------|
| `lint`      | `rustfmt --check`, `clippy -D warnings` (with and without default features), `rustdoc -D warnings` |
| `msrv`      | `cargo check --all-features` on Rust 1.89, the declared minimum version |
| `features`  | builds 7 feature combinations, including `--no-default-features`             |
| `test`      | tests, doc tests and examples on stable, beta and nightly, against a MySQL 8.0 service (nightly is allowed to fail) |
| `coverage`  | `cargo llvm-cov`, uploaded to Codecov                                        |

## License

BSD-3-Clause, same as the original Python project.
