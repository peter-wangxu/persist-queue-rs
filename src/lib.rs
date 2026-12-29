//! `persist-queue` — a thread-safe, disk-based persistent queue for Rust.
//!
//! A faithful port of the Python [`persist-queue`](https://github.com/peter-wangxu/persist-queue)
//! library: every queue type, constructor option and method of the Python API
//! has a Rust counterpart here, with the on-disk formats kept identical so
//! that Rust and Python processes can share the same queue (provided both use
//! a serializer that exists in both languages: `json`, `msgpack` or `cbor`).
//!
//! # Queue types
//!
//! | Python                        | Rust                                       | Storage            |
//! |-------------------------------|--------------------------------------------|--------------------|
//! | `Queue`                       | [`Queue`]                                  | chunk files        |
//! | `AsyncQueue`                  | [`AsyncQueue`] (`async` feature)           | chunk files        |
//! | `SQLiteQueue` / `FIFOSQLiteQueue` | [`SQLiteQueue`] / [`FIFOSQLiteQueue`]  | SQLite (`sqlite`)  |
//! | `FILOSQLiteQueue`             | [`FILOSQLiteQueue`]                        | SQLite             |
//! | `UniqueQ`                     | [`UniqueQ`]                                | SQLite             |
//! | `PriorityQueue`               | [`PriorityQueue`]                          | SQLite             |
//! | `SQLiteAckQueue` / `FIFOSQLiteAckQueue` | [`SQLiteAckQueue`] / [`FIFOSQLiteAckQueue`] | SQLite |
//! | `FILOSQLiteAckQueue`          | [`FILOSQLiteAckQueue`]                     | SQLite             |
//! | `UniqueAckQ`                  | [`UniqueAckQ`]                             | SQLite             |
//! | `AsyncSQLiteQueue` (+FILO/Unique) | [`AsyncSQLiteQueue`] (+FILO/Unique) (`async`) | SQLite |
//! | `PDict`                       | [`PDict`]                                  | SQLite             |
//! | `MySQLQueue`                  | [`MySQLQueue`] (`mysql` feature)           | MySQL              |
//!
//! # Idiomatic API mapping
//!
//! Python's `block`/`timeout` keyword arguments become separate methods, and
//! the `Empty`/`Full` exceptions become [`Error::Empty`]/[`Error::Full`]:
//!
//! | Python                                   | Rust                                  |
//! |------------------------------------------|---------------------------------------|
//! | `q.get()`                                | `q.get()?`                            |
//! | `q.get(timeout=1.0)`                     | `q.get_timeout(Duration::from_secs(1))?` |
//! | `q.get(block=False)` / `get_nowait()`    | `q.try_get()?`                        |
//! | `q.put(item)` / `put_nowait(item)`       | `q.put(&item)?` / `q.try_put(&item)?` |
//! | `q.qsize()` / `q.empty()` / `q.full()`   | `q.len()` / `q.is_empty()` / `q.is_full()` |
//! | `q.size`, `len(q)`                       | `q.len()`                             |
//! | `q.get(raw=True)` → `{'pqid', 'data', …}`| `q.get_raw()?` → [`RawItem`]          |
//! | `q.get(id=7)`                            | `q.get_by_id(7)?`                     |
//! | `q.update(item, id=7)`                   | `q.update(7, &item)?`                 |
//! | `q.ack(item)` / `q.ack(id=7)`            | `q.ack_value(&item)?` / `q.ack(7)?`   |
//!
//! Items are typed at the call site rather than at the queue: anything that
//! implements `serde::Serialize` can be put, and the caller chooses the
//! target type when getting (`let s: String = q.get()?;`) — the same freedom
//! `pickle` gives Python.
//!
//! # Example
//!
//! ```no_run
//! use persist_queue::SQLiteQueue;
//!
//! let q = SQLiteQueue::new("mypath")?; // creates mypath/data.db
//! q.put("str1")?;
//! q.put("str2")?;
//! let s: String = q.get()?;
//! assert_eq!(s, "str1");
//! # Ok::<(), persist_queue::Error>(())
//! ```

#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod error;
pub mod queue;
pub mod serializers;

#[cfg(feature = "sqlite")]
pub mod pdict;
#[cfg(feature = "sqlite")]
pub mod priorityqueue;
#[cfg(feature = "sqlite")]
pub mod sqlackqueue;
#[cfg(feature = "sqlite")]
pub mod sqlbase;
#[cfg(feature = "sqlite")]
pub mod sqlqueue;

#[cfg(feature = "async")]
pub mod async_queue;
#[cfg(feature = "async")]
pub mod async_sqlqueue;

#[cfg(feature = "mysql")]
pub mod mysqlqueue;

pub use error::{Error, Result};
pub use queue::{Queue, QueueBuilder, QueueInfo};
pub use serializers::{DefaultSerializer, DeserializeOwned, Serializer};

#[cfg(feature = "sqlite")]
pub use pdict::{PDict, PDictBuilder};
#[cfg(feature = "sqlite")]
pub use priorityqueue::{PriorityQueue, PriorityQueueBuilder};
#[cfg(feature = "sqlite")]
pub use sqlackqueue::{
    AckEntry, AckStatus, FIFOSQLiteAckQueue, FILOSQLiteAckQueue,
    FILOSQLiteAckQueueBuilder, SqlAckQueue, SqlAckQueueBuilder, SQLiteAckQueue,
    SQLiteAckQueueBuilder, UniqueAckQ, UniqueAckQBuilder,
};
#[cfg(feature = "sqlite")]
pub use sqlbase::{Fifo, Filo, PriorityEntry, QueueEntry, RawItem, SqlFlavor, SQLiteBase, Unique};
#[cfg(feature = "sqlite")]
pub use sqlqueue::{
    FIFOSQLiteQueue, FILOSQLiteQueue, FILOSQLiteQueueBuilder, SqlQueue,
    SqlQueueBuilder, SQLiteQueue, SQLiteQueueBuilder, UniqueQ, UniqueQBuilder,
};

#[cfg(feature = "async")]
pub use async_queue::{AsyncQueue, AsyncQueueBuilder};
#[cfg(feature = "async")]
pub use async_sqlqueue::{
    AsyncFIFOSQLiteQueue, AsyncFILOSQLiteQueue, AsyncSqlQueue, AsyncSqlQueueBuilder, AsyncSQLiteQueue,
    AsyncUniqueQ,
};

#[cfg(feature = "mysql")]
pub use mysqlqueue::MySQLQueue;
