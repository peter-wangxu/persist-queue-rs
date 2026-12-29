//! Asynchronous SQLite-backed queues — port of `persistqueue.async_sqlqueue`.
//!
//! The blocking `rusqlite` calls are run on Tokio's blocking pool, so the
//! async runtime is never stalled by disk I/O. The SQL, table names and
//! `auto_commit` semantics follow the Python async module, which differs
//! slightly from its synchronous sibling:
//!
//! * the database file is `path` itself (no `data.db` inside a directory);
//! * tables are plain `queue`, `filo_queue` and `unique_queue` (no `_<name>`
//!   suffix), so a sync and an async queue do **not** share a table;
//! * with `auto_commit=false` a fetched row is deleted right away and only
//!   the commit is deferred to `task_done`.
//!
//! ```no_run
//! # async fn demo() -> persist_queue::Result<()> {
//! use persist_queue::AsyncSQLiteQueue;
//!
//! let q = AsyncSQLiteQueue::new("async.db").await?;
//! q.put("a").await?;
//! let id = q.put("b").await?.unwrap();
//! assert_eq!(q.get_by_id::<String>(id).await?, "b");
//! # Ok(())
//! # }
//! ```

use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rusqlite::{params, Connection};
use serde::Serialize;
use tokio::sync::{Mutex, Notify};

use crate::error::{Error, Result};
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{
    is_unique_violation, now_timestamp, optional, Fifo, Filo, RawItem, SqlFlavor, Unique,
};

/// Asynchronous SQLite queue with the table layout selected by `F`.
pub struct AsyncSqlQueue<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    conn: Arc<Mutex<Connection>>,
    serializer: S,
    auto_commit: bool,
    action: Arc<Mutex<()>>,
    put_event: Notify,
    _flavor: PhantomData<F>,
}

/// Builder for [`AsyncSqlQueue`].
#[derive(Debug, Clone)]
pub struct AsyncSqlQueueBuilder<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    path: std::path::PathBuf,
    auto_commit: bool,
    serializer: S,
    _flavor: PhantomData<F>,
}

impl<S: Serializer, F: SqlFlavor> AsyncSqlQueueBuilder<S, F> {
    /// Start from the database file path with `auto_commit=true`.
    pub fn new(path: impl Into<std::path::PathBuf>, serializer: S) -> Self {
        AsyncSqlQueueBuilder {
            path: path.into(),
            auto_commit: true,
            serializer,
            _flavor: PhantomData,
        }
    }

    /// Commit on every write (`true`) or defer commits to `task_done`.
    pub fn auto_commit(mut self, auto_commit: bool) -> Self {
        self.auto_commit = auto_commit;
        self
    }

    /// Swap in a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> AsyncSqlQueueBuilder<S2, F> {
        AsyncSqlQueueBuilder {
            path: self.path,
            auto_commit: self.auto_commit,
            serializer,
            _flavor: PhantomData,
        }
    }

    /// Open (or create) the database.
    pub async fn build(self) -> Result<AsyncSqlQueue<S, F>> {
        AsyncSqlQueue::init(self).await
    }
}

/// Asynchronous FIFO queue (`queue` table).
pub type AsyncSQLiteQueue<S = DefaultSerializer> = AsyncSqlQueue<S, Fifo>;
/// Alias of [`AsyncSQLiteQueue`].
pub type AsyncFIFOSQLiteQueue<S = DefaultSerializer> = AsyncSqlQueue<S, Fifo>;
/// Asynchronous FILO queue (`filo_queue` table).
pub type AsyncFILOSQLiteQueue<S = DefaultSerializer> = AsyncSqlQueue<S, Filo>;
/// Asynchronous queue that drops duplicates (`unique_queue` table).
pub type AsyncUniqueQ<S = DefaultSerializer> = AsyncSqlQueue<S, Unique>;

impl<S: Serializer, F: SqlFlavor> AsyncSqlQueue<S, F> {
    /// Open (or create) a queue with a custom serializer.
    pub async fn with_serializer(path: impl AsRef<Path>, serializer: S) -> Result<Self> {
        AsyncSqlQueueBuilder::new(path.as_ref(), serializer)
            .build()
            .await
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(
        path: impl Into<std::path::PathBuf>,
        serializer: S,
    ) -> AsyncSqlQueueBuilder<S, F> {
        AsyncSqlQueueBuilder::new(path, serializer)
    }

    async fn init(cfg: AsyncSqlQueueBuilder<S, F>) -> Result<Self> {
        let auto_commit = cfg.auto_commit;
        let conn = tokio::task::spawn_blocking(move || -> Result<Connection> {
            let conn = Connection::open(&cfg.path)?;
            conn.busy_timeout(Duration::from_secs(10))?;
            conn.pragma_update(None, "journal_mode", "WAL")?;
            conn.execute_batch(&create_sql::<F>())?;
            if !auto_commit {
                conn.execute_batch("BEGIN")?;
            }
            Ok(conn)
        })
        .await
        .map_err(join_err)??;
        Ok(AsyncSqlQueue {
            conn: Arc::new(Mutex::new(conn)),
            serializer: cfg.serializer,
            auto_commit,
            action: Arc::new(Mutex::new(())),
            put_event: Notify::new(),
            _flavor: PhantomData,
        })
    }

    /// Whether writes commit immediately.
    pub fn auto_commit(&self) -> bool {
        self.auto_commit
    }

    /// Put an item at the end of the queue and return its row id.
    ///
    /// Returns `Ok(None)` for a [`AsyncUniqueQ`] when an equal item is
    /// already in the table.
    pub async fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        let data = self.serializer.dumps(item)?;
        let _action = self.action.lock().await;
        let conn = self.conn.clone();
        let auto_commit = self.auto_commit;
        let id = tokio::task::spawn_blocking(move || -> Result<Option<i64>> {
            let conn = conn.blocking_lock();
            let inserted = conn.execute(&insert_sql::<F>(), params![data, now_timestamp()]);
            match inserted {
                Ok(_) => {
                    if !auto_commit {
                        conn.execute_batch("COMMIT; BEGIN")?;
                    }
                    Ok(Some(conn.last_insert_rowid()))
                }
                Err(e) if F::UNIQUE && is_unique_violation(&e) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
        .await
        .map_err(join_err)??;
        if id.is_some() {
            self.put_event.notify_waiters();
        }
        Ok(id)
    }

    /// Alias of [`AsyncSqlQueue::put`]; SQL queues are unbounded.
    pub async fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.put(item).await
    }

    /// Remove and return the next item, waiting until one is available.
    pub async fn get<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(self.get_inner(None, None).await?.data)
    }

    /// Remove and return the next item, or [`Error::Empty`] after `timeout`.
    pub async fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        Ok(self.get_inner(Some(timeout), None).await?.data)
    }

    /// Remove and return the next item, or [`Error::Empty`] if none.
    pub async fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(self.get_inner(Some(Duration::ZERO), None).await?.data)
    }

    /// Like [`AsyncSqlQueue::get`] but also returns the row id and timestamp.
    pub async fn get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        self.get_inner(None, None).await
    }

    /// Like [`AsyncSqlQueue::get_timeout`] with `raw=True`.
    pub async fn get_raw_timeout<T: DeserializeOwned>(
        &self,
        timeout: Duration,
    ) -> Result<RawItem<T>> {
        Ok(self.get_inner(Some(timeout), None).await?.data)
    }

    /// Like [`AsyncSqlQueue::try_get`] with `raw=True`.
    pub async fn try_get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        Ok(self.get_inner(Some(Duration::ZERO), None).await?.data)
    }

    /// Fetch (and remove) the row with the given id.
    pub async fn get_by_id<T: DeserializeOwned>(&self, id: i64) -> Result<T> {
        Ok(self.get_inner(Some(Duration::ZERO), Some(id)).await?.data)
    }

    /// Like [`AsyncSqlQueue::get_by_id`] with `raw=True`.
    pub async fn get_by_id_raw<T: DeserializeOwned>(&self, id: i64) -> Result<RawItem<T>> {
        Ok(self.get_inner(Some(Duration::ZERO), Some(id)).await?.data)
    }

    /// Replace the data of row `id`.
    pub async fn update<T: ?Sized + Serialize>(&self, id: i64, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        let conn = self.conn.clone();
        let auto_commit = self.auto_commit;
        tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = conn.blocking_lock();
            conn.execute(&update_sql::<F>(), params![data, id])?;
            if !auto_commit {
                conn.execute_batch("COMMIT; BEGIN")?;
            }
            Ok(())
        })
        .await
        .map_err(join_err)??;
        Ok(id)
    }

    /// Replace the data of the row a [`RawItem`] refers to.
    pub async fn update_raw<T: Serialize>(&self, raw: &RawItem<T>) -> Result<i64> {
        self.update(raw.pqid, &raw.data).await
    }

    /// Commit the pending transaction (only meaningful with `auto_commit=false`).
    pub async fn task_done(&self) -> Result<()> {
        if !self.auto_commit {
            let conn = self.conn.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                conn.blocking_lock().execute_batch("COMMIT; BEGIN")?;
                Ok(())
            })
            .await
            .map_err(join_err)??;
        }
        Ok(())
    }

    /// Number of rows in the table.
    pub async fn len(&self) -> Result<u64> {
        let conn = self.conn.clone();
        let n = tokio::task::spawn_blocking(move || -> Result<i64> {
            let conn = conn.blocking_lock();
            Ok(conn.query_row(&count_sql::<F>(), [], |r| r.get(0))?)
        })
        .await
        .map_err(join_err)??;
        Ok(n.max(0) as u64)
    }

    /// `true` when the table holds no rows.
    pub async fn is_empty(&self) -> Result<bool> {
        Ok(self.len().await? == 0)
    }

    /// SQL queues are unbounded, so this is always `false`.
    pub async fn is_full(&self) -> bool {
        false
    }

    /// Close the database connection.
    pub async fn close(&self) {
        let conn = self.conn.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            let conn = std::mem::replace(&mut *guard, Connection::open_in_memory().unwrap());
            let _ = conn.close();
        })
        .await;
    }

    async fn get_inner<T: DeserializeOwned>(
        &self,
        timeout: Option<Duration>,
        rowid: Option<i64>,
    ) -> Result<RawItem<T>> {
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        loop {
            let row = self.pop_row(rowid).await?;
            if let Some(raw) = row {
                return Ok(raw);
            }
            // A row id that does not exist can never appear later.
            if rowid.is_some() {
                return Err(Error::Empty);
            }
            let notified = self.put_event.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match deadline {
                None => notified.await,
                Some(d) => {
                    let remaining = d.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Empty);
                    }
                    if tokio::time::timeout(remaining, notified).await.is_err() {
                        return Err(Error::Empty);
                    }
                }
            }
        }
    }

    async fn pop_row<T: DeserializeOwned>(&self, rowid: Option<i64>) -> Result<Option<RawItem<T>>> {
        let _action = self.action.lock().await;
        let conn = self.conn.clone();
        let auto_commit = self.auto_commit;
        let row = tokio::task::spawn_blocking(move || -> Result<Option<(i64, Vec<u8>, f64)>> {
            let conn = conn.blocking_lock();
            let sql = match rowid {
                Some(_) => select_where_sql::<F>(),
                None => select_head_sql::<F>(),
            };
            let row: Option<(i64, Vec<u8>, f64)> = match rowid {
                Some(id) => optional(conn.query_row(&sql, params![id], row_to_tuple))?,
                None => optional(conn.query_row(&sql, [], row_to_tuple))?,
            };
            if let Some((id, _, _)) = &row {
                conn.execute(&delete_sql::<F>(), params![id])?;
                if !auto_commit {
                    conn.execute_batch("COMMIT; BEGIN")?;
                }
            }
            Ok(row)
        })
        .await
        .map_err(join_err)??;
        match row {
            Some((pqid, data, timestamp)) => Ok(Some(RawItem {
                pqid,
                timestamp,
                data: self.serializer.loads(&data)?,
            })),
            None => Ok(None),
        }
    }
}

macro_rules! default_ctor {
    ($queue:ty, $flavor:ty) => {
        impl $queue {
            /// Open (or create) a queue with the default serializer.
            pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
                Self::with_serializer(path, DefaultSerializer::default()).await
            }

            /// Start building a queue with the default serializer.
            pub fn builder(
                path: impl Into<std::path::PathBuf>,
            ) -> AsyncSqlQueueBuilder<DefaultSerializer, $flavor> {
                AsyncSqlQueueBuilder::new(path, DefaultSerializer::default())
            }
        }
    };
}
default_ctor!(AsyncSqlQueue<DefaultSerializer, Fifo>, Fifo);
default_ctor!(AsyncSqlQueue<DefaultSerializer, Filo>, Filo);
default_ctor!(AsyncSqlQueue<DefaultSerializer, Unique>, Unique);

fn create_sql<F: SqlFlavor>() -> String {
    let unique = if F::UNIQUE { ", UNIQUE (data)" } else { "" };
    format!(
        "CREATE TABLE IF NOT EXISTS {} (_id INTEGER PRIMARY KEY AUTOINCREMENT, data BLOB, timestamp FLOAT{unique})",
        F::TABLE
    )
}

fn insert_sql<F: SqlFlavor>() -> String {
    format!("INSERT INTO {} (data, timestamp) VALUES (?, ?)", F::TABLE)
}

fn select_head_sql<F: SqlFlavor>() -> String {
    let order = if F::REVERSE { "DESC" } else { "ASC" };
    format!(
        "SELECT _id, data, timestamp FROM {} ORDER BY _id {order} LIMIT 1",
        F::TABLE
    )
}

fn select_where_sql<F: SqlFlavor>() -> String {
    format!(
        "SELECT _id, data, timestamp FROM {} WHERE _id = ?",
        F::TABLE
    )
}

fn update_sql<F: SqlFlavor>() -> String {
    format!("UPDATE {} SET data = ? WHERE _id = ?", F::TABLE)
}

fn delete_sql<F: SqlFlavor>() -> String {
    format!("DELETE FROM {} WHERE _id = ?", F::TABLE)
}

fn count_sql<F: SqlFlavor>() -> String {
    format!("SELECT COUNT(*) FROM {}", F::TABLE)
}

fn row_to_tuple(r: &rusqlite::Row<'_>) -> rusqlite::Result<(i64, Vec<u8>, f64)> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}

fn join_err(e: tokio::task::JoinError) -> Error {
    Error::Corrupted(format!("blocking task failed: {e}"))
}
