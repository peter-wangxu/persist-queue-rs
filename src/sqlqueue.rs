//! SQLite-backed FIFO / FILO / unique queues — port of `persistqueue.sqlqueue`.
//!
//! The three Python classes `SQLiteQueue`, `FILOSQLiteQueue` and `UniqueQ`
//! differ only in their table name, ordering and uniqueness constraint, so in
//! Rust they are one generic type [`SqlQueue`] parameterised by a
//! [`SqlFlavor`] tag, exposed through the type aliases below:
//!
//! ```no_run
//! use persist_queue::{SQLiteQueue, FILOSQLiteQueue, UniqueQ};
//!
//! let fifo = SQLiteQueue::new("fifo_dir")?;      // table `queue_default`
//! let filo = FILOSQLiteQueue::new("filo_dir")?;  // table `filo_queue_default`
//! let uniq = UniqueQ::new("uniq_dir")?;          // table `unique_queue_default`
//! # Ok::<(), persist_queue::Error>(())
//! ```

use std::marker::PhantomData;
use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::params;
use serde::Serialize;

use crate::error::Result;
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{
    is_unique_violation, now_timestamp, optional, Fifo, Filo, QueueEntry, RawItem, SQLiteBase,
    SqlCore, SqlFlavor, Unique,
};

/// A raw `(id, data, timestamp)` row as stored by every queue table.
pub(crate) type Row = (i64, Vec<u8>, f64);

/// SQLite-backed queue with the layout selected by `F`.
///
/// See [`SQLiteQueue`], [`FILOSQLiteQueue`] and [`UniqueQ`] for the three
/// concrete flavours; all methods live here.
pub struct SqlQueue<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    core: SqlCore,
    base: SQLiteBase,
    serializer: S,
    _flavor: PhantomData<F>,
}

/// SQLite3-based FIFO queue (`FIFOSQLiteQueue` is an alias of the same type).
pub type SQLiteQueue<S = DefaultSerializer> = SqlQueue<S, Fifo>;
/// Alias of [`SQLiteQueue`], kept for parity with the Python export list.
pub type FIFOSQLiteQueue<S = DefaultSerializer> = SqlQueue<S, Fifo>;
/// SQLite3-based FILO (stack-like) queue.
pub type FILOSQLiteQueue<S = DefaultSerializer> = SqlQueue<S, Filo>;
/// SQLite3-based queue that ignores duplicate items.
pub type UniqueQ<S = DefaultSerializer> = SqlQueue<S, Unique>;

/// Builder for the [`SqlQueue`] family.
pub struct SqlQueueBuilder<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    base: SQLiteBase,
    serializer: S,
    _flavor: PhantomData<F>,
}

/// Builder for [`SQLiteQueue`].
pub type SQLiteQueueBuilder<S = DefaultSerializer> = SqlQueueBuilder<S, Fifo>;
/// Builder for [`FILOSQLiteQueue`].
pub type FILOSQLiteQueueBuilder<S = DefaultSerializer> = SqlQueueBuilder<S, Filo>;
/// Builder for [`UniqueQ`].
pub type UniqueQBuilder<S = DefaultSerializer> = SqlQueueBuilder<S, Unique>;

impl<S: Serializer, F: SqlFlavor> SqlQueueBuilder<S, F> {
    /// Start from `path` with the Python defaults and `serializer`.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Self {
        SqlQueueBuilder {
            base: SQLiteBase::new(path),
            serializer,
            _flavor: PhantomData,
        }
    }

    /// Table-name suffix (Python `name='default'`).
    pub fn name(mut self, name: impl Into<String>) -> Result<Self> {
        self.base = self.base.with_name(name)?;
        Ok(self)
    }

    /// Dedicate a second connection to writes (Python `multithreading=True`).
    pub fn multithreading(mut self, on: bool) -> Self {
        self.base = self.base.with_multithreading(on);
        self
    }

    /// SQLite lock wait timeout (Python `timeout=10.0`).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.base = self.base.with_timeout(timeout);
        self
    }

    /// Commit on every write (Python `auto_commit=True`).
    pub fn auto_commit(mut self, on: bool) -> Self {
        self.base = self.base.with_auto_commit(on);
        self
    }

    /// Database file name (Python `db_file_name='data.db'`).
    pub fn db_file_name(mut self, name: impl Into<String>) -> Self {
        self.base = self.base.with_db_file_name(name);
        self
    }

    /// Use a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> SqlQueueBuilder<S2, F> {
        SqlQueueBuilder {
            base: self.base,
            serializer,
            _flavor: PhantomData,
        }
    }

    /// Open (or create) the database and the queue table.
    pub fn build(self) -> Result<SqlQueue<S, F>> {
        SqlQueue::init(self)
    }
}

impl<F: SqlFlavor> SqlQueue<DefaultSerializer, F> {
    /// Open (or create) a queue with the default serializer and options.
    pub fn new(path: impl Into<std::path::PathBuf>) -> Result<Self> {
        SqlQueue::with_serializer(path, DefaultSerializer::default())
    }

    /// Start building a queue with the default serializer.
    pub fn builder(path: impl Into<std::path::PathBuf>) -> SqlQueueBuilder<DefaultSerializer, F> {
        SqlQueueBuilder::with_serializer(path, DefaultSerializer::default())
    }
}

impl<S: Serializer, F: SqlFlavor> SqlQueue<S, F> {
    /// Open (or create) a queue with a custom serializer and default options.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Result<Self> {
        SqlQueueBuilder::with_serializer(path, serializer).build()
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(
        path: impl Into<std::path::PathBuf>,
        serializer: S,
    ) -> SqlQueueBuilder<S, F> {
        SqlQueueBuilder::with_serializer(path, serializer)
    }

    pub(crate) fn init(builder: SqlQueueBuilder<S, F>) -> Result<Self> {
        let SqlQueueBuilder {
            base,
            serializer,
            _flavor,
        } = builder;
        let create = Self::create_sql_for(&base);
        let queue = SqlQueue {
            core: SqlCore::open(&base, &create)?,
            base,
            serializer,
            _flavor,
        };
        if !queue.base.auto_commit() {
            // Python: `head = self._select(); self.cursor = head[0] - 1 if head else 0`
            let head = queue.select_head()?;
            queue.core.set_cursor(head.map_or(0, |(id, _, _)| id - 1));
        }
        queue.core.set_total(queue.core.count(&queue.count_sql())?);
        Ok(queue)
    }

    /// Connection options (path, name, timeouts, …).
    pub fn base(&self) -> &SQLiteBase {
        &self.base
    }

    /// Directory holding `data.db`.
    pub fn path(&self) -> &Path {
        self.base.path()
    }

    /// Fully quoted table name, e.g. `` `queue_default` ``.
    pub fn table_name(&self) -> String {
        self.base.table_name(F::TABLE)
    }

    /// Whether writes commit immediately.
    pub fn auto_commit(&self) -> bool {
        self.base.auto_commit()
    }

    /// Put an item at the end of the queue and return its row id.
    ///
    /// Returns `Ok(None)` when this is a [`UniqueQ`] and an equal item is
    /// already queued (Python swallows `sqlite3.IntegrityError`). `block` /
    /// `timeout` are accepted by Python purely for interface symmetry and have
    /// no effect here, which is why there is no separate `_timeout` variant.
    pub fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        let data = self.serializer.dumps(item)?;
        let sql = self.insert_sql();
        let conn = self.core.putter();
        let inserted = conn.execute(&sql, params![data, now_timestamp()]);
        match inserted {
            Ok(_) => {
                let id = conn.last_insert_rowid();
                drop(conn);
                self.core.add_total(1);
                self.core.notify_put();
                Ok(Some(id))
            }
            Err(e) if F::UNIQUE && is_unique_violation(&e) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Alias of [`SqlQueue::put`]; SQL queues are unbounded so `put` never blocks.
    pub fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.put(item)
    }

    /// Remove and return the next item, blocking until one is available.
    pub fn get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.core.get_blocking(None, || self.pop_row(None))?;
        self.serializer.loads(&row.1)
    }

    /// Remove and return the next item, or [`crate::Error::Empty`] after `timeout`.
    pub fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        let row = self
            .core
            .get_blocking(Some(Instant::now() + timeout), || self.pop_row(None))?;
        self.serializer.loads(&row.1)
    }

    /// Remove and return the next item, or [`crate::Error::Empty`] if none.
    pub fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.pop_row(None)?.ok_or(crate::Error::Empty)?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlQueue::get`] but returns the row id and timestamp as well
    /// (Python `get(raw=True)`).
    pub fn get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.core.get_blocking(None, || self.pop_row(None))?;
        self.to_raw(row)
    }

    /// Like [`SqlQueue::get_timeout`] with `raw=True`.
    pub fn get_raw_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<RawItem<T>> {
        let row = self
            .core
            .get_blocking(Some(Instant::now() + timeout), || self.pop_row(None))?;
        self.to_raw(row)
    }

    /// Like [`SqlQueue::try_get`] with `raw=True`.
    pub fn try_get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.pop_row(None)?.ok_or(crate::Error::Empty)?;
        self.to_raw(row)
    }

    /// Fetch (and remove) the row with the given id (Python `get(id=…)`).
    ///
    /// A missing id yields [`crate::Error::Empty`] immediately instead of
    /// blocking: a row id that does not exist can never appear later.
    pub fn get_by_id<T: DeserializeOwned>(&self, id: i64) -> Result<T> {
        let row = self.pop_row(Some(id))?.ok_or(crate::Error::Empty)?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlQueue::get_by_id`] with `raw=True`.
    pub fn get_by_id_raw<T: DeserializeOwned>(&self, id: i64) -> Result<RawItem<T>> {
        let row = self.pop_row(Some(id))?.ok_or(crate::Error::Empty)?;
        self.to_raw(row)
    }

    /// Replace the data of row `id` (Python `update(item, id=…)`).
    pub fn update<T: ?Sized + Serialize>(&self, id: i64, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        self.core
            .putter()
            .execute(&self.update_sql(), params![data, id])?;
        Ok(id)
    }

    /// Replace the data of the row a [`RawItem`] refers to
    /// (Python `update({'pqid': …, 'data': …})`).
    pub fn update_raw<T: Serialize>(&self, raw: &RawItem<T>) -> Result<i64> {
        self.update(raw.pqid, &raw.data)
    }

    /// Persist the deletion of every fetched row (only meaningful with
    /// `auto_commit=false`).
    pub fn task_done(&self) -> Result<()> {
        if !self.core.auto_commit() {
            let cursor = self.core.cursor();
            self.core
                .putter()
                .execute(&self.delete_sql("<="), params![cursor])?;
        }
        Ok(())
    }

    /// Snapshot of every row still in the table, in insertion order
    /// (Python `queue()`). With `auto_commit=false` this includes rows that
    /// were fetched but not yet `task_done`d.
    pub fn queue<T: DeserializeOwned>(&self) -> Result<Vec<QueueEntry<T>>> {
        let conn = self.core.getter();
        let mut stmt = conn.prepare(&format!("SELECT * FROM {}", self.table_name()))?;
        let rows = stmt.query_map([], |r| {
            Ok(QueueEntry::<Vec<u8>> {
                id: r.get(0)?,
                timestamp: r.get(2)?,
                data: r.get(1)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            let entry = row?;
            out.push(QueueEntry {
                id: entry.id,
                timestamp: entry.timestamp,
                data: self.serializer.loads(&entry.data)?,
            });
        }
        Ok(out)
    }

    /// Run `VACUUM` to reclaim space freed by deleted rows.
    pub fn shrink_disk_usage(&self) -> Result<()> {
        self.core.vacuum()
    }

    /// Number of items available to `get` (`max(0, total)` in Python's `qsize`).
    pub fn len(&self) -> u64 {
        self.core.total().max(0) as u64
    }

    /// `true` when no item is available.
    pub fn is_empty(&self) -> bool {
        self.core.total() <= 0
    }

    /// SQL queues are unbounded, so this is always `false`.
    pub fn is_full(&self) -> bool {
        false
    }

    /// Close the database connections when the last reference goes away.
    pub fn close(&self) {
        self.core.close()
    }

    // ------------------------------------------------------------------
    // Internals — Python's `_pop`, `_select`, `_delete`, `_count`.
    // ------------------------------------------------------------------

    fn to_raw<T: DeserializeOwned>(&self, row: Row) -> Result<RawItem<T>> {
        Ok(RawItem {
            pqid: row.0,
            timestamp: row.2,
            data: self.serializer.loads(&row.1)?,
        })
    }

    fn pop_row(&self, rowid: Option<i64>) -> Result<Option<Row>> {
        let _action = self.core.action();
        if self.core.auto_commit() {
            let row = self.select(rowid)?;
            match row {
                Some((id, data, ts)) => {
                    self.core
                        .putter()
                        .execute(&self.delete_sql("="), params![id])?;
                    self.core.add_total(-1);
                    Ok(Some((id, data, ts)))
                }
                None => Ok(None),
            }
        } else {
            // Rows stay in the table until `task_done`; only the cursor moves.
            let row = match rowid {
                Some(id) if id != 0 => self.select_by_id(id)?,
                _ => self.select_after(self.core.cursor())?,
            };
            match row {
                Some((id, data, ts)) => {
                    self.core.set_cursor(id);
                    self.core.add_total(-1);
                    Ok(Some((id, data, ts)))
                }
                None => Ok(None),
            }
        }
    }

    fn select(&self, rowid: Option<i64>) -> Result<Option<Row>> {
        match rowid {
            // Python treats a falsy rowid as "no rowid given".
            Some(id) if id != 0 => self.select_by_id(id),
            _ => self.select_head(),
        }
    }

    fn select_head(&self) -> Result<Option<Row>> {
        let conn = self.core.getter();
        optional(conn.query_row(&self.select_head_sql(), [], row_to_tuple))
    }

    fn select_by_id(&self, id: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        optional(conn.query_row(&self.select_by_id_sql(), params![id], row_to_tuple))
    }

    fn select_after(&self, cursor: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        optional(conn.query_row(&self.select_after_sql(), params![cursor], row_to_tuple))
    }

    fn create_sql_for(base: &SQLiteBase) -> String {
        let unique = if F::UNIQUE { ", UNIQUE (data)" } else { "" };
        format!(
            "CREATE TABLE IF NOT EXISTS {} (_id INTEGER PRIMARY KEY AUTOINCREMENT, \
             data BLOB, timestamp FLOAT{unique})",
            base.table_name(F::TABLE)
        )
    }

    fn insert_sql(&self) -> String {
        format!(
            "INSERT INTO {} (data, timestamp) VALUES (?, ?)",
            self.table_name()
        )
    }

    fn select_head_sql(&self) -> String {
        let order = if F::REVERSE { "DESC" } else { "ASC" };
        format!(
            "SELECT _id, data, timestamp FROM {} ORDER BY _id {order} LIMIT 1",
            self.table_name()
        )
    }

    fn select_by_id_sql(&self) -> String {
        format!(
            "SELECT _id, data, timestamp FROM {} WHERE _id = ?",
            self.table_name()
        )
    }

    fn select_after_sql(&self) -> String {
        // Inherited unchanged from the FIFO class in Python, so FILO queues
        // fall back to FIFO order when `auto_commit=false`.
        format!(
            "SELECT _id, data, timestamp FROM {} WHERE _id > ? ORDER BY _id ASC LIMIT 1",
            self.table_name()
        )
    }

    fn update_sql(&self) -> String {
        format!("UPDATE {} SET data = ? WHERE _id = ?", self.table_name())
    }

    fn delete_sql(&self, op: &str) -> String {
        format!("DELETE FROM {} WHERE _id {op} ?", self.table_name())
    }

    fn count_sql(&self) -> String {
        format!("SELECT COUNT(_id) FROM {}", self.table_name())
    }
}

fn row_to_tuple(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}
