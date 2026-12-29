//! SQLite-backed queues with acknowledgment — port of `persistqueue.sqlackqueue`.
//!
//! Fetching an item does not delete it; the row moves to the `unack`
//! status until the consumer calls `ack` (done), `nack` (re-queue) or
//! `ack_failed`. Rows that were `unack` when the process died are re-queued
//! on the next start (`auto_resume`), giving at-least-once delivery.
//!
//! The three Python classes `SQLiteAckQueue`, `FILOSQLiteAckQueue` and
//! `UniqueAckQ` map to [`SqlAckQueue`] parameterised by [`SqlFlavor`].
//!
//! ```no_run
//! use persist_queue::SQLiteAckQueue;
//!
//! let q = SQLiteAckQueue::new("ack_dir")?;
//! q.put("job")?;
//! let item: persist_queue::RawItem<String> = q.get_raw()?; // now "in flight"
//! q.ack(item.pqid)?;              // done — or nack() / ack_failed()
//! # Ok::<(), persist_queue::Error>(())
//! ```

use std::collections::HashMap;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{
    is_unique_violation, now_timestamp, optional, Fifo, Filo, RawItem, SQLiteBase, SqlCore,
    SqlFlavor, Unique,
};

type Row = (i64, Vec<u8>, f64);

/// Lifecycle of a row in an acknowledgment queue (Python `AckStatus`).
///
/// Rows are inserted as [`AckStatus::Inited`], become [`AckStatus::Unack`]
/// while being processed and end up [`AckStatus::Acked`] or
/// [`AckStatus::AckFailed`]; [`AckStatus::Ready`] marks a row that was
/// re-queued by `nack` or by `resume_unack_tasks`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i64)]
pub enum AckStatus {
    /// Just inserted (`0`).
    Inited = 0,
    /// Re-queued and available (`1`).
    Ready = 1,
    /// Fetched, awaiting ack/nack (`2`).
    Unack = 2,
    /// Successfully processed (`5`).
    Acked = 5,
    /// Processing failed permanently (`9`).
    AckFailed = 9,
}

impl AckStatus {
    /// Integer stored in the `status` column.
    pub fn as_i64(self) -> i64 {
        self as i64
    }
}

/// Row returned by [`SqlAckQueue::queue`] — Python's
/// `{'id': …, 'data': …, 'timestamp': …, 'status': …}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AckEntry<T> {
    /// Row id.
    pub id: i64,
    /// Wall-clock time the row was inserted.
    pub timestamp: f64,
    /// The deserialized item.
    pub data: T,
    /// Status code, see [`AckStatus`].
    pub status: i64,
}

/// SQLite-backed acknowledgment queue with the layout selected by `F`.
pub struct SqlAckQueue<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    core: SqlCore,
    base: SQLiteBase,
    serializer: S,
    /// Serialized form of the rows fetched by *this* instance and not yet
    /// acked, so that `ack_value(&item)` can find the row id from the value
    /// (Python compares object identity; Rust compares bytes).
    unack_cache: Mutex<HashMap<i64, Vec<u8>>>,
    _flavor: PhantomData<F>,
}

/// SQLite3-based FIFO queue with ack support.
pub type SQLiteAckQueue<S = DefaultSerializer> = SqlAckQueue<S, Fifo>;
/// Alias of [`SQLiteAckQueue`], kept for parity with the Python export list.
pub type FIFOSQLiteAckQueue<S = DefaultSerializer> = SqlAckQueue<S, Fifo>;
/// SQLite3-based FILO queue with ack support.
pub type FILOSQLiteAckQueue<S = DefaultSerializer> = SqlAckQueue<S, Filo>;
/// SQLite3-based unique queue with ack support.
pub type UniqueAckQ<S = DefaultSerializer> = SqlAckQueue<S, Unique>;

/// Builder for the [`SqlAckQueue`] family.
pub struct SqlAckQueueBuilder<S: Serializer = DefaultSerializer, F: SqlFlavor = Fifo> {
    base: SQLiteBase,
    serializer: S,
    auto_resume: bool,
    _flavor: PhantomData<F>,
}

/// Builder for [`SQLiteAckQueue`].
pub type SQLiteAckQueueBuilder<S = DefaultSerializer> = SqlAckQueueBuilder<S, Fifo>;
/// Builder for [`FILOSQLiteAckQueue`].
pub type FILOSQLiteAckQueueBuilder<S = DefaultSerializer> = SqlAckQueueBuilder<S, Filo>;
/// Builder for [`UniqueAckQ`].
pub type UniqueAckQBuilder<S = DefaultSerializer> = SqlAckQueueBuilder<S, Unique>;

impl<S: Serializer, F: SqlFlavor> SqlAckQueueBuilder<S, F> {
    /// Start from `path` with the Python defaults and `serializer`.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Self {
        SqlAckQueueBuilder {
            base: SQLiteBase::new(path),
            serializer,
            auto_resume: true,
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

    /// Accepted for interface parity only: acknowledgment queues always
    /// commit immediately (Python warns and forces `auto_commit=True`).
    pub fn auto_commit(self, _on: bool) -> Self {
        self
    }

    /// Database file name (Python `db_file_name='data.db'`).
    pub fn db_file_name(mut self, name: impl Into<String>) -> Self {
        self.base = self.base.with_db_file_name(name);
        self
    }

    /// Re-queue rows left `unack` by a previous process on open
    /// (Python `auto_resume=True`).
    pub fn auto_resume(mut self, on: bool) -> Self {
        self.auto_resume = on;
        self
    }

    /// Use a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> SqlAckQueueBuilder<S2, F> {
        SqlAckQueueBuilder {
            base: self.base,
            serializer,
            auto_resume: self.auto_resume,
            _flavor: PhantomData,
        }
    }

    /// Open (or create) the database and the queue table.
    pub fn build(self) -> Result<SqlAckQueue<S, F>> {
        SqlAckQueue::init(self)
    }
}

impl<F: SqlFlavor> SqlAckQueue<DefaultSerializer, F> {
    /// Open (or create) a queue with the default serializer and options.
    pub fn new(path: impl Into<std::path::PathBuf>) -> Result<Self> {
        SqlAckQueue::with_serializer(path, DefaultSerializer::default())
    }

    /// Start building a queue with the default serializer.
    pub fn builder(
        path: impl Into<std::path::PathBuf>,
    ) -> SqlAckQueueBuilder<DefaultSerializer, F> {
        SqlAckQueueBuilder::with_serializer(path, DefaultSerializer::default())
    }
}

impl<S: Serializer, F: SqlFlavor> SqlAckQueue<S, F> {
    /// Open (or create) a queue with a custom serializer and default options.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Result<Self> {
        SqlAckQueueBuilder::with_serializer(path, serializer).build()
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(
        path: impl Into<std::path::PathBuf>,
        serializer: S,
    ) -> SqlAckQueueBuilder<S, F> {
        SqlAckQueueBuilder::with_serializer(path, serializer)
    }

    pub(crate) fn init(builder: SqlAckQueueBuilder<S, F>) -> Result<Self> {
        let SqlAckQueueBuilder {
            base,
            serializer,
            auto_resume,
            _flavor,
        } = builder;
        let unique = if F::UNIQUE { ", UNIQUE (data)" } else { "" };
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {} (_id INTEGER PRIMARY KEY AUTOINCREMENT, \
             data BLOB, timestamp FLOAT, status INTEGER{unique})",
            base.table_name(F::ACK_TABLE)
        );
        let q = SqlAckQueue {
            core: SqlCore::open(&base, &create)?,
            base,
            serializer,
            unack_cache: Mutex::new(HashMap::new()),
            _flavor,
        };
        q.core
            .set_total(q.count_where("status < ?", AckStatus::Unack.as_i64())?);
        if auto_resume {
            q.resume_unack_tasks()?;
        }
        Ok(q)
    }

    /// Connection options (path, name, timeouts, …).
    pub fn base(&self) -> &SQLiteBase {
        &self.base
    }

    /// Directory holding `data.db`.
    pub fn path(&self) -> &Path {
        self.base.path()
    }

    /// Fully quoted table name, e.g. `` `ack_queue_default` ``.
    pub fn table_name(&self) -> String {
        self.base.table_name(F::ACK_TABLE)
    }

    /// Number of items available to `get` (status `inited`/`ready`).
    pub fn len(&self) -> u64 {
        self.core.total().max(0) as u64
    }

    /// `true` when no item is available.
    pub fn is_empty(&self) -> bool {
        self.core.total() <= 0
    }

    /// Acknowledgment queues are unbounded, so this is always `false`.
    pub fn is_full(&self) -> bool {
        false
    }

    /// Items available plus items fetched by this instance and not yet
    /// acked (Python `active_size`).
    pub fn active_size(&self) -> u64 {
        let cache = self
            .unack_cache
            .lock()
            .unwrap_or_else(crate::sqlbase::poison);
        (self.core.total() + cache.len() as i64).max(0) as u64
    }

    /// Rows in status `unack` (any process).
    pub fn unack_count(&self) -> Result<i64> {
        self.status_count(AckStatus::Unack)
    }

    /// Rows in status `acked`.
    pub fn acked_count(&self) -> Result<i64> {
        self.status_count(AckStatus::Acked)
    }

    /// Rows in status `ready` (re-queued).
    pub fn ready_count(&self) -> Result<i64> {
        self.status_count(AckStatus::Ready)
    }

    /// Rows in status `ack_failed`.
    pub fn ack_failed_count(&self) -> Result<i64> {
        self.status_count(AckStatus::AckFailed)
    }

    /// Re-queue every row that some process left in `unack`.
    pub fn resume_unack_tasks(&self) -> Result<()> {
        let sql = format!(
            "UPDATE {} SET status = ? WHERE status = ?",
            self.table_name()
        );
        self.core.putter().execute(
            &sql,
            params![AckStatus::Ready.as_i64(), AckStatus::Unack.as_i64()],
        )?;
        self.core.set_total(self.available_count()?);
        Ok(())
    }

    /// Put an item and return its row id, or `None` on a
    /// [`UniqueAckQ`] duplicate.
    pub fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        let data = self.serializer.dumps(item)?;
        let sql = format!(
            "INSERT INTO {} (data, timestamp, status) VALUES (?, ?, ?)",
            self.table_name()
        );
        let conn = self.core.putter();
        match conn.execute(
            &sql,
            params![data, now_timestamp(), AckStatus::Inited.as_i64()],
        ) {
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

    /// Alias of [`SqlAckQueue::put`]; the queue is unbounded.
    pub fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.put(item)
    }

    /// Fetch the next available item and mark it `unack`, blocking until
    /// one is available.
    pub fn get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.fetch(None, false, None)?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlAckQueue::get`] with a timeout.
    pub fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        let row = self.fetch(None, false, Some(Instant::now() + timeout))?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlAckQueue::get`] without waiting.
    pub fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.fetch(None, false, Some(Instant::now()))?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlAckQueue::get`] returning the row id and timestamp.
    pub fn get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.fetch(None, false, None)?;
        self.to_raw(row)
    }

    /// Like [`SqlAckQueue::get_timeout`] with `raw=True`.
    pub fn get_raw_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<RawItem<T>> {
        let row = self.fetch(None, false, Some(Instant::now() + timeout))?;
        self.to_raw(row)
    }

    /// Like [`SqlAckQueue::try_get`] with `raw=True`.
    pub fn try_get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.fetch(None, false, Some(Instant::now()))?;
        self.to_raw(row)
    }

    /// Fetch the row with the given id regardless of status and mark it
    /// `unack` (Python `get(id=…)`). Returns [`crate::Error::Empty`] at once
    /// when the id does not exist.
    pub fn get_by_id<T: DeserializeOwned>(&self, id: i64) -> Result<T> {
        let row = self.fetch(Some(id), false, Some(Instant::now()))?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlAckQueue::get_by_id`] with `raw=True`.
    pub fn get_by_id_raw<T: DeserializeOwned>(&self, id: i64) -> Result<RawItem<T>> {
        let row = self.fetch(Some(id), false, Some(Instant::now()))?;
        self.to_raw(row)
    }

    /// Fetch the available item that follows `after` in queue order,
    /// wrapping around to the start when `after` is the last row
    /// (Python `get(id=after, next_in_order=True)`). Blocks until one exists.
    pub fn get_next_in_order<T: DeserializeOwned>(&self, after: i64) -> Result<T> {
        let row = self.fetch(Some(after), true, None)?;
        self.serializer.loads(&row.1)
    }

    /// Like [`SqlAckQueue::get_next_in_order`] with `raw=True`.
    pub fn get_next_in_order_raw<T: DeserializeOwned>(&self, after: i64) -> Result<RawItem<T>> {
        let row = self.fetch(Some(after), true, None)?;
        self.to_raw(row)
    }

    /// Mark the row `pqid` as successfully processed.
    /// Returns `Ok(None)` when the id is unknown (Python returns `None`).
    pub fn ack(&self, pqid: i64) -> Result<Option<i64>> {
        self.settle(pqid, AckStatus::Acked, false)
    }

    /// Mark the row `pqid` as permanently failed.
    pub fn ack_failed(&self, pqid: i64) -> Result<Option<i64>> {
        self.settle(pqid, AckStatus::AckFailed, false)
    }

    /// Re-queue the row `pqid` (status `ready`, counted in `len()` again).
    pub fn nack(&self, pqid: i64) -> Result<Option<i64>> {
        self.settle(pqid, AckStatus::Ready, true)
    }

    /// [`SqlAckQueue::ack`] for a [`RawItem`] (uses `raw.pqid`).
    pub fn ack_raw<T>(&self, raw: &RawItem<T>) -> Result<Option<i64>> {
        self.ack(raw.pqid)
    }

    /// [`SqlAckQueue::ack_failed`] for a [`RawItem`].
    pub fn ack_failed_raw<T>(&self, raw: &RawItem<T>) -> Result<Option<i64>> {
        self.ack_failed(raw.pqid)
    }

    /// [`SqlAckQueue::nack`] for a [`RawItem`].
    pub fn nack_raw<T>(&self, raw: &RawItem<T>) -> Result<Option<i64>> {
        self.nack(raw.pqid)
    }

    /// Ack by value: finds the in-flight row whose serialized form equals
    /// `item`. Python matches on object identity; Rust matches on bytes, so
    /// prefer [`SqlAckQueue::ack`] with an explicit id when the item type
    /// does not serialize deterministically (e.g. `HashMap`).
    pub fn ack_value<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.settle_value(item, AckStatus::Acked, false)
    }

    /// [`SqlAckQueue::ack_failed`] by value.
    pub fn ack_failed_value<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.settle_value(item, AckStatus::AckFailed, false)
    }

    /// [`SqlAckQueue::nack`] by value.
    pub fn nack_value<T: ?Sized + Serialize>(&self, item: &T) -> Result<Option<i64>> {
        self.settle_value(item, AckStatus::Ready, true)
    }

    /// Replace the data of row `id`.
    pub fn update<T: ?Sized + Serialize>(&self, id: i64, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        let sql = format!("UPDATE {} SET data = ? WHERE _id = ?", self.table_name());
        self.core.putter().execute(&sql, params![data, id])?;
        Ok(id)
    }

    /// Replace the data of the row a [`RawItem`] refers to.
    pub fn update_raw<T: Serialize>(&self, raw: &RawItem<T>) -> Result<i64> {
        self.update(raw.pqid, &raw.data)
    }

    /// No-op: acknowledgment queues always commit immediately.
    pub fn task_done(&self) -> Result<()> {
        Ok(())
    }

    /// Delete acked (and optionally `ack_failed`) rows, keeping the
    /// `keep_latest` newest ones and deleting at most `max_delete` rows per
    /// call. `0` disables either bound (Python defaults: 1000 / 1000).
    pub fn clear_acked_data(
        &self,
        max_delete: u64,
        keep_latest: u64,
        clear_ack_failed: bool,
    ) -> Result<()> {
        let acked_clear_all = if clear_ack_failed {
            format!("OR status = {}", AckStatus::AckFailed.as_i64())
        } else {
            String::new()
        };
        let mut acked_to_delete = if max_delete > 0 {
            format!("LIMIT {max_delete}")
        } else {
            String::new()
        };
        let acked_to_keep = if keep_latest > 0 {
            if acked_to_delete.is_empty() {
                acked_to_delete = "LIMIT -1".to_string();
            }
            format!("OFFSET {keep_latest}")
        } else {
            String::new()
        };
        let sql = format!(
            "DELETE FROM {t} WHERE _id IN (SELECT _id FROM {t} WHERE status = {acked} {failed} \
             ORDER BY _id DESC {del} {keep})",
            t = self.table_name(),
            acked = AckStatus::Acked.as_i64(),
            failed = acked_clear_all,
            del = acked_to_delete,
            keep = acked_to_keep,
        );
        self.core.putter().execute(&sql, [])?;
        Ok(())
    }

    /// Snapshot of every row (any status) in insertion order.
    pub fn queue<T: DeserializeOwned>(&self) -> Result<Vec<AckEntry<T>>> {
        let conn = self.core.getter();
        let mut stmt = conn.prepare(&format!("SELECT * FROM {}", self.table_name()))?;
        let rows = stmt.query_map([], |r| {
            Ok(AckEntry::<Vec<u8>> {
                id: r.get(0)?,
                timestamp: r.get(2)?,
                data: r.get(1)?,
                status: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            let e = row?;
            out.push(AckEntry {
                id: e.id,
                timestamp: e.timestamp,
                data: self.serializer.loads(&e.data)?,
                status: e.status,
            });
        }
        Ok(out)
    }

    /// Run `VACUUM` (typically after `clear_acked_data`).
    pub fn shrink_disk_usage(&self) -> Result<()> {
        self.core.vacuum()
    }

    /// Close the database connections when the last reference goes away.
    pub fn close(&self) {
        self.core.close()
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn to_raw<T: DeserializeOwned>(&self, row: Row) -> Result<RawItem<T>> {
        Ok(RawItem {
            pqid: row.0,
            timestamp: row.2,
            data: self.serializer.loads(&row.1)?,
        })
    }

    fn status_count(&self, status: AckStatus) -> Result<i64> {
        self.count_where("status = ?", status.as_i64())
    }

    fn available_count(&self) -> Result<i64> {
        self.count_where("status < ?", AckStatus::Unack.as_i64())
    }

    fn count_where(&self, clause: &str, value: i64) -> Result<i64> {
        let conn = self.core.getter();
        let sql = format!(
            "SELECT COUNT(_id) FROM {} WHERE {clause}",
            self.table_name()
        );
        let n: i64 = conn.query_row(&sql, params![value], |r| r.get(0))?;
        Ok(n)
    }

    /// Python's `get()`: poll `pop` until a row arrives or the deadline passes.
    fn fetch(
        &self,
        id: Option<i64>,
        next_in_order: bool,
        deadline: Option<Instant>,
    ) -> Result<Row> {
        self.core
            .get_blocking(deadline, || self.pop_row(id, next_in_order))
    }

    /// Python's `_pop`: select, mark `unack`, remember the value.
    fn pop_row(&self, id: Option<i64>, next_in_order: bool) -> Result<Option<Row>> {
        let _action = self.core.action();
        let row = self.select(id, next_in_order)?;
        if let Some((id, data, ts)) = row {
            self.mark(id, AckStatus::Unack)?;
            self.unack_cache
                .lock()
                .unwrap_or_else(crate::sqlbase::poison)
                .insert(id, data.clone());
            self.core.add_total(-1);
            return Ok(Some((id, data, ts)));
        }
        Ok(None)
    }

    /// Python's `_select` with the `next_in_order` wrap-around.
    fn select(&self, id: Option<i64>, next_in_order: bool) -> Result<Option<Row>> {
        let start_key = self.start_key();
        let rowid = match id {
            Some(id) if id != 0 => id,
            _ => start_key,
        };
        if !next_in_order && rowid != start_key {
            return self.select_by_id(rowid);
        }
        let row = self.select_next(rowid)?;
        if next_in_order && rowid != start_key && row.is_none() {
            // We were at the end of the table: start over from the beginning.
            return self.select_next(start_key);
        }
        Ok(row)
    }

    fn start_key(&self) -> i64 {
        if F::REVERSE {
            i64::MAX
        } else {
            0
        }
    }

    fn select_by_id(&self, id: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        let sql = format!(
            "SELECT _id, data, timestamp, status FROM {} WHERE _id = ?",
            self.table_name()
        );
        optional(conn.query_row(&sql, params![id], row_to_tuple))
    }

    /// First available row strictly after `rowid` in queue order.
    fn select_next(&self, rowid: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        let (cmp, order) = if F::REVERSE {
            ("<", "DESC")
        } else {
            (">", "ASC")
        };
        let sql = format!(
            "SELECT _id, data, timestamp, status FROM {} WHERE _id {cmp} ? AND status < {} \
             ORDER BY _id {order} LIMIT 1",
            self.table_name(),
            AckStatus::Unack.as_i64()
        );
        optional(conn.query_row(&sql, params![rowid], row_to_tuple))
    }

    fn mark(&self, id: i64, status: AckStatus) -> Result<()> {
        let sql = format!("UPDATE {} SET status = ? WHERE _id = ?", self.table_name());
        self.core
            .putter()
            .execute(&sql, params![status.as_i64(), id])?;
        Ok(())
    }

    fn settle(&self, pqid: i64, status: AckStatus, requeue: bool) -> Result<Option<i64>> {
        let _action = self.core.action();
        self.mark(pqid, status)?;
        self.unack_cache
            .lock()
            .unwrap_or_else(crate::sqlbase::poison)
            .remove(&pqid);
        if requeue {
            self.core.add_total(1);
            self.core.notify_put();
        }
        Ok(Some(pqid))
    }

    fn settle_value<T: ?Sized + Serialize>(
        &self,
        item: &T,
        status: AckStatus,
        requeue: bool,
    ) -> Result<Option<i64>> {
        let needle = self.serializer.dumps(item)?;
        let _action = self.core.action();
        let found = {
            let cache = self
                .unack_cache
                .lock()
                .unwrap_or_else(crate::sqlbase::poison);
            cache.iter().find(|(_, v)| **v == needle).map(|(k, _)| *k)
        };
        match found {
            Some(pqid) => {
                self.mark(pqid, status)?;
                self.unack_cache
                    .lock()
                    .unwrap_or_else(crate::sqlbase::poison)
                    .remove(&pqid);
                if requeue {
                    self.core.add_total(1);
                    self.core.notify_put();
                }
                Ok(Some(pqid))
            }
            None => Ok(None),
        }
    }
}

fn row_to_tuple(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}
