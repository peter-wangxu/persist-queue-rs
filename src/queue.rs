//! A thread-safe, disk-based persistent queue — port of `persistqueue.queue`.
//!
//! Items are appended to chunk files (`q00000`, `q00001`, …) inside a queue
//! directory and consumed from the oldest chunk forward. A small metadata
//! file (`info`) records the head/tail positions and the item count; it is
//! rewritten atomically (write to temp file + rename) whenever the queue
//! state must be persisted, so a crash never leaves a half-written `info`.
//!
//! The on-disk layout is identical to the Python library, so the two can
//! share a queue directory as long as both sides use a serializer that exists
//! in both languages (`json`, `msgpack` or `cbor`).
//!
//! # Example
//!
//! ```no_run
//! use persist_queue::Queue;
//!
//! let q = Queue::new("mypath")?;
//! q.put("a")?;
//! q.put("b")?;
//! let a: String = q.get()?;
//! q.task_done()?;
//! # Ok::<(), persist_queue::Error>(())
//! ```

use std::fs::{File, OpenOptions};
use std::io::{BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};

/// Metadata kept in the queue's `info` file. The field names and the
/// `[chunk, count, offset]` layout match the Python implementation exactly.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct QueueInfo {
    /// Number of items per chunk file.
    pub chunksize: u64,
    /// Number of items currently in the queue.
    pub size: u64,
    /// Tail position: `[chunk_number, items_consumed_in_chunk, byte_offset]`.
    pub tail: [u64; 3],
    /// Head position: `[chunk_number, items_written_in_chunk, byte_offset]`.
    pub head: [u64; 3],
}

impl QueueInfo {
    pub(crate) fn new(chunksize: u64) -> Self {
        QueueInfo {
            chunksize,
            size: 0,
            tail: [0, 0, 0],
            head: [0, 0, 0],
        }
    }
}

/// Thread-safe, persistent FIFO queue backed by plain files.
///
/// Generic over the [`Serializer`] `S`; the default is
/// [`DefaultSerializer`] (bincode). Every method takes `&self`, so a queue
/// can be shared across threads by an `Arc` or a scoped borrow.
pub struct Queue<S: Serializer = DefaultSerializer> {
    path: PathBuf,
    tempdir: PathBuf,
    maxsize: u64,
    autosave: bool,
    serializer: S,
    inner: Mutex<Inner>,
    not_empty: Condvar,
    not_full: Condvar,
    all_tasks_done: Condvar,
}

struct Inner {
    info: QueueInfo,
    headf: Option<File>,
    tailf: Option<BufReader<File>>,
    unfinished: u64,
    update_info: bool,
}

/// Builder for [`Queue`], the counterpart of the Python constructor's
/// keyword arguments.
#[derive(Debug, Clone)]
pub struct QueueBuilder<S: Serializer = DefaultSerializer> {
    path: PathBuf,
    maxsize: u64,
    chunksize: u64,
    tempdir: Option<PathBuf>,
    autosave: bool,
    serializer: S,
}

impl<S: Serializer> QueueBuilder<S> {
    /// Start from a path with the Python defaults
    /// (`maxsize=0`, `chunksize=100`, `tempdir=None`, `autosave=False`).
    pub fn new(path: impl Into<PathBuf>, serializer: S) -> Self {
        QueueBuilder {
            path: path.into(),
            maxsize: 0,
            chunksize: 100,
            tempdir: None,
            autosave: false,
            serializer,
        }
    }

    /// Upper bound on the queue size; `0` means unbounded.
    pub fn maxsize(mut self, maxsize: u64) -> Self {
        self.maxsize = maxsize;
        self
    }

    /// Number of items per chunk file.
    pub fn chunksize(mut self, chunksize: u64) -> Self {
        self.chunksize = chunksize;
        self
    }

    /// Directory for the temporary file used when rewriting `info`. It must
    /// live on the same filesystem as the queue path so that the final
    /// rename is atomic.
    pub fn tempdir(mut self, tempdir: impl Into<PathBuf>) -> Self {
        self.tempdir = Some(tempdir.into());
        self
    }

    /// Persist the tail position on every `get` instead of on `task_done`.
    pub fn autosave(mut self, autosave: bool) -> Self {
        self.autosave = autosave;
        self
    }

    /// Swap in a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> QueueBuilder<S2> {
        QueueBuilder {
            path: self.path,
            maxsize: self.maxsize,
            chunksize: self.chunksize,
            tempdir: self.tempdir,
            autosave: self.autosave,
            serializer,
        }
    }

    /// Create the queue, opening (or initializing) its directory.
    pub fn build(self) -> Result<Queue<S>> {
        Queue::init(self)
    }
}

impl Queue<DefaultSerializer> {
    /// Open (or create) a queue at `path` using the default serializer and
    /// default options.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        Queue::with_serializer(path, DefaultSerializer::default())
    }

    /// Start building a queue at `path` with the default serializer.
    pub fn builder(path: impl Into<PathBuf>) -> QueueBuilder<DefaultSerializer> {
        QueueBuilder::new(path, DefaultSerializer::default())
    }
}

impl<S: Serializer> Queue<S> {
    /// Open (or create) a queue at `path` with a custom serializer and the
    /// default options.
    pub fn with_serializer(path: impl AsRef<Path>, serializer: S) -> Result<Self> {
        QueueBuilder::new(path.as_ref(), serializer).build()
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(path: impl Into<PathBuf>, serializer: S) -> QueueBuilder<S> {
        QueueBuilder::new(path, serializer)
    }

    fn init(cfg: QueueBuilder<S>) -> Result<Self> {
        std::fs::create_dir_all(&cfg.path)?;
        let tempdir = resolve_tempdir(&cfg.path, cfg.tempdir)?;

        let queue = Queue {
            path: cfg.path,
            tempdir,
            maxsize: cfg.maxsize,
            autosave: cfg.autosave,
            serializer: cfg.serializer,
            inner: Mutex::new(Inner {
                info: QueueInfo::new(cfg.chunksize),
                headf: None,
                tailf: None,
                unfinished: 0,
                update_info: true,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            all_tasks_done: Condvar::new(),
        };

        let mut inner = queue.lock();
        inner.info = queue.load_info(cfg.chunksize)?;
        // Truncate the head file in case it contains garbage from a crash.
        let [hnum, _, hoffset] = inner.info.head;
        let headfn = queue.qfile(hnum);
        if headfn.exists() && hoffset < std::fs::metadata(&headfn)?.len() {
            let f = OpenOptions::new().append(true).open(&headfn)?;
            f.set_len(hoffset)?;
        }
        inner.headf = Some(queue.open_chunk(hnum, true)?);
        let [tnum, _, toffset] = inner.info.tail;
        let mut tail = BufReader::new(queue.open_chunk(tnum, false)?);
        tail.seek(SeekFrom::Start(toffset))?;
        inner.tailf = Some(tail);
        inner.unfinished = inner.info.size;
        inner.update_info = true;
        drop(inner);
        Ok(queue)
    }

    /// Directory holding the chunk files.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Configured maximum size (`0` = unbounded).
    pub fn maxsize(&self) -> u64 {
        self.maxsize
    }

    /// Number of items per chunk file (as stored in `info`).
    pub fn chunksize(&self) -> u64 {
        self.lock().info.chunksize
    }

    /// Whether `get` persists immediately.
    pub fn autosave(&self) -> bool {
        self.autosave
    }

    /// Snapshot of the on-disk metadata.
    pub fn info(&self) -> QueueInfo {
        self.lock().info.clone()
    }

    /// Number of items currently in the queue.
    pub fn len(&self) -> u64 {
        self.lock().info.size
    }

    /// `true` when the queue holds no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// `true` when `maxsize > 0` and the queue holds `maxsize` items.
    pub fn is_full(&self) -> bool {
        let maxsize = self.maxsize;
        maxsize > 0 && self.len() >= maxsize
    }

    /// Put an item into the queue, blocking while the queue is full.
    ///
    /// Python: `Queue.put(item, block=True)`.
    pub fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<()> {
        let mut inner = self.lock();
        while self.maxsize > 0 && inner.info.size >= self.maxsize {
            inner = wait(&self.not_full, inner);
        }
        self.put_locked(&mut inner, item)
    }

    /// Put an item, giving up with [`Error::Full`] after `timeout`.
    ///
    /// Python: `Queue.put(item, block=True, timeout=timeout)`.
    pub fn put_timeout<T: ?Sized + Serialize>(&self, item: &T, timeout: Duration) -> Result<()> {
        let mut inner = self.lock();
        let deadline = Instant::now() + timeout;
        while self.maxsize > 0 && inner.info.size >= self.maxsize {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Full);
            }
            let (guard, _) = self
                .not_full
                .wait_timeout(inner, remaining)
                .unwrap_or_else(poison);
            inner = guard;
        }
        self.put_locked(&mut inner, item)
    }

    /// Put an item without waiting; [`Error::Full`] if the queue is full.
    ///
    /// Python: `Queue.put(item, block=False)` / `put_nowait`.
    pub fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<()> {
        let mut inner = self.lock();
        if self.maxsize > 0 && inner.info.size >= self.maxsize {
            return Err(Error::Full);
        }
        self.put_locked(&mut inner, item)
    }

    /// Remove and return the oldest item, blocking until one is available.
    ///
    /// Python: `Queue.get(block=True)`.
    pub fn get<T: DeserializeOwned>(&self) -> Result<T> {
        let mut inner = self.lock();
        while inner.info.size == 0 {
            inner = wait(&self.not_empty, inner);
        }
        let item = self.get_locked(&mut inner)?;
        self.not_full.notify_one();
        Ok(item)
    }

    /// Remove and return the oldest item, or [`Error::Empty`] after `timeout`.
    ///
    /// Python: `Queue.get(block=True, timeout=timeout)`.
    pub fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        let mut inner = self.lock();
        let deadline = Instant::now() + timeout;
        while inner.info.size == 0 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Empty);
            }
            let (guard, _) = self
                .not_empty
                .wait_timeout(inner, remaining)
                .unwrap_or_else(poison);
            inner = guard;
        }
        let item = self.get_locked(&mut inner)?;
        self.not_full.notify_one();
        Ok(item)
    }

    /// Remove and return the oldest item, or [`Error::Empty`] if none.
    ///
    /// Python: `Queue.get(block=False)` / `get_nowait`.
    pub fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        let mut inner = self.lock();
        if inner.info.size == 0 {
            return Err(Error::Empty);
        }
        let item = self.get_locked(&mut inner)?;
        self.not_full.notify_one();
        Ok(item)
    }

    /// Mark the most recent `get` as processed and persist the queue state.
    ///
    /// Returns [`Error::TaskDoneTooMany`] if called more often than `put`.
    pub fn task_done(&self) -> Result<()> {
        let mut inner = self.lock();
        if inner.unfinished == 0 {
            return Err(Error::TaskDoneTooMany);
        }
        inner.unfinished -= 1;
        if inner.unfinished == 0 {
            self.all_tasks_done.notify_all();
        }
        if !self.autosave && inner.update_info {
            self.save_info(&mut inner)?;
            inner.update_info = false;
        }
        Ok(())
    }

    /// Block until every item put into the queue has been `task_done`d.
    pub fn join(&self) {
        let mut inner = self.lock();
        while inner.unfinished > 0 {
            inner = wait(&self.all_tasks_done, inner);
        }
    }

    /// Close the chunk files. Further operations fail with [`Error::NotOpen`].
    pub fn close(&self) {
        let mut inner = self.lock();
        inner.headf = None;
        inner.tailf = None;
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(poison)
    }

    fn put_locked<T: ?Sized + Serialize>(&self, inner: &mut Inner, item: &T) -> Result<()> {
        let headf = inner.headf.as_mut().ok_or(Error::NotOpen)?;
        self.serializer.dump_to(item, headf)?;
        headf.flush()?;
        let [mut hnum, mut hpos, _] = inner.info.head;
        hpos += 1;
        if hpos == inner.info.chunksize {
            hpos = 0;
            hnum += 1;
            headf.sync_all()?;
            *headf = self.open_chunk(hnum, true)?;
        }
        inner.info.size += 1;
        inner.info.head = [hnum, hpos, headf.stream_position()?];
        self.save_info(inner)?;
        inner.unfinished += 1;
        self.not_empty.notify_one();
        Ok(())
    }

    fn get_locked<T: DeserializeOwned>(&self, inner: &mut Inner) -> Result<T> {
        let Inner { info, tailf, .. } = inner;
        let [tnum, tcnt, _toffset] = info.tail;
        let [hnum, hcnt, _] = info.head;
        if (tnum, tcnt) >= (hnum, hcnt) {
            return Err(Error::corrupted(format!(
                "info reports {} item(s) but tail position {tnum}/{tcnt} has reached head {hnum}/{hcnt}",
                info.size
            )));
        }
        let reader = tailf.as_mut().ok_or(Error::NotOpen)?;
        let item: T = self.serializer.load_from(reader)?;
        let mut toffset = reader.stream_position()?;
        let mut tcnt = tcnt + 1;
        let mut tnum = tnum;
        if tcnt == info.chunksize && tnum <= hnum {
            tcnt = 0;
            toffset = 0;
            tnum += 1;
            *tailf = Some(BufReader::new(self.open_chunk(tnum, false)?));
        }
        info.size -= 1;
        info.tail = [tnum, tcnt, toffset];
        if self.autosave {
            self.save_info(inner)?;
            inner.update_info = false;
        } else {
            inner.update_info = true;
        }
        Ok(item)
    }

    fn open_chunk(&self, number: u64, append: bool) -> Result<File> {
        let mut opts = OpenOptions::new();
        if append {
            opts.read(true).append(true).create(true);
        } else {
            opts.read(true);
        }
        Ok(opts.open(self.qfile(number))?)
    }

    fn load_info(&self, default_chunksize: u64) -> Result<QueueInfo> {
        let infopath = self.info_path();
        if infopath.exists() {
            let mut reader = BufReader::new(File::open(&infopath)?);
            self.serializer.load_from(&mut reader)
        } else {
            Ok(QueueInfo::new(default_chunksize))
        }
    }

    fn save_info(&self, inner: &mut Inner) -> Result<()> {
        let tmp = tempfile::Builder::new()
            .prefix("persist-queue-info-")
            .tempfile_in(&self.tempdir)?;
        {
            let mut w = tmp.as_file();
            self.serializer.dump_to(&inner.info, &mut w)?;
            w.flush()?;
        }
        tmp.persist(self.info_path())
            .map_err(|e| Error::Io(e.error))?;
        self.clear_tail_files(inner)
    }

    /// Remove chunk files every item of which has already been consumed.
    fn clear_tail_files(&self, inner: &mut Inner) -> Result<()> {
        let mut tnum = inner.info.tail[0];
        while tnum >= 1 {
            tnum -= 1;
            let path = self.qfile(tnum);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn qfile(&self, number: u64) -> PathBuf {
        self.path.join(format!("q{number:05}"))
    }

    fn info_path(&self) -> PathBuf {
        self.path.join("info")
    }
}

impl<S: Serializer> Drop for Queue<S> {
    fn drop(&mut self) {
        // Files close when dropped; mirror Python's `__del__`, which only
        // closes the two chunk files and deliberately does not flush
        // unsaved tail positions (at-least-once delivery).
        if let Ok(mut inner) = self.inner.lock() {
            inner.headf = None;
            inner.tailf = None;
        }
    }
}

fn poison<T>(e: PoisonError<T>) -> T {
    e.into_inner()
}

fn wait<'a, T>(cv: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    cv.wait(guard).unwrap_or_else(poison)
}

/// Decide where the temporary `info` file lives (Python: `tempdir` argument
/// plus the same-filesystem fallback).
pub(crate) fn resolve_tempdir(path: &Path, tempdir: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(t) = tempdir {
        if !same_filesystem(path, &t)? {
            return Err(Error::InvalidInput(
                "tempdir has to be located on same path filesystem".into(),
            ));
        }
        return Ok(t);
    }
    let default = std::env::temp_dir();
    if same_filesystem(path, &default).unwrap_or(false) {
        Ok(default)
    } else {
        // The system temp dir is on another filesystem: fall back to the
        // queue directory so that the rename stays atomic.
        Ok(path.to_path_buf())
    }
}

#[cfg(unix)]
fn same_filesystem(a: &Path, b: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let da = std::fs::metadata(a)?.dev();
    let db = std::fs::metadata(b)?.dev();
    Ok(da == db)
}

#[cfg(windows)]
fn same_filesystem(a: &Path, b: &Path) -> Result<bool> {
    use std::path::Prefix;
    fn root(p: &Path) -> Option<PathBuf> {
        std::fs::canonicalize(p).ok().and_then(|c| {
            c.components().next().and_then(|c| match c {
                std::path::Component::Prefix(prefix) => match prefix.kind() {
                    Prefix::Disk(d) | Prefix::VerbatimDisk(d) => {
                        Some(PathBuf::from(format!("{}:", d as char)))
                    }
                    _ => None,
                },
                _ => None,
            })
        })
    }
    Ok(root(a).is_some() && root(a) == root(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_serializes_like_python_dict() {
        let info = QueueInfo::new(10);
        let json = crate::serializers::Json.dumps(&info).unwrap();
        assert_eq!(
            String::from_utf8(json).unwrap(),
            r#"{"chunksize": 10, "size": 0, "tail": [0, 0, 0], "head": [0, 0, 0]}"#
        );
    }
}
