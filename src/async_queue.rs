//! Asynchronous file-based persistent queue — port of `persistqueue.async_queue`.
//!
//! Same on-disk layout as [`crate::Queue`] (chunk files + `info`), driven
//! with `tokio::fs`. A queue written by the sync API can be read by this
//! one and vice versa.
//!
//! Blocking follows Python's cancellation contract: cancelling a `put` while
//! it waits for capacity enqueues nothing, but once the item is being written
//! the write is completed before the cancellation propagates.
//!
//! ```no_run
//! # async fn demo() -> persist_queue::Result<()> {
//! use persist_queue::AsyncQueue;
//!
//! let q = AsyncQueue::new("mypath").await?;
//! q.put("a").await?;
//! let a: String = q.get().await?;
//! q.task_done().await?;
//! # Ok(())
//! # }
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, Notify};

use crate::error::{Error, Result};
use crate::queue::{resolve_tempdir, QueueInfo};
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};

/// Asynchronous, persistent FIFO queue backed by chunk files.
///
/// Every method takes `&self`; share the queue with an `Arc` or a borrowed
/// reference across `tokio::spawn`ed tasks.
pub struct AsyncQueue<S: Serializer = DefaultSerializer> {
    path: PathBuf,
    tempdir: PathBuf,
    maxsize: u64,
    autosave: bool,
    serializer: Arc<S>,
    state: Arc<Mutex<State>>,
    not_empty: Notify,
    not_full: Notify,
    all_tasks_done: Notify,
}

struct State {
    info: QueueInfo,
    head: Option<tokio::fs::File>,
    tail: Option<BufReader<tokio::fs::File>>,
    unfinished: u64,
    update_info: bool,
}

/// Builder for [`AsyncQueue`], mirroring the Python constructor keywords.
#[derive(Debug, Clone)]
pub struct AsyncQueueBuilder<S: Serializer = DefaultSerializer> {
    path: PathBuf,
    maxsize: u64,
    chunksize: u64,
    tempdir: Option<PathBuf>,
    autosave: bool,
    serializer: S,
}

impl<S: Serializer> AsyncQueueBuilder<S> {
    /// Defaults: `maxsize=0`, `chunksize=100`, `tempdir=None`, `autosave=False`.
    pub fn new(path: impl Into<PathBuf>, serializer: S) -> Self {
        AsyncQueueBuilder {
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

    /// Directory for the temporary `info` file; must share the queue's filesystem.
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
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> AsyncQueueBuilder<S2> {
        AsyncQueueBuilder {
            path: self.path,
            maxsize: self.maxsize,
            chunksize: self.chunksize,
            tempdir: self.tempdir,
            autosave: self.autosave,
            serializer,
        }
    }

    /// Create the directory and open the queue.
    pub async fn build(self) -> Result<AsyncQueue<S>> {
        AsyncQueue::init(self).await
    }
}

impl AsyncQueue<DefaultSerializer> {
    /// Open (or create) a queue with the default serializer and options.
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        AsyncQueue::with_serializer(path, DefaultSerializer::default()).await
    }

    /// Start building a queue with the default serializer.
    pub fn builder(path: impl Into<PathBuf>) -> AsyncQueueBuilder<DefaultSerializer> {
        AsyncQueueBuilder::new(path, DefaultSerializer::default())
    }
}

impl<S: Serializer> AsyncQueue<S> {
    /// Open (or create) a queue with a custom serializer and default options.
    pub async fn with_serializer(path: impl AsRef<Path>, serializer: S) -> Result<Self> {
        AsyncQueueBuilder::new(path.as_ref(), serializer)
            .build()
            .await
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(path: impl Into<PathBuf>, serializer: S) -> AsyncQueueBuilder<S> {
        AsyncQueueBuilder::new(path, serializer)
    }

    async fn init(cfg: AsyncQueueBuilder<S>) -> Result<Self> {
        tokio::fs::create_dir_all(&cfg.path).await?;
        let tempdir = resolve_tempdir(&cfg.path, cfg.tempdir)?;

        let queue = AsyncQueue {
            path: cfg.path,
            tempdir,
            maxsize: cfg.maxsize,
            autosave: cfg.autosave,
            serializer: Arc::new(cfg.serializer),
            state: Arc::new(Mutex::new(State {
                info: QueueInfo::new(cfg.chunksize),
                head: None,
                tail: None,
                unfinished: 0,
                update_info: true,
            })),
            not_empty: Notify::new(),
            not_full: Notify::new(),
            all_tasks_done: Notify::new(),
        };

        let mut st = queue.state.lock().await;
        st.info = queue.load_info(cfg.chunksize).await?;
        // Truncate garbage a crash may have left in the head file.
        let [hnum, _, hoffset] = st.info.head;
        let headfn = queue.qfile(hnum);
        if tokio::fs::try_exists(&headfn).await?
            && hoffset < tokio::fs::metadata(&headfn).await?.len()
        {
            let f = tokio::fs::OpenOptions::new()
                .append(true)
                .open(&headfn)
                .await?;
            f.set_len(hoffset).await?;
        }
        st.head = Some(queue.open_chunk(hnum, true).await?);
        let [tnum, _, toffset] = st.info.tail;
        let mut tail = BufReader::new(queue.open_chunk(tnum, false).await?);
        tail.seek(std::io::SeekFrom::Start(toffset)).await?;
        st.tail = Some(tail);
        st.unfinished = st.info.size;
        drop(st);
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

    /// Whether `get` persists immediately.
    pub fn autosave(&self) -> bool {
        self.autosave
    }

    /// Snapshot of the on-disk metadata.
    pub async fn info(&self) -> QueueInfo {
        self.state.lock().await.info.clone()
    }

    /// Number of items currently in the queue.
    pub async fn len(&self) -> u64 {
        self.state.lock().await.info.size
    }

    /// `true` when the queue holds no items.
    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    /// `true` when `maxsize > 0` and the queue holds `maxsize` items.
    pub async fn is_full(&self) -> bool {
        let maxsize = self.maxsize;
        maxsize > 0 && self.len().await >= maxsize
    }

    /// Put an item, waiting while the queue is full.
    pub async fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<()> {
        let st = self.wait_for_capacity(None).await?;
        self.put_locked(st, item).await
    }

    /// Put an item, giving up with [`Error::Full`] after `timeout`.
    pub async fn put_timeout<T: ?Sized + Serialize>(
        &self,
        item: &T,
        timeout: Duration,
    ) -> Result<()> {
        let st = self.wait_for_capacity(Some(timeout)).await?;
        self.put_locked(st, item).await
    }

    /// Put an item without waiting; [`Error::Full`] if the queue is full.
    pub async fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<()> {
        let st = self.wait_for_capacity(Some(Duration::ZERO)).await?;
        self.put_locked(st, item).await
    }

    /// Remove and return the oldest item, waiting until one is available.
    pub async fn get<T: DeserializeOwned>(&self) -> Result<T> {
        self.get_inner(None).await
    }

    /// Remove and return the oldest item, or [`Error::Empty`] after `timeout`.
    pub async fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        self.get_inner(Some(timeout)).await
    }

    /// Remove and return the oldest item, or [`Error::Empty`] if none.
    pub async fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        self.get_inner(Some(Duration::ZERO)).await
    }

    /// Mark the most recent `get` as processed and persist the queue state.
    pub async fn task_done(&self) -> Result<()> {
        let mut st = self.state.lock().await;
        if st.unfinished == 0 {
            return Err(Error::TaskDoneTooMany);
        }
        st.unfinished -= 1;
        if st.unfinished == 0 {
            self.all_tasks_done.notify_waiters();
        }
        if !self.autosave && st.update_info {
            self.save_info(&st).await?;
            st.update_info = false;
        }
        Ok(())
    }

    /// Wait until every item put into the queue has been `task_done`d.
    pub async fn join(&self) {
        let mut st = self.state.lock().await;
        while st.unfinished > 0 {
            let notified = self.all_tasks_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if st.unfinished == 0 {
                break;
            }
            drop(st);
            notified.await;
            st = self.state.lock().await;
        }
    }

    /// Close the chunk files. Further operations fail with [`Error::NotOpen`].
    pub async fn close(&self) {
        let mut st = self.state.lock().await;
        st.head = None;
        st.tail = None;
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    /// Lock the state, waiting until there is room for one more item.
    async fn wait_for_capacity(
        &self,
        timeout: Option<Duration>,
    ) -> Result<tokio::sync::OwnedMutexGuard<State>> {
        let mut st = self.state.clone().lock_owned().await;
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        while self.maxsize > 0 && st.info.size >= self.maxsize {
            let notified = self.not_full.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if st.info.size < self.maxsize {
                break;
            }
            match deadline {
                None => {
                    drop(st);
                    notified.await;
                }
                Some(d) => {
                    let remaining = d.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Full);
                    }
                    drop(st);
                    if tokio::time::timeout(remaining, notified).await.is_err() {
                        return Err(Error::Full);
                    }
                }
            }
            st = self.state.clone().lock_owned().await;
        }
        Ok(st)
    }

    async fn put_locked<T: ?Sized + Serialize>(
        &self,
        mut st: tokio::sync::OwnedMutexGuard<State>,
        item: &T,
    ) -> Result<()> {
        let bytes = self.serializer.dumps(item)?;
        let chunksize = st.info.chunksize;
        let [mut hnum, mut hpos, _] = st.info.head;
        {
            let head = st.head.as_mut().ok_or(Error::NotOpen)?;
            // Framing goes through the blocking pool: `tokio::fs::File`
            // implements `std::io::Write` by blocking, and finishing the
            // write off-runtime keeps `put` cancellation-safe once it began.
            let mut std_head = head.try_clone().await?.into_std().await;
            let serializer = self.serializer.clone();
            tokio::task::spawn_blocking(move || serializer.write_frame(&bytes, &mut std_head))
                .await
                .map_err(|e| Error::Corrupted(format!("blocking task failed: {e}")))??;
            head.flush().await?;
            hpos += 1;
            if hpos == chunksize {
                hpos = 0;
                hnum += 1;
                head.sync_all().await?;
                *head = self.open_chunk(hnum, true).await?;
            }
        }
        let offset = st
            .head
            .as_mut()
            .ok_or(Error::NotOpen)?
            .stream_position()
            .await?;
        st.info.size += 1;
        st.info.head = [hnum, hpos, offset];
        self.save_info(&st).await?;
        st.unfinished += 1;
        self.not_empty.notify_waiters();
        Ok(())
    }

    async fn get_inner<T: DeserializeOwned>(&self, timeout: Option<Duration>) -> Result<T> {
        let mut st = self.state.lock().await;
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        while st.info.size == 0 {
            let notified = self.not_empty.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if st.info.size != 0 {
                break;
            }
            match deadline {
                None => {
                    drop(st);
                    notified.await;
                }
                Some(d) => {
                    let remaining = d.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Empty);
                    }
                    drop(st);
                    if tokio::time::timeout(remaining, notified).await.is_err() {
                        return Err(Error::Empty);
                    }
                }
            }
            st = self.state.lock().await;
        }
        let item = self.get_locked(&mut st).await?;
        self.not_full.notify_waiters();
        Ok(item)
    }

    async fn get_locked<T: DeserializeOwned>(&self, st: &mut State) -> Result<T> {
        let State { info, tail, .. } = st;
        let [tnum, tcnt, _] = info.tail;
        let [hnum, hcnt, _] = info.head;
        if (tnum, tcnt) >= (hnum, hcnt) {
            return Err(Error::corrupted(format!(
                "info reports {} item(s) but tail position {tnum}/{tcnt} has reached head {hnum}/{hcnt}",
                info.size
            )));
        }
        let reader = tail.as_mut().ok_or(Error::NotOpen)?;
        let frame = self.serializer.read_frame_async(reader).await?;
        let item: T = self.serializer.loads(&frame)?;
        let mut toffset = reader.stream_position().await?;
        let mut tcnt = tcnt + 1;
        let mut tnum = tnum;
        if tcnt == info.chunksize && tnum <= hnum {
            tcnt = 0;
            toffset = 0;
            tnum += 1;
            *tail = Some(BufReader::new(self.open_chunk(tnum, false).await?));
        }
        info.size -= 1;
        info.tail = [tnum, tcnt, toffset];
        if self.autosave {
            self.save_info(st).await?;
            st.update_info = false;
        } else {
            st.update_info = true;
        }
        Ok(item)
    }

    async fn open_chunk(&self, number: u64, append: bool) -> Result<tokio::fs::File> {
        let mut opts = tokio::fs::OpenOptions::new();
        if append {
            opts.read(true).append(true).create(true);
        } else {
            opts.read(true);
        }
        Ok(opts.open(self.qfile(number)).await?)
    }

    async fn load_info(&self, default_chunksize: u64) -> Result<QueueInfo> {
        let infopath = self.info_path();
        if tokio::fs::try_exists(&infopath).await? {
            let bytes = tokio::fs::read(&infopath).await?;
            self.serializer.loads(&bytes)
        } else {
            Ok(QueueInfo::new(default_chunksize))
        }
    }

    async fn save_info(&self, st: &State) -> Result<()> {
        let bytes = self.serializer.dumps(&st.info)?;
        let tmp = tempfile::Builder::new()
            .prefix("persist-queue-info-")
            .tempfile_in(&self.tempdir)?;
        let (f, path) = tmp.into_parts();
        let mut f = tokio::fs::File::from_std(f);
        f.write_all(&bytes).await?;
        f.sync_all().await?;
        drop(f);
        tokio::fs::rename(&path, self.info_path()).await?;
        self.clear_tail_files(&st.info).await
    }

    async fn clear_tail_files(&self, info: &QueueInfo) -> Result<()> {
        let mut tnum = info.tail[0];
        while tnum >= 1 {
            tnum -= 1;
            let path = self.qfile(tnum);
            match tokio::fs::remove_file(&path).await {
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
