use std::ffi::CString;
use std::io;
use std::os::raw::{c_char, c_int};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, RwLock};
use tokio::time;
use uintn::UintN;

use crate::Error;
use normfs_fs::Fs;
use normfs_store::offloader::QueueOffloader;
use normfs_store::{DiskUsage, Layer, QueueBytes, StoreError};
use normfs_types::events::{self, EventSink, EvictionBlock, SystemEvent};
use normfs_types::QueueId;
use normfs_wal::WalSettings;

// Mirrors c/include/normfs/disk_monitor.h.
const NORMFS_DISK_ID_MAX: usize = 48;

const NORMFS_DISK_OK: c_int = 0;
const NORMFS_DISK_ERR_INVALID_ARG: c_int = 1;
const NORMFS_DISK_ERR_PATH_TOO_LONG: c_int = 2;
const NORMFS_DISK_ERR_ID_OVERFLOW: c_int = 3;
const NORMFS_DISK_ERR_TOO_DEEP: c_int = 4;
const NORMFS_DISK_ERR_TOO_MANY: c_int = 5;
const NORMFS_DISK_ERR_NOT_FOUND: c_int = 6;
const NORMFS_DISK_ERR_IO: c_int = 7;

const NORMFS_DISK_STOP_MORE: c_int = 0;
const NORMFS_DISK_STOP_FREED: c_int = 1;
const NORMFS_DISK_STOP_GAP: c_int = 2;
const NORMFS_DISK_STOP_BOUND: c_int = 3;
const NORMFS_DISK_STOP_ERROR: c_int = 4;
const NORMFS_DISK_STOP_STALE: c_int = 5;

#[repr(C)]
#[derive(Clone, Copy)]
struct CDiskResult {
    os_error: c_int,
    status: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct CDiskId {
    hex: [u8; NORMFS_DISK_ID_MAX],
    len: usize,
}

#[repr(C)]
struct CDiskScan {
    total: u64,
    min: CDiskId,
    has_min: c_int,
}

#[repr(C)]
struct CDiskEvictReq {
    store_dir: *const c_char,
    store_dir_len: usize,
    wal_dir: *const c_char,
    wal_dir_len: usize,
    root: usize,
    next: CDiskId,
    bound: CDiskId,
    has_bound: c_int,
    to_free: u64,
    store_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct CDiskEvent {
    id: CDiskId,
    size: u64,
    freed: u64,
    kind: c_int,
    deleted: c_int,
    os_error: c_int,
}

unsafe extern "C" {
    #[cfg(test)]
    fn normfs_disk_path(
        dir: *const c_char,
        dir_len: usize,
        id: *const CDiskId,
        kind: c_int,
        out: *mut u8,
        out_len: usize,
        used: *mut usize,
    ) -> CDiskResult;

    fn normfs_disk_scan(
        dir: *const c_char,
        dir_len: usize,
        root: usize,
        kind: c_int,
        out: *mut CDiskScan,
    ) -> CDiskResult;

    fn normfs_disk_evict(
        req: *mut CDiskEvictReq,
        events: *mut CDiskEvent,
        cap: usize,
        count: *mut usize,
        stop: *mut c_int,
    ) -> CDiskResult;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    Store,
    Wal,
}

impl FileKind {
    fn c(self) -> c_int {
        match self {
            FileKind::Store => 0,
            FileKind::Wal => 1,
        }
    }

    fn from_c(kind: c_int) -> io::Result<Self> {
        match kind {
            0 => Ok(FileKind::Store),
            1 => Ok(FileKind::Wal),
            other => Err(io::Error::other(format!(
                "unknown file kind {} from the C disk layer",
                other
            ))),
        }
    }
}

impl From<FileKind> for events::FileKind {
    fn from(kind: FileKind) -> Self {
        match kind {
            FileKind::Store => events::FileKind::Store,
            FileKind::Wal => events::FileKind::Wal,
        }
    }
}

impl std::fmt::Display for FileKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FileKind::Store => write!(f, "store"),
            FileKind::Wal => write!(f, "WAL"),
        }
    }
}

fn map_status(r: CDiskResult) -> io::Result<()> {
    match r.status {
        NORMFS_DISK_OK => Ok(()),
        NORMFS_DISK_ERR_IO if r.os_error != 0 => Err(io::Error::from_raw_os_error(r.os_error)),
        NORMFS_DISK_ERR_IO => Err(io::Error::other(
            "the C disk layer reported a failure without an errno",
        )),
        NORMFS_DISK_ERR_NOT_FOUND => Err(io::Error::from(io::ErrorKind::NotFound)),
        NORMFS_DISK_ERR_INVALID_ARG => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file id or kind rejected by the C disk layer",
        )),
        NORMFS_DISK_ERR_PATH_TOO_LONG => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "queue path exceeds the C layer's path limit",
        )),
        NORMFS_DISK_ERR_ID_OVERFLOW => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "file id past the layout's 48 hex digits",
        )),
        NORMFS_DISK_ERR_TOO_DEEP | NORMFS_DISK_ERR_TOO_MANY => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "queue directory is not a normfs layout",
        )),
        other => Err(io::Error::other(format!(
            "unknown status {} from the C disk layer",
            other
        ))),
    }
}

fn c_dir(dir: &Path) -> io::Result<CString> {
    #[cfg(unix)]
    let bytes = std::os::unix::ffi::OsStrExt::as_bytes(dir.as_os_str());
    // The Windows C layer takes UTF-8 and widens it for the wide-char calls.
    #[cfg(windows)]
    let bytes = dir.to_str().map(str::as_bytes).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "queue directory path is not valid UTF-8",
        )
    })?;
    CString::new(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "queue directory path contains an interior NUL",
        )
    })
}

fn c_id(id: &UintN) -> io::Result<CDiskId> {
    let hex = format!("{:x}", id.to_ubig());
    if hex.len() > NORMFS_DISK_ID_MAX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "file id past the layout's 48 hex digits",
        ));
    }
    let mut out = CDiskId {
        hex: [0u8; NORMFS_DISK_ID_MAX],
        len: hex.len(),
    };
    out.hex[..hex.len()].copy_from_slice(hex.as_bytes());
    Ok(out)
}

fn from_c_id(id: &CDiskId) -> io::Result<UintN> {
    let hex = id
        .hex
        .get(..id.len)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or_else(|| io::Error::other("malformed file id from the C disk layer"))?;
    UintN::from_hex_digits(hex)
        .map_err(|_| io::Error::other("malformed file id from the C disk layer"))
}

#[cfg(test)]
pub(crate) fn file_path(dir: &Path, kind: FileKind, id: &UintN) -> io::Result<PathBuf> {
    let dir_c = c_dir(dir)?;
    let id_c = c_id(id)?;
    let mut out = vec![0u8; 4096];
    let mut used = 0usize;

    // SAFETY: dir_c is NUL-terminated and outlives the call; out and used
    // are distinct live allocations, as the contract's \separated needs.
    let r = unsafe {
        normfs_disk_path(
            dir_c.as_ptr(),
            dir_c.as_bytes().len(),
            &id_c,
            kind.c(),
            out.as_mut_ptr(),
            out.len(),
            &mut used,
        )
    };
    map_status(r)?;
    out.truncate(used);
    Ok(PathBuf::from(String::from_utf8(out).map_err(|e| {
        io::Error::new(io::ErrorKind::InvalidData, e)
    })?))
}

pub(crate) struct DirScan {
    pub total: u64,
    pub min: Option<UintN>,
}

/// `root` is the data directory's length in `dir`, from `Fs::root_len`.
pub(crate) fn scan(dir: &Path, root: usize, kind: FileKind) -> io::Result<DirScan> {
    let dir_c = c_dir(dir)?;
    let mut out = CDiskScan {
        total: 0,
        min: CDiskId {
            hex: [0u8; NORMFS_DISK_ID_MAX],
            len: 0,
        },
        has_min: 0,
    };

    // SAFETY: as in file_path.
    let r = unsafe {
        normfs_disk_scan(
            dir_c.as_ptr(),
            dir_c.as_bytes().len(),
            root,
            kind.c(),
            &mut out,
        )
    };
    map_status(r)?;
    let min = if out.has_min == 1 {
        Some(from_c_id(&out.min)?)
    } else {
        None
    };
    Ok(DirScan {
        total: out.total,
        min,
    })
}

pub(crate) struct EvictEvent {
    pub id: UintN,
    pub kind: FileKind,
    pub size: u64,
    /// Bytes deleted by the whole eviction up to and including this event.
    pub freed: u64,
    pub result: io::Result<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stop {
    Freed,
    /// An id with neither file: the end of the queue's files.
    Gap,
    /// The next id is past the offloaded bound.
    Bound,
    /// The last event's file could not be sized or removed; `next` is its id.
    Error,
    /// `next` has only a WAL file while the store count is not used up: the
    /// count is wrong, and nothing was deleted at `next`.
    Stale,
}

pub(crate) struct Eviction {
    pub events: Vec<EvictEvent>,
    pub stop: Stop,
    pub next: UintN,
}

/// `bound` is the highest id that may go; `None` lets every id go. No WAL
/// file goes while `store_bytes`, less the store files deleted, is above 0.
pub(crate) fn evict(
    store_dir: &Path,
    wal_dir: &Path,
    root: usize,
    start: &UintN,
    bound: Option<&UintN>,
    to_free: u64,
    store_bytes: u64,
) -> io::Result<Eviction> {
    let store_c = c_dir(store_dir)?;
    let wal_c = c_dir(wal_dir)?;
    let zero = CDiskId {
        hex: [0u8; NORMFS_DISK_ID_MAX],
        len: 0,
    };
    let mut req = CDiskEvictReq {
        store_dir: store_c.as_ptr(),
        store_dir_len: store_c.as_bytes().len(),
        wal_dir: wal_c.as_ptr(),
        wal_dir_len: wal_c.as_bytes().len(),
        root,
        next: c_id(start)?,
        bound: match bound {
            Some(b) => c_id(b)?,
            None => zero,
        },
        has_bound: bound.is_some() as c_int,
        to_free,
        store_bytes,
    };
    let mut buf = [CDiskEvent {
        id: zero,
        size: 0,
        freed: 0,
        kind: 0,
        deleted: 0,
        os_error: 0,
    }; 64];
    let mut events = Vec::new();
    let mut freed = 0u64;

    let stop = loop {
        let mut count = 0usize;
        let mut stop: c_int = NORMFS_DISK_STOP_MORE;

        // SAFETY: store_c and wal_c outlive req, which outlives the call; req,
        // buf, count and stop are distinct live locals.
        let r = unsafe {
            normfs_disk_evict(&mut req, buf.as_mut_ptr(), buf.len(), &mut count, &mut stop)
        };
        let base = freed;
        for event in &buf[..count.min(buf.len())] {
            if event.deleted == 1 && event.kind == FileKind::Store.c() {
                req.store_bytes = req.store_bytes.saturating_sub(event.size);
            }
            freed = base.saturating_add(event.freed);
            events.push(EvictEvent {
                id: from_c_id(&event.id)?,
                kind: FileKind::from_c(event.kind)?,
                size: event.size,
                freed,
                result: if event.deleted == 1 {
                    Ok(())
                } else if event.os_error != 0 {
                    Err(io::Error::from_raw_os_error(event.os_error))
                } else {
                    Err(io::Error::other(
                        "the C disk layer skipped a file without an errno",
                    ))
                },
            });
        }
        map_status(r)?;

        match stop {
            NORMFS_DISK_STOP_MORE => continue,
            NORMFS_DISK_STOP_FREED => break Stop::Freed,
            NORMFS_DISK_STOP_GAP => break Stop::Gap,
            NORMFS_DISK_STOP_BOUND => break Stop::Bound,
            NORMFS_DISK_STOP_ERROR => break Stop::Error,
            NORMFS_DISK_STOP_STALE => break Stop::Stale,
            other => {
                return Err(io::Error::other(format!(
                    "unknown stop reason {} from the C disk layer",
                    other
                )));
            }
        }
    };

    Ok(Eviction {
        events,
        stop,
        next: from_c_id(&req.next)?,
    })
}

#[derive(Debug, Clone)]
pub struct DiskMonitorConfig {
    /// Maximum size in bytes for a queue (store + wal combined)
    pub max_size: usize,
    /// Monitoring interval
    pub check_interval: Duration,
    /// WAL settings to validate minimum size
    pub wal_settings: WalSettings,
    /// Whether this queue's store files go to the cloud. Without it the
    /// monitor only deletes, and deletes nothing it would have had to send.
    pub offload: bool,
}

impl DiskMonitorConfig {
    pub fn validate(&self) -> Result<(), Error> {
        let min_size = self.wal_settings.max_file_size * 3;
        if self.max_size < min_size {
            return Err(Error::Store(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "Queue max_size ({}) must be at least 3x WAL file size ({})",
                    self.max_size, min_size
                ),
            ))));
        }
        Ok(())
    }
}

pub type ForgetRange = Arc<dyn Fn(&QueueId, &UintN) + Send + Sync>;

const CHECK_INTERVAL: Duration = Duration::from_secs(60);
/// Store bytes are tracked from publication and deletion; a full walk this
/// often catches anything else that touched the directory.
const RESCAN_EVERY_TICKS: u64 = 60;

#[derive(Clone)]
struct EvictionHooks {
    forget_range: Option<ForgetRange>,
    events: EventSink,
}

struct QueueMonitor {
    fs: Fs,
    queue_id: QueueId,
    config: DiskMonitorConfig,
    store_dir: PathBuf,
    wal_dir: PathBuf,
    /// The data directory's length in both dirs.
    root: usize,
    offloader: Option<Arc<QueueOffloader>>,
    live_retention: Option<Arc<LiveRetention>>,
    store_bytes: Arc<QueueBytes>,
    /// The last eviction's `next`. Publication takes `store_bytes`' shared side, so
    /// cleanup starts here instead of walking the store for its oldest file.
    cursor: std::sync::Mutex<Option<UintN>>,
    hooks: EvictionHooks,
    /// The last block reported, so a queue stuck over its limit reports once
    /// per reason rather than on every check.
    blocked: std::sync::Mutex<Option<EvictionBlock>>,
}

struct LiveRetention {
    history: Arc<RwLock<crate::cloud_target::OffloadHistory>>,
    local: Arc<Layer>,
}

fn earliest(a: Option<UintN>, b: Option<UintN>) -> Option<UintN> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

impl QueueMonitor {
    #[cfg(test)]
    async fn new(
        fs: Fs,
        queue_id: QueueId,
        config: DiskMonitorConfig,
        root_path: PathBuf,
        offloader: Option<Arc<QueueOffloader>>,
        disk_usage: Arc<DiskUsage>,
        hooks: EvictionHooks,
    ) -> Result<Self, Error> {
        let monitor = Self::unscanned(
            fs, queue_id, config, root_path, offloader, disk_usage, hooks,
        )?;
        monitor.rescan_store().await?;
        Ok(monitor)
    }

    fn unscanned(
        fs: Fs,
        queue_id: QueueId,
        config: DiskMonitorConfig,
        root_path: PathBuf,
        offloader: Option<Arc<QueueOffloader>>,
        disk_usage: Arc<DiskUsage>,
        hooks: EvictionHooks,
    ) -> Result<Self, Error> {
        let offloader = offloader.filter(|_| config.offload);

        let store_dir = queue_id.to_store_dir(&root_path);
        let wal_dir = queue_id.to_wal_dir(&root_path);
        let root = fs.root_len(&store_dir)?;
        let store_bytes = disk_usage.queue(&queue_id);

        Ok(Self {
            fs,
            queue_id,
            config,
            store_dir,
            wal_dir,
            root,
            offloader,
            live_retention: None,
            store_bytes,
            cursor: std::sync::Mutex::new(None),
            hooks,
            blocked: std::sync::Mutex::new(None),
        })
    }

    fn report_blocked(&self, reason: EvictionBlock, held_at: Option<UintN>, queue_bytes: u64) {
        if self.blocked.lock().unwrap().replace(reason) == Some(reason) {
            return;
        }
        self.hooks.events.emit(SystemEvent::EvictionBlocked {
            queue: self.queue_id.clone(),
            reason,
            held_at,
            queue_bytes,
            limit_bytes: self.config.max_size as u64,
        });
    }

    async fn scan_dir(&self, dir: &Path, kind: FileKind) -> Result<DirScan, Error> {
        let dir = dir.to_path_buf();
        let root = self.root;
        Ok(self.fs.run_blocking(move || scan(&dir, root, kind)).await?)
    }

    async fn rescan_store(&self) -> Result<(), Error> {
        let min = self.recount_store().await?;
        *self.cursor.lock().unwrap() = min;
        Ok(())
    }

    /// Lowers the tracked store bytes to what a scan finds, if that is less:
    /// files gone by hand or behind a link must not be paid for with others.
    /// The scan holds no lock, so a file published during it may be missed and
    /// left uncounted until the next rescan, which errs toward deleting less.
    async fn reconcile_store(&self) -> Result<(), Error> {
        let dir = self.store_dir.clone();
        let root = self.root;
        let found = self
            .fs
            .run_blocking(move || Ok(scan(&dir, root, FileKind::Store)?.total))
            .await?;
        let tracked = self.store_bytes.clone().exclusive().await;
        if found < tracked.get() {
            tracked.set(found);
        }
        Ok(())
    }

    /// Sets the tracked store bytes to what is there and returns the oldest id.
    async fn recount_store(&self) -> Result<Option<UintN>, Error> {
        let tracked = self.store_bytes.clone().exclusive().await;
        let dir = self.store_dir.clone();
        let root = self.root;
        let min = self
            .fs
            .run_blocking(move || {
                let store = scan(&dir, root, FileKind::Store)?;
                tracked.set(store.total);
                Ok(store.min)
            })
            .await?;
        Ok(min)
    }

    /// Only the minimum is wanted, so the walk runs without the lock.
    async fn locate_oldest(&self, wal_min: Option<UintN>) -> Result<Option<UintN>, Error> {
        let store = self.scan_dir(&self.store_dir, FileKind::Store).await?;
        Ok(earliest(store.min, wal_min))
    }

    #[cfg(test)]
    async fn get_queue_size(&self) -> Result<u64, Error> {
        let wal = self.scan_dir(&self.wal_dir, FileKind::Wal).await?.total;
        Ok(self.store_bytes.bytes().saturating_add(wal))
    }

    /// `None` when the queue is already under its limit.
    /// With `check_store`, a WAL file found where the tracked store bytes say a
    /// store file should be stops the eviction (`Stop::Stale`).
    async fn evict_from(
        &self,
        start: UintN,
        bound: Option<UintN>,
        wal_total: u64,
        check_store: bool,
    ) -> Result<Option<Eviction>, Error> {
        let max_size = self.config.max_size as u64;
        let tracked = self.store_bytes.clone().exclusive().await;
        let store_dir = self.store_dir.clone();
        let wal_dir = self.wal_dir.clone();
        let root = self.root;
        let evicted = self.fs.run_blocking(move || {
            let to_free = tracked
                .get()
                .saturating_add(wal_total)
                .saturating_sub(max_size);
            if to_free == 0 {
                return Ok(None);
            }
            let store_bytes = if check_store { tracked.get() } else { 0 };
            let result = evict(
                &store_dir,
                &wal_dir,
                root,
                &start,
                bound.as_ref(),
                to_free,
                store_bytes,
            );
            match &result {
                Ok(eviction) => {
                    for event in &eviction.events {
                        if event.kind == FileKind::Store && event.result.is_ok() {
                            tracked.sub(event.size);
                        }
                    }
                }
                // Deletions before the failure are not reported back.
                Err(_) => tracked.set(scan(&store_dir, root, FileKind::Store)?.total),
            }
            result.map(Some)
        });
        Ok(evicted.await?)
    }

    async fn cleanup_oldest_files(
        &self,
        current_size: u64,
        wal_scan: DirScan,
    ) -> Result<(), Error> {
        let max_size = self.config.max_size as u64;
        let to_free = current_size.saturating_sub(max_size);
        if to_free == 0 {
            return Ok(());
        }

        log::info!(
            target: "normfs::disk_monitor",
            "Queue '{}' size {} exceeds limit {}, need to free {} bytes",
            self.queue_id.short(),
            current_size,
            max_size,
            to_free
        );

        let history = match &self.live_retention {
            Some(retention) => Some(retention.history.read().await),
            None => None,
        };
        let offloader = self.offloader.as_ref().filter(|_| {
            history
                .as_deref()
                .is_none_or(|history| history.pending_possible(&self.queue_id))
        });
        let mut bound = match offloader {
            None => None,
            Some(offloader) => match offloader.get_latest_offloaded_id().await {
                Some(id) => Some(id),
                None => {
                    log::warn!(
                        target: "normfs::disk_monitor",
                        "Queue '{}' over its limit but nothing is offloaded to S3 yet; deleting nothing",
                        self.queue_id.short()
                    );
                    self.report_blocked(EvictionBlock::NotOffloaded, None, current_size);
                    return Ok(());
                }
            },
        };
        if let Some(retention) = &self.live_retention {
            let latest = retention
                .local
                .last_file_id(&self.queue_id)
                .await
                .map_err(|error| Error::Store(StoreError::Io(error.into())))?;
            if let Some(latest) = latest {
                // Recovery must keep its last file and entry IDs even after the
                // configured destination no longer contains any old objects.
                let before_latest = latest.sub(&UintN::one()).unwrap_or_default();
                bound = Some(
                    bound.map_or_else(|| before_latest.clone(), |id| id.min(before_latest.clone())),
                );
            }
        }

        let remembered = self.cursor.lock().unwrap().clone();
        let mut from_cursor = remembered.is_some();
        let mut start = match remembered {
            Some(cursor) => earliest(Some(cursor), wal_scan.min.clone()),
            None => self.locate_oldest(wal_scan.min.clone()).await?,
        };

        let eviction = loop {
            let Some(from) = start.clone() else {
                log::warn!(
                    target: "normfs::disk_monitor",
                    "No files found to delete for queue '{}'",
                    self.queue_id.short()
                );
                self.report_blocked(EvictionBlock::NothingFound, None, current_size);
                return Ok(());
            };
            let mut eviction = match self
                .evict_from(from, bound.clone(), wal_scan.total, true)
                .await
            {
                Ok(Some(eviction)) => eviction,
                Ok(None) => return Ok(()),
                Err(e) => {
                    *self.cursor.lock().unwrap() = None;
                    return Err(e);
                }
            };
            // A WAL file where the count expects store files: those are gone by
            // hand or behind a link. The store is recounted once, here only,
            // before any WAL file goes for them.
            if eviction.stop == Stop::Stale {
                self.recount_store().await?;
                let rest = match self
                    .evict_from(eviction.next.clone(), bound.clone(), wal_scan.total, false)
                    .await
                {
                    Ok(rest) => rest,
                    Err(e) => {
                        *self.cursor.lock().unwrap() = None;
                        return Err(e);
                    }
                };
                match rest {
                    Some(rest) => {
                        let base = eviction.events.last().map_or(0, |e| e.freed);
                        eviction.events.extend(rest.events.into_iter().map(|mut e| {
                            e.freed = base.saturating_add(e.freed);
                            e
                        }));
                        eviction.stop = rest.stop;
                        eviction.next = rest.next;
                    }
                    None => eviction.stop = Stop::Freed,
                }
            }
            // Nothing at the cursor: files removed by hand or behind a link, or
            // a WAL file older than the store. The tracked bytes may still count
            // the missing files, so they are recounted before anything else goes.
            if from_cursor && eviction.stop == Stop::Gap && eviction.events.is_empty() {
                self.rescan_store().await?;
                if self.store_bytes.bytes().saturating_add(wal_scan.total) <= max_size {
                    *self.blocked.lock().unwrap() = None;
                    return Ok(());
                }
                let oldest = earliest(self.cursor.lock().unwrap().clone(), wal_scan.min.clone());
                if oldest != start {
                    start = oldest;
                    from_cursor = false;
                    continue;
                }
            }
            break eviction;
        };
        *self.cursor.lock().unwrap() = Some(eviction.next.clone());

        let left = current_size.saturating_sub(eviction.events.last().map_or(0, |e| e.freed));

        for event in eviction.events {
            match event.result {
                Ok(()) => {
                    if event.kind == FileKind::Store {
                        if let Some(forget) = &self.hooks.forget_range {
                            forget(&self.queue_id, &event.id);
                        }
                    }
                    self.hooks.events.emit(SystemEvent::FileEvicted {
                        queue: self.queue_id.clone(),
                        kind: event.kind.into(),
                        file_id: event.id.clone(),
                        file_bytes: event.size,
                        queue_bytes: current_size.saturating_sub(event.freed),
                        // With an offloader, eviction stops at the offloaded bound.
                        in_cloud: event.kind == FileKind::Store && self.offloader.is_some(),
                    });
                    log::info!(
                        target: "normfs::disk_monitor",
                        "Deleted {} file {} ({} bytes) of queue '{}', size now: {} bytes",
                        event.kind,
                        event.id,
                        event.size,
                        self.queue_id.short(),
                        current_size.saturating_sub(event.freed)
                    );
                }
                Err(e) => log::error!(
                    target: "normfs::disk_monitor",
                    "Failed to delete {} file {} of queue '{}': {}",
                    event.kind,
                    event.id,
                    self.queue_id.short(),
                    e
                ),
            }
        }

        match eviction.stop {
            Stop::Freed => *self.blocked.lock().unwrap() = None,
            Stop::Gap => {
                log::info!(
                    target: "normfs::disk_monitor",
                    "No more files to delete for queue '{}', stopping cleanup at id {}",
                    self.queue_id.short(),
                    eviction.next
                );
                self.report_blocked(EvictionBlock::NothingFound, Some(eviction.next), left);
            }
            Stop::Bound => {
                log::warn!(
                    target: "normfs::disk_monitor",
                    "Skipping deletion of file {} of queue '{}' - not yet offloaded to S3",
                    eviction.next,
                    self.queue_id.short()
                );
                self.report_blocked(EvictionBlock::NotOffloaded, Some(eviction.next), left);
            }
            Stop::Error => {
                log::warn!(
                    target: "normfs::disk_monitor",
                    "Cleanup of queue '{}' holds at id {} until it can be deleted",
                    self.queue_id.short(),
                    eviction.next
                );
                self.report_blocked(EvictionBlock::DeleteFailed, Some(eviction.next), left);
            }
            // The second pass after the recount runs without the check.
            Stop::Stale => {}
        }

        Ok(())
    }

    async fn check_and_cleanup(&self, rescan: bool) -> Result<(), Error> {
        if rescan {
            self.rescan_store().await?;
        }
        let wal_scan = self.scan_dir(&self.wal_dir, FileKind::Wal).await?;
        let mut current_size = self.store_bytes.bytes().saturating_add(wal_scan.total);
        if current_size > self.config.max_size as u64 && !rescan {
            self.reconcile_store().await?;
            current_size = self.store_bytes.bytes().saturating_add(wal_scan.total);
        }

        if current_size > self.config.max_size as u64 {
            self.cleanup_oldest_files(current_size, wal_scan).await?;
        } else {
            *self.blocked.lock().unwrap() = None;
            log::debug!(
                target: "normfs::disk_monitor",
                "Queue '{}' size {} is within limit {}",
                self.queue_id.short(),
                current_size,
                self.config.max_size
            );
        }

        Ok(())
    }
}

#[derive(Default)]
struct Monitors {
    limit: Option<usize>,
    queues: std::collections::HashMap<QueueId, QueueMonitor>,
}

pub struct DiskMonitor {
    fs: Fs,
    monitors: Arc<RwLock<Monitors>>,
    changed: Arc<Notify>,
    root_path: PathBuf,
    handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    disk_usage: Arc<DiskUsage>,
    hooks: EvictionHooks,
    live_retention: Option<Arc<LiveRetention>>,
}

impl Drop for DiskMonitor {
    fn drop(&mut self) {
        self.stop();
    }
}

impl DiskMonitor {
    /// Ends the check loop. Only drop calls it: until then `close` keeps the directory locked,
    /// so no other instance can have it while a closed one still evicts.
    pub fn stop(&self) {
        if let Some(handle) = self.handle.lock().unwrap().take() {
            handle.abort();
        }
    }

    pub async fn new(
        fs: Fs,
        root_path: impl AsRef<Path>,
        forget_range: Option<ForgetRange>,
        disk_usage: Arc<DiskUsage>,
        events: EventSink,
        limit: Option<usize>,
    ) -> Result<Self, Error> {
        let monitors = Arc::new(RwLock::new(Monitors {
            limit,
            ..Default::default()
        }));
        let changed = Arc::new(Notify::new());
        let monitors_clone = monitors.clone();
        let wake = changed.clone();

        let handle = tokio::spawn(async move {
            let mut interval = time::interval(CHECK_INTERVAL);
            let mut ticks: u64 = 0;
            interval.tick().await;

            loop {
                let rescan = tokio::select! {
                    _ = wake.notified() => true,
                    _ = interval.tick() => {
                        ticks += 1;
                        ticks.is_multiple_of(RESCAN_EVERY_TICKS)
                    }
                };
                let monitors = monitors_clone.read().await;
                if monitors.limit.is_some() {
                    for (queue_id, monitor) in &monitors.queues {
                        if let Err(e) = monitor.check_and_cleanup(rescan).await {
                            log::error!(target: "normfs::disk_monitor",
                                "Error checking queue '{}': {e}", queue_id.short());
                        }
                    }
                }
            }
        });

        Ok(Self {
            fs,
            monitors,
            changed,
            root_path: root_path.as_ref().to_path_buf(),
            handle: std::sync::Mutex::new(Some(handle)),
            disk_usage,
            hooks: EvictionHooks {
                forget_range,
                events,
            },
            live_retention: None,
        })
    }

    pub async fn limit(&self) -> Option<usize> {
        self.monitors.read().await.limit
    }

    pub async fn set_limit(&self, limit: Option<usize>) {
        // Wait for any pass already deleting files before publishing a new limit.
        let mut monitors = self.monitors.write().await;
        if monitors.limit == limit {
            return;
        }
        monitors.limit = limit;
        if let Some(limit) = limit {
            for monitor in monitors.queues.values_mut() {
                monitor.config.max_size = limit;
                *monitor.blocked.lock().unwrap() = None;
            }
            self.changed.notify_one();
        }
    }

    pub(crate) fn with_live_retention(
        mut self,
        history: Arc<RwLock<crate::cloud_target::OffloadHistory>>,
        local: Arc<Layer>,
    ) -> Self {
        self.live_retention = Some(Arc::new(LiveRetention { history, local }));
        self
    }

    pub async fn add_queue(
        &self,
        queue_id: &QueueId,
        mut config: DiskMonitorConfig,
        offloader: Option<Arc<QueueOffloader>>,
    ) -> Result<(), Error> {
        let mut monitors = self.monitors.write().await;
        if let Some(limit) = monitors.limit {
            config.max_size = limit;
            config.validate()?;
        }

        let mut monitor = QueueMonitor::unscanned(
            self.fs.clone(),
            queue_id.clone(),
            config,
            self.root_path.clone(),
            offloader,
            self.disk_usage.clone(),
            self.hooks.clone(),
        )?;
        if monitor.offloader.is_some() {
            monitor.live_retention.clone_from(&self.live_retention);
        }
        if monitors.limit.is_some() {
            monitor.check_and_cleanup(true).await?;
        }
        monitors.queues.insert(queue_id.clone(), monitor);
        Ok(())
    }
}

#[cfg(test)]
#[path = "disk_monitor_test.rs"]
mod disk_monitor_test;
