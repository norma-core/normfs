use std::{sync::Arc, time::Duration};

use log::{debug, error, info, warn};
use normfs_types::QueueId;
use normfs_types::events::{EventSink, FileFacts, SystemEvent, UploadFailure};
use normfs_wal::WAL_HEADER_V1_MIN_SIZE;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uintn::UintN;

use crate::backend::{Backend, BackendError, End};
use crate::layer::Layer;
use crate::store_file::{self, HEAD_LEN};

const RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub enum OffloadError {
    /// The file is no longer in the first layer.
    LocalFileError(String),
    /// The file is there but could not be read this time.
    LocalReadError(String),
    RemoteError(String),
}

impl OffloadError {
    fn local(e: BackendError) -> Self {
        let e = std::io::Error::from(e);
        if e.kind() == std::io::ErrorKind::NotFound {
            OffloadError::LocalFileError(e.to_string())
        } else {
            OffloadError::LocalReadError(e.to_string())
        }
    }
}

impl std::fmt::Display for OffloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OffloadError::LocalFileError(msg) => write!(f, "Local file error: {}", msg),
            OffloadError::LocalReadError(msg) => write!(f, "Local read error: {}", msg),
            OffloadError::RemoteError(msg) => write!(f, "Remote error: {}", msg),
        }
    }
}

impl std::error::Error for OffloadError {}

/// Moves a queue's files from one of its layers to the next: today the local
/// store to the bucket. A file counts as moved once the next layer holds it
/// at the same size. The bound handed to eviction is contiguous: every file
/// up to it is in the next layer, whatever order the files landed in.
#[derive(Debug)]
pub struct QueueOffloader {
    shared: Arc<Shared>,
    worker: JoinHandle<()>,
}

#[derive(Clone)]
pub struct UploadFilter {
    rules: globset::GlobSet,
    excludes: Vec<bool>,
}

impl UploadFilter {
    /// The first matching rule wins. A rule prefixed by `!` keeps its matches enabled.
    pub fn new(patterns: &[String]) -> Result<Self, globset::Error> {
        let mut builder = globset::GlobSetBuilder::new();
        let mut excludes = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            let allow = pattern.strip_prefix('!');
            builder.add(globset::Glob::new(allow.unwrap_or(pattern))?);
            excludes.push(allow.is_none());
        }
        Ok(Self {
            rules: builder.build()?,
            excludes,
        })
    }

    pub fn allows(&self, queue: &QueueId) -> bool {
        !self
            .rules
            .matches(queue.as_str())
            .first()
            .is_some_and(|&index| self.excludes[index])
    }
}

pub struct UploadTarget {
    layer: Arc<Layer>,
    filter: UploadFilter,
}

impl UploadTarget {
    pub fn new(layer: Arc<Layer>, filter: UploadFilter) -> Self {
        Self { layer, filter }
    }

    pub fn layer_for(&self, queue: &QueueId) -> Option<Arc<Layer>> {
        self.filter.allows(queue).then(|| self.layer.clone())
    }
}

impl Drop for QueueOffloader {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

#[derive(Debug, Default)]
struct Shared {
    /// Files landed and not yet moved. Telling the worker never waits, so a
    /// queue whose next layer is down holds up no other.
    pending: Mutex<BTreeSet<UintN>>,
    wake: Notify,
    moved_through: Mutex<Option<UintN>>,
    waiting_for_destination: AtomicBool,
}

/// Rechecks a gap below moved files while nothing else wakes the worker: a
/// WAL file removed without becoming a store file is never reported to it.
const GAP_RECHECK: Duration = Duration::from_secs(5);

/// How long one id may hold the bound below moved files before it is logged.
const HELD_WARN: Duration = Duration::from_secs(60);

/// Landed records kept while there is no bound to carry; later ones are dropped.
const MAX_HELD_RECORDS: usize = 1024;

impl QueueOffloader {
    /// `wal` is where the files of `from` come from when they are migrated,
    /// if anywhere: an id still there may yet land in `from`.
    pub async fn new(
        from: Arc<Layer>,
        to: Arc<Layer>,
        wal: Option<Arc<dyn Backend>>,
        queue_id: QueueId,
        events: EventSink,
    ) -> Self {
        Self::start(from, Destination::Fixed(to), wal, queue_id, events).await
    }

    /// One worker owns the eviction bound across destination changes. An
    /// unconfigured destination holds files on disk until one is available.
    pub async fn follow(
        from: Arc<Layer>,
        to: watch::Receiver<Option<Arc<UploadTarget>>>,
        wal: Option<Arc<dyn Backend>>,
        queue_id: QueueId,
        events: EventSink,
    ) -> Self {
        Self::start(from, Destination::Changing(to), wal, queue_id, events).await
    }

    async fn start(
        from: Arc<Layer>,
        to: Destination,
        wal: Option<Arc<dyn Backend>>,
        queue_id: QueueId,
        events: EventSink,
    ) -> Self {
        let shared = Arc::new(Shared::default());
        shared
            .waiting_for_destination
            .store(matches!(to, Destination::Changing(_)), Ordering::Relaxed);
        let worker = QueueOffloaderWorker {
            from,
            wal,
            queue_id,
            events,
        };
        let worker_shared = shared.clone();
        // Files above everything on disk now are written by this process, so
        // no earlier life can have put them. Without that bound every PUT
        // looks first.
        let born_after = worker.newest_on_disk().await;
        let worker = tokio::spawn(async move {
            Self::offload_worker(worker, worker_shared, born_after, to).await;
        });
        Self { shared, worker }
    }

    /// `file_id` is in the first layer. Files may land in any order.
    pub fn file_landed(&self, file_id: UintN) {
        if self.shared.waiting_for_destination.load(Ordering::Acquire) {
            return;
        }
        self.shared.pending.lock().unwrap().insert(file_id);
        self.shared.wake.notify_one();
    }

    pub async fn get_latest_offloaded_id(&self) -> Option<UintN> {
        self.shared.moved_through.lock().unwrap().clone()
    }

    async fn offload_worker(
        worker: QueueOffloaderWorker,
        shared: Arc<Shared>,
        born_after: Option<Option<UintN>>,
        mut destination: Destination,
    ) {
        if let Destination::Changing(updates) = &mut destination {
            if updates
                .wait_for(|target| {
                    target
                        .as_ref()
                        .and_then(|target| target.layer_for(&worker.queue_id))
                        .is_some()
                })
                .await
                .is_err()
            {
                return;
            }
            // Files published so far will be found by the initial store scan.
            shared
                .waiting_for_destination
                .store(false, Ordering::Release);
        }
        info!(
            "Starting offload worker for queue_id: {}",
            worker.queue_id.short()
        );
        // Files landed meanwhile move while the scan is retried; the bound
        // waits for it, since a file it has not found may lie below.
        let mut scanned = false;
        let mut scan_failures: u32 = 0;
        let mut scan_at = Instant::now();
        let mut moved = Moved::default();
        // Records of files this worker put, held until there is a bound to carry.
        let mut landed = Vec::new();
        let mut dropped: u64 = 0;
        let mut later = BTreeMap::<UintN, Tried>::new();
        let mut retry_at = Instant::now();
        // A file at or below this was tried already, so it may have landed.
        let mut newest_tried: Option<UintN> = None;

        loop {
            if !scanned && Instant::now() >= scan_at {
                scanned = worker.queue_existing(&shared, &mut scan_failures).await;
                scan_at = Instant::now() + RETRY_DELAY;
            }
            let active = destination.current(&worker.queue_id);
            let can_retry = |tried: &Tried| active.is_some() || tried.destination.is_some();
            let has_retry = later.values().any(can_retry);
            if has_retry && Instant::now() >= retry_at {
                shared.pending.lock().unwrap().extend(
                    later
                        .iter()
                        .filter(|(_, tried)| can_retry(tried))
                        .map(|(id, _)| id.clone()),
                );
                retry_at = Instant::now() + RETRY_DELAY;
            }
            let next = {
                let mut pending = shared.pending.lock().unwrap();
                if active.is_some() {
                    pending.pop_first()
                } else {
                    later
                        .iter()
                        .find(|(id, tried)| can_retry(tried) && pending.contains(*id))
                        .map(|(id, _)| pending.take(id).expect("pending file still present"))
                }
            };
            let Some(file_id) = next else {
                if !scanned || moved.has_gap() || !landed.is_empty() || has_retry {
                    let mut until = Instant::now() + GAP_RECHECK;
                    if has_retry {
                        until = until.min(retry_at);
                    }
                    if !scanned {
                        until = until.min(scan_at);
                    }
                    tokio::select! {
                        _ = tokio::time::sleep_until(until) => {},
                        _ = shared.wake.notified() => {},
                        _ = destination.changed() => {},
                    }
                    if scanned {
                        let through = moved.advance(&worker, &shared).await;
                        worker.emit_landed(&mut landed, through);
                    }
                } else {
                    tokio::select! {
                        _ = shared.wake.notified() => {},
                        _ = destination.changed() => {},
                    }
                }
                continue;
            };
            let changing = matches!(destination, Destination::Changing(_));
            let tried = later.remove(&file_id).unwrap_or_default();
            if changing && moved.includes(&file_id) {
                continue;
            }
            let to = tried
                .destination
                .clone()
                .or(active)
                .expect("selected file has a destination");
            let fresh = !changing
                && born_after
                    .as_ref()
                    .is_some_and(|b| b.as_ref().is_none_or(|b| &file_id > b))
                && newest_tried.as_ref().is_none_or(|t| &file_id > t);
            if newest_tried.as_ref().is_none_or(|t| &file_id > t) {
                newest_tried = Some(file_id.clone());
            }
            match worker.move_file(&file_id, tried, fresh, to, changing).await {
                Outcome::Moved(put) => {
                    moved.mark(file_id);
                    if let Some(put) = put {
                        if landed.len() < MAX_HELD_RECORDS {
                            landed.push(*put);
                        } else {
                            dropped += 1;
                            if dropped.is_power_of_two() {
                                warn!(
                                    "queue {}: {} landed records dropped while the offloaded \
                                     bound is unknown",
                                    worker.queue_id.short(),
                                    dropped
                                );
                            }
                        }
                    }
                }
                Outcome::Later(tried) => {
                    let was_empty = later.is_empty();
                    later.insert(file_id, tried);
                    if was_empty {
                        retry_at = Instant::now() + RETRY_DELAY;
                    }
                }
                Outcome::Gone => {}
            }
            if scanned {
                let through = moved.advance(&worker, &shared).await;
                worker.emit_landed(&mut landed, through);
            }
        }
    }
}

/// Files known to be in the next layer above the contiguous bound.
#[derive(Default)]
struct Moved {
    /// The lowest id not yet known to be in the next layer; `None` until the
    /// first move fixes where the queue's files start.
    next: Option<UintN>,
    above: BTreeSet<UintN>,
    held: Option<Held>,
    start_failures: u32,
    list_failures: u32,
}

struct Held {
    id: UintN,
    since: Instant,
    logged: bool,
}

impl Moved {
    fn includes(&self, file_id: &UintN) -> bool {
        self.next.as_ref().is_some_and(|next| file_id < next) || self.above.contains(file_id)
    }

    fn mark(&mut self, file_id: UintN) {
        if self.next.as_ref().is_none_or(|next| &file_id >= next) {
            self.above.insert(file_id);
        }
    }

    fn has_gap(&self) -> bool {
        !self.above.is_empty()
    }

    /// Raises the bound over moved files and over ids that can no longer
    /// land, and publishes it.
    async fn advance(&mut self, worker: &QueueOffloaderWorker, shared: &Shared) -> Option<UintN> {
        if self.next.is_none() {
            match worker.first_id(shared, &self.above).await {
                Ok(first) => self.next = first,
                Err(e) => {
                    self.start_failures = self.start_failures.saturating_add(1);
                    if self.start_failures.is_power_of_two() {
                        warn!(
                            "queue {}: cannot find where its files start ({}, {} tries); \
                             the offloaded bound waits",
                            worker.queue_id.short(),
                            e,
                            self.start_failures
                        );
                    }
                }
            }
        }
        if let Some(next) = self.next.as_mut() {
            let mut listed = Listed::NotYet;
            loop {
                if self.above.remove(next) {
                    *next = next.increment();
                    continue;
                }
                let Some(moved) = self.above.range(next.clone()..).next().cloned() else {
                    break;
                };
                if worker.may_land(shared, next).await {
                    break;
                }
                // Jumps to the next id anything is known of, so an empty gap
                // costs one listing rather than a look at every id in it.
                let after = next.increment();
                if let Listed::NotYet = listed {
                    listed = match worker.list_ids().await {
                        Ok(ids) => Listed::Ids(ids),
                        Err(BackendError::Unsupported(_)) => Listed::Unsupported,
                        Err(e) => {
                            self.list_failures = self.list_failures.saturating_add(1);
                            if self.list_failures.is_power_of_two() {
                                warn!(
                                    "queue {}: cannot list its files ({}, {} tries); the \
                                     offloaded bound waits",
                                    worker.queue_id.short(),
                                    e,
                                    self.list_failures
                                );
                            }
                            break;
                        }
                    };
                }
                let ids = match &listed {
                    Listed::Ids(ids) => ids,
                    _ => {
                        *next = after;
                        continue;
                    }
                };
                let waiting = shared
                    .pending
                    .lock()
                    .unwrap()
                    .range(after.clone()..)
                    .next()
                    .cloned();
                let known = ids.range(after..).next().cloned();
                *next = [waiting, known].into_iter().flatten().fold(moved, Ord::min);
            }
        }
        self.note_held(worker);
        let through = self
            .next
            .as_ref()
            .filter(|next| !next.is_zero())
            .and_then(|next| next.sub(&UintN::one()).ok());
        *shared.moved_through.lock().unwrap() = through.clone();
        through
    }

    fn note_held(&mut self, worker: &QueueOffloaderWorker) {
        let Some(next) = self.next.as_ref().filter(|_| !self.above.is_empty()) else {
            self.held = None;
            return;
        };
        let held = match self.held.take() {
            Some(held) if &held.id == next => held,
            _ => Held {
                id: next.clone(),
                since: Instant::now(),
                logged: false,
            },
        };
        let held = self.held.insert(held);
        if !held.logged && held.since.elapsed() >= HELD_WARN {
            held.logged = true;
            warn!(
                "queue {}: the offloaded bound has stayed below file {:?} for over {:?} with \
                 later files moved; eviction stops there until the bound passes it",
                worker.queue_id.short(),
                held.id,
                HELD_WARN
            );
        }
    }
}

enum Listed {
    NotYet,
    Ids(BTreeSet<UintN>),
    Unsupported,
}

enum Outcome {
    /// In the next layer, with the record to emit when this worker put it.
    Moved(Option<Box<SystemEvent>>),
    /// Still in the first layer but unreadable this time.
    Later(Tried),
    /// No longer in the first layer.
    Gone,
}

/// What a file set aside for a later try carries into it.
#[derive(Default)]
struct Tried {
    attempt: u32,
    first_put: Option<Instant>,
    destination: Option<Arc<Layer>>,
}

enum Destination {
    Fixed(Arc<Layer>),
    Changing(watch::Receiver<Option<Arc<UploadTarget>>>),
}

impl Destination {
    fn current(&self, queue: &QueueId) -> Option<Arc<Layer>> {
        match self {
            Self::Fixed(to) => Some(to.clone()),
            Self::Changing(updates) => updates
                .borrow()
                .as_ref()
                .and_then(|target| target.layer_for(queue)),
        }
    }

    async fn changed(&mut self) {
        if let Self::Changing(updates) = self
            && updates.changed().await.is_ok()
        {
            return;
        }
        std::future::pending::<()>().await;
    }
}

struct Uploaded {
    /// `None` when the file's own blocks do not parse; it is uploaded anyway.
    facts: Option<FileFacts>,
    key: String,
    took: Duration,
}

struct QueueOffloaderWorker {
    from: Arc<Layer>,
    wal: Option<Arc<dyn Backend>>,
    queue_id: QueueId,
    events: EventSink,
}

impl QueueOffloaderWorker {
    /// Queues the files already in the layer when the worker starts. `false`
    /// when the scan failed: files it would miss stay below the bound and
    /// would hold it for good, so it is tried again.
    async fn queue_existing(&self, shared: &Shared, failures: &mut u32) -> bool {
        let found = match self.scan_existing().await {
            Ok(found) => found,
            Err(e) => {
                *failures = failures.saturating_add(1);
                if failures.is_power_of_two() {
                    error!(
                        "Failed to scan store files of queue {} ({} tries): {}, retrying \
                         in 1 second",
                        self.queue_id.short(),
                        failures,
                        e
                    );
                }
                return false;
            }
        };
        if let (Some(first), Some(last)) = (found.first(), found.last()) {
            info!(
                "Found {} store files from {:?} to {:?}",
                found.len(),
                first,
                last
            );
        }
        shared.pending.lock().unwrap().extend(found);
        true
    }

    async fn scan_existing(&self) -> Result<BTreeSet<UintN>, BackendError> {
        let from = self.from.backend();
        match from.list(&self.queue_id).await {
            Err(BackendError::Unsupported(_)) => {}
            listed => return listed.map(BTreeSet::from_iter),
        }
        let mut found = BTreeSet::new();
        let Some(mut id) = from.find(&self.queue_id, End::Min).await? else {
            return Ok(found);
        };
        let last = from
            .find(&self.queue_id, End::Max)
            .await?
            .unwrap_or(id.clone());
        loop {
            // A file whose size cannot be read is still tried: skipping it
            // would hold the bound below it for good.
            if !matches!(from.size(&self.queue_id, &id).await, Ok(None)) {
                found.insert(id.clone());
            }
            if id >= last {
                return Ok(found);
            }
            id = id.increment();
        }
    }

    /// Where the queue's files start: nothing below the lowest file still in
    /// the WAL, in the first layer, waiting or moved can land any more. The
    /// WAL is looked at first, as in [`Self::may_land`]; a failed look
    /// decides nothing.
    async fn first_id(
        &self,
        shared: &Shared,
        moved: &BTreeSet<UintN>,
    ) -> Result<Option<UintN>, BackendError> {
        let mut first = moved.first().cloned();
        let mut lower = |id: Option<UintN>| {
            if let Some(id) = id
                && first.as_ref().is_none_or(|f| &id < f)
            {
                first = Some(id);
            }
        };
        if let Some(wal) = &self.wal {
            lower(wal.find(&self.queue_id, End::Min).await?);
        }
        lower(self.from.backend().find(&self.queue_id, End::Min).await?);
        lower(shared.pending.lock().unwrap().first().cloned());
        Ok(first)
    }

    /// The newest file the first layer or the WAL holds, `Some(None)` when
    /// they hold none, `None` when that cannot be told.
    /// The WAL first, as in [`Self::may_land`]: a file archived between the
    /// two looks is then still seen in the store.
    async fn newest_on_disk(&self) -> Option<Option<UintN>> {
        let mut newest = None;
        if let Some(wal) = &self.wal {
            newest = wal.find(&self.queue_id, End::Max).await.ok()?;
        }
        let stored = self
            .from
            .backend()
            .find(&self.queue_id, End::Max)
            .await
            .ok()?;
        Some(newest.max(stored))
    }

    /// The files in the WAL and in the first layer, the WAL first as in
    /// [`Self::may_land`].
    async fn list_ids(&self) -> Result<BTreeSet<UintN>, BackendError> {
        let mut ids = BTreeSet::new();
        if let Some(wal) = &self.wal {
            ids.extend(wal.list(&self.queue_id).await?);
        }
        ids.extend(self.from.backend().list(&self.queue_id).await?);
        Ok(ids)
    }

    /// Whether `file_id` may still reach the next layer through this worker.
    /// A file lands in the first layer before its WAL file is deleted, so the
    /// WAL is looked at first; WAL files are made in id order, so an id below
    /// a moved one that is in neither place never will. A failed look counts
    /// as "may".
    async fn may_land(&self, shared: &Shared, file_id: &UintN) -> bool {
        if shared.pending.lock().unwrap().contains(file_id) {
            return true;
        }
        let mut places = vec![(self.from.backend(), 0)];
        if let Some(wal) = &self.wal {
            // Too short for a header, it holds no entry and never migrates.
            places.insert(0, (wal, WAL_HEADER_V1_MIN_SIZE as u64));
        }
        for (place, least) in places {
            match place.size(&self.queue_id, file_id).await {
                Ok(Some(len)) if len >= least => return true,
                Ok(_) => {}
                Err(e) => {
                    warn!(
                        "queue {}: cannot tell whether file {:?} may still land ({}); \
                         the offloaded bound waits for it",
                        self.queue_id.short(),
                        file_id,
                        e
                    );
                    return true;
                }
            }
        }
        false
    }

    async fn move_file(
        &self,
        file_id: &UintN,
        tried: Tried,
        fresh: bool,
        to: Arc<Layer>,
        changing: bool,
    ) -> Outcome {
        let Tried {
            mut attempt,
            mut first_put,
            ..
        } = tried;
        let mut remote_failures: u32 = 0;
        // A failed PUT can still have landed, so every later try looks first.
        let mut look = !fresh || first_put.is_some();
        loop {
            let offloaded = if look {
                self.is_file_offloaded(&to, file_id, changing).await
            } else {
                Ok(false)
            };
            look = true;
            let failed = match offloaded {
                Ok(true) => {
                    // A put this worker saw fail can still have landed.
                    let landed =
                        match first_put {
                            Some(started) => self.local_facts(file_id).await.map(|file| {
                                SystemEvent::FileLanded {
                                    file,
                                    key: to.backend().key(&self.queue_id, file_id),
                                    took: started.elapsed(),
                                    landed_through: file_id.clone(),
                                }
                            }),
                            None => None,
                        };
                    return Outcome::Moved(landed.map(Box::new));
                }
                Ok(false) => {
                    attempt = attempt.saturating_add(1);
                    match self
                        .upload_file(&to, file_id, attempt, &mut first_put)
                        .await
                    {
                        Ok(uploaded) => {
                            info!(
                                "Successfully uploaded file {:?} of {}",
                                file_id,
                                self.queue_id.short()
                            );
                            let landed = uploaded.facts.map(|file| SystemEvent::FileLanded {
                                file,
                                key: uploaded.key,
                                took: uploaded.took,
                                landed_through: file_id.clone(),
                            });
                            return Outcome::Moved(landed.map(Box::new));
                        }
                        Err(e) => e,
                    }
                }
                Err(e @ OffloadError::LocalReadError(_)) => {
                    attempt = attempt.saturating_add(1);
                    e
                }
                Err(e) => e,
            };
            match failed {
                OffloadError::LocalFileError(e) => {
                    error!("File {:?} does not exist locally, skipping: {}", file_id, e);
                    return Outcome::Gone;
                }
                OffloadError::LocalReadError(e) => {
                    if attempt.is_power_of_two() {
                        error!(
                            "Cannot read file {:?} locally, trying it later: {}",
                            file_id, e
                        );
                    }
                    return Outcome::Later(Tried {
                        attempt,
                        first_put,
                        destination: (changing && first_put.is_some()).then_some(to),
                    });
                }
                OffloadError::RemoteError(e) if changing => {
                    attempt = attempt.saturating_add(1);
                    if attempt.is_power_of_two() {
                        warn!(
                            "Cannot check destination for file {:?} of {} ({} tries): {}",
                            file_id,
                            self.queue_id.short(),
                            attempt,
                            e
                        );
                    }
                    return Outcome::Later(Tried {
                        attempt,
                        first_put,
                        destination: first_put.map(|_| to),
                    });
                }
                OffloadError::RemoteError(e) => {
                    remote_failures = remote_failures.saturating_add(1);
                    if remote_failures.is_power_of_two() {
                        error!(
                            "Failed to move file {:?} of {} ({} tries): {}, retrying in 1 second",
                            file_id,
                            self.queue_id.short(),
                            remote_failures,
                            e
                        );
                    }
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }

    async fn is_file_offloaded(
        &self,
        to: &Layer,
        file_id: &UintN,
        changing: bool,
    ) -> Result<bool, OffloadError> {
        let local_size = match self.from.backend().size(&self.queue_id, file_id).await {
            Ok(Some(size)) => size,
            Ok(None) => {
                return Err(OffloadError::LocalFileError(format!(
                    "Local file does not exist: {}",
                    self.from.backend().key(&self.queue_id, file_id)
                )));
            }
            Err(e) => return Err(OffloadError::local(e)),
        };

        match to.backend().size(&self.queue_id, file_id).await {
            Ok(Some(remote_size)) if changing => {
                self.check_existing(to, file_id, local_size, remote_size)
                    .await
            }
            Ok(Some(remote_size)) => Ok(local_size == remote_size),
            Ok(None) => Ok(false),
            Err(e) => Err(OffloadError::RemoteError(format!(
                "Error checking {}: {}",
                to.backend().key(&self.queue_id, file_id),
                e
            ))),
        }
    }

    async fn check_existing(
        &self,
        to: &Layer,
        file_id: &UintN,
        local_size: u64,
        remote_size: u64,
    ) -> Result<bool, OffloadError> {
        let queue = &self.queue_id;
        let from = self.from.backend();
        let remote = to.backend();
        let collision = || {
            OffloadError::RemoteError(format!(
                "object {} already has different data",
                remote.key(queue, file_id)
            ))
        };
        if local_size != remote_size {
            return Err(collision());
        }
        const CHUNK: u64 = 64 * 1024;
        let mut offset = 0;
        while offset < local_size {
            let len = CHUNK.min(local_size - offset);
            let expected = from
                .get_range(queue, file_id, offset, len)
                .await
                .map_err(OffloadError::local)?
                .filter(|data| data.len() as u64 == len)
                .ok_or_else(|| {
                    OffloadError::LocalReadError(format!(
                        "incomplete read of file {file_id} at {offset}"
                    ))
                })?;
            let actual = remote
                .get_range(queue, file_id, offset, len)
                .await
                .map_err(|error| OffloadError::RemoteError(error.to_string()))?;
            if actual.as_ref() != Some(&expected) {
                return Err(collision());
            }
            offset += len;
        }
        Ok(true)
    }

    /// Failures are reported on attempts 1, 2, 4, 8...: the worker retries
    /// every second for as long as the next layer is unreachable.
    async fn upload_file(
        &self,
        to: &Layer,
        file_id: &UintN,
        attempt: u32,
        first_put: &mut Option<Instant>,
    ) -> Result<Uploaded, OffloadError> {
        let report = attempt.is_power_of_two();
        let key = to.backend().key(&self.queue_id, file_id);

        debug!("Uploading file {:?} to {}", file_id, key);

        let (body, head) = match self.read(file_id).await {
            Ok(read) => read,
            Err(e) => {
                let e = OffloadError::local(e);
                // A file gone from disk is no failure: the PUT that skipped
                // its look first is where a fresh file finds that out.
                if report && !matches!(e, OffloadError::LocalFileError(_)) {
                    self.report_failure(file_id, UploadFailure::LocalRead, &e);
                }
                return Err(e);
            }
        };
        let len = body.len();

        let started = Instant::now();
        first_put.get_or_insert(started);
        if let Err(e) = to.backend().put(&self.queue_id, file_id, body).await {
            if report {
                self.report_failure(file_id, e.failure(), &e);
            }
            return Err(OffloadError::RemoteError(e.to_string()));
        }
        let took = started.elapsed();

        let facts = store_file::facts_of_head(&self.queue_id, file_id, &head, len)
            .inspect_err(|e| {
                warn!(
                    "Uploaded file {:?} of {} but its blocks do not parse: {}",
                    file_id,
                    self.queue_id.short(),
                    e
                )
            })
            .ok();
        Ok(Uploaded { facts, key, took })
    }

    /// The file to send, and its first bytes for the facts.
    async fn read(&self, file_id: &UintN) -> Result<(crate::Body, bytes::Bytes), BackendError> {
        let mut body = self
            .from
            .backend()
            .body(&self.queue_id, file_id)
            .await?
            .ok_or_else(|| BackendError::Io(std::io::ErrorKind::NotFound.into()))?;
        // The head comes from the open that is sent, so a file is opened once.
        let head = match &mut body {
            crate::Body::Stream { file, len } => {
                use tokio::io::AsyncReadExt;
                let mut head = vec![0u8; (*len as usize).min(HEAD_LEN)];
                file.read_exact(&mut head).await?;
                file.seek(std::io::SeekFrom::Start(0)).await?;
                bytes::Bytes::from(head)
            }
            crate::Body::Runs(runs) => {
                let mut head = Vec::with_capacity(HEAD_LEN);
                for run in runs.iter() {
                    let take = (HEAD_LEN - head.len()).min(run.len());
                    head.extend_from_slice(&run[..take]);
                    if head.len() == HEAD_LEN {
                        break;
                    }
                }
                bytes::Bytes::from(head)
            }
        };
        Ok((body, head))
    }

    async fn local_facts(&self, file_id: &UintN) -> Option<FileFacts> {
        let from = self.from.backend();
        let head = from
            .get_range(&self.queue_id, file_id, 0, HEAD_LEN as u64)
            .await;
        let len = from.size(&self.queue_id, file_id).await;
        let (Ok(Some(head)), Ok(Some(len))) = (head, len) else {
            warn!(
                "File {:?} of {} landed but cannot be read back for its facts",
                file_id,
                self.queue_id.short()
            );
            return None;
        };
        store_file::facts_of_head(&self.queue_id, file_id, &head, len)
            .inspect_err(|e| {
                warn!(
                    "Uploaded file {:?} of {} but its blocks do not parse: {}",
                    file_id,
                    self.queue_id.short(),
                    e
                )
            })
            .ok()
    }

    fn emit_landed(&self, landed: &mut Vec<SystemEvent>, through: Option<UintN>) {
        let Some(through) = through else {
            return;
        };
        for mut event in landed.drain(..) {
            if let SystemEvent::FileLanded { landed_through, .. } = &mut event {
                *landed_through = through.clone();
            }
            self.events.emit(event);
        }
    }

    fn report_failure(&self, file_id: &UintN, failure: UploadFailure, e: &dyn std::fmt::Display) {
        self.events.emit(SystemEvent::UploadFailed {
            queue: self.queue_id.clone(),
            file_id: file_id.clone(),
            failure,
            message: e.to_string(),
        });
    }
}
