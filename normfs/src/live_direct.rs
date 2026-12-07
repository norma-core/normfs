use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use normfs_store::store_file::SealedFile;
use normfs_store::{AfterLanding, FileDestination, Layer, LayerSink, SealedFileSink};
use normfs_types::events::EventSink;
use normfs_types::QueueId;
use normfs_wal::PagePool;
use uintn::UintN;

use crate::memory_pointers::MemoryPointers;

pub(crate) struct LiveDirect {
    queue: QueueId,
    pool: Arc<PagePool>,
    pointers: Arc<MemoryPointers>,
    events: EventSink,
    routing: Mutex<Routing>,
}

struct Routing {
    changes: VecDeque<(u64, Option<Arc<Destination>>)>,
    volatile: Vec<RangeInclusive<u64>>,
}

impl LiveDirect {
    pub(crate) fn new(
        queue: QueueId,
        pool: Arc<PagePool>,
        active: Option<Arc<Layer>>,
        pointers: Arc<MemoryPointers>,
        events: EventSink,
    ) -> Self {
        let routing = Routing {
            changes: VecDeque::from([(
                0,
                active.map(|layer| Destination::new(layer, &pointers, &events)),
            )]),
            volatile: Vec::new(),
        };
        Self {
            queue,
            pool,
            pointers,
            events,
            routing: Mutex::new(routing),
        }
    }

    pub(crate) fn change(&self, layer: Option<Arc<Layer>>) {
        let mut routing = self.routing.lock().unwrap();
        let first = self.pool.next_entry_id();
        let destination = layer.map(|layer| Destination::new(layer, &self.pointers, &self.events));
        if let Some((_, current)) = routing
            .changes
            .back_mut()
            .filter(|(from, _)| *from == first)
        {
            *current = destination;
        } else {
            routing.changes.push_back((first, destination));
        }
    }

    pub(crate) fn was_volatile(&self, id: u64) -> bool {
        self.routing
            .lock()
            .unwrap()
            .volatile
            .iter()
            .any(|range| range.contains(&id))
    }
}

impl SealedFileSink for LiveDirect {
    fn select_file(&self, first: u64, last: u64) -> io::Result<FileDestination> {
        let mut routing = self.routing.lock().unwrap();
        while routing
            .changes
            .get(1)
            .is_some_and(|(from, _)| *from <= first)
        {
            routing.changes.pop_front();
        }
        // A file that straddles the boundary still owes any records that
        // were accepted for upload. A wholly volatile file needs no packing.
        if let Some(destination) = routing
            .changes
            .iter()
            .rev()
            .filter(|(from, _)| *from <= last)
            .find_map(|(_, destination)| destination.as_ref())
        {
            return Ok(FileDestination::Persistent(Some(destination.clone())));
        }
        self.pointers.mark(&self.queue, &UintN::from(last))?;
        if let Some(previous) = routing
            .volatile
            .last_mut()
            .filter(|previous| previous.end().saturating_add(1) == first)
        {
            *previous = *previous.start()..=last;
        } else {
            routing.volatile.push(first..=last);
        }
        Ok(FileDestination::Volatile)
    }

    fn land<'a>(
        &'a self,
        _queue: &'a QueueId,
        _file_id: &'a UintN,
        _file: &'a SealedFile,
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(std::future::ready(Err(io::Error::other(
            "upload destination was not pinned",
        ))))
    }
}

struct Destination {
    layer: Arc<Layer>,
    sink: LayerSink,
    pointers: Arc<MemoryPointers>,
    next: tokio::sync::OnceCell<UintN>,
}

impl Destination {
    fn new(layer: Arc<Layer>, pointers: &Arc<MemoryPointers>, events: &EventSink) -> Arc<Self> {
        Arc::new(Self {
            sink: LayerSink::new(
                layer.clone(),
                AfterLanding::Record(pointers.clone()),
                events.clone(),
            ),
            layer,
            pointers: pointers.clone(),
            next: tokio::sync::OnceCell::new(),
        })
    }
}

impl SealedFileSink for Destination {
    fn file_id<'a>(
        &'a self,
        queue: &'a QueueId,
        planned: &'a UintN,
    ) -> Pin<Box<dyn Future<Output = io::Result<UintN>> + Send + 'a>> {
        Box::pin(async move {
            let next = self
                .next
                .get_or_try_init(|| async {
                    self.layer
                        .last_file_id(queue)
                        .await
                        .map(|last| last.map_or_else(UintN::one, |last| last.increment()))
                        .map_err(io::Error::from)
                })
                .await?;
            Ok(next.max(planned).clone())
        })
    }

    fn land<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
        file: &'a SealedFile,
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(async move {
            // After a crash the next bucket need not be this one. Bound both
            // sequences before any PUT can leave an unrecorded file here.
            if let Some(last) = file.last_entry_id() {
                self.pointers.reserve(queue, (&last).max(file_id)).await?;
            }
            self.sink.land(queue, file_id, file).await
        })
    }
}
