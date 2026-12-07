use normfs_store::offloader::{QueueOffloader, UploadTarget};
use normfs_store::{Backend, Layer};
use normfs_types::events::EventSink;
use normfs_types::QueueId;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{watch, RwLock};
use uintn::UintN;

/// One offloader per queue that keeps local files and a cloud copy, started
/// with the queue: moving files to the bucket does not wait for a disk limit.
pub(crate) struct Offloaders {
    from: Arc<Layer>,
    to: Destination,
    wal: Arc<dyn Backend>,
    events: EventSink,
    queues: RwLock<HashMap<QueueId, Arc<QueueOffloader>>>,
}

enum Destination {
    Fixed(Arc<Layer>),
    Live(watch::Receiver<Option<Arc<UploadTarget>>>),
}

impl Offloaders {
    pub(crate) fn new(
        from: Arc<Layer>,
        to: Arc<Layer>,
        wal: Arc<dyn Backend>,
        events: EventSink,
    ) -> Self {
        Self {
            from,
            to: Destination::Fixed(to),
            wal,
            events,
            queues: RwLock::new(HashMap::new()),
        }
    }

    pub(crate) fn live(
        from: Arc<Layer>,
        to: watch::Receiver<Option<Arc<UploadTarget>>>,
        wal: Arc<dyn Backend>,
        events: EventSink,
    ) -> Self {
        Self {
            from,
            to: Destination::Live(to),
            wal,
            events,
            queues: RwLock::new(HashMap::new()),
        }
    }

    /// A queue started again keeps its offloader and the bound it reached.
    pub(crate) async fn start(&self, queue: &QueueId) -> Arc<QueueOffloader> {
        if let Some(offloader) = self.queues.read().await.get(queue) {
            return offloader.clone();
        }
        let mut queues = self.queues.write().await;
        if let Some(offloader) = queues.get(queue) {
            return offloader.clone();
        }
        let offloader = Arc::new(match &self.to {
            Destination::Fixed(to) => {
                QueueOffloader::new(
                    self.from.clone(),
                    to.clone(),
                    Some(self.wal.clone()),
                    queue.clone(),
                    self.events.clone(),
                )
                .await
            }
            Destination::Live(to) => {
                QueueOffloader::follow(
                    self.from.clone(),
                    to.clone(),
                    Some(self.wal.clone()),
                    queue.clone(),
                    self.events.clone(),
                )
                .await
            }
        });
        queues.insert(queue.clone(), offloader.clone());
        offloader
    }

    pub(crate) async fn file_landed(&self, queue: &QueueId, file_id: UintN) {
        let Some(offloader) = self.queues.read().await.get(queue).cloned() else {
            return;
        };
        offloader.file_landed(file_id);
    }
}

#[cfg(test)]
#[path = "offloaders_test.rs"]
mod offloaders_test;
