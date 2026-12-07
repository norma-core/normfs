use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use normfs_cloud::{CloudSettings, CloudStore};
use normfs_fs::{Fs, Runs, TmpMode};
use normfs_store::{AfterLanding, Layer, LayerSink, PersistStore};
use normfs_types::events::EventSink;
use normfs_wal::WalStore;
use tokio::sync::{watch, OwnedRwLockWriteGuard, RwLock};

use crate::config::ConfigError;
use crate::memory_pointers::MemoryPointers;
use crate::offload::offloaders::Offloaders;

pub(crate) struct LiveOffload {
    active: watch::Sender<Option<Arc<Layer>>>,
    retention: Arc<RwLock<bool>>,
    fs: Fs,
    marker: PathBuf,
}

/// A checked replacement, held private until the caller has saved its settings.
pub struct PreparedOffload {
    active: watch::Sender<Option<Arc<Layer>>>,
    replacement: Option<Arc<Layer>>,
    retention: OwnedRwLockWriteGuard<bool>,
}

impl PreparedOffload {
    pub fn apply(mut self) {
        if self.replacement.is_some() {
            *self.retention = true;
        }
        self.active.send_replace(self.replacement);
    }
}

impl LiveOffload {
    pub(crate) async fn open(fs: Fs, root: &Path, configured: bool) -> Result<Self, crate::Error> {
        let (active, _) = watch::channel(None);
        let marker = root.join(".offload-active");
        let marked = fs.stat(&marker).await?.is_some();
        if configured && !marked {
            fs.create_durable(&marker, Runs::default(), TmpMode::Trunc, true)
                .await?;
        }
        Ok(Self {
            active,
            retention: Arc::new(RwLock::new(configured || marked)),
            fs,
            marker,
        })
    }

    pub(crate) fn retention(&self) -> Arc<RwLock<bool>> {
        self.retention.clone()
    }

    pub(crate) fn current(&self) -> Option<Arc<Layer>> {
        self.active.borrow().clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<Arc<Layer>>> {
        self.active.subscribe()
    }

    pub(crate) async fn prepare(
        &self,
        config: Option<&CloudSettings>,
        instance_id: &str,
        upload_limit: usize,
    ) -> Result<PreparedOffload, crate::Error> {
        let retention = self.retention.clone().write_owned().await;
        let replacement = match config {
            Some(config) => {
                let client = config
                    .client()
                    .map_err(|error| ConfigError::InvalidCloudSettings(error.to_string()))?
                    .with_upload_limit(upload_limit);
                let backend =
                    Arc::new(CloudStore::new(Arc::new(client), config.prefix()).with_create_only());
                tokio::time::timeout(
                    crate::BUCKET_CHECK_TIMEOUT,
                    backend.check_destination(instance_id),
                )
                .await
                .map_err(|_| {
                    ConfigError::InvalidCloudSettings("upload destination check timed out".into())
                })?
                .map_err(|error| ConfigError::InvalidCloudSettings(error.to_string()))?;
                if !*retention {
                    self.fs
                        .create_durable(&self.marker, Runs::default(), TmpMode::Trunc, true)
                        .await?;
                }
                Some(Arc::new(Layer::new(backend, None, true)))
            }
            None => None,
        };
        Ok(PreparedOffload {
            active: self.active.clone(),
            replacement,
            retention,
        })
    }
}

/// Readers, direct writes and offloading use one destination. Build all
/// three before publishing it so a change cannot expose mixed backends.
pub(crate) struct CloudTarget {
    pub(crate) layer: Arc<Layer>,
    pub(crate) direct: Arc<LayerSink>,
    pub(crate) offloaders: Arc<Offloaders>,
}

impl CloudTarget {
    pub(crate) fn new(
        config: &CloudSettings,
        upload_limit: usize,
        store: &PersistStore,
        wal: &WalStore,
        pointers: &Arc<MemoryPointers>,
        events: &EventSink,
    ) -> Result<Self, ConfigError> {
        let client = config
            .client()
            .map_err(|error| ConfigError::InvalidCloudSettings(error.to_string()))?
            .with_upload_limit(upload_limit);
        let prefix = config.prefix();
        let direct_client = client.clone().with_upload_limit(upload_limit);
        let backend = Arc::new(CloudStore::new(Arc::new(client), prefix));
        let direct_backend = Arc::new(CloudStore::new(Arc::new(direct_client), prefix));
        let layer = Arc::new(Layer::new(backend, None, true));
        let direct = Arc::new(
            LayerSink::new(
                layer.clone(),
                AfterLanding::Record(pointers.clone()),
                events.clone(),
            )
            .with_put(direct_backend),
        );
        let offloaders = Arc::new(Offloaders::new(
            store.local().clone(),
            layer.clone(),
            wal.backend().clone(),
            events.clone(),
        ));
        Ok(Self {
            layer,
            direct,
            offloaders,
        })
    }
}
