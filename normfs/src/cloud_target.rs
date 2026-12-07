use std::sync::Arc;

use normfs_cloud::{CloudSettings, CloudStore};
use normfs_store::{AfterLanding, Layer, LayerSink, PersistStore};
use normfs_types::events::EventSink;
use normfs_wal::WalStore;

use crate::config::ConfigError;
use crate::memory_pointers::MemoryPointers;
use crate::offload::offloaders::Offloaders;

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
