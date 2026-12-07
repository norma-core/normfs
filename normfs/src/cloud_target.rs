use std::collections::HashMap;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

use bytes::Bytes;
use normfs_cloud::{CloudSettings, CloudStore};
use normfs_fs::{Fs, PublishSpec, Runs, TmpMode};
use normfs_store::offloader::{UploadFilter, UploadTarget};
use normfs_store::{AfterLanding, Layer, LayerSink, PersistStore};
use normfs_types::events::EventSink;
use normfs_types::QueueId;
use normfs_wal::{PagePool, WalStore};
use tokio::sync::{watch, OwnedRwLockWriteGuard, RwLock};

use crate::config::ConfigError;
use crate::live_direct::LiveDirect;
use crate::memory_pointers::MemoryPointers;
use crate::offload::offloaders::Offloaders;

pub(crate) struct LiveOffload {
    active: watch::Sender<Option<Arc<UploadTarget>>>,
    retention: Arc<RwLock<OffloadHistory>>,
    fs: Fs,
    marker: PathBuf,
    direct: DirectQueues,
}

type DirectQueues = Arc<Mutex<HashMap<QueueId, Weak<LiveDirect>>>>;

/// A checked replacement, held private until the caller has saved its settings.
pub struct PreparedOffload {
    active: watch::Sender<Option<Arc<UploadTarget>>>,
    replacement: Option<Arc<UploadTarget>>,
    _retention: OwnedRwLockWriteGuard<OffloadHistory>,
    direct: DirectQueues,
}

impl PreparedOffload {
    pub fn apply(self) {
        let mut direct = self.direct.lock().unwrap();
        direct.retain(|id, queue| {
            if let Some(queue) = queue.upgrade() {
                queue.change(
                    self.replacement
                        .as_ref()
                        .and_then(|target| target.layer_for(id)),
                );
                true
            } else {
                false
            }
        });
        self.active.send_replace(self.replacement);
    }
}

impl LiveOffload {
    pub(crate) async fn open(
        fs: Fs,
        root: &Path,
        configured_exclusions: Option<&[String]>,
    ) -> Result<Self, crate::Error> {
        let (active, _) = watch::channel(None);
        let marker = root.join(".offload-active");
        let history = if fs.stat(&marker).await?.is_some() {
            OffloadHistory::decode(&fs.read_whole(&marker).await?)?
        } else {
            OffloadHistory::default()
        };
        let live = Self {
            active,
            retention: Arc::new(RwLock::new(history)),
            fs,
            marker,
            direct: Arc::default(),
        };
        if let Some(exclude) = configured_exclusions {
            let policy = ExclusionPolicy::new(exclude.to_vec())?;
            live.record_policy(&mut *live.retention.write().await, policy)
                .await?;
        }
        Ok(live)
    }

    async fn record_policy(
        &self,
        history: &mut OffloadHistory,
        policy: ExclusionPolicy,
    ) -> Result<(), crate::Error> {
        if let Some(updated) = history.with_policy(policy) {
            self.fs
                .publish(
                    PublishSpec {
                        tmp: self.marker.with_extension("pending"),
                        dst: self.marker.clone(),
                        runs: Runs(vec![updated.encode()]),
                        tmp_mode: TmpMode::Trunc,
                        sync: true,
                    },
                    None,
                )
                .await?;
            *history = updated;
        }
        Ok(())
    }

    pub(crate) fn retention(&self) -> Arc<RwLock<OffloadHistory>> {
        self.retention.clone()
    }

    pub(crate) fn has_target(&self) -> bool {
        self.active.borrow().is_some()
    }

    pub(crate) fn current_for(&self, queue: &QueueId) -> Option<Arc<Layer>> {
        self.active
            .borrow()
            .as_ref()
            .and_then(|target| target.layer_for(queue))
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<Arc<UploadTarget>>> {
        self.active.subscribe()
    }

    pub(crate) fn direct_sink(
        &self,
        queue: &QueueId,
        pool: Arc<PagePool>,
        pointers: Arc<MemoryPointers>,
        events: EventSink,
    ) -> Arc<LiveDirect> {
        let mut active = self.direct.lock().unwrap();
        let sink = Arc::new(LiveDirect::new(
            queue.clone(),
            pool,
            self.current_for(queue),
            pointers,
            events,
        ));
        active.insert(queue.clone(), Arc::downgrade(&sink));
        sink
    }

    pub(crate) fn was_volatile(&self, queue: &QueueId, id: u64) -> bool {
        self.direct
            .lock()
            .unwrap()
            .get(queue)
            .and_then(Weak::upgrade)
            .is_some_and(|sink| sink.was_volatile(id))
    }

    pub(crate) async fn prepare(
        &self,
        config: Option<&CloudSettings>,
        exclude: &[String],
        instance_id: &str,
        upload_limit: usize,
    ) -> Result<PreparedOffload, crate::Error> {
        let mut retention = self.retention.clone().write_owned().await;
        let replacement = match config {
            Some(config) => {
                let policy = ExclusionPolicy::new(exclude.to_vec())?;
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
                let target = UploadTarget::new(
                    Arc::new(Layer::new(backend, None, true)),
                    policy.matcher.clone(),
                );
                self.record_policy(&mut retention, policy).await?;
                Some(Arc::new(target))
            }
            None => None,
        };
        Ok(PreparedOffload {
            active: self.active.clone(),
            replacement,
            _retention: retention,
            direct: self.direct.clone(),
        })
    }
}

// A file that was eligible for upload may still be pending after a filter change.
const HISTORY_HEADER: &str = "normfs-offload-v1\n";

#[derive(Clone)]
struct ExclusionPolicy {
    rules: Vec<String>,
    matcher: UploadFilter,
}

impl ExclusionPolicy {
    fn new(rules: Vec<String>) -> Result<Self, ConfigError> {
        if rules
            .iter()
            .any(|rule| rule.is_empty() || rule == "!" || rule.contains(['\t', '\n', '\r']))
        {
            return Err(ConfigError::InvalidCloudSettings(
                "invalid queue exclusion".into(),
            ));
        }
        Ok(Self {
            matcher: UploadFilter::new(&rules)?,
            rules,
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct OffloadHistory(Vec<ExclusionPolicy>);

impl OffloadHistory {
    fn decode(bytes: &[u8]) -> Result<Self, ConfigError> {
        if bytes.is_empty() {
            return Ok(Self(vec![ExclusionPolicy::new(Vec::new())?]));
        }
        let history = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.strip_prefix(HISTORY_HEADER))
            .ok_or_else(|| ConfigError::InvalidCloudSettings("invalid offload history".into()))?;
        history
            .lines()
            .map(|line| {
                ExclusionPolicy::new(if line.is_empty() {
                    Vec::new()
                } else {
                    line.split('\t').map(String::from).collect()
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }

    fn encode(&self) -> Bytes {
        let mut contents = HISTORY_HEADER.to_string();
        for policy in &self.0 {
            contents.push_str(&policy.rules.join("\t"));
            contents.push('\n');
        }
        Bytes::from(contents)
    }

    fn with_policy(&self, policy: ExclusionPolicy) -> Option<Self> {
        if self
            .0
            .iter()
            .any(|old| old.rules.is_empty() || old.rules == policy.rules)
        {
            return None;
        }
        let mut policies = if policy.rules.is_empty() {
            Vec::new()
        } else {
            self.0.clone()
        };
        policies.push(policy);
        Some(Self(policies))
    }

    pub(crate) fn pending_possible(&self, queue: &QueueId) -> bool {
        self.0.iter().any(|policy| policy.matcher.allows(queue))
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
