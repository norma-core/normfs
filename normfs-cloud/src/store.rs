use bytes::{Bytes, BytesMut};
use normfs_store::backend::{Backend, BackendError, BackendFuture, Body, End};
use normfs_types::{DataSource, QueueId};
use std::sync::Arc;
use uintn::UintN;

use crate::CloudClient;
use crate::errors::CloudError;
use crate::paths;

/// The bucket as a [`Backend`]. A put is a PUT of the whole key and a
/// HEAD that reads its size back; S3 and its lookalikes are read-after-write
/// consistent for a new key, so the HEAD is the verification and nothing has
/// to wait for it. Appending, deleting and listing answer `Unsupported`.
pub struct CloudStore {
    client: Arc<CloudClient>,
    prefix: String,
    create_only: bool,
}

impl CloudStore {
    pub fn new(client: Arc<CloudClient>, prefix: &str) -> Self {
        let prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        Self {
            client,
            prefix,
            create_only: false,
        }
    }

    pub fn with_create_only(mut self) -> Self {
        self.create_only = true;
        self
    }

    /// Validate write access and that a gateway honors conditional PUTs,
    /// using one zero-length object per instance and destination.
    pub async fn check_destination(&self, instance_id: &str) -> Result<(), BackendError> {
        let key = format!("{}{instance_id}/.normfs-upload-check", self.prefix);
        let status = self.client.put_bytes(&key, Bytes::new(), true).await?;
        if status != 200 && status != 412 {
            return Err(BackendError::Status(status));
        }
        if status == 200 {
            let status = self.client.put_bytes(&key, Bytes::new(), true).await?;
            if status != 412 {
                return Err(BackendError::Io(std::io::Error::other(format!(
                    "destination did not reject a second conditional write (HTTP {status})"
                ))));
            }
        }
        if self.client.head_object(&key).await? != Some(0)
            || !self.client.object_matches(&key, b"").await?
        {
            return Err(BackendError::Io(std::io::Error::other(
                "destination did not return the empty upload check object",
            )));
        }
        let list = self.client.list_objects(&key, None).await?;
        if !list.contents.iter().any(|entry| entry.key == key) {
            return Err(BackendError::Io(std::io::Error::other(
                "destination did not list the upload check object",
            )));
        }
        Ok(())
    }

    pub fn client(&self) -> &Arc<CloudClient> {
        &self.client
    }

    async fn verify(&self, key: &str, local: u64, status: u16) -> Result<(), BackendError> {
        if status != 200 {
            return Err(BackendError::Status(status));
        }
        let remote = self
            .client
            .head_object(key)
            .await?
            .ok_or(BackendError::Missing)?;
        if remote != local {
            return Err(BackendError::SizeMismatch { local, remote });
        }
        Ok(())
    }
}

impl From<CloudError> for BackendError {
    fn from(e: CloudError) -> Self {
        match e {
            CloudError::InvalidStatusCode(code) => BackendError::Status(code),
            CloudError::Io(e) => BackendError::Io(e),
            other => BackendError::Remote(Box::new(other)),
        }
    }
}

impl Backend for CloudStore {
    fn source(&self) -> DataSource {
        DataSource::Cloud
    }

    fn key(&self, queue: &QueueId, file_id: &UintN) -> String {
        queue.to_cloud_key(&self.prefix, file_id)
    }

    fn put<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
        body: Body,
    ) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            let key = self.key(queue, file_id);
            let len = body.len();
            let status = match body {
                Body::Runs(runs) => {
                    // One run is sent as is; a file already built in one
                    // buffer is not copied again.
                    let data = if runs.len() == 1 {
                        runs.into_iter().next().unwrap_or_default()
                    } else {
                        let mut out = BytesMut::with_capacity(len as usize);
                        runs.iter().for_each(|r| out.extend_from_slice(r));
                        out.freeze()
                    };
                    let status = self
                        .client
                        .put_bytes(&key, data.clone(), self.create_only)
                        .await?;
                    if self.create_only
                        && status == 412
                        && self.client.object_matches(&key, &data).await?
                    {
                        return Ok(());
                    }
                    status
                }
                Body::Stream { file, len } => {
                    self.client
                        .put_reader(&key, file, len, self.create_only)
                        .await?
                }
            };
            self.verify(&key, len, status).await
        })
    }

    fn get<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
    ) -> BackendFuture<'a, Option<Bytes>> {
        Box::pin(async move { Ok(self.client.get_object(&self.key(queue, file_id)).await?) })
    }

    fn body<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
    ) -> BackendFuture<'a, Option<Body>> {
        Box::pin(async move {
            let data = self.client.get_object(&self.key(queue, file_id)).await?;
            Ok(data.map(|data| Body::Runs(vec![data])))
        })
    }

    fn get_range<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
        offset: u64,
        len: u64,
    ) -> BackendFuture<'a, Option<Bytes>> {
        Box::pin(async move {
            // As the local store: nothing for a missing file, empty for one
            // that is there.
            if len == 0 {
                let size = self.client.head_object(&self.key(queue, file_id)).await?;
                return Ok(size.map(|_| Bytes::new()));
            }
            let key = self.key(queue, file_id);
            let end = offset + len - 1;
            Ok(self
                .client
                .get_object_range(&key, offset, Some(end))
                .await?)
        })
    }

    fn size<'a>(
        &'a self,
        queue: &'a QueueId,
        file_id: &'a UintN,
    ) -> BackendFuture<'a, Option<u64>> {
        Box::pin(async move { Ok(self.client.head_object(&self.key(queue, file_id)).await?) })
    }

    fn find<'a>(&'a self, queue: &'a QueueId, end: End) -> BackendFuture<'a, Option<UintN>> {
        Box::pin(async move {
            let prefix = queue.to_cloud_queue_path(&self.prefix);
            let found = match end {
                End::Min => paths::find_min_id(&self.client, &prefix, "store").await,
                End::Max => paths::find_max_id(&self.client, &prefix, "store").await,
            };
            match found {
                Ok(id) => Ok(Some(id)),
                Err(CloudError::NoFilesFound) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
    }
}

pub type S3Store = CloudStore;
