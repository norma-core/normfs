//! The messages as owned values, so a test can build one, compare two and see
//! what differs. Only tests want that: the crate reads fields where they lie.

use bytes::Bytes;

use super::system as pb;
use super::{PingRequest, PingResponse, Request, Response, SetupRequest, Stamp};

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct ClientRequest {
    pub(crate) setup: Option<SetupRequest>,
    pub(crate) ping: Option<PingRequest>,
    pub(crate) write: Option<WriteRequest>,
    pub(crate) read: Option<ReadRequest>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct WriteRequest {
    pub(crate) write_id: u64,
    pub(crate) queue_id: String,
    pub(crate) packets: Vec<Bytes>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct ReadRequest {
    pub(crate) read_id: u64,
    pub(crate) queue_id: String,
    pub(crate) step: u64,
    pub(crate) accept_encodings: Vec<i32>,
    pub(crate) offset: Option<Offset>,
    pub(crate) limit: u64,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct Offset {
    pub(crate) id: Option<Bytes>,
    pub(crate) r#type: i32,
}

impl ClientRequest {
    /// One message per part, back to back: protobuf reads that as one message
    /// holding them all, which is how prost wrote it.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let mut add = |request: Request| out.extend(request.encode().unwrap());
        if let Some(setup) = self.setup {
            add(Request::Setup {
                version: setup.version,
                mesh_share: setup.mesh_share,
            });
        }
        if let Some(ping) = self.ping {
            add(Request::Ping {
                sequence: ping.sequence,
                client_timestamp_ns: ping.client_timestamp_ns,
            });
        }
        if let Some(write) = &self.write {
            add(Request::Write {
                write_id: write.write_id,
                queue_id: &write.queue_id,
                packets: &write.packets,
            });
        }
        if let Some(read) = &self.read {
            add(Request::Read {
                read_id: read.read_id,
                queue_id: &read.queue_id,
                offset: read.offset.as_ref().map(|o| super::Offset {
                    id: o.id.as_deref(),
                    r#type: o.r#type,
                }),
                limit: read.limit,
                step: read.step,
                accept_encodings: &read.accept_encodings,
            });
        }
        out
    }

    pub(crate) fn of(request: &super::ClientRequest) -> Self {
        ClientRequest {
            setup: request.setup,
            ping: request.ping,
            write: request.write.as_ref().map(|w| WriteRequest {
                write_id: w.write_id(),
                queue_id: w.queue_id().to_string(),
                packets: w.packets().collect(),
            }),
            read: request.read.as_ref().map(|r| ReadRequest {
                read_id: r.read_id(),
                queue_id: r.queue_id().to_string(),
                step: r.step(),
                accept_encodings: r.accept_encodings().to_vec(),
                offset: r.offset().map(|o| Offset {
                    id: o.id.map(Bytes::copy_from_slice),
                    r#type: o.r#type,
                }),
                limit: r.limit(),
            }),
        }
    }
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct ServerResponse {
    pub(crate) setup: Option<SetupResponse>,
    pub(crate) ping: Option<PingResponse>,
    pub(crate) write: Option<WriteResponse>,
    pub(crate) read: Option<ReadResponse>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct SetupResponse {
    pub(crate) version: u64,
    pub(crate) instance_id_bytes: Bytes,
    pub(crate) instance_id: String,
    pub(crate) mesh_peer_id: Bytes,
    pub(crate) mesh_status: super::MeshStatus,
    pub(crate) mesh_invite: String,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct WriteResponse {
    pub(crate) write_id: u64,
    pub(crate) result: i32,
    pub(crate) ids: Vec<Bytes>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct ReadResponse {
    pub(crate) read_id: u64,
    pub(crate) result: i32,
    pub(crate) id: Option<Bytes>,
    pub(crate) data: Bytes,
    pub(crate) data_source: i32,
    pub(crate) encoding: i32,
}

impl ServerResponse {
    /// The parts in the order the transport would send them, each as the
    /// encoder takes it.
    pub(crate) fn parts(&self) -> Vec<Response<'_>> {
        let mut parts = Vec::new();
        if let Some(setup) = &self.setup {
            parts.push(Response::Setup {
                version: setup.version,
                instance_id_bytes: &setup.instance_id_bytes,
                instance_id: &setup.instance_id,
                mesh_peer_id: &setup.mesh_peer_id,
                mesh_status: setup.mesh_status,
                mesh_invite: &setup.mesh_invite,
            });
        }
        if let Some(ping) = self.ping {
            parts.push(Response::Ping {
                local_stamp_ns: ping.local_stamp_ns,
                monotonic_stamp_ns: ping.monotonic_stamp_ns,
                request: ping.request,
            });
        }
        if let Some(write) = &self.write {
            parts.push(Response::Write {
                write_id: write.write_id,
                result: write.result.try_into().unwrap(),
                ids: &write.ids,
            });
        }
        if let Some(read) = &self.read {
            parts.push(Response::Read {
                read_id: read.read_id,
                result: read.result.try_into().unwrap(),
                id: read.id.as_deref(),
                data: &read.data,
                data_source: read.data_source.try_into().unwrap(),
                encoding: read.encoding.try_into().unwrap(),
            });
        }
        parts
    }

    /// One message per part, back to back: protobuf reads that as one message
    /// holding them all, which is how prost wrote it.
    pub(crate) fn encode(&self) -> Vec<u8> {
        self.parts()
            .iter()
            .flat_map(|part| part.encode().unwrap())
            .collect()
    }

    pub(crate) fn of(response: &super::ServerResponse) -> Self {
        ServerResponse {
            setup: response.setup().map(|s| SetupResponse {
                version: s.version(),
                instance_id_bytes: s.instance_id_bytes(),
                instance_id: s.instance_id().to_string(),
                mesh_peer_id: s.mesh_peer_id(),
                mesh_status: s.mesh_status(),
                mesh_invite: s.mesh_invite().to_owned(),
            }),
            ping: response.ping(),
            write: response.write().map(|w| WriteResponse {
                write_id: w.write_id(),
                result: w.result_value(),
                ids: w.ids().collect(),
            }),
            read: response.read().map(|r| ReadResponse {
                read_id: r.read_id(),
                result: r.result_value(),
                id: r.id(),
                data: r.data(),
                data_source: r.data_source_value(),
                encoding: r.encoding_value(),
            }),
        }
    }
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct File {
    pub(crate) file_id: Option<Bytes>,
    pub(crate) first_id: Option<Bytes>,
    pub(crate) num_entries: u64,
    pub(crate) file_bytes: u64,
    pub(crate) raw_bytes: u64,
    pub(crate) compression: i32,
    pub(crate) encryption: i32,
    pub(crate) content_signature: Bytes,
    pub(crate) signature_type: i32,
    pub(crate) authentication_version: u64,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct InCloud {
    pub(crate) key: String,
    pub(crate) upload_ms: u64,
    pub(crate) in_cloud_through: Option<Bytes>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct UploadFailed {
    pub(crate) file_id: Option<Bytes>,
    pub(crate) reason: i32,
    pub(crate) http_status: u32,
    pub(crate) local_bytes: u64,
    pub(crate) remote_bytes: u64,
    pub(crate) error: String,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct DiskFileDeleted {
    pub(crate) kind: i32,
    pub(crate) file_id: Option<Bytes>,
    pub(crate) bytes: u64,
    pub(crate) in_cloud: bool,
    pub(crate) queue_bytes: u64,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct DiskCleanupBlocked {
    pub(crate) reason: i32,
    pub(crate) held_at: Option<Bytes>,
    pub(crate) queue_bytes: u64,
    pub(crate) limit_bytes: u64,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct QueueState {
    pub(crate) last_id: Option<Bytes>,
    pub(crate) readonly: bool,
    pub(crate) wal: bool,
    pub(crate) store: bool,
    pub(crate) cloud: bool,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct FollowerDropped {
    pub(crate) first_missed: Option<Bytes>,
}

#[derive(Clone, PartialEq, Debug, Default)]
pub(crate) struct Event {
    pub(crate) stamp: Option<Stamp>,
    pub(crate) r#type: i32,
    pub(crate) dropped_before: u64,
    pub(crate) queue: String,
    pub(crate) file: Option<File>,
    pub(crate) in_cloud: Option<InCloud>,
    pub(crate) upload_failed: Option<UploadFailed>,
    pub(crate) disk_file_deleted: Option<DiskFileDeleted>,
    pub(crate) disk_cleanup_blocked: Option<DiskCleanupBlocked>,
    pub(crate) memory_wait: Option<pb::MemoryWait>,
    pub(crate) queue_state: Option<QueueState>,
    pub(crate) sent_uncompressed: Option<pb::SentUncompressed>,
    pub(crate) follower_dropped: Option<FollowerDropped>,
}

impl Event {
    pub(crate) fn of(event: &pb::Event) -> Self {
        Event {
            stamp: event.stamp(),
            r#type: event.type_value(),
            dropped_before: event.dropped_before(),
            queue: event.queue().to_string(),
            file: event.file().map(|f| File {
                file_id: f.file_id(),
                first_id: f.first_id(),
                num_entries: f.num_entries(),
                file_bytes: f.file_bytes(),
                raw_bytes: f.raw_bytes(),
                compression: f.compression_value(),
                encryption: f.encryption_value(),
                content_signature: f.content_signature(),
                signature_type: f.signature_type_value(),
                authentication_version: f.authentication_version(),
            }),
            in_cloud: event.in_cloud().map(|c| InCloud {
                key: c.key().to_string(),
                upload_ms: c.upload_ms(),
                in_cloud_through: c.in_cloud_through(),
            }),
            upload_failed: event.upload_failed().map(|u| UploadFailed {
                file_id: u.file_id(),
                reason: u.reason_value(),
                http_status: u.http_status(),
                local_bytes: u.local_bytes(),
                remote_bytes: u.remote_bytes(),
                error: u.error().to_string(),
            }),
            disk_file_deleted: event.disk_file_deleted().map(|d| DiskFileDeleted {
                kind: d.kind_value(),
                file_id: d.file_id(),
                bytes: d.bytes(),
                in_cloud: d.in_cloud(),
                queue_bytes: d.queue_bytes(),
            }),
            disk_cleanup_blocked: event.disk_cleanup_blocked().map(|b| DiskCleanupBlocked {
                reason: b.reason_value(),
                held_at: b.held_at(),
                queue_bytes: b.queue_bytes(),
                limit_bytes: b.limit_bytes(),
            }),
            memory_wait: event.memory_wait(),
            queue_state: event.queue_state().map(|q| QueueState {
                last_id: q.last_id(),
                readonly: q.readonly(),
                wal: q.wal(),
                store: q.store(),
                cloud: q.cloud(),
            }),
            sent_uncompressed: event.sent_uncompressed(),
            follower_dropped: event.follower_dropped().map(|d| FollowerDropped {
                first_missed: d.first_missed(),
            }),
        }
    }
}
