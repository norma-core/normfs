use bytes::Bytes;

use super::response::ResponseError;
use crate::proto::model_test::{ReadResponse, ServerResponse, SetupResponse, WriteResponse};
use crate::proto::{read_response, Encoding, PingRequest, PingResponse, Response};

fn id(n: usize) -> Bytes {
    Bytes::from(vec![n as u8; n % 20])
}

pub(crate) fn responses() -> Vec<ServerResponse> {
    vec![
        ServerResponse::default(),
        ServerResponse {
            setup: Some(SetupResponse {
                version: 1,
                instance_id_bytes: Bytes::from_static(&[0; 16]),
                mesh_peer_id: Bytes::new(),
                mesh_status: crate::proto::MeshStatus::Unspecified,
                mesh_invite: String::new(),
                instance_id: "станция-1".to_string(),
            }),
            ..Default::default()
        },
        ServerResponse {
            ping: Some(PingResponse {
                local_stamp_ns: 1_760_000_000_000_000_000,
                monotonic_stamp_ns: u64::MAX,
                request: Some(PingRequest {
                    sequence: 7,
                    client_timestamp_ns: 0,
                }),
            }),
            ..Default::default()
        },
        ServerResponse {
            ping: Some(PingResponse::default()),
            ..Default::default()
        },
        ServerResponse {
            write: Some(WriteResponse {
                write_id: 9,
                result: 1,
                ids: (0..300).map(id).collect(),
            }),
            ..Default::default()
        },
        ServerResponse {
            read: Some(ReadResponse {
                read_id: 3,
                result: 1,
                id: Some(id(8)),
                data: Bytes::from(vec![0xab; 70_000]),
                data_source: 4,
                encoding: 1,
            }),
            ..Default::default()
        },
        ServerResponse {
            read: Some(ReadResponse {
                result: 2,
                ..Default::default()
            }),
            ..Default::default()
        },
        ServerResponse {
            setup: Some(SetupResponse::default()),
            ping: Some(PingResponse::default()),
            write: Some(WriteResponse {
                write_id: u64::MAX,
                result: 0,
                ids: vec![Bytes::new(), id(3)],
            }),
            read: Some(ReadResponse {
                read_id: 1 << 40,
                id: Some(Bytes::new()),
                ..Default::default()
            }),
        },
    ]
}

#[test]
fn test_headroom_is_left_zeroed_before_the_response() {
    for resp in responses() {
        for part in resp.parts() {
            let out = part.encode_after(8, u64::MAX).unwrap();
            assert_eq!(&out[..8], &[0; 8]);
            assert_eq!(&out[8..], &part.encode().unwrap()[..]);
        }
    }
}

#[test]
fn test_a_bare_read_result_is_only_its_result() {
    let end = Response::read(3, read_response::Result::RrEnd);
    // read { read_id: 3, result: 2 }
    assert_eq!(end.encode().unwrap(), [0x5a, 0x04, 0x08, 0x03, 0x10, 0x02]);
    assert!(end.is_read());
}

#[test]
fn test_too_large_is_refused_before_encoding() {
    let data = [0u8; 100];
    let resp = Response::Read {
        read_id: 0,
        result: read_response::Result::RrEntry,
        id: None,
        data: &data,
        data_source: read_response::DataSource::DsMemory,
        encoding: Encoding::EncNone,
    };
    let size = resp.encode().unwrap().len();
    assert_eq!(resp.encode_after(0, size as u64).unwrap().len(), size);
    assert_eq!(
        resp.encode_after(0, size as u64 - 1),
        Err(ResponseError::TooLarge(size))
    );
}
