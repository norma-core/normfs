use bytes::Bytes;

use super::request::{decode_request, RequestError};
use crate::proto::golden_test::fnv;
use crate::proto::model_test::{ClientRequest, Offset, ReadRequest, WriteRequest};
use crate::proto::{PingRequest, SetupRequest};

fn write(id: u64, queue: &str, packets: usize) -> WriteRequest {
    WriteRequest {
        write_id: id,
        queue_id: queue.to_string(),
        packets: (0..packets)
            .map(|i| Bytes::from(vec![i as u8; i % 300]))
            .collect(),
    }
}

fn read(id: u64, queue: &str, encodings: usize, raw: Option<Vec<u8>>) -> ReadRequest {
    ReadRequest {
        read_id: id,
        queue_id: queue.to_string(),
        step: id % 3,
        accept_encodings: (0..encodings).map(|i| (i % 3) as i32 - 1).collect(),
        offset: raw.map(|raw| Offset {
            id: Some(raw.into()),
            r#type: 1,
        }),
        limit: id.wrapping_mul(0x9e37_79b9_7f4a_7c15),
    }
}

pub(crate) fn requests() -> Vec<ClientRequest> {
    vec![
        ClientRequest::default(),
        ClientRequest {
            setup: Some(SetupRequest {
                version: 1,
                ..Default::default()
            }),
            ..Default::default()
        },
        ClientRequest {
            ping: Some(PingRequest {
                sequence: u64::MAX,
                client_timestamp_ns: 1_760_000_000_000_000_000,
            }),
            ..Default::default()
        },
        ClientRequest {
            write: Some(write(7, "robot/камера", 3)),
            ..Default::default()
        },
        ClientRequest {
            write: Some(write(8, "q", 1000)),
            ..Default::default()
        },
        ClientRequest {
            read: Some(read(9, "q", 0, None)),
            ..Default::default()
        },
        ClientRequest {
            read: Some(read(10, "q", 50, Some(vec![1, 2, 3, 0xff]))),
            ..Default::default()
        },
        ClientRequest {
            read: Some(ReadRequest {
                offset: Some(Offset {
                    id: Some(Bytes::new()),
                    r#type: 0,
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        ClientRequest {
            setup: Some(SetupRequest {
                version: 2,
                ..Default::default()
            }),
            ping: Some(PingRequest::default()),
            write: Some(write(u64::MAX, "", 65)),
            read: Some(read(1 << 40, "x", 9, Some(vec![0; 16]))),
        },
    ]
}

fn encode(request: &ClientRequest) -> Vec<u8> {
    request.encode()
}

fn decode(buf: &[u8]) -> Result<ClientRequest, RequestError> {
    decode_request(Bytes::copy_from_slice(buf)).map(|request| ClientRequest::of(&request))
}

#[test]
fn test_decodes_what_the_encoder_writes() {
    for request in requests() {
        assert_eq!(decode(&encode(&request)), Ok(request));
    }
}

#[test]
fn test_unknown_fields_are_skipped() {
    let request = requests().pop().unwrap();
    let mut buf = encode(&request);
    // field 99 varint, field 98 fixed64, field 97 bytes, field 96 fixed32
    buf.extend_from_slice(&[0x98, 0x06, 0x96, 0x01]);
    buf.extend_from_slice(&[0x91, 0x06, 1, 2, 3, 4, 5, 6, 7, 8]);
    buf.extend_from_slice(&[0x8a, 0x06, 2, 0xaa, 0xbb]);
    buf.extend_from_slice(&[0x85, 0x06, 1, 2, 3, 4]);
    // field 95 a group holding field 1 and an empty group 94
    buf.extend_from_slice(&[0xfb, 0x05, 0x08, 0x01, 0xf3, 0x05, 0xf4, 0x05, 0xfc, 0x05]);
    assert_eq!(decode(&buf), Ok(request));
}

#[test]
fn test_unpacked_encodings_are_read() {
    // ReadRequest { accept_encodings: [1, 0, 1] } written unpacked, field 4 wire type 0
    let read = [0x20, 0x01, 0x20, 0x00, 0x20, 0x01];
    let mut buf = vec![0x5a, read.len() as u8];
    buf.extend_from_slice(&read);
    let decoded = decode(&buf).unwrap();
    assert_eq!(decoded.read.unwrap().accept_encodings, [1, 0, 1]);
}

#[test]
fn test_a_cut_request_decodes_only_at_a_field_boundary() {
    // Where prost accepted a prefix of this request, with the FNV-1a of what
    // it decoded there, encoded again.
    const ACCEPTED: [(usize, u64); 3] = [
        (4, 0x9e27_f2d3_05a0_5247),
        (6, 0x7e29_eb09_b458_8e9d),
        (2230, 0xed82_9b75_1315_1c73),
    ];
    let full = encode(requests().last().unwrap());
    for cut in 1..full.len() {
        let decoded = decode(&full[..cut]);
        match ACCEPTED.iter().find(|(at, _)| *at == cut) {
            Some((_, hash)) => assert_eq!(fnv(&encode(&decoded.unwrap())), *hash, "cut at {cut}"),
            None => assert!(decoded.is_err(), "cut at {cut}"),
        }
    }
    // field 0
    assert_eq!(decode(&[0x00, 0x00]), Err(RequestError::BadFieldNum));
    // write queue id that is not UTF-8
    assert_eq!(
        decode(&[0x52, 0x03, 0x12, 0x01, 0xff]),
        Err(RequestError::InvalidUtf8)
    );
    // an end without a start, a group never closed, wire types 6 and 7
    for tail in [
        &[0xfc, 0x05][..],
        &[0xfb, 0x05, 0x08, 0x01],
        &[0xfe, 0x05, 0x01],
        &[0xff, 0x05, 0x01],
    ] {
        let buf = [&full[..], tail].concat();
        assert!(decode(&buf).is_err());
    }
}

#[test]
fn test_repeated_write_is_refused() {
    let first = ClientRequest {
        write: Some(write(7, "q", 1)),
        ..Default::default()
    };
    let second = ClientRequest {
        write: Some(write(7, "q", 2)),
        ..Default::default()
    };
    // protobuf would merge the two into one write of three packets.
    let mut buf = encode(&first);
    buf.extend(encode(&second));
    assert_eq!(decode(&buf), Err(RequestError::Repeated));
}

#[test]
fn test_repeated_offset_or_id_is_refused() {
    let offset = |raw: u8| Offset {
        id: Some(Bytes::from(vec![raw])),
        r#type: 0,
    };
    // A ReadRequest alone: the request encoded, less its tag and one-byte length.
    let read_bytes = |read: ReadRequest| {
        let buf = encode(&ClientRequest {
            read: Some(read),
            ..Default::default()
        });
        assert!(buf.len() < 130);
        buf[2..].to_vec()
    };
    let in_read = |inner: Vec<u8>| {
        let mut buf = vec![0x5a, inner.len() as u8];
        buf.extend(inner);
        buf
    };

    let mut two_offsets = read_bytes(read(1, "q", 0, None));
    for raw in [1, 2] {
        two_offsets.extend(read_bytes(ReadRequest {
            offset: Some(offset(raw)),
            ..Default::default()
        }));
    }
    assert_eq!(decode(&in_read(two_offsets)), Err(RequestError::Repeated));

    // An Offset holding only its id, field 1, for ids [1] and [2].
    let two_ids = [0x0a, 0x03, 0x0a, 0x01, 1, 0x0a, 0x03, 0x0a, 0x01, 2];
    let mut with_offset = read_bytes(read(1, "q", 0, None));
    with_offset.extend([0x52, two_ids.len() as u8]);
    with_offset.extend(two_ids);
    assert_eq!(decode(&in_read(with_offset)), Err(RequestError::Repeated));
}

#[test]
fn test_differs_from_protobuf() {
    // setup { version: 1 } then an empty setup: prost merged them and kept version 1, the
    // readers would keep the last
    let twice = [0x0a, 0x02, 0x08, 0x01, 0x0a, 0x00];
    assert_eq!(decode(&twice), Err(RequestError::Repeated));

    // ping sent as a varint is skipped as an unknown field; prost refused it
    let ping = [0x10, 0x01];
    assert_eq!(decode(&ping), Ok(ClientRequest::default()));

    // accept_encodings packed, then unpacked; prost accepted it
    let mixed = [0x5a, 0x05, 0x22, 0x01, 0x01, 0x20, 0x00];
    assert_eq!(decode(&mixed), Err(RequestError::BadWireType));

    // an empty packed block, then an unpacked value; prost accepted it
    let empty_packed = [0x5a, 0x04, 0x22, 0x00, 0x20, 0x01];
    assert_eq!(decode(&empty_packed), Err(RequestError::Truncated));

    // a packed block that ends inside a varint; prost refused it
    let cut_varint = [0x5a, 0x04, 0x22, 0x02, 0x01, 0x80];
    assert_eq!(
        decode(&cut_varint).unwrap().read.unwrap().accept_encodings,
        [1]
    );

    // a limit of 2^64: prost refuses it, gremlin keeps the low 64 bits
    let wide = [
        0x5a, 0x0e, 0x12, 0x01, 0x71, 0x58, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
        0x02,
    ];
    assert_eq!(decode(&wide).unwrap().read.unwrap().limit, 0);

    // a key past 32 bits: prost refuses it, gremlin reads it as field 1, setup
    let wide_key = [0x8a, 0x80, 0x80, 0x80, 0x10, 0x02, 0x08, 0x01];
    assert_eq!(decode(&wide_key).unwrap().setup.unwrap().version, 1);

    // packed blocks [1], [] and [0]: [1, 0] as prost read it, since gremlin.c skips empty blocks
    let gap = [0x5a, 0x08, 0x22, 0x01, 0x01, 0x22, 0x00, 0x22, 0x01, 0x00];
    assert_eq!(decode(&gap).unwrap().read.unwrap().accept_encodings, [1, 0]);

    // group 95 closed by an end for field 94: prost refuses it, gremlin skips it
    let crossed = [0xfb, 0x05, 0xf4, 0x05];
    assert_eq!(decode(&crossed), Ok(ClientRequest::default()));
}

#[test]
fn unknown_mesh_share_choice_does_not_request_a_private_link() {
    let request = decode(&[0x0a, 2, 0x10, 2]).unwrap();
    assert_eq!(
        request.setup.unwrap().mesh_share,
        crate::proto::MeshShare::None
    );
}
