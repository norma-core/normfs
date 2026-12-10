use bytes::Bytes;

use super::model_test as model;
use super::system as pb;
use super::{DecodeError, Stamp};

fn id(n: u8) -> Option<Bytes> {
    Some(Bytes::from(vec![n; n as usize % 20]))
}

fn events() -> Vec<model::Event> {
    let stamp = Some(Stamp {
        monotonic_stamp_ns: 123_456_789,
        local_stamp_ns: 1_760_000_000_000_000_000,
        app_start_id: u64::MAX,
    });
    let file = model::File {
        file_id: id(3),
        first_id: id(9),
        num_entries: 50,
        file_bytes: 4096,
        raw_bytes: 9000,
        compression: pb::Compression::CZstd as i32,
        encryption: pb::Encryption::EAes as i32,
        content_signature: Bytes::from(vec![0xab; 64]),
        signature_type: pb::SignatureType::StMlDsa65 as i32,
        authentication_version: 2,
    };
    let in_cloud = model::InCloud {
        key: "prefix/станция/cam/000/012/34.store".to_string(),
        upload_ms: 250,
        in_cloud_through: id(4),
    };
    let upload_failed = model::UploadFailed {
        file_id: id(5),
        reason: pb::UploadFailure::UfHttpStatus as i32,
        http_status: 503,
        local_bytes: 1 << 33,
        remote_bytes: 77,
        error: "ж".repeat(40),
    };
    let disk_file_deleted = model::DiskFileDeleted {
        kind: pb::FileKind::FkStore as i32,
        file_id: id(6),
        bytes: 300,
        in_cloud: true,
        queue_bytes: 1 << 40,
    };
    let disk_cleanup_blocked = model::DiskCleanupBlocked {
        reason: pb::CleanupBlock::CbNothingToFind as i32,
        held_at: id(7),
        queue_bytes: 128,
        limit_bytes: 127,
    };
    let memory_wait = pb::MemoryWait {
        waits: 300,
        waiting_ms: 70_000,
        resumed: true,
    };
    let queue_state = model::QueueState {
        last_id: id(8),
        readonly: true,
        wal: true,
        store: true,
        cloud: true,
    };
    let sent_uncompressed = pb::SentUncompressed {
        entries: 3,
        bytes: u64::MAX,
    };
    let follower_dropped = model::FollowerDropped {
        first_missed: id(19),
    };
    let base = |t: pb::EventType| model::Event {
        stamp,
        r#type: t as i32,
        dropped_before: 3,
        queue: "/inst/камера".to_string(),
        ..Default::default()
    };
    vec![
        model::Event::default(),
        model::Event {
            file: Some(file.clone()),
            in_cloud: Some(in_cloud.clone()),
            ..base(pb::EventType::EtFileInCloud)
        },
        model::Event {
            upload_failed: Some(upload_failed.clone()),
            ..base(pb::EventType::EtCloudUploadFailed)
        },
        model::Event {
            disk_file_deleted: Some(disk_file_deleted),
            ..base(pb::EventType::EtDiskFileDeleted)
        },
        model::Event {
            disk_cleanup_blocked: Some(disk_cleanup_blocked),
            ..base(pb::EventType::EtDiskCleanupBlocked)
        },
        model::Event {
            memory_wait: Some(memory_wait),
            ..base(pb::EventType::EtQueueWaitingForMemory)
        },
        model::Event {
            queue_state: Some(queue_state),
            ..base(pb::EventType::EtQueueOpened)
        },
        model::Event {
            sent_uncompressed: Some(sent_uncompressed),
            ..base(pb::EventType::EtSentUncompressed)
        },
        model::Event {
            follower_dropped: Some(follower_dropped),
            ..base(pb::EventType::EtFollowerDropped)
        },
        model::Event {
            stamp: Some(Stamp::default()),
            r#type: -1,
            dropped_before: u64::MAX,
            queue: String::new(),
            file: Some(model::File {
                compression: -1,
                signature_type: 7,
                ..Default::default()
            }),
            in_cloud: Some(model::InCloud::default()),
            upload_failed: Some(model::UploadFailed {
                http_status: u32::MAX,
                ..Default::default()
            }),
            disk_file_deleted: Some(model::DiskFileDeleted {
                file_id: Some(Bytes::new()),
                ..Default::default()
            }),
            disk_cleanup_blocked: Some(model::DiskCleanupBlocked::default()),
            memory_wait: Some(pb::MemoryWait::default()),
            queue_state: Some(model::QueueState {
                wal: true,
                ..Default::default()
            }),
            sent_uncompressed: Some(pb::SentUncompressed::default()),
            follower_dropped: Some(model::FollowerDropped::default()),
        },
        model::Event {
            file: Some(file),
            in_cloud: Some(in_cloud),
            upload_failed: Some(upload_failed),
            ..base(pb::EventType::EtFileOnDisk)
        },
    ]
}

/// What prost wrote for each of `events`, before it was dropped.
const PROST: [&str; 11] = [
    "",
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011001180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b052660a050a03030303120b0a09090909090909090909183220802028a846300338014240",
        "abababababababababababababababababababababababababababababababababababababababababababab",
        "abababababababababababababababababababab480250025a370a2a7072656669782fd181d182d0b0d0bdd1",
        "86d0b8d18f2f63616d2f3030302f3031322f33342e73746f726510fa011a060a0404040404",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011002180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b062680a070a050505050505100118f703208080808020284d3250d0b6d0b6d0b6d0b6d0b6",
        "d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6",
        "d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011003180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b06a18080112080a0606060606060618ac02200128808080808020",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011004180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b07212080212090a0707070707070707188001207f",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011005180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b07a0908ac0210f0a2041801",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011006180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b08201140a0a0a0808080808080808081001180120012801",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011008180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b08a010d080310ffffffffffffffffff01",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff011009180322122f696e73742fd0bad0b0",
        "d0bcd0b5d180d0b09201170a150a1313131313131313131313131313131313131313",
    ),
    concat!(
        "0a0010ffffffffffffffffff0118ffffffffffffffffff01520d30ffffffffffffffffff0148075a00620618",
        "ffffffff0f6a02120072007a0082010218018a0100920100",
    ),
    concat!(
        "0a1a08959aef3a108080c0a5cdd5b1b61818ffffffffffffffffff01180322122f696e73742fd0bad0b0d0bc",
        "d0b5d180d0b052660a050a03030303120b0a09090909090909090909183220802028a846300338014240abab",
        "abababababababababababababababababababababababababababababababababababababababababababab",
        "abababababababababababababababababab480250025a370a2a7072656669782fd181d182d0b0d0bdd186d0",
        "b8d18f2f63616d2f3030302f3031322f33342e73746f726510fa011a060a040404040462680a070a05050505",
        "0505100118f703208080808020284d3250d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0",
        "b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0b6d0",
        "b6d0b6d0b6d0b6d0b6",
    ),
];

fn prost(i: usize) -> Vec<u8> {
    let hex = PROST[i].as_bytes();
    hex.chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn decode(bytes: &[u8]) -> Result<model::Event, DecodeError> {
    pb::Event::decode(Bytes::copy_from_slice(bytes)).map(|event| model::Event::of(&event))
}

#[test]
fn test_decodes_what_prost_wrote() {
    for (i, event) in events().iter().enumerate() {
        assert_eq!(&decode(&prost(i)).unwrap(), event, "event {i}");
    }
}

#[test]
fn test_enum_getters_fall_back_to_the_default() {
    let event = pb::Event::decode(prost(9).into()).unwrap();
    assert_eq!(event.type_value(), -1);
    assert_eq!(event.r#type(), pb::EventType::EtFileOnDisk);
    let file = event.file().unwrap();
    assert_eq!(file.compression_value(), -1);
    assert_eq!(file.compression(), pb::Compression::CNone);
    let event = pb::Event::decode(prost(2).into()).unwrap();
    assert_eq!(event.r#type(), pb::EventType::EtCloudUploadFailed);
    assert_eq!(
        pb::EventType::try_from(9),
        Ok(pb::EventType::EtFollowerDropped)
    );
    assert_eq!(
        pb::EventType::try_from(10),
        Err(super::UnknownEnumValue(10))
    );
}

#[test]
fn test_unknown_fields_are_skipped() {
    let event = &events()[1];
    let mut bytes = prost(1);
    // field 99 varint, field 97 bytes
    bytes.extend_from_slice(&[0x98, 0x06, 0x96, 0x01]);
    bytes.extend_from_slice(&[0x8a, 0x06, 2, 0xaa, 0xbb]);
    assert_eq!(&decode(&bytes).unwrap(), event);
}

#[test]
fn test_rejects_malformed_events() {
    let full = prost(10);
    assert_eq!(decode(&full[..full.len() - 1]), Err(DecodeError::Truncated));
    assert_eq!(decode(&[0x00, 0x00]), Err(DecodeError::BadFieldNum));
    // a queue that is not UTF-8
    assert_eq!(decode(&[0x22, 0x01, 0xff]), Err(DecodeError::InvalidUtf8));
    // an upload error that is not UTF-8
    assert_eq!(
        decode(&[0x62, 0x03, 0x32, 0x01, 0xff]),
        Err(DecodeError::InvalidUtf8)
    );
    // file as a varint is an unknown field
    assert_eq!(decode(&[0x50, 0x01]), Ok(model::Event::default()));
}

#[test]
fn test_repeated_message_fields_are_refused() {
    // protobuf would merge each pair; the readers keep only the last.
    // two stamps
    assert_eq!(
        decode(&[0x0a, 0x00, 0x0a, 0x00]),
        Err(DecodeError::Repeated)
    );
    // two follower_dropped, field 18
    assert_eq!(
        decode(&[0x92, 0x01, 0x00, 0x92, 0x01, 0x00]),
        Err(DecodeError::Repeated)
    );
    // a file with two first_id
    assert_eq!(
        decode(&[0x52, 0x04, 0x12, 0x00, 0x12, 0x00]),
        Err(DecodeError::Repeated)
    );
    // a queue_state with two last_id, field 16
    assert_eq!(
        decode(&[0x82, 0x01, 0x04, 0x0a, 0x00, 0x0a, 0x00]),
        Err(DecodeError::Repeated)
    );
}

#[test]
fn test_fields_are_slices_of_the_record() {
    let record = Bytes::from(prost(1));
    let (start, end) = (
        record.as_ptr() as usize,
        record.as_ptr() as usize + record.len(),
    );
    let event = pb::Event::decode(record).unwrap();
    let signature = event.file().unwrap().content_signature();
    assert_eq!(signature.len(), 64);
    let at = signature.as_ptr() as usize;
    assert!(start <= at && at + signature.len() <= end);
}
