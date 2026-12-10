use super::*;
use crate::proto::golden_test::assert_golden;
use normfs_types::QueueIdResolver;

fn queue(name: &str) -> QueueId {
    QueueIdResolver::new("inst").resolve(name)
}

fn closed(name: &str) -> SystemEvent {
    SystemEvent::QueueClosed {
        queue: queue(name),
        last_id: Some(UintN::from(7u64)),
    }
}

fn decode(record: Bytes) -> pb::Event {
    pb::Event::decode(record).unwrap()
}

fn id(value: &UintN) -> Option<Bytes> {
    Some(value.value_to_bytes())
}

#[tokio::test]
async fn events_about_the_system_queue_itself_are_not_recorded() {
    let (system, mut rx) = SystemQueue::new(queue(SYSTEM_QUEUE));
    system.emit(closed(SYSTEM_QUEUE));
    system.emit(closed("cam"));
    let stamped = rx.try_recv().unwrap();
    assert_eq!(stamped.event.queue(), &queue("cam"));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn a_full_backlog_is_counted_on_the_next_recorded_event() {
    let (system, mut rx) = SystemQueue::new(queue(SYSTEM_QUEUE));
    for _ in 0..BACKLOG + 3 {
        system.emit(closed("cam"));
    }
    let first = decode(system.encode(rx.try_recv().unwrap()).0.unwrap());
    assert_eq!(first.dropped_before(), 3);
    let second = decode(system.encode(rx.try_recv().unwrap()).0.unwrap());
    assert_eq!(second.dropped_before(), 0);
    let (first, second) = (first.stamp().unwrap(), second.stamp().unwrap());
    assert_eq!(second.app_start_id, first.app_start_id);
    assert!(second.monotonic_stamp_ns >= first.monotonic_stamp_ns);
}

#[tokio::test]
async fn an_event_that_is_not_written_hands_its_count_on() {
    let (system, mut rx) = SystemQueue::new(queue(SYSTEM_QUEUE));
    system.count_dropped(2);
    system.emit(closed("cam"));
    system.emit(closed("cam"));
    let (_, dropped_before) = system.encode(rx.try_recv().unwrap());
    system.count_dropped(dropped_before + 1);
    let next = decode(system.encode(rx.try_recv().unwrap()).0.unwrap());
    assert_eq!(next.dropped_before(), 3);
}

fn fixture_stamp() -> Stamp {
    Stamp {
        monotonic_stamp_ns: 123_456_789,
        local_stamp_ns: 1_760_000_000_000_000_000,
        app_start_id: u64::MAX,
    }
}

fn fixtures() -> Vec<SystemEvent> {
    let queue = || queue("cam/left");
    let stored = FileFacts {
        queue: queue(),
        file_id: UintN::from(7u8),
        first_id: UintN::zero(),
        num_entries: UintN::from(1u128 << 100),
        file_bytes: u64::MAX,
        raw_bytes: None,
        compression: CompressionType::Gzip,
        encryption: EncryptionType::None,
        content_signature: Bytes::new(),
        signature_type: normfs_types::SigningKeyType::MlDsa65,
        authentication_version: 2,
    };
    let landed = FileFacts {
        queue: queue(),
        file_id: UintN::from(0x1234u64),
        first_id: UintN::from(1000u64),
        num_entries: UintN::from(50u64),
        file_bytes: 4096,
        raw_bytes: Some(9000),
        compression: CompressionType::Zstd,
        encryption: EncryptionType::Aes,
        content_signature: Bytes::from_static(&[0xAB; 64]),
        signature_type: normfs_types::SigningKeyType::Ed25519,
        authentication_version: 0,
    };
    let failed = |failure, message: &str| SystemEvent::UploadFailed {
        queue: queue(),
        file_id: UintN::from(3u64),
        failure,
        message: message.to_string(),
    };
    let blocked = |reason, held_at| SystemEvent::EvictionBlocked {
        queue: queue(),
        reason,
        held_at,
        queue_bytes: 1 << 40,
        limit_bytes: 127,
    };
    vec![
        SystemEvent::FileStored(stored),
        SystemEvent::FileLanded {
            file: landed,
            key: "prefix/станция/cam/000/012/34.store".to_string(),
            took: Duration::from_millis(250),
            landed_through: UintN::from(0x1234u64),
        },
        failed(UploadFailure::Network, "connection reset"),
        failed(UploadFailure::Status(503), &"ж".repeat(MAX_MESSAGE)),
        failed(UploadFailure::Missing, ""),
        failed(
            UploadFailure::SizeMismatch {
                local: 1 << 33,
                remote: 77,
            },
            "short",
        ),
        failed(UploadFailure::LocalRead, "read"),
        SystemEvent::FileEvicted {
            queue: queue(),
            kind: events::FileKind::Store,
            file_id: UintN::from(6u64),
            file_bytes: 300,
            queue_bytes: 1 << 40,
            in_cloud: true,
        },
        SystemEvent::FileEvicted {
            queue: queue(),
            kind: events::FileKind::Wal,
            file_id: UintN::from(u128::MAX),
            file_bytes: 0,
            queue_bytes: 0,
            in_cloud: false,
        },
        blocked(EvictionBlock::NotOffloaded, Some(UintN::from(9u64))),
        blocked(EvictionBlock::DeleteFailed, None),
        blocked(EvictionBlock::NothingFound, Some(UintN::zero())),
        SystemEvent::PoolStalled {
            queue: queue(),
            waits: 300,
            stalled_for: Duration::from_secs(70),
            resumed: true,
        },
        SystemEvent::PoolStalled {
            queue: queue(),
            waits: 0,
            stalled_for: Duration::ZERO,
            resumed: false,
        },
        SystemEvent::QueueStarted {
            queue: queue(),
            readonly: true,
            wal: true,
            store: true,
            cloud: true,
            last_id: Some(UintN::from(8u64)),
        },
        SystemEvent::QueueStarted {
            queue: queue(),
            readonly: false,
            wal: false,
            store: false,
            cloud: false,
            last_id: None,
        },
        SystemEvent::QueueClosed {
            queue: queue(),
            last_id: Some(UintN::from(7u64)),
        },
        SystemEvent::QueueClosed {
            queue: queue(),
            last_id: None,
        },
        SystemEvent::SentUncompressed {
            queue: queue(),
            entries: 3,
            bytes: u64::MAX,
        },
        SystemEvent::FollowerDropped {
            queue: queue(),
            first_missed: UintN::from(1u128 << 90),
        },
    ]
}

/// The length and FNV-1a of what prost wrote for each of `fixtures`, before
/// it was dropped.
const PROST: [(usize, u64); 20] = [
    (84, 0xa350_2917_3e5f_b022),
    (197, 0x220d_3a19_30ef_e296),
    (73, 0x6c2d_29c8_1cb3_b5c5),
    (574, 0xd028_582d_6481_fd79),
    (57, 0x9104_4560_21b8_2cc5),
    (72, 0xec87_f7f5_ed49_b4c8),
    (61, 0x238d_e85b_6545_9c86),
    (69, 0xc14d_2d52_adad_3c37),
    (70, 0xb39c_2997_0539_6669),
    (62, 0x9b39_031e_f158_4e00),
    (61, 0xb97e_dbac_2cf5_324a),
    (66, 0xd79d_36c0_0250_54db),
    (57, 0x7b3c_43c0_5a40_bf4f),
    (50, 0x3c58_ba98_20ce_3b8c),
    (64, 0x0e3a_99cf_bf32_5d14),
    (49, 0xcd4b_018f_1e7e_b7d3),
    (56, 0x9ad9_b9af_b875_b4e3),
    (51, 0x00c8_e1c9_3f80_ff38),
    (62, 0x84bf_e281_5491_0bad),
    (71, 0xa6a9_7991_652a_91e3),
];

#[test]
fn events_encode_as_prost_did() {
    for (i, (event, golden)) in fixtures().iter().zip(PROST).enumerate() {
        let record = encode_event(fixture_stamp(), i as u64 % 3, event).unwrap();
        assert_golden(&format!("event {i}"), &record, golden);
        let decoded = decode(record.into());
        assert_eq!(decoded.queue(), "/inst/cam/left");
        assert_eq!(decoded.dropped_before(), i as u64 % 3);
        assert_eq!(
            decoded.stamp().unwrap().local_stamp_ns,
            fixture_stamp().local_stamp_ns
        );
    }
}

#[test]
fn a_landed_file_keeps_its_ids_and_signature() {
    let event = fixtures().swap_remove(1);
    let landed = decode(encode_event(fixture_stamp(), 0, &event).unwrap().into());
    assert_eq!(landed.r#type(), pb::EventType::EtFileInCloud);
    let file = landed.file().unwrap();
    assert_eq!(file.file_id(), id(&UintN::from(0x1234u64)));
    assert_eq!(file.first_id(), id(&UintN::from(1000u64)));
    assert_eq!(file.num_entries(), 50);
    assert_eq!(file.raw_bytes(), 9000);
    assert_eq!(file.compression(), pb::Compression::CZstd);
    assert_eq!(file.encryption(), pb::Encryption::EAes);
    assert_eq!(file.content_signature().as_ref(), &[0xAB; 64]);
    let in_cloud = landed.in_cloud().unwrap();
    assert_eq!(in_cloud.key(), "prefix/станция/cam/000/012/34.store");
    assert_eq!(in_cloud.upload_ms(), 250);
    assert_eq!(in_cloud.in_cloud_through(), file.file_id());
}

#[test]
fn an_upload_failure_carries_its_status_and_a_bounded_message() {
    let event = fixtures().swap_remove(3);
    let failed = decode(encode_event(fixture_stamp(), 0, &event).unwrap().into());
    assert_eq!(failed.r#type(), pb::EventType::EtCloudUploadFailed);
    let failed = failed.upload_failed().unwrap();
    assert_eq!(failed.file_id(), id(&UintN::from(3u64)));
    assert_eq!(failed.reason(), pb::UploadFailure::UfHttpStatus);
    assert_eq!(failed.http_status(), 503);
    assert_eq!(failed.error(), "ж".repeat(MAX_MESSAGE / 2));
}

#[test]
fn a_queue_that_never_wrote_closes_without_a_last_id() {
    let event = fixtures().swap_remove(17);
    let closed = decode(encode_event(fixture_stamp(), 0, &event).unwrap().into());
    assert_eq!(closed.r#type(), pb::EventType::EtQueueClosed);
    assert_eq!(closed.queue_state().unwrap().last_id(), None);
}
