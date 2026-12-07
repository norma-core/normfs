use bytes::Bytes;
use normfs_crypto::{CryptoContext, SigningKeyType};
use normfs_types::QueueIdResolver;
use uintn::UintN;

use crate::header::{CompressionType, EncryptionType};
use crate::{AnyFileAuthentication, FILE_AUTH_V1_SIZE, store_file};

#[test]
fn new_files_reject_substitution_tampering_and_algorithm_downgrade() {
    let dir = tempfile::tempdir().unwrap();
    let crypto = CryptoContext::open(dir.path()).unwrap();
    let resolver = QueueIdResolver::new(crypto.instance_id_hex());
    let queue = resolver.resolve("measurements");
    let other = resolver.resolve("commands");
    let file_id = UintN::from(8u64);
    let input = Bytes::from_static(b"station observations");
    let file = store_file::build(
        &queue,
        &file_id,
        CompressionType::None,
        EncryptionType::None,
        UintN::from(10u64),
        UintN::one(),
        &input,
        &crypto,
    )
    .unwrap();
    let (auth, size) = AnyFileAuthentication::from_bytes(&file.auth).unwrap();
    assert_eq!(size, FILE_AUTH_V1_SIZE);
    assert_eq!(auth.signature_type(), SigningKeyType::MlDsa65);
    auth.verify_header(&crypto, &queue, &file_id, &file.header)
        .unwrap();
    auth.verify_content(&crypto, &queue, &file_id, &file.header, &file.body)
        .unwrap();
    assert!(
        auth.verify_header(&crypto, &other, &file_id, &file.header)
            .is_err()
    );
    assert!(
        auth.verify_content(
            &crypto,
            &queue,
            &UintN::from(9u64),
            &file.header,
            &file.body
        )
        .is_err()
    );
    let mut header = file.header.to_vec();
    *header.last_mut().unwrap() ^= 1;
    assert!(
        auth.verify_header(&crypto, &queue, &file_id, &header)
            .is_err()
    );
    assert!(
        auth.verify_content(&crypto, &queue, &file_id, &header, &file.body)
            .is_err()
    );
    assert!(
        auth.verify_content(
            &crypto,
            &queue,
            &file_id,
            &file.header,
            b"other observations"
        )
        .is_err()
    );
    let mut altered = file.auth.to_vec();
    altered[8..16].copy_from_slice(&(SigningKeyType::Ed25519 as u64).to_le_bytes());
    assert!(AnyFileAuthentication::from_bytes(&altered).is_err());
    altered[8..16].copy_from_slice(&999u64.to_le_bytes());
    assert!(AnyFileAuthentication::from_bytes(&altered).is_err());
    assert!(AnyFileAuthentication::from_bytes(&file.auth[..size - 1]).is_err());
    altered = file.auth.to_vec();
    altered[..8].copy_from_slice(&0u64.to_le_bytes());
    assert!(AnyFileAuthentication::from_bytes(&altered).is_err());
    let facts = file.facts(&queue, &file_id).unwrap();
    assert_eq!(facts.signature_type, SigningKeyType::MlDsa65);
    assert_eq!(facts.authentication_version, 1);
    assert_eq!(facts.content_signature, auth.content_signature());
}
