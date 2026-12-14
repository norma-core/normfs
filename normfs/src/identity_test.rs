use crate::{NormFS, NormFsSettings};
use normfs_crypto::CryptoContext;

#[tokio::test]
async fn identity_proof_survives_reopen_without_exporting_seed() {
    let directory = tempfile::tempdir().unwrap();
    let message = b"norm-cloud.station.register.v2\0operation-and-token-binding";
    let fs = NormFS::new(directory.path().to_path_buf(), NormFsSettings::all_active())
        .await
        .unwrap();
    let id = fs.get_instance_id_bytes();
    let peer = fs.get_mesh_peer_id();
    assert!(!directory.path().join(".mesh").exists());
    let key = fs.get_instance_signing_key();
    let signature = fs.sign_instance_message(message).unwrap();
    let verifier = CryptoContext::open(directory.path()).unwrap();
    assert_eq!(key, verifier.public_signing_key());
    assert_eq!(id, verifier.instance_id_bytes());
    key.verify(message, &signature).unwrap();
    assert!(key.verify(b"another-operation", &signature).is_err());
    fs.close().await.unwrap();
    drop(fs);

    let reopened = NormFS::new(directory.path().to_path_buf(), NormFsSettings::all_active())
        .await
        .unwrap();
    assert_eq!(id, reopened.get_instance_id_bytes());
    assert_eq!(peer, reopened.get_mesh_peer_id());
    assert_eq!(key, reopened.get_instance_signing_key());
    key.verify(message, &reopened.sign_instance_message(message).unwrap())
        .unwrap();
    reopened.close().await.unwrap();
}
