use crate::{NormFS, NormFsSettings};
use normfs_crypto::CryptoContext;

#[tokio::test]
async fn identity_proof_survives_reopen_without_exporting_seed() {
    let directory = tempfile::tempdir().unwrap();
    let message = b"norm-cloud.station.register.v1\0operation-and-token-binding";
    let fs = NormFS::new(directory.path().to_path_buf(), NormFsSettings::all_active())
        .await
        .unwrap();
    let id = fs.get_instance_id_bytes();
    let key = fs.get_instance_public_key();
    let signature = fs.sign_instance_message(message);
    let verifier = CryptoContext::open(directory.path()).unwrap();
    assert_eq!(key, verifier.public_key_bytes());
    assert_eq!(id, verifier.instance_id_bytes());
    verifier.verify(message, &signature).unwrap();
    assert!(verifier.verify(b"another-operation", &signature).is_err());
    fs.close().await.unwrap();
    drop(fs);

    let reopened = NormFS::new(directory.path().to_path_buf(), NormFsSettings::all_active())
        .await
        .unwrap();
    assert_eq!(id, reopened.get_instance_id_bytes());
    assert_eq!(key, reopened.get_instance_public_key());
    verifier
        .verify(message, &reopened.sign_instance_message(message))
        .unwrap();
    reopened.close().await.unwrap();
}
