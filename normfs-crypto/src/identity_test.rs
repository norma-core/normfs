use crate::CryptoContext;
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest, Sha256};

#[test]
fn public_identity_verifies_without_local_seed() {
    let directory = tempfile::tempdir().unwrap();
    let context = CryptoContext::open(directory.path()).unwrap();
    let public = context.public_key_bytes();
    assert_eq!(
        context.instance_id(),
        &<[u8; 32]>::from(Sha256::digest(public))
    );
    let message = b"norm-cloud.station.register.v1\0bound-operation";
    let signature = context.sign(message).to_bytes();
    drop(context);
    let verifier = VerifyingKey::from_bytes(&public).unwrap();
    verifier
        .verify_strict(message, &Signature::from_bytes(&signature))
        .unwrap();
    assert!(verifier
        .verify_strict(b"different", &Signature::from_bytes(&signature))
        .is_err());
}
