use crate::{CryptoContext, PublicSigningKey, SigningKeyType, TypedSignature};
use bytes::Bytes;

const MESSAGE: &[u8] = b"norm-cloud.station.register.v2\0interop-evaluation";

#[test]
fn typed_signatures_survive_restart_and_reject_wrong_authority() {
    let directory = tempfile::tempdir().unwrap();
    let context = CryptoContext::open(directory.path()).unwrap();
    let public = context.public_signing_key();
    let signature = context.sign_typed(MESSAGE).unwrap();
    let legacy_identity = *context.instance_id();
    public.verify(MESSAGE, &signature).unwrap();
    assert!(public.verify(b"altered", &signature).is_err());
    drop(context);

    let reopened = CryptoContext::open(directory.path()).unwrap();
    assert_eq!(public, reopened.public_signing_key());
    assert_eq!(&legacy_identity, reopened.instance_id());
    reopened.verify_typed(MESSAGE, &signature).unwrap();
    let other_directory = tempfile::tempdir().unwrap();
    let other = CryptoContext::open(other_directory.path()).unwrap();
    assert!(other.verify_typed(MESSAGE, &signature).is_err());

    let mut changed = signature.clone();
    changed.kind = SigningKeyType::Ed25519;
    assert!(public.verify(MESSAGE, &changed).is_err());
    let classical = PublicSigningKey {
        kind: SigningKeyType::Ed25519,
        bytes: public.bytes.clone(),
    };
    assert!(classical.verify(MESSAGE, &changed).is_err());
    for size in [0, 64, signature.bytes.len() - 1, signature.bytes.len() + 1] {
        changed.kind = signature.kind;
        changed.bytes = Bytes::from(vec![0; size]);
        assert!(public.verify(MESSAGE, &changed).is_err());
    }
    let mut altered = signature.bytes.to_vec();
    altered[100] ^= 1;
    changed.bytes = altered.into();
    assert!(public.verify(MESSAGE, &changed).is_err());
    let truncated = PublicSigningKey {
        kind: public.kind,
        bytes: public.bytes.slice(..32),
    };
    assert!(truncated.verify(MESSAGE, &signature).is_err());
    assert!(SigningKeyType::try_from(0).is_err());
    assert!(SigningKeyType::try_from(255).is_err());
}

#[test]
fn circl_signature_and_seed_derivation_interoperate() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join(".crypto_seed"), [7u8; 32]).unwrap();
    let context = CryptoContext::open(directory.path()).unwrap();
    let public = PublicSigningKey {
        kind: SigningKeyType::MlDsa65,
        bytes: Bytes::from_static(include_bytes!("../testdata/mldsa65-circl-public.bin")),
    };
    let signature = TypedSignature {
        kind: SigningKeyType::MlDsa65,
        bytes: Bytes::from_static(include_bytes!("../testdata/mldsa65-circl-signature.bin")),
    };
    assert_eq!(context.public_signing_key(), public);
    context.verify_typed(MESSAGE, &signature).unwrap();
    let generated = context.sign_typed(MESSAGE).unwrap();
    public.verify(MESSAGE, &generated).unwrap();
}
