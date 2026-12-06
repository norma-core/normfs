use aws_lc_rs::signature::{
    KeyPair, PqdsaKeyPair, UnparsedPublicKey, ML_DSA_65, ML_DSA_65_SIGNING,
};
use bytes::Bytes;
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::CryptoError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub enum SigningKeyType {
    Ed25519 = 1,
    MlDsa65 = 2,
}

impl TryFrom<u64> for SigningKeyType {
    type Error = CryptoError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Ed25519),
            2 => Ok(Self::MlDsa65),
            other => Err(CryptoError::UnsupportedKeyType(other)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicSigningKey {
    pub kind: SigningKeyType,
    pub bytes: Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TypedSignature {
    pub kind: SigningKeyType,
    pub bytes: Bytes,
}

impl PublicSigningKey {
    pub fn verify(&self, data: &[u8], signature: &TypedSignature) -> Result<(), CryptoError> {
        // Legacy store verification has its own explicit path. This API never
        // downgrades a new operation to a classical-only signature.
        if self.kind != SigningKeyType::MlDsa65 || signature.kind != self.kind {
            return Err(CryptoError::Verification);
        }
        if self.bytes.len() != ML_DSA_65_SIGNING.public_key_len()
            || signature.bytes.len() != ML_DSA_65_SIGNING.signature_len()
        {
            return Err(CryptoError::Verification);
        }
        UnparsedPublicKey::new(&ML_DSA_65, self.bytes.as_ref())
            .verify(data, signature.bytes.as_ref())
            .map_err(|_| CryptoError::Verification)
    }
}

pub(crate) fn derive_key(root: &[u8; 32]) -> Result<PqdsaKeyPair, CryptoError> {
    let mut seed = Zeroizing::new([0u8; 32]);
    Hkdf::<Sha256>::new(None, root)
        .expand(b"normfs.signing.mldsa65.v1", seed.as_mut())
        .map_err(|_| CryptoError::KeyDerivation)?;
    PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, seed.as_ref())
        .map_err(|_| CryptoError::KeyDerivation)
}

pub(crate) fn public_key(key: &PqdsaKeyPair) -> PublicSigningKey {
    PublicSigningKey {
        kind: SigningKeyType::MlDsa65,
        bytes: Bytes::copy_from_slice(key.public_key().as_ref()),
    }
}

pub(crate) fn sign(key: &PqdsaKeyPair, data: &[u8]) -> Result<TypedSignature, CryptoError> {
    let mut bytes = vec![0; ML_DSA_65_SIGNING.signature_len()];
    let written = key
        .sign(data, &mut bytes)
        .map_err(|_| CryptoError::Signing)?;
    if written != bytes.len() {
        return Err(CryptoError::Signing);
    }
    Ok(TypedSignature {
        kind: SigningKeyType::MlDsa65,
        bytes: bytes.into(),
    })
}
