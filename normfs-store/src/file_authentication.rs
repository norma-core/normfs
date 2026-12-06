use bytes::Bytes;
use normfs_crypto::{CryptoContext, CryptoError, SigningKeyType};
use normfs_types::QueueId;
use uintn::UintN;

use crate::file_authentication_v1::{FileAuthenticationV1, peek_version};
use crate::header::{FileAuthentication, StoreHeaderError};

#[derive(Debug)]
pub enum AnyFileAuthentication {
    V0(FileAuthentication),
    V1(FileAuthenticationV1),
}

impl AnyFileAuthentication {
    pub fn from_bytes(data: &[u8]) -> Result<(Self, usize), StoreHeaderError> {
        match peek_version(data)? {
            0 => FileAuthentication::from_bytes(data).map(|(auth, size)| (Self::V0(auth), size)),
            1 => FileAuthenticationV1::from_bytes(data).map(|(auth, size)| (Self::V1(auth), size)),
            version => Err(StoreHeaderError::UnsupportedVersion(version)),
        }
    }

    pub fn verify_header(
        &self,
        crypto: &CryptoContext,
        queue: &QueueId,
        file_id: &UintN,
        header: &[u8],
    ) -> Result<(), CryptoError> {
        match self {
            Self::V0(auth) => crypto.verify(header, &auth.header_signature),
            Self::V1(auth) => auth.verify_header(crypto, queue, file_id, header),
        }
    }

    pub fn verify_content(
        &self,
        crypto: &CryptoContext,
        queue: &QueueId,
        file_id: &UintN,
        header: &[u8],
        body: &[u8],
    ) -> Result<(), CryptoError> {
        match self {
            Self::V0(auth) => crypto.verify(body, &auth.content_signature),
            Self::V1(auth) => auth.verify_content(crypto, queue, file_id, header, body),
        }
    }

    pub fn content_signature(&self) -> Bytes {
        match self {
            Self::V0(auth) => Bytes::copy_from_slice(&auth.content_signature),
            Self::V1(auth) => auth.content_signature(),
        }
    }

    pub fn signature_type(&self) -> SigningKeyType {
        match self {
            Self::V0(_) => SigningKeyType::Ed25519,
            Self::V1(_) => SigningKeyType::MlDsa65,
        }
    }

    pub fn version(&self) -> u64 {
        match self {
            Self::V0(_) => 0,
            Self::V1(_) => 1,
        }
    }
}
