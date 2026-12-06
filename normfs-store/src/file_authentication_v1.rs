use bytes::{BufMut, Bytes, BytesMut};
use normfs_crypto::{CryptoContext, CryptoError, SigningKeyType, TypedSignature};
use normfs_types::QueueId;
use uintn::UintN;

use crate::header::StoreHeaderError;

pub const FILE_AUTH_V1_VERSION: u64 = 1;
pub const FILE_AUTH_V1_SIGNATURE_SIZE: usize = 3309;
pub const FILE_AUTH_V1_SIZE: usize = 16 + 2 * FILE_AUTH_V1_SIGNATURE_SIZE;

#[derive(Debug, Clone)]
pub struct FileAuthenticationV1 {
    header_signature: Bytes,
    content_signature: Bytes,
}

pub fn peek_version(data: &[u8]) -> Result<u64, StoreHeaderError> {
    let word = data.get(..8).ok_or(StoreHeaderError::SliceTooShort)?;
    Ok(u64::from_le_bytes(word.try_into().unwrap()))
}

impl FileAuthenticationV1 {
    pub fn from_bytes(data: &[u8]) -> Result<(Self, usize), StoreHeaderError> {
        let version = peek_version(data)?;
        if version != FILE_AUTH_V1_VERSION {
            return Err(StoreHeaderError::UnsupportedVersion(version));
        }
        if data.len() < FILE_AUTH_V1_SIZE {
            return Err(StoreHeaderError::SliceTooShort);
        }
        let kind = u64::from_le_bytes(data[8..16].try_into().unwrap());
        if kind != SigningKeyType::MlDsa65 as u64 {
            return Err(StoreHeaderError::UnsupportedSignature(kind));
        }
        Ok((
            Self {
                header_signature: Bytes::copy_from_slice(
                    &data[16..16 + FILE_AUTH_V1_SIGNATURE_SIZE],
                ),
                content_signature: Bytes::copy_from_slice(
                    &data[16 + FILE_AUTH_V1_SIGNATURE_SIZE..FILE_AUTH_V1_SIZE],
                ),
            },
            FILE_AUTH_V1_SIZE,
        ))
    }

    pub fn sign(
        crypto: &CryptoContext,
        queue: &QueueId,
        file_id: &UintN,
        header: &[u8],
        body: &[u8],
    ) -> Result<Self, CryptoError> {
        let header_signature = crypto.sign_typed(&signed_message(queue, file_id, header, None))?;
        let content_signature =
            crypto.sign_typed(&signed_message(queue, file_id, header, Some(body)))?;
        if header_signature.kind != SigningKeyType::MlDsa65
            || content_signature.kind != SigningKeyType::MlDsa65
            || header_signature.bytes.len() != FILE_AUTH_V1_SIGNATURE_SIZE
            || content_signature.bytes.len() != FILE_AUTH_V1_SIGNATURE_SIZE
        {
            return Err(CryptoError::Signing);
        }
        Ok(Self {
            header_signature: header_signature.bytes,
            content_signature: content_signature.bytes,
        })
    }

    pub fn write_to_bytes(&self, out: &mut BytesMut) {
        out.put_u64_le(FILE_AUTH_V1_VERSION);
        out.put_u64_le(SigningKeyType::MlDsa65 as u64);
        out.extend_from_slice(&self.header_signature);
        out.extend_from_slice(&self.content_signature);
    }

    pub fn verify_header(
        &self,
        crypto: &CryptoContext,
        queue: &QueueId,
        file_id: &UintN,
        header: &[u8],
    ) -> Result<(), CryptoError> {
        crypto.verify_typed(
            &signed_message(queue, file_id, header, None),
            &TypedSignature {
                kind: SigningKeyType::MlDsa65,
                bytes: self.header_signature.clone(),
            },
        )
    }

    pub fn verify_content(
        &self,
        crypto: &CryptoContext,
        queue: &QueueId,
        file_id: &UintN,
        header: &[u8],
        body: &[u8],
    ) -> Result<(), CryptoError> {
        crypto.verify_typed(
            &signed_message(queue, file_id, header, Some(body)),
            &TypedSignature {
                kind: SigningKeyType::MlDsa65,
                bytes: self.content_signature.clone(),
            },
        )
    }

    pub fn content_signature(&self) -> Bytes {
        self.content_signature.clone()
    }
}

fn signed_message(queue: &QueueId, file_id: &UintN, header: &[u8], body: Option<&[u8]>) -> Vec<u8> {
    let mut out = b"normfs.store.authentication.v1\0".to_vec();
    out.extend_from_slice(&(SigningKeyType::MlDsa65 as u64).to_le_bytes());
    out.push(u8::from(body.is_some()));
    append_field(&mut out, queue.as_str().as_bytes());
    append_field(&mut out, &file_id.value_to_bytes());
    append_field(&mut out, header);
    if let Some(body) = body {
        append_field(&mut out, body);
    }
    out
}

fn append_field(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(value);
}
