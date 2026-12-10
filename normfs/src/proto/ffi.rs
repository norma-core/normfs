//! What the codec wrappers share: the generated structs both directions use,
//! and the spans a decoder leaves in the buffer. A decoded message is that
//! buffer and its spans, so reading a field copies nothing.

use std::os::raw::c_int;
use std::ptr;

use bytes::Bytes;

use super::DecodeError;

const NORMFS_WIRE_OK: c_int = 0;
const NORMFS_WIRE_ERR_TRUNCATED: c_int = 1;
const NORMFS_WIRE_ERR_OVERFLOW: c_int = 2;
const NORMFS_WIRE_ERR_BAD_WIRE_TYPE: c_int = 3;
const NORMFS_WIRE_ERR_BAD_FIELD_NUM: c_int = 4;
pub(crate) const NORMFS_WIRE_ERR_NO_SPACE: c_int = 5;
const NORMFS_WIRE_ERR_REPEATED: c_int = 6;

pub(crate) fn wire_status(status: c_int) -> Result<(), DecodeError> {
    match status {
        NORMFS_WIRE_OK => Ok(()),
        NORMFS_WIRE_ERR_TRUNCATED => Err(DecodeError::Truncated),
        NORMFS_WIRE_ERR_OVERFLOW => Err(DecodeError::Overflow),
        NORMFS_WIRE_ERR_BAD_WIRE_TYPE => Err(DecodeError::BadWireType),
        NORMFS_WIRE_ERR_BAD_FIELD_NUM => Err(DecodeError::BadFieldNum),
        NORMFS_WIRE_ERR_NO_SPACE => Err(DecodeError::NoSpace),
        NORMFS_WIRE_ERR_REPEATED => Err(DecodeError::Repeated),
        other => Err(DecodeError::UnknownStatus(other)),
    }
}

// struct gremlin_bytes in c/gremlin/gremlin.h.
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct CBytes {
    data: *const u8,
    len: usize,
}

impl CBytes {
    pub(crate) fn of(b: &[u8]) -> Self {
        CBytes {
            data: b.as_ptr(),
            len: b.len(),
        }
    }
}

// normfs_Id in c/gremlin/normfs.pb.h.
#[repr(C)]
pub(crate) struct CId {
    raw: CBytes,
    size: usize,
}

const _: () = assert!(std::mem::size_of::<CBytes>() == 16);
const _: () = assert!(std::mem::size_of::<CId>() == 24);

pub(crate) fn c_id(raw: &[u8]) -> CId {
    CId {
        raw: CBytes::of(raw),
        size: 0,
    }
}

/// From a mutable borrow, so the C may write the `_size` cache behind the pointer.
pub(crate) fn c_opt<T>(v: &mut Option<T>) -> *const T {
    v.as_mut()
        .map_or(ptr::null(), |v| ptr::from_mut(v).cast_const())
}

// struct normfs_wire_span in c/include/normfs/wire.h.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CSpan {
    pub(crate) off: usize,
    pub(crate) len: usize,
}

const _: () = assert!(std::mem::size_of::<CSpan>() == 16);

impl CSpan {
    /// The span as the decoder left it, once it is known to lie in `buf`.
    pub(crate) fn checked(self, buf: &[u8]) -> Result<CSpan, DecodeError> {
        self.off
            .checked_add(self.len)
            .and_then(|end| buf.get(self.off..end))
            .map(|_| self)
            .ok_or(DecodeError::SpanOutOfBounds {
                off: self.off,
                len: self.len,
            })
    }

    pub(crate) fn checked_utf8(self, buf: &[u8]) -> Result<CSpan, DecodeError> {
        let span = self.checked(buf)?;
        std::str::from_utf8(&buf[span.off..span.off + span.len])
            .map(|_| span)
            .map_err(|_| DecodeError::InvalidUtf8)
    }

    /// Shares `buf`; the span was checked against it at decode.
    pub(crate) fn bytes(self, buf: &Bytes) -> Bytes {
        buf.slice(self.off..self.off + self.len)
    }

    pub(crate) fn slice(self, buf: &[u8]) -> &[u8] {
        &buf[self.off..self.off + self.len]
    }

    pub(crate) fn str(self, buf: &[u8]) -> &str {
        std::str::from_utf8(self.slice(buf)).expect("checked at decode")
    }
}
