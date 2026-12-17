//! Queue protocol and the records of the system and connection queues.
//!
//! A decoded message is the `Bytes` it arrived in and the spans the C in `c/`
//! found in them, so a field is read where it lies. An encoder takes its
//! fields borrowed and hands them to the same C, built on gremlin.c's
//! generated code. Nothing is copied into a struct on the way.

use std::os::raw::c_int;

/// A status the C returned for a buffer that is not one message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    Truncated,
    Overflow,
    BadWireType,
    BadFieldNum,
    NoSpace,
    /// A message field given twice. protobuf would merge the two; the readers
    /// keep only the last, so it is refused.
    Repeated,
    InvalidUtf8,
    SpanOutOfBounds {
        off: usize,
        len: usize,
    },
    UnknownStatus(c_int),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::Truncated => write!(f, "Truncated message"),
            DecodeError::Overflow => write!(f, "Varint exceeds u64"),
            DecodeError::BadWireType => write!(f, "Invalid wire type"),
            DecodeError::BadFieldNum => write!(f, "Invalid field number"),
            DecodeError::NoSpace => write!(f, "Message outgrew its decode buffers"),
            DecodeError::Repeated => write!(f, "Message field given twice"),
            DecodeError::InvalidUtf8 => write!(f, "String field is not valid UTF-8"),
            DecodeError::SpanOutOfBounds { off, len } => {
                write!(f, "Field out of bounds: {}+{}", off, len)
            }
            DecodeError::UnknownStatus(status) => write!(f, "Unknown decode status: {}", status),
        }
    }
}

impl std::error::Error for DecodeError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeError {
    TooLarge(usize),
    BadLength,
    UnknownStatus(c_int),
}

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EncodeError::TooLarge(size) => {
                write!(f, "Message of {} bytes exceeds the limit", size)
            }
            EncodeError::BadLength => write!(f, "Encode buffer has the wrong length"),
            EncodeError::UnknownStatus(status) => write!(f, "Unknown encode status: {}", status),
        }
    }
}

impl std::error::Error for EncodeError {}

/// An enum field holding a value its schema does not name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownEnumValue(pub i32);

impl std::fmt::Display for UnknownEnumValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Unknown enum value: {}", self.0)
    }
}

impl std::error::Error for UnknownEnumValue {}

macro_rules! wire_enum {
    ($name:ident { $first:ident $(, $rest:ident)* $(,)? }) => {
        impl Default for $name {
            fn default() -> Self {
                $name::$first
            }
        }

        impl From<$name> for i32 {
            fn from(value: $name) -> i32 {
                value as i32
            }
        }

        impl TryFrom<i32> for $name {
            type Error = $crate::proto::UnknownEnumValue;

            fn try_from(value: i32) -> ::core::result::Result<Self, Self::Error> {
                match value {
                    v if v == $name::$first as i32 => Ok($name::$first),
                    $(v if v == $name::$rest as i32 => Ok($name::$rest),)*
                    other => Err($crate::proto::UnknownEnumValue(other)),
                }
            }
        }
    };
}

/// Private pairing information must be requested separately from ordinary setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum MeshShare {
    None = 0,
    Invite = 1,
}
wire_enum!(MeshShare { None, Invite });

/// Whether the server is listening on the reported Mesh identity at setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum MeshStatus {
    Unspecified = 0,
    Disabled = 1,
    Enabled = 2,
}
wire_enum!(MeshStatus {
    Unspecified,
    Disabled,
    Enabled
});

pub mod connections;
pub(crate) mod event;
#[cfg(test)]
mod event_test;
pub(crate) mod ffi;
#[cfg(test)]
pub(crate) mod golden_test;
#[cfg(test)]
pub(crate) mod model_test;
mod request_encode;
#[cfg(test)]
mod request_encode_test;
mod response_decode;
#[cfg(test)]
mod response_decode_test;
pub mod system;

pub use crate::server::request::{
    ClientRequest, Offset, PingRequest, ReadRequest, SetupRequest, WriteRequest,
};
pub use crate::server::response::Response;
pub use request_encode::Request;
pub use response_decode::{
    PingResponse, ReadResponse, ServerResponse, SetupResponse, WriteResponse,
};

/// Station's time: monotonic (CLOCK_BOOTTIME on Linux, CLOCK_MONOTONIC_RAW on
/// macOS), wall clock, and the unix second the process started.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Stamp {
    pub monotonic_stamp_ns: u64,
    pub local_stamp_ns: u64,
    pub app_start_id: u64,
}

impl ClientRequest {
    /// Strict where protobuf is lenient: see [`DecodeError::Repeated`].
    pub fn decode(buf: bytes::Bytes) -> Result<Self, DecodeError> {
        crate::server::request::decode_request(buf)
    }
}

/// Nested message and enum types in `WriteResponse`.
pub mod write_response {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
    #[repr(i32)]
    pub enum Result {
        WrDone = 0,
        WrServerError = 1,
    }
    wire_enum!(Result {
        WrDone,
        WrServerError
    });
}
/// Nested message and enum types in `ReadResponse`.
pub mod read_response {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
    #[repr(i32)]
    pub enum Result {
        RrStart = 0,
        RrEntry = 1,
        RrEnd = 2,
        RrQueueNotFound = 3,
        RrNotFound = 4,
        RrServerError = 5,
    }
    wire_enum!(Result {
        RrStart,
        RrEntry,
        RrEnd,
        RrQueueNotFound,
        RrNotFound,
        RrServerError
    });
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
    #[repr(i32)]
    pub enum DataSource {
        DsNone = 0,
        DsCloud = 1,
        DsDiskStore = 2,
        DsDiskWal = 3,
        DsMemory = 4,
    }
    wire_enum!(DataSource {
        DsNone,
        DsCloud,
        DsDiskStore,
        DsDiskWal,
        DsMemory
    });
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum OffsetType {
    OtAbsolute = 0,
    OtShiftFromTail = 1,
}
wire_enum!(OffsetType {
    OtAbsolute,
    OtShiftFromTail
});
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum Encoding {
    EncNone = 0,
    EncZstd = 1,
}
wire_enum!(Encoding { EncNone, EncZstd });
