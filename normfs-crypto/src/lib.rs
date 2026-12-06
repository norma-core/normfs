mod crypto;
mod seed;

pub use crypto::{CryptoContext, CryptoError};

pub struct FileKey;

#[cfg(test)]
mod identity_test;
