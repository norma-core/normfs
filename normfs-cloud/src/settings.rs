use std::fmt;
use zeroize::Zeroize;

use crate::CloudClient;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudSettings {
    S3(S3Settings),
    Bearer(BearerSettings),
}

#[derive(Clone, PartialEq, Eq)]
pub struct S3Settings {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub prefix: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct BearerSettings {
    pub endpoint: String,
    pub token: String,
    pub prefix: String,
}

impl fmt::Debug for S3Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Settings")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for BearerSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerSettings")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}
impl Drop for S3Settings {
    fn drop(&mut self) {
        self.access_key.zeroize();
        self.secret_key.zeroize();
    }
}
impl Drop for BearerSettings {
    fn drop(&mut self) {
        self.token.zeroize();
    }
}
impl CloudSettings {
    pub fn prefix(&self) -> &str {
        match self {
            Self::S3(s) => &s.prefix,
            Self::Bearer(s) => &s.prefix,
        }
    }

    pub fn client(&self) -> Result<CloudClient, Box<dyn std::error::Error>> {
        match self {
            Self::S3(s) => CloudClient::new(
                s.endpoint.parse()?,
                s.bucket.clone(),
                s.region.clone(),
                s.access_key.clone(),
                s.secret_key.clone(),
            ),
            Self::Bearer(s) => CloudClient::new_bearer(s.endpoint.parse()?, &s.token),
        }
    }
}

impl From<S3Settings> for CloudSettings {
    fn from(settings: S3Settings) -> Self {
        Self::S3(settings)
    }
}
impl From<BearerSettings> for CloudSettings {
    fn from(settings: BearerSettings) -> Self {
        Self::Bearer(settings)
    }
}
