mod client;
pub mod errors;
mod paths;
pub mod store;

pub use client::CloudClient;
pub type S3Client = CloudClient;
pub use paths::is_id_component;
pub use store::{CloudStore, S3Store};

mod settings;
pub use settings::{BearerSettings, CloudSettings, S3Settings};

#[cfg(test)]
mod client_test;
#[cfg(test)]
mod store_test;

#[cfg(test)]
mod bearer_test;
