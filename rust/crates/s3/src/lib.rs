//! RTDB deployment credentials, provider mounts and issuer register reads on S3.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(feature = "provider")]
mod open;
pub mod acts;
pub mod registers;
#[cfg(feature = "provider")]
pub mod aws_credentials;
#[cfg(feature = "provider")]
pub mod credential_port;
pub mod errors;

#[cfg(feature = "provider")]
use std::sync::Arc;

#[cfg(feature = "provider")]
use rtdb_blob::{IoRegion, OpenedProvider, RetirementHandle, StorageRoot, error::Result};
#[cfg(feature = "provider")]
use rtdb_outbound::AwsHttpClient;
use serde::{Deserialize, Serialize};

/// Leaf-owned configuration schema for Amazon S3 (Pass L §3.1, I12-34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub region: Option<String>,
    pub prefix: Option<String>,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub path_style_access_enabled: bool,
    /// Explicitly accept requester billing on data and listing requests.
    #[serde(default)]
    pub requester_pays: bool,
}

impl S3Config {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: None,
            prefix: None,
            endpoint: None,
            path_style_access_enabled: false,
            requester_pays: false,
        }
    }
}

#[cfg(feature = "provider")]
impl S3Config {
    /// Single probing open returning the probed [`rtdb_blob::ProviderProfile`] and disjoint-prefix handles
    /// (`UnitSpace`, `ImmutableSpace`, `RegisterSpace`) under `storage_root` (Pass L §3.1).
    pub async fn open(
        &self,
        http: AwsHttpClient,
        credentials: Arc<dyn credential_port::S3CredentialPort>,
        io: Arc<IoRegion>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        open::probe(self, http, credentials, io, entropy).await?.open(storage_root)
    }

    /// Opens the retirement handle moved only to pass D's collector, using the retirement authority's
    /// credentials (Pass L §3.1, invariant 9).
    pub async fn open_retirement(
        &self,
        http: AwsHttpClient,
        credentials: Arc<dyn credential_port::S3CredentialPort>,
        io: Arc<IoRegion>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        open::probe(self, http, credentials, io, entropy).await?.retirement(storage_root)
    }
}
