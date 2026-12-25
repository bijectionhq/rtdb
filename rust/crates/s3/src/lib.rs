//! Amazon S3 byte provider leaf, KMS/S3 key-bucket adapters (Pass L §3.1, §3.5) and the DynamoDB recovery
//! witness registers.
//!
//! Single native `aws-sdk-s3` client stack over the host-supplied [`credential_port::S3CredentialPort`].
//! Reads no environment, assumes no `"us-east-1"` region, and probes capabilities once at open.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod acts;
pub mod blob_store;
pub mod credential_port;
pub mod errors;
pub mod key_bucket;
pub mod witness_registers;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod blob_store_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod version_step;

pub use version_step::valid_object_version;

use std::sync::Arc;

use rtdb_blob::{IoRegion, ObjectKey, OpenedProvider, RetirementHandle, StorageRoot, error::Result};
use rtdb_outbound::AwsHttpClient;
use serde::{Deserialize, Serialize};

pub use blob_store::S3BlobStore;

/// Leaf-owned configuration schema for Amazon S3 (Pass L §3.1, I12-34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub region: Option<String>,
    pub prefix: Option<String>,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub path_style_access_enabled: bool,
}

impl S3Config {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: None,
            prefix: None,
            endpoint: None,
            path_style_access_enabled: false,
        }
    }

    pub fn object_prefix(&self, storage_root: &StorageRoot) -> Result<Option<ObjectKey>> {
        let base = match self.prefix.as_deref().filter(|prefix| !prefix.is_empty()) {
            Some(prefix) => Some(ObjectKey::new(prefix)?),
            None => None,
        };
        match (base, storage_root.prefix()) {
            (Some(base), Some(root)) => base.join(root).map(Some),
            (Some(base), None) => Ok(Some(base)),
            (None, Some(root)) => Ok(Some(root.clone())),
            (None, None) => Ok(None),
        }
    }

    /// Single probing open returning the probed [`rtdb_blob::ProviderProfile`] and disjoint-prefix handles
    /// (`UnitSpace`, `ImmutableSpace`, `RegisterSpace`) under `storage_root` (Pass L §3.1).
    pub async fn open(
        &self,
        http: AwsHttpClient,
        credentials: Arc<dyn credential_port::S3CredentialPort>,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        blob_store::open_provider(self, http, credentials, io, storage_root).await
    }

    /// Opens the retirement handle moved only to pass D's collector, using the retirement authority's
    /// credentials (Pass L §3.1, invariant 9).
    pub async fn open_retirement(
        &self,
        http: AwsHttpClient,
        credentials: Arc<dyn credential_port::S3CredentialPort>,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        blob_store::open_retirement(self, http, credentials, io, storage_root).await
    }
}
