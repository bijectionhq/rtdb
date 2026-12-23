//! Google Cloud Storage byte provider leaf (Pass L §3.1, §3.5).
//!
//! Single native HTTP client over the configured endpoint and host-supplied [`credential_port::GcsCredentialPort`].
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod blob_store;
pub mod credential_port;

use std::sync::Arc;

use rtdb_blob::{IoRegion, ObjectKey, OpenedProvider, RetirementHandle, StorageRoot, error::Result};
use rtdb_outbound::{HttpClient, Infrastructure};
use serde::{Deserialize, Serialize};

pub use blob_store::GcsBlobStore;

/// Leaf-owned configuration schema for Google Cloud Storage (Pass L §3.1, I01-33, I12-34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcsConfig {
    pub project_id: String,
    pub bucket: String,
    pub prefix: Option<String>,
    /// Optional explicit GCS API endpoint (never hard-coded; defaults to `https://storage.googleapis.com` when omitted).
    #[serde(default)]
    pub endpoint: Option<String>,
}

impl GcsConfig {
    pub fn new(project_id: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self { project_id: project_id.into(), bucket: bucket.into(), prefix: None, endpoint: None }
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

    /// The exact object-service endpoint to grant at process assembly.
    pub fn endpoint(&self) -> Result<url::Url> {
        blob_store::resolve_endpoint(self.endpoint.as_deref())
    }

    /// Single probing open returning the probed [`rtdb_blob::ProviderProfile`] and disjoint-prefix handles.
    pub async fn open(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::GcsCredentialPort>,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        blob_store::open_provider(self, http, credentials, io, storage_root).await
    }

    /// Opens the retirement handle moved only to pass D's collector.
    pub async fn open_retirement(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::GcsCredentialPort>,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        blob_store::open_retirement(self, http, credentials, io, storage_root).await
    }
}
