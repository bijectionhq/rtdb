//! Google Cloud Storage byte provider leaf (Pass L §3.1, §3.5).
//!
//! The shared object driver uses the configured endpoint and host-supplied [`credential_port::GcsCredentialPort`].
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod open;
pub mod credential_port;

use std::sync::Arc;

use rtdb_blob::{IoRegion, OpenedProvider, RetirementHandle, StorageRoot, error::Result};
use rtdb_outbound::{HttpClient, Infrastructure};
use serde::{Deserialize, Serialize};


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

    /// The exact object-service endpoint to grant at process assembly.
    pub fn endpoint(&self) -> Result<url::Url> {
        open::resolve_endpoint(self.endpoint.as_deref())
    }

    /// Single probing open returning the probed [`rtdb_blob::ProviderProfile`] and disjoint-prefix handles.
    pub async fn open(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::GcsCredentialPort>,
        io: Arc<IoRegion>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        open::probe(self, http, credentials, io, entropy).await?.open(storage_root)
    }

    /// Opens the retirement handle moved only to pass D's collector.
    pub async fn open_retirement(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::GcsCredentialPort>,
        io: Arc<IoRegion>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        open::probe(self, http, credentials, io, entropy).await?.retirement(storage_root)
    }
}
