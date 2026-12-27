//! Azure Blob Storage byte provider leaf (Pass L §3.1, §3.5).
//!
//! Single native HTTP client over the host-supplied [`credential_port::AzureCredentialPort`].
//! Reads no environment, runs no subprocess, contacts no IMDS, and never creates containers at open.
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod blob_store;
mod connection;
pub mod credential_port;

use std::sync::Arc;

use rtdb_blob::{IoRegion, ObjectKey, OpenedProvider, RetirementHandle, StorageRoot, error::Result};
use rtdb_outbound::{HttpClient, Infrastructure};
use serde::{Deserialize, Serialize};

pub use blob_store::{AzureBlobStore, AzurePorts};

/// Leaf-owned configuration schema for Azure Blob Storage (Pass L §3.1, I12-34).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AzureConfig {
    pub storage_account: String,
    pub container: String,
    pub prefix: Option<String>,
    pub storage_account_endpoint: Option<String>,
}

impl std::fmt::Debug for AzureConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AzureConfig")
            .field("storage_account", &self.storage_account)
            .field("container", &self.container)
            .field("prefix", &self.prefix)
            .field("storage_account_endpoint", &self.storage_account_endpoint.as_ref().map(|_| "[redacted]"))
            .finish_non_exhaustive()
    }
}

impl AzureConfig {
    pub fn new(storage_account: impl Into<String>, container: impl Into<String>) -> Self {
        Self {
            storage_account: storage_account.into(),
            container: container.into(),
            prefix: None,
            storage_account_endpoint: None,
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

    /// The exact object-service endpoint to grant at process assembly.
    pub fn endpoint(&self) -> Result<url::Url> {
        connection::resolve_endpoint(self).map(|resolved| resolved.endpoint)
    }

    /// Single probing open returning the probed [`rtdb_blob::ProviderProfile`] and disjoint-prefix handles.
    /// Container creation is a host provisioning command and never runs at open (Pass L §3.1, I01-38).
    pub async fn open(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::AzureCredentialPort>,
        io: Arc<IoRegion>,
        ports: AzurePorts,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        blob_store::open_provider(self, http, credentials, io, ports, storage_root).await
    }

    /// Opens the retirement handle moved only to pass D's collector.
    pub async fn open_retirement(
        &self,
        http: HttpClient<Infrastructure>,
        credentials: Arc<dyn credential_port::AzureCredentialPort>,
        io: Arc<IoRegion>,
        ports: AzurePorts,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        blob_store::open_retirement(self, http, credentials, io, ports, storage_root).await
    }
}
