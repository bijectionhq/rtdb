mod connection;
mod copy;
mod credential;
pub mod credential_port;
mod fork_upload;
mod retirement;

use std::sync::Arc;
use object_store::{StaticCredentialProvider, azure::{AzureCredentialProvider, MicrosoftAzureBuilder}};
use rtdb_unit_store::layout::StorageRoot;
use rtdb_unit_store::{IoRegion, ObjectStore};
use rtdb_unit_store::remote::RemoteStore;
use rtdb_blob::key::ObjectKey;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AzureCredentials { pub connection_string: Option<String>, pub storage_account_key: Option<String> }

impl std::fmt::Debug for AzureCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("AzureCredentials([redacted])") }
}

pub trait AzureCredentialResolver: Send + Sync { fn resolve_azure(&self, alias: &str) -> Result<AzureCredentials>; }

impl AzureCredentialResolver for std::collections::BTreeMap<String, AzureCredentials> {
    fn resolve_azure(&self, alias: &str) -> Result<AzureCredentials> {
        self.get(alias).cloned().ok_or_else(|| Anomaly::incorrect("xtdb.azure/missing-remote", format!("No Azure remote configured with alias '{alias}'")))
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AzureConfig {
    pub storage_account: String,
    pub container: String,
    pub prefix: Option<String>,
    pub storage_account_key: Option<String>,
    pub user_managed_identity_client_id: Option<String>,
    pub storage_account_endpoint: Option<String>,
    pub remote: Option<String>,
}

impl std::fmt::Debug for AzureConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("AzureConfig").field("storage_account", &self.storage_account).field("container", &self.container)
            .field("prefix", &self.prefix).field("remote", &self.remote).field("storage_account_key", &self.storage_account_key.as_ref().map(|_| "[redacted]")).finish_non_exhaustive()
    }
}

impl AzureConfig {
    pub fn new(storage_account: impl Into<String>, container: impl Into<String>) -> Self {
        Self { storage_account: storage_account.into(), container: container.into(), prefix: None, storage_account_key: None,
            user_managed_identity_client_id: None, storage_account_endpoint: None, remote: None }
    }

    pub fn resolve_credentials(&self, remotes: &dyn AzureCredentialResolver) -> Result<AzureCredentials> {
        match (&self.remote, &self.storage_account_key) {
            (Some(_), Some(_)) => Err(Anomaly::incorrect("xtdb.azure/conflicting-config", "Azure has both remote and inline account key")),
            (Some(alias), None) => remotes.resolve_azure(alias),
            (None, key) => Ok(AzureCredentials { connection_string: None, storage_account_key: key.clone() }),
        }
    }

    pub fn object_prefix(&self, storage_root: &ObjectKey) -> Result<ObjectKey> {
        if let Some(prefix) = self.prefix.as_deref().filter(|prefix| !prefix.is_empty()) { ObjectKey::new(prefix.to_owned()).map_err(Anomaly::from)?; }
        ObjectKey::new(StorageRoot::under_prefix(self.prefix.as_deref(), storage_root.as_str())).map_err(Anomaly::from)
    }

    /// Opens an existing Azure Blob container under `storage_root` using host-supplied credentials.
    /// Container creation is a host provisioning command, never performed during open (Pass L §3.1, I01-38).
    /// Reads no environment, runs no subprocess, and contacts no IMDS.
    pub async fn open(
        &self,
        storage_root: &ObjectKey,
        remotes: &dyn AzureCredentialResolver,
        credentials_port: Option<Arc<dyn credential_port::AzureCredentialPort>>,
        io: Arc<IoRegion>,
    ) -> Result<Arc<dyn ObjectStore>> {
        if self.storage_account.is_empty() || self.container.is_empty() { return Err(invalid("Azure requires an account and container")); }
        let prefix = self.object_prefix(storage_root)?;
        let credentials = self.resolve_credentials(remotes)?;
        let connection = connection::resolve(self, credentials)?;
        let credentials: AzureCredentialProvider = match (connection.credential, credentials_port) {
            (Some(credential), _) => Arc::new(StaticCredentialProvider::new(credential)),
            (None, Some(port)) => Arc::new(credential::PortBridge::new(port)),
            (None, None) => return Err(invalid("Azure open requires either static credentials or a host-supplied AzureCredentialPort")),
        };
        let connector = copy::CopyConnector::new(connection.account.clone(), Arc::clone(&credentials));
        let builder = MicrosoftAzureBuilder::new().with_account(&connection.account).with_container_name(&self.container)
            .with_use_emulator(false).with_skip_signature(false).with_endpoint(connection.endpoint.to_string()).with_allow_http(connection.endpoint.scheme() == "http")
            .with_credentials(credentials);
        let client = builder.clone().with_http_connector(connector.clone()).build().map_err(invalid)?;
        let mut container = connection.endpoint;
        container
            .path_segments_mut()
            .map_err(|_| invalid("Azure endpoint cannot contain a relative path"))?
            .pop_if_empty()
            .push(&self.container);
        let blob = Arc::new(retirement::BlobStorage::new(
            connection.account,
            container,
            Arc::clone(client.credentials()),
        )
        .map_err(invalid)?);
        let store = RemoteStore::new_in(Arc::new(client), Some(prefix), io)
            .with_exact_allocation_deletion(blob.clone())
            .with_fork_uploads(blob);
        Ok(Arc::new(store))
    }
}

fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("xtdb.azure/invalid-config", error.to_string()) }
