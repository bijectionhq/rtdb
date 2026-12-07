mod credential;
pub mod credential_port;
mod fork_upload;
mod retirement;

use std::sync::Arc;
use object_store::gcp::GoogleCloudStorageBuilder;
use rtdb_unit_store::layout::StorageRoot;
use rtdb_unit_store::{IoRegion, ObjectStore};
use rtdb_unit_store::remote::RemoteStore;
use rtdb_blob::key::ObjectKey;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcsConfig {
    pub project_id: String,
    pub bucket: String,
    pub prefix: Option<String>,
    /// Optional explicit GCS API endpoint (Pass L §3.1, I01-33: never hard-coded).
    #[serde(default)]
    pub endpoint: Option<String>,
}

impl GcsConfig {
    pub fn new(project_id: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self { project_id: project_id.into(), bucket: bucket.into(), prefix: None, endpoint: None }
    }

    pub fn object_prefix(&self, storage_root: &ObjectKey) -> Result<ObjectKey> {
        if let Some(prefix) = self.prefix.as_deref().filter(|prefix| !prefix.is_empty()) { ObjectKey::new(prefix.to_owned()).map_err(Anomaly::from)?; }
        ObjectKey::new(StorageRoot::under_prefix(self.prefix.as_deref(), storage_root.as_str())).map_err(Anomaly::from)
    }

    /// `storage_root` is appended to the configured prefix and must already contain the storage version and epoch.
    /// Application Default Credentials refresh during requests and retain their quota-project headers.
    /// The owner closes and joins `io` after store consumers finish and before shutting down the runtime.
    pub async fn open(
        &self,
        storage_root: &ObjectKey,
        io: Arc<IoRegion>,
    ) -> Result<Arc<dyn ObjectStore>> {
        if self.project_id.is_empty() || self.bucket.is_empty() { return Err(Anomaly::incorrect("xtdb.gcp/invalid-config", "GCS requires a project ID and bucket")); }
        let prefix = self.object_prefix(storage_root)?;
        let credentials = google_cloud_auth::credentials::Builder::default().with_scopes(["https://www.googleapis.com/auth/devstorage.full_control"]).build()
            .map_err(|error| Anomaly::incorrect("xtdb.gcp/credentials", error.to_string()))?;
        let bridge = credential::CredentialBridge::new(credentials);
        let builder = GoogleCloudStorageBuilder::new().with_bucket_name(&self.bucket).with_skip_signature(false)
            .with_credentials(Arc::new(bridge.clone()));
        let client = builder.clone().with_http_connector(bridge.clone()).build()
            .map_err(|error| Anomaly::incorrect("xtdb.gcp/invalid-config", error.to_string()))?;
        let retirement = retirement::AllocationRetirement::new(&self.bucket, &bridge)
            .map_err(|error| Anomaly::incorrect("xtdb.gcp/invalid-config", error.to_string()))?;
        let store = RemoteStore::new_in(Arc::new(client), Some(prefix), io)
            .with_exact_allocation_deletion(Arc::new(retirement))
            .with_fork_uploads(Arc::new(fork_upload::ResumableUploads::new(&self.bucket, &bridge)
                .map_err(|error| Anomaly::incorrect("xtdb.gcp/invalid-config", error.to_string()))?));
        Ok(Arc::new(store))
    }
}
