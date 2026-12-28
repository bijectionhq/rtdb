use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_object_store::{Cloud, ObjectStore, VersionedObjects, gcs::{BucketMetadata, Gcs}};
use rtdb_blob::{
    Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, StorageRoot, WHOLE_OBJECT_BYTES,
    provider::{Driver, Provider, Storage, versions::VersionDriver},
};
use rtdb_outbound::{HttpClient, Infrastructure};
use rtdb_storage_encoding::position::ObjectNamespace;
use url::Url;
use zeroize::Zeroizing;

use crate::{GcsConfig, credential_port::{GcsCredential, GcsCredentialPort}};

const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
const TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) fn resolve_endpoint(configured: Option<&str>) -> Result<Url> {
    let raw = configured.unwrap_or(DEFAULT_GCS_ENDPOINT);
    let url = Url::parse(raw)
        .map_err(|_| Error::probe_refused("gcs", format!("invalid GCS endpoint URL: {raw}")))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::probe_refused(
            "gcs",
            "GCS endpoint must be an HTTPS URL without credentials, query, or fragment",
        ));
    }
    Ok(url)
}

struct Google {
    client: bijection_outbound::HttpClient,
    credentials: Arc<dyn GcsCredentialPort>,
    endpoint: Url,
    bucket: String,
}

impl Google {
    async fn credential(&self) -> Result<GcsCredential> {
        self.credentials.credential().await.map_err(|e| Error::Unsent(e.to_string()))
    }

    fn cloud(&self, credential: &GcsCredential, limit: usize) -> Result<Cloud<Gcs>> {
        let token = Zeroizing::new(credential.bearer_token.clone());
        let mut driver = Gcs::new(self.endpoint.clone(), self.bucket.clone(), token)
            .map_err(|e| Error::Unsent(format!("{e:?}")))?;
        if let Some(project) = &credential.user_project {
            driver = driver.with_user_project(project.as_str()).map_err(|e| Error::Unsent(format!("{e:?}")))?;
        }
        Ok(Cloud::new(driver, self.client.clone(), TIMEOUT, limit))
    }
}

#[async_trait]
impl Driver for Google {
    async fn objects(&self) -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(self.cloud(&self.credential().await?, WHOLE_OBJECT_BYTES)?))
    }
}

#[async_trait]
impl VersionDriver for Google {
    async fn versions(&self) -> Result<Arc<dyn VersionedObjects>> {
        Ok(Arc::new(self.cloud(&self.credential().await?, WHOLE_OBJECT_BYTES)?))
    }
}

fn location(meta: &BucketMetadata) -> Result<&str> {
    if meta.object_retention.is_some() || meta.retention_policy.is_some()
        || meta.default_event_based_hold == Some(true)
        || meta.soft_delete_policy.as_ref().is_some_and(|policy| policy.retention_duration_seconds != "0")
    {
        return Err(refused("Bucket retains deleted objects or requires retention operations"));
    }
    meta.location.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| refused("Missing bucket location"))
}

fn refused(e: impl std::fmt::Display) -> Error { Error::probe_refused("gcs", e.to_string()) }

pub(super) async fn probe(
    config: &GcsConfig, http: HttpClient<Infrastructure>, credentials: Arc<dyn GcsCredentialPort>, io: Arc<IoRegion>,
    entropy: Arc<dyn bijection_effects::Entropy>,
) -> Result<Arc<Provider>> {
    if config.project_id.is_empty() || config.bucket.is_empty() { return Err(refused("Empty project or bucket")); }
    let endpoint = config.endpoint()?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let client = http.for_origin(endpoint.as_str()).map_err(refused)?;
    let driver = Arc::new(Google { client, credentials, endpoint: endpoint.clone(), bucket: config.bucket.clone() });
    let google = driver.clone();
    let meta = io.run_async(&ReadContext::foreground(), async move {
        let credential = google.credential().await?;
        let cloud = google.cloud(&credential, 1 << 20)?;
        let meta = cloud.bucket_metadata().await.map_err(|e| refused(format!("{e:?}")))?;
        if meta.billing.as_ref().is_some_and(|billing| billing.requester_pays) && credential.user_project.is_none() {
            return Err(refused("Requester-pays bucket requires a billing project"));
        }
        Ok(meta)
    }).await?;
    let location = location(&meta)?;
    let namespace = NamespaceId::from_probe(format!("gcs:{endpoint}:{}:{location}:{}", config.project_id, config.bucket));
    let storage = if meta.versioning.as_ref().is_some_and(|v| v.enabled) {
        Storage::Versioned {
            driver,
            namespace: ObjectNamespace { bucket: config.bucket.clone(), endpoint: Some(endpoint.to_string()), region: Some(location.into()) },
        }
    } else {
        Storage::Generations(driver)
    };
    Ok(Provider::remote(storage, prefix, io, entropy, namespace, "gcs", "gcs:no-object-retention".into(), StageExpiry {
        observed: "gcs:resumable:7d".into(), max_age: Duration::from_secs(7 * 86400),
    }))
}
