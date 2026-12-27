use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_object_store::{Cloud, ObjectStore, gcs::Gcs};
use bytes::Bytes;
use http::Request;
use rtdb_blob::{Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, StorageRoot, WHOLE_OBJECT_BYTES, provider::{Driver, Provider}};
use rtdb_outbound::{HttpClient, Infrastructure};
use serde::Deserialize;
use url::Url;
use zeroize::Zeroizing;

use crate::{GcsConfig, credential_port::GcsCredentialPort};

const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
const TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) fn resolve_endpoint(configured: Option<&str>) -> Result<Url> {
    let raw = configured.unwrap_or(DEFAULT_GCS_ENDPOINT);
    let url = Url::parse(raw)
        .map_err(|_| Error::probe_refused("gcs", format!("invalid GCS endpoint URL: {raw}")))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::probe_refused(
            "gcs",
            "GCS endpoint must be an HTTP(S) URL without credentials, query, or fragment",
        ));
    }
    Ok(url)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsBucketMeta {
    #[serde(default)]
    location: Option<String>,
    #[serde(default)]
    versioning: Option<GcsBucketVersioning>,
    #[serde(default)]
    object_retention: Option<GcsBucketRetention>,
}

#[derive(Deserialize)]
struct GcsBucketVersioning {
    #[serde(default)]
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsBucketRetention {
    #[serde(default)]
    mode: Option<String>,
}

struct Google {
    client: bijection_outbound::HttpClient,
    credentials: Arc<dyn GcsCredentialPort>,
    endpoint: Url,
    bucket: String,
}

impl Google {
    async fn token(&self) -> Result<Zeroizing<String>> {
        let credential = self.credentials.credential().await.map_err(|e| Error::Unsent(e.to_string()))?;
        if credential.user_project.is_some() {
            return Err(Error::probe_refused("gcs", "Requester-pays billing requires a user project on every request"));
        }
        Ok(Zeroizing::new(credential.bearer_token.clone()))
    }
}

#[async_trait]
impl Driver for Google {
    async fn objects(&self) -> Result<Arc<dyn ObjectStore>> {
        let driver = Gcs::new(self.endpoint.clone(), self.bucket.clone(), self.token().await?)
            .map_err(|e| Error::Unsent(format!("{e:?}")))?;
        Ok(Arc::new(Cloud::new(driver, self.client.clone(), TIMEOUT, WHOLE_OBJECT_BYTES)))
    }
}

fn refused(e: impl std::fmt::Display) -> Error { Error::probe_refused("gcs", e.to_string()) }

pub(super) async fn probe(
    config: &GcsConfig, http: HttpClient<Infrastructure>, credentials: Arc<dyn GcsCredentialPort>, io: Arc<IoRegion>,
) -> Result<Arc<Provider>> {
    if config.project_id.is_empty() || config.bucket.is_empty() { return Err(refused("Empty project or bucket")); }
    let endpoint = config.endpoint()?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let client = http.for_origin(endpoint.as_str()).map_err(refused)?;
    let driver = Arc::new(Google { client, credentials, endpoint: endpoint.clone(), bucket: config.bucket.clone() });
    let google = driver.clone();
    let meta = io.run_async(&ReadContext::foreground(), async move {
        let mut url = google.endpoint.clone();
        url.path_segments_mut().map_err(|_| refused("Invalid endpoint"))?
            .pop_if_empty().extend(["storage", "v1", "b", &google.bucket]);
        let mut request = Request::get(url.as_str()).body(Bytes::new()).map_err(refused)?;
        bijection_outbound::signing::bearer(&mut request, google.token().await?.as_str()).map_err(refused)?;
        let response = google.client.send(request, TIMEOUT, 1 << 20).await.map_err(refused)?;
        if !response.status().is_success() { return Err(refused(response.status())); }
        serde_json::from_slice::<GcsBucketMeta>(response.body()).map_err(refused)
    }).await?;
    if meta.versioning.is_some_and(|v| v.enabled) || meta.object_retention.is_some_and(|r| r.mode.is_some()) {
        return Err(refused("Bucket requires physical version or retention operations"));
    }
    let location = meta.location.filter(|s| !s.is_empty()).ok_or_else(|| refused("Missing bucket location"))?;
    let namespace = NamespaceId::from_probe(format!("gcs:{endpoint}:{}:{location}:{}", config.project_id, config.bucket));
    Provider::remote(driver, prefix, io, namespace, "gcs", "gcs:no-object-retention".into(), StageExpiry {
        observed: "gcs:resumable:7d".into(), max_age: Duration::from_secs(7 * 86400),
    })
}
