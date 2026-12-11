//! Native Google Cloud Storage byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses the shared outbound infrastructure client authenticated exclusively through the host-supplied
//! [`GcsCredentialPort`] against the configured `endpoint` (never hard-coded; I01-33).
//! Reads no environment, runs no process, probes bucket metadata at open, and mints an exact
//! [`NamespaceId`] from the probed facts.

use std::{
    fs::File,
    io::Read,
    num::NonZeroUsize,
    ops::Range,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request};
use rtdb_blob::{
    BlobMeta, BlobRetirement, BlobStore, CreateOutcome, Durability, EraseOutcome, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, UploadToken, VersionEntry, VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    sha256, strong_entity_tag,
};
use rtdb_outbound::{HttpClient, HttpStream, Infrastructure, NonZeroTimeout};
use rtdb_value::{
    position::{PhysicalObjectVersion, S3ObjectNamespace},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{GcsConfig, credential_port::{GcsCredential, GcsCredentialPort}};

// Full object reads return a buffer through the blob port, including when the origin streams its response.
const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(512 << 20).unwrap();
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
/// GCS automatically expires uncommitted resumable upload sessions after 7 days.
const GCS_RESUMABLE_EXPIRY: Duration = Duration::from_secs(7 * 86_400);

#[derive(Serialize, Deserialize)]
struct GcsUploadTokenPayload {
    session_url: String,
    digest: [u8; 32],
    size: u64,
    payload: Vec<u8>,
}

/// Passive native GCS byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
pub struct GcsBlobStore {
    client: HttpClient<Infrastructure>,
    endpoint: Url,
    bucket: String,
    prefix: Option<ObjectKey>,
    credentials: Arc<dyn GcsCredentialPort>,
    namespace: NamespaceId,
    gcs_namespace: S3ObjectNamespace,
    io: Arc<IoRegion>,
}

impl GcsBlobStore {
    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix {
            Some(prefix) => prefix.join(key),
            None => Ok(key.clone()),
        }
    }

    fn decode_token(&self, token: &UploadToken) -> Result<GcsUploadTokenPayload> {
        token.verify_namespace(&self.namespace)?;
        serde_json::from_slice(token.opaque())
            .map_err(|error| Error::Task(format!("malformed GCS upload token: {error}")))
    }

    fn object_url(&self, physical: &ObjectKey) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Task("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &self.bucket, "o", physical.as_str()]);
        Ok(url)
    }

    fn upload_url(&self) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Task("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["upload", "storage", "v1", "b", &self.bucket, "o"]);
        Ok(url)
    }

    fn list_url(&self) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Task("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &self.bucket, "o"]);
        Ok(url)
    }

    async fn send_authed(
        &self,
        key: &ObjectKey,
        method: Method,
        url: &Url,
        body: Bytes,
        extra_headers: &[(&str, &str)],
    ) -> Result<HttpStream> {
        let cred = self
            .credentials
            .credential()
            .await
            .map_err(|error| Error::PermissionDenied {
                key: key.to_string(),
                message: error.to_string(),
            })?;
        send_gcs_request(&self.client, &cred, method, url, body, extra_headers).await
            .map_err(|error| Error::Remote { key: key.to_string(), message: error.to_string() })
    }

    fn session_url(&self, token: &UploadToken, raw: &str) -> Result<Url> {
        let url = Url::parse(raw).map_err(|_| Error::Remote {
            key: token.key().to_string(),
            message: "GCS upload token carries an invalid session URL".into(),
        })?;
        if url.origin() != self.endpoint.origin() {
            return Err(Error::Remote {
                key: token.key().to_string(),
                message: "GCS resumable session URL does not match configured endpoint origin".into(),
            });
        }
        Ok(url)
    }
}

async fn send_gcs_request(
    client: &HttpClient<Infrastructure>,
    credential: &GcsCredential,
    method: Method,
    url: &Url,
    body: Bytes,
    headers: &[(&str, &str)],
) -> rtdb_value::error::Result<HttpStream> {
    let mut request = Request::builder().method(method).uri(url.as_str())
        .header(http::header::AUTHORIZATION, format!("Bearer {}", credential.bearer_token));
    if let Some(project) = &credential.user_project { request = request.header("x-goog-user-project", project); }
    for &(name, value) in headers { request = request.header(name, value); }
    let request = request.body(body).map_err(|error| rtdb_value::error::Anomaly::from_code(
        rtdb_outbound::errors::OUTBOUND_HTTP, format!("invalid GCS request: {error}")))?;
    client.stream(request, NonZeroTimeout::new(REQUEST_TIMEOUT).expect("positive timeout"), MAXIMUM_RESPONSE_BYTES).await
}

pub(crate) async fn open_provider(
    config: &GcsConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn GcsCredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<OpenedProvider> {
    let (store, profile) = open_probed(config, client, credentials, io).await?;
    OpenedProvider::from_probed(profile, store, storage_root)
}

pub(crate) async fn open_retirement(
    config: &GcsConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn GcsCredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<RetirementHandle> {
    let (store, _) = open_probed(config, client, credentials, io).await?;
    RetirementHandle::new(store, storage_root)
}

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
    retention_policy: Option<GcsRetentionPolicy>,
}

#[derive(Deserialize)]
struct GcsBucketVersioning {
    #[serde(default)]
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsRetentionPolicy {
    #[serde(default)]
    retention_period: Option<String>,
}

async fn open_probed(
    config: &GcsConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn GcsCredentialPort>,
    io: Arc<IoRegion>,
) -> Result<(Arc<GcsBlobStore>, ProviderProfile)> {
    if config.project_id.is_empty() || config.bucket.is_empty() {
        return Err(Error::probe_refused("gcs", "GCS requires a nonempty project_id and bucket"));
    }
    let prefix = match config.prefix.as_deref().filter(|p| !p.is_empty()) {
        Some(p) => Some(ObjectKey::new(p)?),
        None => None,
    };
    let endpoint = resolve_endpoint(config.endpoint.as_deref())?;
    client.admit_origin(endpoint.as_str()).map_err(|error| Error::probe_refused("gcs", error.to_string()))?;

    let mut meta_url = endpoint.clone();
    meta_url
        .path_segments_mut()
        .map_err(|_| Error::probe_refused("gcs", "invalid GCS endpoint path"))?
        .pop_if_empty()
        .extend(["storage", "v1", "b", &config.bucket]);
    let cred = credentials
        .credential()
        .await
        .map_err(|error| Error::probe_refused("gcs", format!("credential probe failed: {error}")))?;
    let response = send_gcs_request(&client, &cred, Method::GET, &meta_url, Bytes::new(), &[]).await
        .map_err(|error| Error::probe_refused("gcs", format!("bucket probe failed: {error}")))?;
    if !response.status().is_success() {
        return Err(Error::probe_refused(
            "gcs",
            format!("bucket {} probe returned HTTP {}", config.bucket, response.status().as_u16()),
        ));
    }
    let bucket_meta: GcsBucketMeta = response
        .json()
        .await
        .map_err(|error| Error::probe_refused("gcs", format!("invalid bucket metadata: {error}")))?;

    let location = bucket_meta
        .location
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| "unknown".into());
    let is_versioned = bucket_meta.versioning.is_some_and(|v| v.enabled);
    let has_retention = bucket_meta
        .retention_policy
        .and_then(|r| r.retention_period)
        .and_then(|s| s.parse::<u64>().ok())
        .is_some_and(|secs| secs > 0);

    let namespace = NamespaceId::from_probe(format!(
        "gcs:{}:{}:{}:{}",
        endpoint, config.project_id, location, config.bucket
    ));
    let gcs_namespace = S3ObjectNamespace {
        bucket: config.bucket.clone(),
        endpoint: Some(endpoint.to_string()),
        region: Some(location),
    };

    let store = Arc::new(GcsBlobStore {
        client,
        endpoint,
        bucket: config.bucket.clone(),
        prefix,
        credentials,
        namespace: namespace.clone(),
        gcs_namespace,
        io,
    });

    let profile = ProviderProfile {
        namespace,
        versioning: if is_versioned {
            Versioning::Versioned(Arc::clone(&store) as Arc<dyn VersionInventory>)
        } else {
            Versioning::Unversioned { observed: "gcs:versioning:disabled".into() }
        },
        holds: if has_retention {
            Holds::Retention(Arc::clone(&store) as Arc<dyn RetentionHolds>)
        } else {
            Holds::None { observed: "gcs:retention-policy:none".into() }
        },
        locality: Locality::Remote { observed: "gcs".into() },
        durability: Durability::ProviderDurable { observed: "gcs".into() },
        stage_expiry: StageExpiry {
            observed: "gcs:resumable-session:7d".into(),
            max_age: GCS_RESUMABLE_EXPIRY,
        },
    };
    Ok((store, profile))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObjectMeta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    size: Option<String>,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    generation: Option<String>,
    #[serde(default)]
    temporary_hold: Option<bool>,
    #[serde(default)]
    retention_expiration_time: Option<String>,
    #[serde(default)]
    time_deleted: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListResponse {
    #[serde(default)]
    items: Vec<GcsObjectMeta>,
    #[serde(default)]
    next_page_token: Option<String>,
}

fn gcs_size(meta: &GcsObjectMeta, key: &ObjectKey) -> Result<u64> {
    meta.size.as_deref().and_then(|size| size.parse().ok()).ok_or_else(|| Error::invalid_object_size(key))
}

fn gcs_tag(meta: &GcsObjectMeta, key: &ObjectKey) -> Result<Tag> {
    let etag = strong_entity_tag(meta.etag.as_deref());
    let generation = meta.generation.clone().filter(|g| !g.is_empty());
    Tag::provider(etag, generation).ok_or_else(|| Error::Remote {
        key: key.to_string(),
        message: "GCS response lacked both ETag and generation".into(),
    })
}

fn map_status(key: &ObjectKey, status: u16, body: &str) -> Error {
    match status {
        404 => Error::MissingObject(key.to_string()),
        416 => Error::InvalidRange { key: key.to_string(), start: 0, end: 0, length: 0 },
        401 | 403 => Error::PermissionDenied { key: key.to_string(), message: format!("HTTP {status}: {body}") },
        429 | 503 => Error::IoLaneFull,
        _ => Error::Remote { key: key.to_string(), message: format!("HTTP {status}: {body}") },
    }
}

#[async_trait]
impl BlobStore for GcsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let physical = self.physical_key(key)?;
        let mut url = self.upload_url()?;
        url.query_pairs_mut()
            .append_pair("uploadType", "media")
            .append_pair("name", physical.as_str())
            .append_pair("ifGenerationMatch", "0");
        let response = self
            .send_authed(key, Method::POST, &url, bytes, &[("content-type", "application/octet-stream")])
            .await?;
        let status = response.status().as_u16();
        if status == 412 {
            return Ok(CreateOutcome::Occupied);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        Ok(CreateOutcome::Created(gcs_tag(&meta, key)?))
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let generation = tag
            .generation()
            .ok_or_else(|| Error::Task("GCS conditional replace requires a generation tag".into()))?;
        let physical = self.physical_key(key)?;
        let mut url = self.upload_url()?;
        url.query_pairs_mut()
            .append_pair("uploadType", "media")
            .append_pair("name", physical.as_str())
            .append_pair("ifGenerationMatch", generation);
        let response = self
            .send_authed(key, Method::POST, &url, bytes, &[("content-type", "application/octet-stream")])
            .await?;
        let status = response.status().as_u16();
        if status == 412 || status == 404 {
            return Ok(ReplaceOutcome::Conflict);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        Ok(ReplaceOutcome::Replaced(gcs_tag(&meta, key)?))
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let generation = tag
            .generation()
            .ok_or_else(|| Error::Task("GCS conditional delete requires a generation tag".into()))?;
        let physical = self.physical_key(key)?;
        let mut url = self.object_url(&physical)?;
        url.query_pairs_mut().append_pair("ifGenerationMatch", generation);
        let response = self.send_authed(key, Method::DELETE, &url, Bytes::new(), &[]).await?;
        match response.status().as_u16() {
            200 | 204 | 404 => Ok(true),
            412 => Ok(false),
            status => {
                let text = response.text().await.unwrap_or_default();
                Err(map_status(key, status, &text))
            }
        }
    }

    async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        if let Some(r) = &range {
            if r.start > r.end {
                return Err(Error::InvalidRange { key: key.to_string(), start: r.start, end: r.end, length: 0 });
            }
            if r.is_empty() {
                let meta = self.head(key, ctx).await?;
                if r.end > meta.size {
                    return Err(Error::InvalidRange { key: key.to_string(), start: r.start, end: r.end, length: meta.size });
                }
                return Ok(Bytes::new());
            }
        }
        let bytes_hint = range.as_ref().map_or(0, |r| r.end - r.start);
        let _admission = self.io.admit_scheduled(ctx, bytes_hint).await?;
        let physical = self.physical_key(key)?;
        let mut url = self.object_url(&physical)?;
        url.query_pairs_mut().append_pair("alt", "media");
        let range_header = range.as_ref().map(|r| format!("bytes={}-{}", r.start, r.end - 1));
        let headers: Vec<(&str, &str)> = range_header.as_deref().map(|v| ("range", v)).into_iter().collect();
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &headers).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let bytes = response.bytes().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        if let Some(r) = &range {
            if bytes.len() as u64 != r.end - r.start {
                return Err(Error::InvalidRange {
                    key: key.to_string(),
                    start: r.start,
                    end: r.end,
                    length: r.start + bytes.len() as u64,
                });
            }
        }
        Ok(bytes)
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let physical = self.physical_key(key)?;
        let url = self.object_url(&physical)?;
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        let size = gcs_size(&meta, key)?;
        let tag = gcs_tag(&meta, key)?;
        let version = meta.generation.map(|generation| PhysicalObjectVersion {
            namespace: self.gcs_namespace.clone(),
            key: physical.as_str().to_owned(),
            version: generation,
        });
        Ok(BlobMeta { key: key.clone(), size, tag, sha256: None, version })
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let physical = self.physical_key(key)?;
        let mut url = self.object_url(&physical)?;
        url.query_pairs_mut().append_pair("alt", "media");
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let etag = strong_entity_tag(response.headers().get("etag").and_then(|v| v.to_str().ok()));
        let generation = response
            .headers()
            .get("x-goog-generation")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let tag = Tag::provider(etag, generation).ok_or_else(|| Error::Remote {
            key: key.to_string(),
            message: "GCS media response lacked ETag and x-goog-generation".into(),
        })?;
        let bytes = response.bytes().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        Ok(Some((bytes, tag)))
    }

    /// Single paged-listing helper for GCS (Pass L §3.1, I01-29).
    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let mut url = self.list_url()?;
        let physical_prefix = match (&self.prefix, prefix) {
            (Some(base), Some(sub)) => Some(format!("{}/", base.join(sub)?.as_str())),
            (Some(base), None) => Some(format!("{}/", base.as_str())),
            (None, Some(sub)) => Some(format!("{}/", sub.as_str())),
            (None, None) => None,
        };
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("maxResults", &limit.clamp(1, 1000).to_string());
            if let Some(p) = &physical_prefix {
                q.append_pair("prefix", p);
            }
            if let Some(token) = continuation {
                q.append_pair("pageToken", token.as_str());
            }
        }
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("list").expect("valid"));
        let response = self.send_authed(&err_key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(&err_key, status, &text));
        }
        let parsed: GcsListResponse = response.json().await.map_err(|error| Error::Remote {
            key: err_key.to_string(),
            message: error.to_string(),
        })?;
        let mut entries = Vec::new();
        for item in parsed.items {
            let raw_name = item.name.as_deref();
            let Some(logical) = ObjectKey::from_provider_listing(raw_name, self.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
            let tag = gcs_tag(&item, &logical)?;
            let size = gcs_size(&item, &logical)?;
            let version = item.generation.map(|generation| PhysicalObjectVersion {
                namespace: self.gcs_namespace.clone(),
                key: raw_name.expect("validated listing name").to_owned(),
                version: generation,
            });
            entries.push(BlobMeta { key: logical, size, tag, sha256: None, version });
        }
        let next = parsed.next_page_token.filter(|t| !t.is_empty()).map(ListContinuation::new);
        Ok(ListPage { entries, next })
    }

    /// Initiates a create-only GCS resumable upload session (`ifGenerationMatch=0`), returning an
    /// opaque namespace-bound [`UploadToken`] while keeping bytes invisible until [`Self::complete`].
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let physical = self.physical_key(key)?;
        let bytes = match payload {
            StagePayload::Bytes(b) => b.to_vec(),
            StagePayload::File(path) => {
                let mut file = File::open(&path).map_err(|error| Error::io(&path, error))?;
                let mut out = Vec::new();
                file.read_to_end(&mut out).map_err(|error| Error::io(&path, error))?;
                out
            }
        };
        let digest = sha256(&bytes);
        let size = bytes.len() as u64;

        let mut url = self.upload_url()?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("name", physical.as_str())
            .append_pair("ifGenerationMatch", "0");
        let response = self
            .send_authed(key, Method::POST, &url, Bytes::new(), &[("x-upload-content-length", &size.to_string())])
            .await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let session_url = response
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| Error::Remote {
                key: key.to_string(),
                message: "GCS resumable initiation returned no Location header".into(),
            })?;
        let opaque = serde_json::to_vec(&GcsUploadTokenPayload {
            session_url,
            digest,
            size,
            payload: bytes,
        })
        .map_err(|error| Error::Task(error.to_string()))?;
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), opaque))
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let payload = self.decode_token(token)?;
        let url = self.session_url(token, &payload.session_url)?;
        let range = if payload.size == 0 {
            "bytes */0".to_owned()
        } else {
            format!("bytes 0-{}/{}", payload.size - 1, payload.size)
        };
        let response = self
            .send_authed(
                token.key(),
                Method::PUT,
                &url,
                Bytes::from(payload.payload),
                &[("content-range", &range)],
            )
            .await?;
        let status = response.status().as_u16();
        if status == 412 {
            return Ok(CreateOutcome::Occupied);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(token.key(), status, &text));
        }
        let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
            key: token.key().to_string(),
            message: error.to_string(),
        })?;
        Ok(CreateOutcome::Created(gcs_tag(&meta, token.key())?))
    }

    /// Cancels or confirms the end of the exact GCS resumable session via `DELETE` (`499 | 404 | 410`).
    async fn abort(&self, token: &UploadToken) -> Result<()> {
        let payload = self.decode_token(token)?;
        let url = self.session_url(token, &payload.session_url)?;
        let response = self.send_authed(token.key(), Method::DELETE, &url, Bytes::new(), &[]).await?;
        match response.status().as_u16() {
            499 | 404 | 410 => Ok(()),
            status if response.status().is_success() => {
                let _ = status;
                Ok(())
            }
            status => {
                let text = response.text().await.unwrap_or_default();
                Err(map_status(token.key(), status, &text))
            }
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let payload = self.decode_token(token)?;
        let ctx = ReadContext::foreground();
        let meta = match self.head(token.key(), &ctx).await {
            Ok(meta) => meta,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if meta.size != payload.size {
            return Ok(None);
        }
        let bytes = self.read(token.key(), None, &ctx).await?;
        Ok((sha256(&bytes) == payload.digest).then_some(meta))
    }
}

#[async_trait]
impl VersionInventory for GcsBlobStore {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta> {
        self.head(key, &ReadContext::foreground()).await
    }

    async fn observe_read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let physical = self.physical_key(key)?;
        let mut url = self.object_url(&physical)?;
        url.query_pairs_mut().append_pair("alt", "media");
        let range_header = range.as_ref().and_then(|r| (!r.is_empty()).then(|| format!("bytes={}-{}", r.start, r.end - 1)));
        let headers: Vec<(&str, &str)> = range_header.as_deref().map(|v| ("range", v)).into_iter().collect();
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &headers).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let version = response
            .headers()
            .get("x-goog-generation")
            .and_then(|v| v.to_str().ok())
            .map(|g| PhysicalObjectVersion {
                namespace: self.gcs_namespace.clone(),
                key: physical.as_str().to_owned(),
                version: g.to_owned(),
            });
        let bytes = response.bytes().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        Ok((bytes, version))
    }

    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
    ) -> Result<VersionPage> {
        let mut url = self.list_url()?;
        let physical_prefix = match (&self.prefix, prefix) {
            (Some(base), Some(sub)) => Some(format!("{}/", base.join(sub)?.as_str())),
            (Some(base), None) => Some(format!("{}/", base.as_str())),
            (None, Some(sub)) => Some(format!("{}/", sub.as_str())),
            (None, None) => None,
        };
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("versions", "true");
            q.append_pair("maxResults", &limit.clamp(1, 1000).to_string());
            if let Some(p) = &physical_prefix {
                q.append_pair("prefix", p);
            }
            if let Some(token) = continuation {
                q.append_pair("pageToken", token.as_str());
            }
        }
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("versions").expect("valid"));
        let response = self.send_authed(&err_key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(&err_key, status, &text));
        }
        let parsed: GcsListResponse = response.json().await.map_err(|error| Error::Remote {
            key: err_key.to_string(),
            message: error.to_string(),
        })?;
        let mut entries = Vec::new();
        for item in parsed.items {
            let raw_name = item.name.as_deref();
            let Some(logical) = ObjectKey::from_provider_listing(raw_name, self.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
            let size = gcs_size(&item, &logical)?;
            let generation = item.generation.filter(|id| !id.is_empty()).ok_or_else(|| Error::Remote {
                key: logical.to_string(), message: "GCS version inventory lacks a generation".into(),
            })?;
            let is_latest = item.time_deleted.is_none();
            entries.push(VersionEntry {
                key: logical,
                version: PhysicalObjectVersion {
                    namespace: self.gcs_namespace.clone(),
                    key: raw_name.expect("validated listing name").to_owned(),
                    version: generation,
                },
                size,
                is_latest,
                is_delete_marker: false,
            });
        }
        let next = parsed.next_page_token.filter(|t| !t.is_empty()).map(ListContinuation::new);
        Ok(VersionPage { entries, next })
    }
}

#[async_trait]
impl RetentionHolds for GcsBlobStore {
    async fn place_hold(
        &self,
        key: &ObjectKey,
        version: &PhysicalObjectVersion,
        retain_until: Timestamp,
    ) -> Result<()> {
        let physical = self.physical_key(key)?;
        let mut url = self.object_url(&physical)?;
        url.query_pairs_mut().append_pair("generation", &version.version);
        let body = serde_json::json!({
            "retention": {
                "mode": "Locked",
                "retainUntilTime": format_rfc3339(retain_until),
            }
        });
        let response = self
            .send_authed(
                key,
                Method::PATCH,
                &url,
                Bytes::from(body.to_string()),
                &[("content-type", "application/json")],
            )
            .await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        Ok(())
    }
}

#[async_trait]
impl BlobRetirement for GcsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let physical = self.physical_key(key)?;
        let mut page_token: Option<String> = None;
        let mut latest_hold: Option<Timestamp> = None;

        loop {
            let mut url = self.list_url()?;
            {
                let mut q = url.query_pairs_mut();
                q.append_pair("versions", "true");
                q.append_pair("prefix", physical.as_str());
                if let Some(token) = &page_token {
                    q.append_pair("pageToken", token);
                }
            }
            let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let text = response.text().await.unwrap_or_default();
                return Err(map_status(key, status, &text));
            }
            let parsed: GcsListResponse = response.json().await.map_err(|error| Error::Remote {
                key: key.to_string(),
                message: error.to_string(),
            })?;
            for item in parsed.items {
                if item.name.as_deref() != Some(physical.as_str()) {
                    continue;
                }
                if item.temporary_hold.unwrap_or(false) {
                    let until = item
                        .retention_expiration_time
                        .as_deref()
                        .and_then(parse_rfc3339_micros)
                        .unwrap_or(Timestamp::MAX);
                    latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                    continue;
                }
                let mut del_url = self.object_url(&physical)?;
                if let Some(generation) = &item.generation {
                    del_url.query_pairs_mut().append_pair("generation", generation);
                }
                let del = self.send_authed(key, Method::DELETE, &del_url, Bytes::new(), &[]).await?;
                match del.status().as_u16() {
                    200 | 204 | 404 => {}
                    403 => {
                        if let Some(until) = item
                            .retention_expiration_time
                            .as_deref()
                            .and_then(parse_rfc3339_micros)
                        {
                            latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                        } else {
                            let text = del.text().await.unwrap_or_default();
                            return Err(map_status(key, 403, &text));
                        }
                    }
                    s => {
                        let text = del.text().await.unwrap_or_default();
                        return Err(map_status(key, s, &text));
                    }
                }
            }
            page_token = parsed.next_page_token.filter(|t| !t.is_empty());
            if page_token.is_none() {
                break;
            }
        }

        match latest_hold {
            Some(until) => Ok(EraseOutcome::Held { until }),
            None => Ok(EraseOutcome::Settled),
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

fn format_rfc3339(ts: Timestamp) -> String {
    let secs = ts.0.div_euclid(1_000_000);
    let dt = chrono::DateTime::from_timestamp(secs, 0).unwrap_or(chrono::DateTime::UNIX_EPOCH);
    dt.to_rfc3339()
}

fn parse_rfc3339_micros(raw: &str) -> Option<Timestamp> {
    let dt = chrono::DateTime::parse_from_rfc3339(raw).ok()?;
    Some(Timestamp(dt.timestamp_micros()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn gcs_size_preserves_zero_and_refuses_missing_or_invalid_evidence() {
        let key = super::ObjectKey::new("object").unwrap();
        for size in [serde_json::Value::Null, "-1".into(), "unavailable".into()] {
            let meta = serde_json::from_value(serde_json::json!({ "size": size })).unwrap();
            assert!(super::gcs_size(&meta, &key).is_err());
        }
        let empty = serde_json::from_value(serde_json::json!({ "size": "0" })).unwrap();
        assert_eq!(super::gcs_size(&empty, &key).unwrap(), 0);
    }

    use super::*;
        use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct StaticGcsPort;
    #[async_trait]
    impl GcsCredentialPort for StaticGcsPort {
        async fn credential(&self) -> rtdb_value::error::Result<GcsCredential> {
            Ok(GcsCredential {
                bearer_token: "test-token".into(),
                user_project: Some("proj-1".into()),
                expires_at: None,
            })
        }
    }

    #[tokio::test]
    async fn gcs_open_probes_configured_endpoint_and_handles_resumable_stage_and_abort() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let ep_for_server = endpoint.clone();
        let server = tokio::spawn(async move {
            // 1. Bucket metadata probe
            let req1 = respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
            assert!(req1.contains("get /storage/v1/b/test-bucket"));
            // 2. Resumable upload initiation (ifGenerationMatch=0)
            let loc = format!("Location: {ep_for_server}/upload/session/abc\r\n");
            let req2 = respond(&listener, "200 OK", &loc, "").await;
            assert!(req2.contains("ifgenerationmatch=0"));
            // 3. Abort via DELETE -> 499
            let req3 = respond(&listener, "499 Client Closed Request", "", "").await;
            assert!(req3.starts_with("delete /upload/session/abc"));
        });

        let mut cfg = GcsConfig::new("proj-1", "test-bucket");
        let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
        let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
        let grant = Infrastructure::new(network, vec![origin], None).unwrap();
        let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
        cfg.endpoint = Some(endpoint);
        let mut unlisted = cfg.clone();
        unlisted.endpoint = Some("http://unlisted.example:8080".into());
        let error = unlisted.open(http.clone(), Arc::new(StaticGcsPort), IoRegion::new(), &StorageRoot::root())
            .await.err().unwrap();
        assert!(matches!(error, Error::ProbeRefused { .. }));
        let opened = cfg
            .open(http.clone(), Arc::new(StaticGcsPort), IoRegion::new(), &StorageRoot::root())
            .await
            .unwrap();
        assert!(matches!(opened.profile.versioning, Versioning::Versioned(_)));
        let key = ObjectKey::new("staged/item").unwrap();
        let token = opened.immutable.stage(&key, StagePayload::Bytes(Bytes::from_static(b"abc"))).await.unwrap();
        opened.immutable.abort(&token).await.unwrap();
        server.await.unwrap();
    }

    async fn respond(listener: &TcpListener, status: &str, extra: &str, body: &str) -> String {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut req_text = String::new();
        let mut content_len = 0usize;
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).await.unwrap();
            if n == 0 || line == "\r\n" {
                break;
            }
            let lower = line.to_ascii_lowercase();
            if let Some(v) = lower.strip_prefix("content-length:") {
                content_len = v.trim().parse().unwrap_or(0);
            }
            req_text.push_str(&lower);
        }
        if content_len > 0 {
            let mut buf = vec![0u8; content_len];
            reader.read_exact(&mut buf).await.unwrap();
        }
        let reply = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
            body.len()
        );
        reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
        req_text
    }
}
