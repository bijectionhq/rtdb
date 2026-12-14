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
    BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome, Durability, EraseOutcome,
    ExpectedObject, ForkCancellation, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, UploadToken, VersionEntry, VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    object::ProviderChild,
    sha256,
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

    async fn listing_page(
        &self,
        key: &ObjectKey,
        listing: Listing,
        physical_prefix: Option<&str>,
        continuation: Option<&ListContinuation>,
    ) -> Result<GcsListResponse> {
        let mut url = self.list_url()?;
        {
            let mut query = url.query_pairs_mut();
            let limit = match listing {
                Listing::Current(limit) => Some(limit),
                Listing::Versions(limit) => {
                    query.append_pair("versions", "true");
                    Some(limit)
                }
                Listing::Retirement => {
                    query.append_pair("versions", "true");
                    None
                }
            };
            if let Some(limit) = limit {
                query.append_pair("maxResults", &limit.clamp(1, 1000).to_string());
            }
            if let Some(prefix) = physical_prefix {
                query.append_pair("prefix", prefix);
            }
            if let Some(token) = continuation {
                query.append_pair("pageToken", token.as_str());
            }
        }
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        response.json().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })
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

    fn session_url(&self, key: &ObjectKey, raw: &str) -> Result<Url> {
        let url = Url::parse(raw).map_err(|_| Error::Remote {
            key: key.to_string(),
            message: "GCS upload token carries an invalid session URL".into(),
        })?;
        if url.origin() != self.endpoint.origin() {
            return Err(Error::Remote {
                key: key.to_string(),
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

impl GcsListResponse {
    fn into_page(self) -> (Vec<GcsObjectMeta>, Option<ListContinuation>) {
        let next = self.next_page_token.filter(|token| !token.is_empty()).map(ListContinuation::new);
        (self.items, next)
    }
}

enum Listing {
    Current(usize),
    Versions(usize),
    Retirement,
}

struct GcsChildResponse {
    items: Vec<Option<String>>,
    prefixes: Vec<Option<String>>,
    tail: ChildTail,
    missing_names: bool,
}

fn gcs_child_name(raw: &serde_json::value::RawValue) -> Option<String> {
    struct ObjectName;
    impl<'de> serde::de::Visitor<'de> for ObjectName {
        type Value = String;

        fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            out.write_str("a listed object with one name")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> std::result::Result<String, A::Error> {
            #[derive(Deserialize)]
            struct NamedObject { name: String }

            NamedObject::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                .map(|object| object.name)
        }
    }
    let mut field = serde_json::Deserializer::from_str(raw.get());
    serde::Deserializer::deserialize_map(&mut field, ObjectName).ok()
}

impl<'de> Deserialize<'de> for GcsChildResponse {
    fn deserialize<D: serde::Deserializer<'de>>(field: D) -> std::result::Result<Self, D::Error> {
        struct Fields;
        impl<'de> serde::de::Visitor<'de> for Fields {
            type Value = GcsChildResponse;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a GCS object listing")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
                let mut saw_kind = false;
                let mut valid_kind = false;
                let mut saw_items = false;
                let mut saw_prefixes = false;
                let mut incomplete = false;
                let mut items = Vec::new();
                let mut prefixes = Vec::new();
                let mut tail = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "kind" => {
                            let kind = map.next_value::<Box<serde_json::value::RawValue>>()?;
                            incomplete |= saw_kind;
                            saw_kind = true;
                            valid_kind |= serde_json::from_str::<String>(kind.get())
                                .is_ok_and(|value| value == "storage#objects");
                        }
                        "items" => {
                            incomplete |= saw_items;
                            saw_items = true;
                            let array = map.next_value::<Box<serde_json::value::RawValue>>()?;
                            match serde_json::from_str::<Vec<Box<serde_json::value::RawValue>>>(array.get()) {
                                Ok(entries) => items.extend(entries.iter().map(|entry| gcs_child_name(entry))),
                                Err(_) => incomplete = true,
                            }
                        }
                        "prefixes" => {
                            incomplete |= saw_prefixes;
                            saw_prefixes = true;
                            let array = map.next_value::<Box<serde_json::value::RawValue>>()?;
                            match serde_json::from_str::<Vec<Box<serde_json::value::RawValue>>>(array.get()) {
                                Ok(entries) => prefixes.extend(entries.iter().map(|entry| serde_json::from_str::<String>(entry.get()).ok())),
                                Err(_) => incomplete = true,
                            }
                        }
                        "nextPageToken" => {
                            let token = map.next_value::<Box<serde_json::value::RawValue>>()?;
                            tail = Some(match (tail.is_none(), serde_json::from_str::<String>(token.get())) {
                                (true, Ok(token)) if !token.is_empty() => {
                                    ChildTail::More(ChildCursor::Provider(ListContinuation::new(token)))
                                }
                                _ => ChildTail::Unknown,
                            });
                        }
                        _ => { map.next_value::<serde::de::IgnoredAny>()?; }
                    }
                }
                if !valid_kind && !saw_items && !saw_prefixes && !matches!(&tail, Some(ChildTail::More(_))) {
                    return Err(serde::de::Error::custom("Invalid or missing GCS object listing kind"));
                }
                let tail = tail.unwrap_or(ChildTail::End);
                Ok(GcsChildResponse { items, prefixes, tail, missing_names: incomplete || !valid_kind })
            }
        }
        field.deserialize_map(Fields)
    }
}

fn gcs_size(meta: &GcsObjectMeta, key: &ObjectKey) -> Result<u64> {
    meta.size.as_deref().and_then(|size| size.parse().ok()).ok_or_else(|| Error::invalid_object_size(key))
}

fn gcs_tag(meta: &GcsObjectMeta, key: &ObjectKey) -> Result<Tag> {
    tag_for_generation(meta.generation.clone(), key)
}

fn tag_for_generation(generation: Option<String>, key: &ObjectKey) -> Result<Tag> {
    generation.filter(|value| live_generation(value)).map(Tag).ok_or_else(|| Error::Remote {
        key: key.to_string(),
        message: "GCS response lacked a live generation".into(),
    })
}

fn live_generation(value: &str) -> bool {
    value.parse::<u64>().is_ok_and(|generation| generation > 0) && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn conditional_generation(tag: &Tag) -> Result<&str> {
    if !live_generation(&tag.0) {
        return Err(Error::Task("GCS conditional writes require a live generation".into()));
    }
    Ok(&tag.0)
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
        let generation = conditional_generation(tag)?;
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
        let generation = conditional_generation(tag)?;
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
        let generation = response.headers().get("x-goog-generation")
            .and_then(|value| value.to_str().ok()).map(str::to_owned);
        let tag = tag_for_generation(generation, key)?;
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
        let physical_prefix = ObjectKey::provider_directory_prefix(self.prefix.as_ref(), prefix)?;
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("list").expect("valid"));
        let (items, next) = self.listing_page(
            &err_key, Listing::Current(limit), physical_prefix.as_deref(), continuation,
        ).await?.into_page();
        let mut entries = Vec::new();
        for item in items {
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
        Ok(ListPage { entries, next })
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let directory = format!("{}/", self.physical_key(prefix)?.as_str());
        let (limit, continuation) = request.provider_page(NonZeroUsize::new(1_000).unwrap(), prefix)?;
        let mut url = self.list_url()?;
        url.query_pairs_mut().append_pair("prefix", &directory).append_pair("delimiter", "/")
            .append_pair("maxResults", &limit.to_string()).append_pair("fields", "kind,items(name),prefixes,nextPageToken");
        if let Some(continuation) = continuation {
            url.query_pairs_mut().append_pair("pageToken", continuation.as_str());
        }
        let response = self.send_authed(prefix, Method::GET, &url, Bytes::new(), &[]).await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(prefix, status, &text));
        }
        let page: GcsChildResponse = response.json().await.map_err(|error| Error::Remote {
            key: prefix.to_string(), message: error.to_string(),
        })?;
        let entries = page.items.iter().map(|name| ProviderChild::Object(name.as_deref()))
            .chain(page.prefixes.iter().map(|name| ProviderChild::Prefix(name.as_deref())));
        Ok(ChildPage::from_provider_entries(
            entries, prefix, self.prefix.as_ref(),
            &directory, limit, page.tail, page.missing_names,
        ))
    }

    /// Initiates a create-only GCS resumable upload session (`ifGenerationMatch=0`), returning an
    /// opaque namespace-bound [`UploadToken`] while keeping bytes invisible until [`Self::complete`].
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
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

        let session_url = self.begin_resumable(key, size).await?;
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
        self.complete_resumable(token.key(), &payload.session_url, Bytes::from(payload.payload), payload.size).await
    }

    /// Cancels or confirms the end of the exact GCS resumable session via `DELETE` (`499 | 404 | 410`).
    async fn abort(&self, token: &UploadToken) -> Result<()> {
        let payload = self.decode_token(token)?;
        self.cancel_resumable(token.key(), &payload.session_url).await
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
    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        let session_url = self.begin_resumable(key, size).await
            .map_err(|_| fork_session_error(key, "fork resumable allocation did not return a usable reply"))?;
        self.session_url(key, &session_url)?;
        Ok(ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), session_url.into_bytes()))
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<CreateOutcome> {
        let session_url = self.fork_session(token)?;
        let key = token.key();
        let bytes = payload.into_verified_bytes(key, expected).await?;
        let size = bytes.len() as u64;
        self.complete_resumable(key, session_url, bytes, size).await
            .map_err(|_| fork_session_error(key, "fork resumable transfer did not return a usable reply"))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkCancellation> {
        let session_url = self.fork_session(token)?;
        let key = token.key();
        self.cancel_resumable(key, session_url).await
            .map_err(|_| fork_session_error(key, "fork resumable cancellation did not return a usable reply"))?;
        Ok(ForkCancellation::Fenced)
    }
}

impl GcsBlobStore {
    fn fork_session<'a>(&self, token: &'a ForkUploadToken) -> Result<&'a str> {
        token.verify_namespace(&self.namespace)?;
        std::str::from_utf8(token.opaque())
            .map_err(|_| fork_session_error(token.key(), "invalid fork resumable handle"))
    }

    async fn begin_resumable(&self, key: &ObjectKey, size: u64) -> Result<String> {
        let physical = self.physical_key(key)?;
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
        response
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| Error::Remote {
                key: key.to_string(),
                message: "GCS resumable initiation returned no Location header".into(),
            })
    }

    async fn complete_resumable(&self, key: &ObjectKey, session_url: &str, bytes: Bytes, size: u64) -> Result<CreateOutcome> {
        let url = self.session_url(key, session_url)?;
        let range = if size == 0 {
            "bytes */0".to_owned()
        } else {
            format!("bytes 0-{}/{}", size - 1, size)
        };
        let response = self
            .send_authed(
                key,
                Method::PUT,
                &url,
                bytes,
                &[("content-range", &range)],
            )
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

    async fn cancel_resumable(&self, key: &ObjectKey, session_url: &str) -> Result<()> {
        let url = self.session_url(key, session_url)?;
        let response = self.send_authed(key, Method::DELETE, &url, Bytes::new(), &[]).await?;
        match response.status().as_u16() {
            499 | 404 | 410 => Ok(()),
            status if response.status().is_success() => {
                let _ = status;
                Ok(())
            }
            status => {
                let text = response.text().await.unwrap_or_default();
                Err(map_status(key, status, &text))
            }
        }
    }
}

fn fork_session_error(key: &ObjectKey, message: &str) -> Error {
    Error::Remote { key: key.to_string(), message: message.to_owned() }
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
        let physical_prefix = ObjectKey::provider_directory_prefix(self.prefix.as_ref(), prefix)?;
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("versions").expect("valid"));
        let (items, next) = self.listing_page(
            &err_key, Listing::Versions(limit), physical_prefix.as_deref(), continuation,
        ).await?.into_page();
        let mut entries = Vec::new();
        for item in items {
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
        let mut continuation = None;
        let mut latest_hold: Option<Timestamp> = None;

        loop {
            let (items, next) = self.listing_page(
                key, Listing::Retirement, Some(physical.as_str()), continuation.as_ref(),
            ).await?.into_page();
            for item in items {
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
            continuation = next;
            if continuation.is_none() {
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
    fn a_duplicate_gcs_child_name_cannot_hide_healthy_siblings_or_supply_absence() {
        let page: GcsChildResponse = serde_json::from_str(concat!(
            r#"{"kind":"storage#objects","items":[{"name":"pool/a","name":"pool/b"},"#,
            r#"{"name":"pool/healthy","unrelated":1e400},null,{"name":42},["pool/array"],1e400]}"#,
        )).unwrap();
        let names = page.items.iter().map(Option::as_deref).collect::<Vec<_>>();
        assert_eq!(names, [None, Some("pool/healthy"), None, None, None, None]);
    }

    #[test]
    fn only_an_omitted_gcs_child_token_ends_the_listing() {
        let last: GcsChildResponse = serde_json::from_str(r#"{"kind":"storage#objects"}"#).unwrap();
        assert!(matches!(last.tail, ChildTail::End));
        for malformed in [serde_json::Value::Null, "".into(), serde_json::json!(42)] {
            let raw = serde_json::json!({
                "kind": "storage#objects", "nextPageToken": malformed, "items": [{"name": "member/healthy"}]
            }).to_string();
            let page: GcsChildResponse = serde_json::from_str(&raw).unwrap();
            assert_eq!(page.items.len(), 1);
            assert!(matches!(page.tail, ChildTail::Unknown));
        }
    }

    #[test]
    fn duplicate_gcs_continuations_keep_names_with_unknown_coverage() {
        let page: GcsChildResponse = serde_json::from_str(concat!(
            r#"{"kind":"storage#objects","nextPageToken":"a","items":[{"name":"pool/healthy"}],"#,
            r#""nextPageToken":1e400}"#,
        )).unwrap();
        assert_eq!(page.items.iter().map(Option::as_deref).collect::<Vec<_>>(), [Some("pool/healthy")]);
        assert!(matches!(page.tail, ChildTail::Unknown));
    }

    #[test]
    fn duplicate_gcs_item_arrays_preserve_names_without_certifying_coverage() {
        let page: GcsChildResponse = serde_json::from_str(concat!(
            r#"{"kind":"storage#objects","items":[{"name":"pool/a"}],"#,
            r#""items":[{"name":"pool/b"}],"nextPageToken":"next"}"#,
        )).unwrap();
        assert_eq!(page.items.iter().map(Option::as_deref).collect::<Vec<_>>(), [Some("pool/a"), Some("pool/b")]);
        assert!(page.missing_names);
        assert!(matches!(page.tail, ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));
    }

    #[test]
    fn conflicting_gcs_kinds_keep_names_with_unknown_coverage() {
        let page: GcsChildResponse = serde_json::from_str(concat!(
            r#"{"kind":"storage#objects","items":[{"name":"pool/healthy"}],"#,
            r#""kind":1e400}"#,
        )).unwrap();
        assert_eq!(page.items.iter().map(Option::as_deref).collect::<Vec<_>>(), [Some("pool/healthy")]);
        assert!(page.missing_names);
        assert!(matches!(page.tail, ChildTail::End));
        assert!(serde_json::from_str::<GcsChildResponse>(r#"{"kind":"storage#bucket"}"#).is_err());
    }

    #[test]
    fn a_missing_or_malformed_gcs_kind_keeps_names_and_an_unambiguous_cursor() {
        for raw in [
            r#"{"items":[{"name":"pool/healthy"}],"nextPageToken":"next"}"#,
            r#"{"kind":1e400,"items":[{"name":"pool/healthy"}],"nextPageToken":"next"}"#,
        ] {
            let page: GcsChildResponse = serde_json::from_str(raw).unwrap();
            assert_eq!(page.items.iter().map(Option::as_deref).collect::<Vec<_>>(), [Some("pool/healthy")]);
            assert!(page.missing_names);
            assert!(matches!(page.tail, ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));
        }
    }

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

    #[tokio::test]
    async fn version_listing_and_retirement_send_distinct_prefixes_and_replay_native_tokens() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serve = async {
            respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
            let listed = respond(&listener, "200 OK", "", concat!(
                r#"{"items":[{"name":"base/dir/key","size":"7","generation":"17"}],"#,
                r#""nextPageToken":"a+b"}"#,
            )).await;
            assert!(listed.starts_with("get /storage/v1/b/test-bucket/o?versions=true&maxresults=2&prefix=base%2fdir%2f "));

            let first = respond(&listener, "200 OK", "", r#"{"nextPageToken":"c+d"}"#).await;
            assert!(first.starts_with("get /storage/v1/b/test-bucket/o?versions=true&prefix=base%2fdir%2fkey "));
            let second = respond(&listener, "200 OK", "", concat!(
                r#"{"items":[{"name":"base/dir/key-neighbor","generation":"19"},"#,
                r#"{"name":"base/dir/key","generation":"17"}]}"#,
            )).await;
            assert!(second.starts_with("get /storage/v1/b/test-bucket/o?versions=true&prefix=base%2fdir%2fkey&pagetoken=c%2bd "));
            let deleted = respond(&listener, "204 No Content", "", "").await;
            assert!(deleted.starts_with("delete /storage/v1/b/test-bucket/o/base%2fdir%2fkey?generation=17 "));
        };
        let exercise = async {
            let mut cfg = GcsConfig::new("proj-1", "test-bucket");
            let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
            let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
            let grant = Infrastructure::new(network, vec![origin], None).unwrap();
            let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
            cfg.endpoint = Some(endpoint);
            cfg.prefix = Some("base".into());
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticGcsPort), IoRegion::new()).await.unwrap();

            let directory = ObjectKey::new("dir").unwrap();
            let key = ObjectKey::new("dir/key").unwrap();
            let page = store.list_versions(Some(&directory), None, 2).await.unwrap();
            assert_eq!(page.next.unwrap().as_str(), "a+b");
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].key, key);
            assert_eq!(page.entries[0].version.version, "17");
            assert_eq!(page.entries[0].size, 7);
            assert!(matches!(store.erase(&key).await.unwrap(), EraseOutcome::Settled));
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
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
