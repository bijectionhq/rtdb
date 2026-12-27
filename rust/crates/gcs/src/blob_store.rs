//! Native Google Cloud Storage byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses the shared outbound infrastructure client authenticated exclusively through the host-supplied
//! [`GcsCredentialPort`] against the configured `endpoint` (never hard-coded; I01-33).
//! Reads no environment, runs no process, probes bucket metadata at open, and mints an exact
//! [`NamespaceId`] from the probed facts.

use std::{
    collections::BTreeMap,
    num::{NonZeroU64, NonZeroUsize},
    ops::Range,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http::{Method, Request};
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest,
    ChildTail, Crc32c, CreateOutcome, DeleteOutcome, Durability, EndedUploadObservation,
    EraseOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, TaggedObject, UPLOAD_OPERATION_METADATA_KEY, UploadOperationId, UploadToken,
    VersionEntry, VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    object::ProviderChild,
    settle_ended_upload_observation, sha256,
};
use rtdb_outbound::{HttpClient, HttpStream, Infrastructure, NonZeroTimeout};
use rtdb_value::{
    position::{PhysicalObjectVersion, ObjectNamespace},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{fs::File, io::AsyncReadExt};
use url::Url;

use crate::{GcsConfig, credential_port::{GcsCredential, GcsCredentialPort}};

// Full object reads return a buffer through the blob port, including when the origin streams its response.
const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(rtdb_blob::WHOLE_OBJECT_BYTES).unwrap();
const REQUEST_TIMEOUT: NonZeroTimeout = NonZeroTimeout::of_secs(NonZeroU64::new(120).unwrap());

const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
/// GCS automatically expires uncommitted resumable upload sessions after 7 days.
const RESUMABLE_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const RESUMABLE_ALIGNMENT: usize = 256 * 1024;
const GCS_RESUMABLE_EXPIRY: Duration = Duration::from_secs(7 * 86_400);

#[derive(Serialize, Deserialize)]
struct GcsUploadTokenPayload {
    operation_id: UploadOperationId,
    session_url: String,
    digest: [u8; 32],
    crc32c: String,
    size: u64,
    offset: u64,
    // The JSON API accepts an unaligned chunk only on the request that commits the object.
    // Keep at most one partial quantum so the token also works after a process restart.
    tail: Vec<u8>,
}

struct ExpectedStagedGcs<'a> {
    operation_id: UploadOperationId,
    digest: [u8; 32],
    crc32c: &'a str,
    size: u64,
}

enum ResumableCompletion {
    Outcome(CreateOutcome),
    Ended { status: u16, body: String },
}

/// Passive native GCS byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
#[derive(Clone)]
pub struct GcsBlobStore {
    client: HttpClient<Infrastructure>,
    endpoint: Url,
    bucket: String,
    prefix: Option<ObjectKey>,
    credentials: Arc<dyn GcsCredentialPort>,
    namespace: NamespaceId,
    gcs_namespace: ObjectNamespace,
    io: Arc<IoRegion>,
}

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/gcs-upload/v1\0");
const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/gcs-fork-upload/v1\0");

impl GcsBlobStore {
    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix {
            Some(prefix) => prefix.join(key),
            None => Ok(key.clone()),
        }
    }

    fn decode_token(&self, token: &UploadToken) -> Result<GcsUploadTokenPayload> {
        token.verify_namespace(&self.namespace)?;
        let payload: GcsUploadTokenPayload = token.body(STAGED_UPLOAD)
            .and_then(|body| serde_json::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("malformed GCS upload token".into()))?;
        if payload.crc32c.is_empty()
            || payload.tail.len() >= RESUMABLE_ALIGNMENT
            || payload.offset % RESUMABLE_ALIGNMENT as u64 != 0
            || payload.size.checked_sub(payload.offset) != Some(payload.tail.len() as u64)
        {
            return Err(Error::Unsent("GCS upload token has an invalid staged range".into()));
        }
        Ok(payload)
    }

    fn object_url(&self, physical: &ObjectKey) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Unsent("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &self.bucket, "o", physical.as_str()]);
        Ok(url)
    }

    fn upload_url(&self) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Unsent("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["upload", "storage", "v1", "b", &self.bucket, "o"]);
        Ok(url)
    }

    fn list_url(&self) -> Result<Url> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Unsent("invalid GCS endpoint URL".into()))?
            .pop_if_empty()
            .extend(["storage", "v1", "b", &self.bucket, "o"]);
        Ok(url)
    }

    async fn read_observed(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        if let Some(r) = &range {
            if r.start > r.end {
                return Err(Error::InvalidRange { key: key.to_string(), start: r.start, end: r.end, length: 0 });
            }
            if r.is_empty() {
                let meta = self.head(key, ctx).await?;
                if r.end > meta.size {
                    return Err(Error::InvalidRange { key: key.to_string(), start: r.start, end: r.end, length: meta.size });
                }
                return Ok((Bytes::new(), meta.version));
            }
        }
        let bytes_hint = range.as_ref().map_or(0, |r| r.end - r.start);
        let key = key.clone();
        let store = self.clone();
        self.io.run_async_sized(ctx, bytes_hint, async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let mut url = store.object_url(&physical)?;
            url.query_pairs_mut().append_pair("alt", "media");
            let range_header = range.as_ref().map(|r| format!("bytes={}-{}", r.start, r.end - 1));
            let headers: Vec<(&str, &str)> = range_header.as_deref().map(|v| ("range", v)).into_iter().collect();
            let response = store.send_authed(key, Method::GET, &url, Bytes::new(), &headers).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &text));
            }
            let ranges = response.headers().get_all("content-range");
            if !rtdb_blob::object::matches_read_response(range.as_ref(), status, ranges.iter().map(|value| value.as_bytes()), names_its_end(response.headers())) {
                return Err(Error::Remote { key: key.to_string(), message: "Unexpected object response status or byte range".into() });
            }
            let version = response.headers().get("x-goog-generation")
                .and_then(|value| value.to_str().ok()).filter(|generation| live_generation(generation))
                .map(|generation| PhysicalObjectVersion {
                    namespace: store.gcs_namespace.clone(),
                    key: physical.to_string(),
                    version: generation.to_owned(),
                });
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
                        length: r.start.saturating_add(bytes.len() as u64),
                    });
                }
            }
            Ok((bytes, version))
        }).await
    }

    async fn read_conditional(
        &self,
        key: &ObjectKey,
        known: Option<&Tag>,
        ctx: &ReadContext,
    ) -> Result<TaggedObject> {
        let known = known.map(conditional_generation).transpose()?.map(str::to_owned);
        let key = key.clone();
        let store = self.clone();
        let result = self.io.run_async(ctx, async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let mut url = store.object_url(&physical)?;
            url.query_pairs_mut().append_pair("alt", "media");
            if let Some(generation) = &known {
                url.query_pairs_mut().append_pair("ifGenerationNotMatch", generation);
            }
            let response = store.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            if status == 304 && known.is_some() {
                return Ok(TaggedObject::Unchanged);
            }
            if !response.status().is_success() {
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &text));
            }
            let ranges = response.headers().get_all("content-range");
            if !rtdb_blob::object::matches_read_response(None, status, ranges.iter().map(|value| value.as_bytes()), names_its_end(response.headers())) {
                return Err(Error::Remote { key: key.to_string(), message: "Unexpected object response status or byte range".into() });
            }
            let generation = response.headers().get("x-goog-generation")
                .and_then(|value| value.to_str().ok()).map(str::to_owned);
            let tag = tag_for_generation(generation, key)?;
            let bytes = response.bytes().await.map_err(|error| Error::Remote {
                key: key.to_string(),
                message: error.to_string(),
            })?;
            Ok(TaggedObject::Changed(bytes, tag))
        }).await;
        // A missing result remains an error until the I/O region has checked the lease.
        match result {
            Err(Error::MissingObject(_)) => Ok(TaggedObject::Missing),
            result => result,
        }
    }

    async fn listing_page(
        &self,
        key: &ObjectKey,
        listing: Listing,
        physical_prefix: Option<&str>,
        continuation: Option<&ListContinuation>,
    ) -> Result<(Vec<JsonObject<GcsListedObject>>, Option<ListContinuation>)> {
        let mut url = self.list_url()?;
        let limit = match listing {
            Listing::Current(n) | Listing::Versions(n) => Some(n.clamp(1, 1000)),
            Listing::Retirement => None,
        };
        {
            let mut query = url.query_pairs_mut();
            if matches!(listing, Listing::Versions(_) | Listing::Retirement) {
                query.append_pair("versions", "true");
            }
            if let Some(limit) = limit {
                query.append_pair("maxResults", &limit.to_string());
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
        if status != 200 {
            let text = refusal_text(key, response).await?;
            return Err(map_listing_status(key, status, &text));
        }
        let JsonObject(page): JsonObject<GcsListResponse> = response.json().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        page.into_page(key, physical_prefix, continuation, limit)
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
        if url.origin() != self.endpoint.origin() || !url.username().is_empty()
            || url.password().is_some() || url.fragment().is_some()
        {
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
    client.stream(request, REQUEST_TIMEOUT, MAXIMUM_RESPONSE_BYTES).await
}

pub(crate) async fn open_provider(
    config: &GcsConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn GcsCredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<OpenedProvider> {
    let (store, profile) = open_probed(config, client, credentials, io).await?;
    // The provider's one PUT carries no client barrier: the lease space mounts the leaf itself.
    OpenedProvider::from_probed(profile, store.clone(), store, storage_root)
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

async fn open_probed(
    config: &GcsConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn GcsCredentialPort>,
    io: Arc<IoRegion>,
) -> Result<(Arc<GcsBlobStore>, ProviderProfile)> {
    if config.project_id.is_empty() || config.bucket.is_empty() {
        return Err(Error::probe_refused("gcs", "GCS requires a nonempty project_id and bucket"));
    }
    let prefix = config.object_prefix(&StorageRoot::root())?;
    let endpoint = resolve_endpoint(config.endpoint.as_deref())?;
    client.admit_origin(endpoint.as_str()).map_err(|error| Error::probe_refused("gcs", error.to_string()))?;

    let mut meta_url = endpoint.clone();
    meta_url
        .path_segments_mut()
        .map_err(|_| Error::probe_refused("gcs", "invalid GCS endpoint path"))?
        .pop_if_empty()
        .extend(["storage", "v1", "b", &config.bucket]);
    let bucket = config.bucket.clone();
    let probe_credentials = credentials.clone();
    let probe_client = client.clone();
    let bucket_meta: GcsBucketMeta = io.run_async(&ReadContext::foreground(), async move {
        let cred = probe_credentials
            .credential()
            .await
            .map_err(|error| Error::probe_refused("gcs", format!("credential probe failed: {error}")))?;
        let response = send_gcs_request(&probe_client, &cred, Method::GET, &meta_url, Bytes::new(), &[]).await
            .map_err(|error| Error::probe_refused("gcs", format!("bucket probe failed: {error}")))?;
        if !response.status().is_success() {
            return Err(Error::probe_refused(
                "gcs",
                format!("bucket {} probe returned HTTP {}", bucket, response.status().as_u16()),
            ));
        }
        response
            .json()
            .await
            .map_err(|error| Error::probe_refused("gcs", format!("invalid bucket metadata: {error}")))
    }).await?;

    let location = bucket_meta
        .location
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| "unknown".into());
    let is_versioned = bucket_meta.versioning.is_some_and(|v| v.enabled);
    let has_retention = bucket_meta
        .object_retention
        .is_some_and(|retention| retention.mode.as_deref() == Some("Enabled"));

    let namespace = NamespaceId::from_probe(format!(
        "gcs:{}:{}:{}:{}",
        endpoint, config.project_id, location, config.bucket
    ));
    let gcs_namespace = ObjectNamespace {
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
            Holds::None { observed: "gcs:object-retention:disabled".into() }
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
struct GcsObjectRetention {
    #[serde(default)]
    retain_until_time: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObjectMeta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    bucket: Option<String>,
    size: Option<String>,
    generation: Option<String>,
    #[serde(default)]
    crc32c: Option<String>,
    #[serde(default)]
    metadata: Option<BTreeMap<String, String>>,
}

impl GcsObjectMeta {
    fn upload_op(&self) -> Option<UploadOperationId> {
        self.metadata
            .as_ref()
            .and_then(|map| map.get(UPLOAD_OPERATION_METADATA_KEY))
            .and_then(|raw| UploadOperationId::parse_hex(raw))
    }

    fn matches_scope(&self, bucket: &str, physical: &ObjectKey) -> bool {
        self.bucket.as_deref().is_none_or(|found| found == bucket)
            && self.name.as_deref().is_none_or(|found| found == physical.as_str())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListedObject {
    name: String,
    generation: String,
    size: Option<String>,
    #[serde(default)]
    temporary_hold: Option<bool>,
    #[serde(default)]
    retention_expiration_time: Option<String>,
    #[serde(default)]
    retention: Option<JsonObject<GcsObjectRetention>>,
    #[serde(default)]
    time_deleted: Option<String>,
}

impl GcsListedObject {
    fn hold_until(&self) -> Option<Timestamp> {
        let bucket_until = self
            .retention_expiration_time
            .as_deref()
            .and_then(parse_rfc3339_micros);
        let object_until = self
            .retention
            .as_ref()
            .and_then(|JsonObject(retention)| retention.retain_until_time.as_deref())
            .and_then(parse_rfc3339_micros);
        match (bucket_until, object_until) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListResponse {
    kind: String,
    #[serde(default)]
    items: Vec<JsonObject<GcsListedObject>>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default, deserialize_with = "listed_token")]
    next_page_token: Option<String>,
}

fn listed_token<'de, D: serde::Deserializer<'de>>(field: D) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(field).map(Some)
}

impl GcsListResponse {
    fn into_page(
        self, key: &ObjectKey, prefix: Option<&str>, after: Option<&ListContinuation>, limit: Option<usize>,
    ) -> Result<(Vec<JsonObject<GcsListedObject>>, Option<ListContinuation>)> {
        if self.kind != "storage#objects" || !self.prefixes.is_empty()
            || limit.is_some_and(|max| self.items.len() > max)
            || self.items.iter().any(|JsonObject(item)| item.name.is_empty() || !item.name.starts_with(prefix.unwrap_or_default())
                || !live_generation(&item.generation))
        {
            return Err(Error::Remote {
                key: key.to_string(),
                message: "GCS listing lacks a bounded inventory of named generations in the requested scope".into(),
            });
        }
        let next = self.next_page_token.map(ListContinuation::new);
        if next.as_ref().is_some_and(|token| token.as_str().is_empty() || Some(token) == after) {
            return Err(Error::Remote { key: key.to_string(), message: "GCS listing did not advance".into() });
        }
        Ok((self.items, next))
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

/// Serde also accepts positional arrays for derived structs. GCS records have named fields.
struct JsonObject<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: serde::Deserializer<'de>>(field: D) -> std::result::Result<Self, D::Error> {
        struct Fields<T>(std::marker::PhantomData<T>);

        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Fields<T> {
            type Value = JsonObject<T>;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a GCS JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(JsonObject)
            }
        }

        field.deserialize_map(Fields(std::marker::PhantomData))
    }
}

fn gcs_child_name(raw: &serde_json::value::RawValue) -> Option<String> {
    #[derive(Deserialize)]
    struct NamedObject { name: String }

    serde_json::from_str::<JsonObject<NamedObject>>(raw.get()).ok().map(|JsonObject(object)| object.name)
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

fn gcs_size(size: Option<&str>, key: &ObjectKey) -> Result<u64> {
    size.and_then(|size| size.parse().ok()).ok_or_else(|| Error::invalid_object_size(key))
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
        return Err(Error::Unsent("GCS conditional writes require a live generation".into()));
    }
    Ok(&tag.0)
}

fn is_missing_bucket(body: &str) -> bool {
    let lower = body.to_ascii_lowercase();
    lower.contains("bucket does not exist") || lower.contains("no such bucket")
}

#[derive(Deserialize)]
struct GcsRefusal {
    error: GcsRefusalReason,
}

#[derive(Deserialize)]
struct GcsRefusalReason {
    code: u16,
    message: String,
    #[serde(default)]
    errors: Vec<GcsRefusalItem>,
}

#[derive(Deserialize)]
struct GcsRefusalItem {
    reason: String,
}

/// Whether the body of a `404` is the store's own word that the object is not there. A `404` with any other body, or with none,
/// says nothing about the object: the bucket may be missing, or something on the way may have answered.
/// The reference of the JSON API shows `Not Found` for a missing object. The service also names the object, and it answers a
/// download with that sentence alone. The reason `notFound` is of the same form for every kind of resource, so it is needed
/// where reasons are given, and it does not suffice.
fn says_missing_object(body: &str) -> bool {
    let names_an_object = |message: &str| message.starts_with("No such object: ");
    match serde_json::from_str::<GcsRefusal>(body) {
        Ok(GcsRefusal { error }) => error.code == 404
            && error.errors.iter().all(|item| item.reason == "notFound")
            && (error.message == "Not Found" || names_an_object(&error.message)),
        Err(_) => names_an_object(body),
    }
}

/// The text of a refusal. It alone tells a missing object from a missing container, so a `404` whose text was not read says neither.
/// Nor is a success that was cut an answer. The status of any other refusal says enough.
async fn refusal_text(key: &ObjectKey, response: HttpStream) -> Result<String> {
    let status = response.status().as_u16();
    match response.text().await {
        Ok(text) => Ok(text),
        Err(error) if status == 404 || status < 300 => {
            Err(Error::Remote { key: key.to_string(), message: format!("HTTP {status} whose body was not read: {error}") })
        }
        Err(_) => Ok(String::new()),
    }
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

fn map_read_status(key: &ObjectKey, status: u16, body: &str) -> Error {
    if status == 404 && !says_missing_object(body) {
        return Error::Remote { key: key.to_string(), message: format!("HTTP 404 that names no missing object: {body}") };
    }
    map_status(key, status, body)
}

/// The error of a listing that was refused. A listing asks about the bucket, so its `404` is never about an object.
fn map_listing_status(key: &ObjectKey, status: u16, body: &str) -> Error {
    if status == 404 {
        return Error::Remote { key: key.to_string(), message: format!("HTTP 404 to a listing: {body}") };
    }
    map_status(key, status, body)
}

/// The error of a failed write or cancellation. A `503` or `408` may follow the write it answers,
/// so unlike a throttled read it proves nothing. A `404` on an upload/replace/session call names
/// a missing bucket or ended session rather than a conditional conflict.
fn map_write_status(key: &ObjectKey, status: u16, body: &str) -> Error {
    match status {
        404 | 408 | 503 => Error::Remote { key: key.to_string(), message: format!("HTTP {status}: {body}") },
        _ => map_status(key, status, body),
    }
}

#[async_trait]
impl BlobStore for GcsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let mut url = store.upload_url()?;
            url.query_pairs_mut()
                .append_pair("uploadType", "media")
                .append_pair("name", physical.as_str())
                .append_pair("ifGenerationMatch", "0");
            let response = store
                .send_authed(key, Method::POST, &url, bytes, &[("content-type", "application/octet-stream")])
                .await?;
            let status = response.status().as_u16();
            if status == 412 {
                return Ok(CreateOutcome::Occupied);
            }
            if !response.status().is_success() {
                let text = refusal_text(key, response).await?;
                return Err(map_write_status(key, status, &text));
            }
            let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
                key: key.to_string(),
                message: error.to_string(),
            })?;
            Ok(CreateOutcome::Created(gcs_tag(&meta, key)?))
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let key = key.clone();
        let tag = tag.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let tag = &tag;
            let generation = conditional_generation(tag)?;
            let physical = store.physical_key(key)?;
            let mut url = store.upload_url()?;
            url.query_pairs_mut()
                .append_pair("uploadType", "media")
                .append_pair("name", physical.as_str())
                .append_pair("ifGenerationMatch", generation);
            let response = store
                .send_authed(key, Method::POST, &url, bytes, &[("content-type", "application/octet-stream")])
                .await?;
            let status = response.status().as_u16();
            if status == 412 {
                return Ok(ReplaceOutcome::Conflict);
            }
            if !response.status().is_success() {
                let text = refusal_text(key, response).await?;
                return Err(map_write_status(key, status, &text));
            }
            let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
                key: key.to_string(),
                message: error.to_string(),
            })?;
            Ok(ReplaceOutcome::Replaced(gcs_tag(&meta, key)?))
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let key = key.clone();
        let tag = tag.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let tag = &tag;
            let generation = conditional_generation(tag)?;
            let physical = store.physical_key(key)?;
            let mut url = store.object_url(&physical)?;
            url.query_pairs_mut().append_pair("ifGenerationMatch", generation);
            let response = store.send_authed(key, Method::DELETE, &url, Bytes::new(), &[]).await?;
            match response.status().as_u16() {
                200 | 204 => Ok(DeleteOutcome::Deleted),
                412 => Ok(DeleteOutcome::Conflict),
                404 => {
                    let text = refusal_text(key, response).await?;
                    if says_missing_object(&text) {
                        Ok(DeleteOutcome::Missing)
                    } else {
                        Err(map_write_status(key, 404, &text))
                    }
                }
                status => {
                    let text = refusal_text(key, response).await?;
                    Err(map_write_status(key, status, &text))
                }
            }
        }).await
    }

    async fn read(
        &self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext,
    ) -> Result<Bytes> {
        self.read_observed(key, range, ctx).await.map(|(bytes, _)| bytes)
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.head_raw(key, ctx).await.map(|(meta, _)| meta)
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        match self.read_conditional(key, None, ctx).await? {
            TaggedObject::Changed(bytes, tag) => Ok(Some((bytes, tag))),
            TaggedObject::Missing => Ok(None),
            TaggedObject::Unchanged => Err(session_error(key, "unconditional GCS read returned no body")),
        }
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.read_conditional(key, Some(known), ctx).await
    }

    /// Single paged-listing helper for GCS (Pass L §3.1, I01-29).
    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let prefix = prefix.cloned();
        let continuation = continuation.cloned();
        let store = self.clone();
        self.io.run_async(ctx, async move {
            let prefix = prefix.as_ref();
            let continuation = continuation.as_ref();
            let physical_prefix = ObjectKey::provider_directory_prefix(store.prefix.as_ref(), prefix)?;
            let err_key = prefix.cloned().map_or_else(|| ObjectKey::new("list"), Ok)?;
            let (items, next) = store.listing_page(
                &err_key, Listing::Current(limit), physical_prefix.as_deref(), continuation,
            ).await?;
            let mut entries = Vec::new();
            for JsonObject(item) in items {
                let raw_name = Some(item.name.as_str());
                let Some(logical) = ObjectKey::from_provider_listing(raw_name, store.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
                let tag = Tag(item.generation.clone());
                let size = gcs_size(item.size.as_deref(), &logical)?;
                let version = Some(PhysicalObjectVersion {
                    namespace: store.gcs_namespace.clone(),
                    key: item.name,
                    version: item.generation,
                });
                entries.push(BlobMeta { key: logical, size, tag, sha256: None, version });
            }
            Ok(ListPage { entries, next })
        }).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let prefix = prefix.clone();
        let store = self.clone();
        self.io.run_async(ctx, async move {
            let prefix = &prefix;
            let directory = format!("{}/", store.physical_key(prefix)?.as_str());
            let (limit, continuation) = request.provider_page(const { NonZeroUsize::new(1_000).unwrap() }, prefix)?;
            let mut url = store.list_url()?;
            url.query_pairs_mut().append_pair("prefix", &directory).append_pair("delimiter", "/")
                .append_pair("maxResults", &limit.to_string()).append_pair("fields", "kind,items(name),prefixes,nextPageToken");
            if let Some(continuation) = continuation {
                url.query_pairs_mut().append_pair("pageToken", continuation.as_str());
            }
            let response = store.send_authed(prefix, Method::GET, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            if status != 200 {
                let text = refusal_text(prefix, response).await?;
                return Err(map_listing_status(prefix, status, &text));
            }
            let page: GcsChildResponse = response.json().await.map_err(|error| Error::Remote {
                key: prefix.to_string(), message: error.to_string(),
            })?;
            let entries = page.items.iter().map(|name| ProviderChild::Object(name.as_deref()))
                .chain(page.prefixes.iter().map(|name| ProviderChild::Prefix(name.as_deref())));
            Ok(ChildPage::from_provider_entries(
                entries, prefix, store.prefix.as_ref(),
                &directory, limit, page.tail, page.missing_names,
            ))
        }).await
    }

    /// Initiates a create-only GCS resumable upload session (`ifGenerationMatch=0`), binding it
    /// to a fresh [`UploadOperationId`] in custom object metadata while keeping bytes invisible
    /// until [`Self::complete`].
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let operation_id = UploadOperationId::mint();
            let session_url = store.begin_resumable(key, operation_id).await?;
            let (digest, crc32c, offset, tail) = match store.upload_chunks(key, &session_url, payload).await {
                Ok(uploaded) => uploaded,
                Err(upload) => return match store.cancel_resumable(key, &session_url).await {
                    Ok(_) => Err(upload),
                    Err(abort) => Err(Error::MultipartAbort { upload: Box::new(upload), abort: Box::new(abort) }),
                },
            };
            let opaque = serde_json::to_vec(&GcsUploadTokenPayload {
                operation_id,
                session_url: session_url.into(),
                digest,
                crc32c,
                size: offset + tail.len() as u64,
                offset,
                tail: tail.to_vec(),
            }).map_err(|error| Error::Task(error.to_string()))?;
            Ok(UploadToken::mint(store.namespace.clone(), key.clone(), STAGED_UPLOAD, &opaque))
        }).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let GcsUploadTokenPayload { operation_id, session_url, digest, crc32c, size, offset, tail } =
            self.decode_token(token)?;
        let url = self.session_url(token.key(), &session_url)?;
        let key = token.key().clone();
        let store = self.clone();
        let tail = Bytes::from(tail);
        let crc32c_for_send = crc32c.clone();
        let completion = self.io.run_async(&ReadContext::foreground(), async move {
            let expected = ExpectedStagedGcs {
                operation_id,
                digest,
                crc32c: &crc32c_for_send,
                size,
            };
            store.complete_resumable_once(&key, &url, offset, tail, &expected).await
        }).await?;
        match completion {
            ResumableCompletion::Outcome(outcome) => Ok(outcome),
            ResumableCompletion::Ended { status, body } => {
                let expected = ExpectedStagedGcs {
                    operation_id,
                    digest,
                    crc32c: &crc32c,
                    size,
                };
                self.settle_ended_upload(token.key(), &expected, status, &body).await
            }
        }
    }

    /// Cancels or confirms the end of the exact GCS resumable session via DELETE.
    /// Only explicit revocation or an exact owned completion supplies terminal evidence.
    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let payload = self.decode_token(token)?;
        let url = self.session_url(token.key(), &payload.session_url)?;
        let key = token.key().clone();
        let store = self.clone();
        let cancel = self.io.run_async(&ReadContext::foreground(), async move {
            store.cancel_resumable(&key, &url).await
        }).await?;
        match cancel {
            GcsCancelResult::Revoked => Ok(AbortOutcome::Revoked),
            GcsCancelResult::Unconfirmed => match self.completed(token).await? {
                Some(meta) => Ok(AbortOutcome::AlreadyEnded { completed: Some(meta) }),
                None => Ok(AbortOutcome::Unconfirmed),
            },
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let payload = self.decode_token(token)?;
        let expected = ExpectedStagedGcs {
            operation_id: payload.operation_id,
            digest: payload.digest,
            crc32c: &payload.crc32c,
            size: payload.size,
        };
        self.verify_owned_upload(token.key(), &expected).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let session_url = store.begin_resumable(key, UploadOperationId::from_uuid(id.0)).await?;
            Ok(ForkUploadToken::mint(id, store.namespace.clone(), key.clone(), FORK_UPLOAD, session_url.as_str().as_bytes()))
        }).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let session_url = self.fork_session(token)?;
        let key = token.key().clone();
        let operation_id = UploadOperationId::from_uuid(token.id().0);
        let store = self.clone();
        let (completion, digest, crc32c, size) = self.io.run_async(&ReadContext::foreground(), async move {
            let (digest, crc32c, offset, tail) = store.upload_chunks(&key, &session_url, payload).await?;
            let size = offset + tail.len() as u64;
            expected.check(&key, digest, size)?;
            let staged = ExpectedStagedGcs { operation_id, digest, crc32c: &crc32c, size };
            let completion = store.complete_resumable_once(&key, &session_url, offset, tail, &staged).await?;
            Ok((completion, digest, crc32c, size))
        }).await?;
        let outcome = match completion {
            ResumableCompletion::Outcome(outcome) => Ok(outcome),
            ResumableCompletion::Ended { status, body } => {
                let staged = ExpectedStagedGcs { operation_id, digest, crc32c: &crc32c, size };
                self.settle_ended_upload(token.key(), &staged, status, &body).await
            }
        }?;
        Ok(token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let token = token.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let token = &token;
            let session_url = store.fork_session(token)?;
            match store.cancel_resumable(token.key(), &session_url).await? {
                GcsCancelResult::Revoked => Ok(token.reply((), ForkCancellation::Fenced)),
                GcsCancelResult::Unconfirmed => Ok(token.reply((), ForkCancellation::Unconfirmed)),
            }
        }).await
    }

    async fn completed_fork(
        &self,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        let _ = self.fork_session(token)?;
        let ctx = ReadContext::foreground();
        let (meta, raw) = match self.head_raw(token.key(), &ctx).await {
            Ok(found) => found,
            Err(Error::MissingObject(_)) => return Ok(token.reply(expected, None)),
            Err(error) => return Err(error),
        };
        if raw.upload_op() != Some(UploadOperationId::from_uuid(token.id().0))
            || expected.length.is_some_and(|length| meta.size != length)
        {
            return Ok(token.reply(expected, None));
        }
        let Some((bytes, tag)) = self.get_tagged(token.key(), &ctx).await? else {
            return Ok(token.reply(expected, None));
        };
        if tag != meta.tag || expected.check(token.key(), sha256(&bytes), bytes.len() as u64).is_err() {
            return Ok(token.reply(expected, None));
        }
        Ok(token.reply(expected, Some(meta)))
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

impl GcsBlobStore {
    async fn head_raw(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<(BlobMeta, GcsObjectMeta)> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(ctx, async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let url = store.object_url(&physical)?;
            let response = store.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &text));
            }
            let meta: GcsObjectMeta = response.json().await.map_err(|error| Error::Remote {
                key: key.to_string(),
                message: error.to_string(),
            })?;
            if !meta.matches_scope(&store.bucket, &physical) {
                return Err(session_error(key, "GCS object metadata does not match bucket or key"));
            }
            let size = gcs_size(meta.size.as_deref(), key)?;
            let tag = gcs_tag(&meta, key)?;
            let version = meta.generation.clone().map(|generation| PhysicalObjectVersion {
                namespace: store.gcs_namespace.clone(),
                key: physical.as_str().to_owned(),
                version: generation,
            });
            Ok((BlobMeta { key: key.clone(), size, tag, sha256: None, version }, meta))
        }).await
    }

    /// Returns `Ok(Some(meta))` iff the current object at `key` was created by THIS exact
    /// upload operation (`rtdb_upload_op`, `size`, `crc32c`, and full `get_tagged` SHA-256).
    async fn verify_owned_upload(
        &self,
        key: &ObjectKey,
        expected: &ExpectedStagedGcs<'_>,
    ) -> Result<Option<BlobMeta>> {
        let ctx = ReadContext::foreground();
        let (meta, raw) = match self.head_raw(key, &ctx).await {
            Ok(found) => found,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if meta.size != expected.size
            || raw.upload_op() != Some(expected.operation_id)
            || raw.crc32c.as_deref() != Some(expected.crc32c)
        {
            return Ok(None);
        }
        let Some((bytes, tag)) = self.get_tagged(key, &ctx).await? else {
            return Ok(None);
        };
        if tag != meta.tag || bytes.len() as u64 != expected.size || sha256(&bytes) != expected.digest {
            return Ok(None);
        }
        Ok(Some(meta))
    }

    /// Settles an ended GCS resumable session (`404`/`410`) by gathering provider-specific
    /// metadata, CRC32C, generation stability, and SHA-256 evidence and delegating classification
    /// to [`settle_ended_upload_observation`] (`rtdb_blob::upload::settle_staged_upload`).
    async fn settle_ended_upload(
        &self,
        key: &ObjectKey,
        expected: &ExpectedStagedGcs<'_>,
        status: u16,
        body: &str,
    ) -> Result<CreateOutcome> {
        let ctx = ReadContext::foreground();
        let (observation, absent_message) = match self.head_raw(key, &ctx).await {
            Err(Error::MissingObject(_)) => (
                EndedUploadObservation::Absent,
                format!("GCS resumable upload session ended (HTTP {status}) and object is absent: {body}"),
            ),
            Err(error) => return Err(error),
            Ok((meta, raw)) => {
                if meta.size != expected.size
                    || raw.crc32c.as_deref().is_some_and(|crc| crc != expected.crc32c)
                {
                    (
                        EndedUploadObservation::Present {
                            tag: meta.tag,
                            content_matches: false,
                            operation_matches: false,
                        },
                        String::new(),
                    )
                } else {
                    match self.get_tagged(key, &ctx).await? {
                        None => (
                            EndedUploadObservation::Absent,
                            format!(
                                "GCS resumable upload session ended (HTTP {status}) and object disappeared during read-back"
                            ),
                        ),
                        Some((_, tag)) if tag != meta.tag => (
                            EndedUploadObservation::Absent,
                            "GCS object generation changed during ended-session verification".into(),
                        ),
                        Some((bytes, _)) => {
                            let content_matches = bytes.len() as u64 == expected.size
                                && sha256(&bytes) == expected.digest;
                            let operation_matches = raw.upload_op() == Some(expected.operation_id)
                                && raw.crc32c.as_deref() == Some(expected.crc32c);
                            (
                                EndedUploadObservation::Present {
                                    tag: meta.tag,
                                    content_matches,
                                    operation_matches,
                                },
                                String::new(),
                            )
                        }
                    }
                }
            }
        };
        settle_ended_upload_observation(
            key,
            observation,
            format!(
                "GCS resumable upload session ended for {key} (HTTP {status}) without creating the occupying object"
            ),
            absent_message,
        )
    }

    fn verify_finalized_meta(
        &self,
        meta: &GcsObjectMeta,
        physical: &ObjectKey,
        key: &ObjectKey,
        expected: &ExpectedStagedGcs<'_>,
    ) -> Result<Tag> {
        if !meta.matches_scope(&self.bucket, physical) {
            return Err(session_error(key, "GCS finalized object does not match bucket or key"));
        }
        if gcs_size(meta.size.as_deref(), key)? != expected.size {
            return Err(session_error(key, "GCS finalized a different size from the staged object"));
        }
        if meta.crc32c.as_deref() != Some(expected.crc32c) {
            return Err(session_error(key, "GCS finalized object crc32c does not match staged payload"));
        }
        if meta.upload_op() != Some(expected.operation_id) {
            return Err(session_error(key, "GCS finalized object operation metadata does not match upload token"));
        }
        gcs_tag(meta, key)
    }

    fn fork_session(&self, token: &ForkUploadToken) -> Result<Url> {
        token.verify_namespace(&self.namespace)?;
        let raw = token.body(FORK_UPLOAD)
            .and_then(|body| std::str::from_utf8(body).ok())
            .ok_or_else(|| session_error(token.key(), "invalid fork resumable handle"))?;
        self.session_url(token.key(), raw)
    }

    async fn begin_resumable(&self, key: &ObjectKey, operation_id: UploadOperationId) -> Result<Url> {
        let physical = self.physical_key(key)?;
        let mut url = self.upload_url()?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("name", physical.as_str())
            .append_pair("ifGenerationMatch", "0");
        let body = serde_json::to_vec(&serde_json::json!({
            "metadata": {
                UPLOAD_OPERATION_METADATA_KEY: operation_id.as_hex(),
            }
        }))
        .map_err(|error| Error::Unsent(error.to_string()))?;
        let response = self
            .send_authed(
                key,
                Method::POST,
                &url,
                Bytes::from(body),
                &[
                    ("content-type", "application/json; charset=UTF-8"),
                    ("x-upload-content-type", "application/octet-stream"),
                ],
            )
            .await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = refusal_text(key, response).await?;
            return Err(map_write_status(key, status, &text));
        }
        let location = response.headers().get("location").and_then(|value| value.to_str().ok())
            .ok_or_else(|| session_error(key, "GCS resumable initiation returned no Location header"))?;
        self.session_url(key, location)
    }

    async fn upload_chunks(
        &self,
        key: &ObjectKey,
        url: &Url,
        payload: StagePayload,
    ) -> Result<([u8; 32], String, u64, Bytes)> {
        let mut digest = Sha256::new();
        let mut crc = Crc32c::new();
        let mut offset = 0;
        let mut tail = Bytes::new();
        match payload {
            StagePayload::Bytes(bytes) => {
                for chunk in bytes.chunks(RESUMABLE_CHUNK_BYTES) {
                    digest.update(chunk);
                    crc.update(chunk);
                    let (aligned, rest) = chunk.split_at(chunk.len() / RESUMABLE_ALIGNMENT * RESUMABLE_ALIGNMENT);
                    if !aligned.is_empty() {
                        offset = self.put_chunk(key, url, offset, bytes.slice_ref(aligned)).await?;
                    }
                    if !rest.is_empty() {
                        tail = Bytes::copy_from_slice(rest);
                    }
                }
            }
            StagePayload::File(path) => {
                let mut file = File::open(&path).await.map_err(|error| Error::io(&path, error))?;
                let mut chunk = Vec::with_capacity(RESUMABLE_CHUNK_BYTES);
                loop {
                    chunk.clear();
                    (&mut file).take(RESUMABLE_CHUNK_BYTES as u64).read_to_end(&mut chunk).await
                        .map_err(|error| Error::io(&path, error))?;
                    if chunk.is_empty() { break; }
                    digest.update(&chunk);
                    crc.update(&chunk);
                    let (aligned, rest) = chunk.split_at(chunk.len() / RESUMABLE_ALIGNMENT * RESUMABLE_ALIGNMENT);
                    if !aligned.is_empty() {
                        offset = self.put_chunk(key, url, offset, Bytes::copy_from_slice(aligned)).await?;
                    }
                    if !rest.is_empty() {
                        tail = Bytes::copy_from_slice(rest);
                        break;
                    }
                }
            }
        }
        Ok((digest.finalize().into(), crc.finalize_base64(), offset, tail))
    }

    async fn put_chunk(&self, key: &ObjectKey, url: &Url, mut offset: u64, mut bytes: Bytes) -> Result<u64> {
        let end = offset + bytes.len() as u64;
        while offset < end {
            let range = format!("bytes {offset}-{}/*", end - 1);
            let response = self.send_authed(key, Method::PUT, url, bytes.clone(), &[("content-range", &range)]).await?;
            let status = response.status().as_u16();
            if status != 308 {
                let text = refusal_text(key, response).await?;
                return Err(map_write_status(key, status, &text));
            }
            let acknowledged = response.headers().get("range")
                .and_then(|value| value.to_str().ok())
                .and_then(|range| range.strip_prefix("bytes=0-"))
                .and_then(|last| last.parse::<u64>().ok())
                .and_then(|last| last.checked_add(1))
                .filter(|&next| offset < next && next <= end && next % RESUMABLE_ALIGNMENT as u64 == 0)
                .ok_or_else(|| session_error(key, "GCS did not acknowledge an advancing staged offset"))?;
            bytes = bytes.slice((acknowledged - offset) as usize..);
            offset = acknowledged;
        }
        Ok(offset)
    }

    async fn complete_resumable_once(
        &self,
        key: &ObjectKey,
        url: &Url,
        offset: u64,
        tail: Bytes,
        expected: &ExpectedStagedGcs<'_>,
    ) -> Result<ResumableCompletion> {
        let physical = self.physical_key(key)?;
        let size = offset + tail.len() as u64;
        let range = if tail.is_empty() {
            format!("bytes */{size}")
        } else {
            format!("bytes {offset}-{}/{size}", size - 1)
        };
        let length = tail.len().to_string();
        let response = match self.send_authed(
            key, Method::PUT, url, tail,
            &[("content-length", &length), ("content-range", &range)],
        ).await {
            Ok(response) => response,
            Err(error) => {
                if error.is_unknown_write() {
                    if let Some(outcome) = self.probe_resumable(key, &physical, url, expected).await {
                        return Ok(ResumableCompletion::Outcome(outcome));
                    }
                }
                return Err(error);
            }
        };
        let status = response.status().as_u16();
        if status == 412 {
            return Ok(ResumableCompletion::Outcome(CreateOutcome::Occupied));
        }
        if matches!(status, 404 | 410) {
            let text = refusal_text(key, response).await?;
            if status == 404 && is_missing_bucket(&text) {
                return Err(map_write_status(key, status, &text));
            }
            return Ok(ResumableCompletion::Ended { status, body: text });
        }
        if !response.status().is_success() {
            let text = refusal_text(key, response).await?;
            let error = map_write_status(key, status, &text);
            if error.is_unknown_write() {
                if let Some(outcome) = self.probe_resumable(key, &physical, url, expected).await {
                    return Ok(ResumableCompletion::Outcome(outcome));
                }
            }
            return Err(error);
        }
        let meta: GcsObjectMeta = match response.json().await {
            Ok(meta) => meta,
            Err(error) => {
                if let Some(outcome) = self.probe_resumable(key, &physical, url, expected).await {
                    return Ok(ResumableCompletion::Outcome(outcome));
                }
                return Err(Error::Remote {
                    key: key.to_string(),
                    message: error.to_string(),
                });
            }
        };
        let tag = self.verify_finalized_meta(&meta, &physical, key, expected)?;
        Ok(ResumableCompletion::Outcome(CreateOutcome::Created(tag)))
    }

    /// Queries the status of a GCS resumable session via `Content-Range: bytes */*` after an
    /// ambiguous finalization reply. Settles `Created` only on `200`/`201` with verified bucket,
    /// key, size, `crc32c`, `rtdb_upload_op`, and live generation `> 0`; settles `Occupied` on
    /// `412 Precondition Failed`; leaves `308`, `404`/`410`, missing/mismatched digests or
    /// operation metadata, or transport errors as `None` so the caller preserves the unknown
    /// write outcome for full SHA-256 read-back.
    async fn probe_resumable(
        &self,
        key: &ObjectKey,
        physical: &ObjectKey,
        url: &Url,
        expected: &ExpectedStagedGcs<'_>,
    ) -> Option<CreateOutcome> {
        let response = self
            .send_authed(
                key,
                Method::PUT,
                url,
                Bytes::new(),
                &[("content-length", "0"), ("content-range", "bytes */*")],
            )
            .await
            .ok()?;
        let status = response.status().as_u16();
        if status == 412 {
            return Some(CreateOutcome::Occupied);
        }
        if !matches!(status, 200 | 201) {
            return None;
        }
        let meta: GcsObjectMeta = response.json().await.ok()?;
        let tag = self.verify_finalized_meta(&meta, physical, key, expected).ok()?;
        Some(CreateOutcome::Created(tag))
    }

    /// Classifies GCS `DELETE <session_uri>`:
    /// - `499`: GCS actively cancelled an open resumable session (`Revoked`).
    /// Missing sessions, precondition failures and generic successes cannot fence
    /// an in-flight completion. Missing buckets remain provider errors.
    async fn cancel_resumable(&self, key: &ObjectKey, url: &Url) -> Result<GcsCancelResult> {
        let response = self.send_authed(key, Method::DELETE, url, Bytes::new(), &[]).await?;
        match response.status().as_u16() {
            499 => Ok(GcsCancelResult::Revoked),
            404 => {
                let text = refusal_text(key, response).await?;
                if is_missing_bucket(&text) {
                    return Err(map_write_status(key, 404, &text));
                }
                Ok(GcsCancelResult::Unconfirmed)
            }
            410 | 412 => Ok(GcsCancelResult::Unconfirmed),
            _ if response.status().is_success() => Ok(GcsCancelResult::Unconfirmed),
            status => {
                let text = refusal_text(key, response).await?;
                Err(map_write_status(key, status, &text))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GcsCancelResult {
    Revoked,
    Unconfirmed,
}

fn session_error(key: &ObjectKey, message: &str) -> Error {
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
        self.read_observed(key, range, &ReadContext::foreground()).await
    }

    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
    ) -> Result<VersionPage> {
        let prefix = prefix.cloned();
        let continuation = continuation.cloned();
        let store = self.clone();
        self.io.run_async(&ReadContext::background(), async move {
            let prefix = prefix.as_ref();
            let continuation = continuation.as_ref();
            let physical_prefix = ObjectKey::provider_directory_prefix(store.prefix.as_ref(), prefix)?;
            let err_key = prefix.cloned().map_or_else(|| ObjectKey::new("versions"), Ok)?;
            let (items, next) = store.listing_page(
                &err_key, Listing::Versions(limit), physical_prefix.as_deref(), continuation,
            ).await?;
            let mut entries = Vec::new();
            for JsonObject(item) in items {
                let raw_name = Some(item.name.as_str());
                let Some(logical) = ObjectKey::from_provider_listing(raw_name, store.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
                let size = gcs_size(item.size.as_deref(), &logical)?;
                let is_latest = item.time_deleted.is_none();
                entries.push(VersionEntry {
                    key: logical,
                    version: PhysicalObjectVersion {
                        namespace: store.gcs_namespace.clone(),
                        key: item.name,
                        version: item.generation,
                    },
                    size,
                    is_latest,
                    is_delete_marker: false,
                });
            }
            Ok(VersionPage { entries, next })
        }).await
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
        let key = key.clone();
        let version = version.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            if version.namespace != store.gcs_namespace || version.key != physical.as_str() || !live_generation(&version.version) {
                return Err(Error::InvalidKey(version.key.clone()));
            }
            let mut url = store.object_url(&physical)?;
            url.query_pairs_mut().append_pair("generation", &version.version);
            let body = serde_json::json!({
                "retention": {
                    "mode": "Locked",
                    "retainUntilTime": format_rfc3339(retain_until),
                }
            });
            let response = store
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
                let text = refusal_text(key, response).await?;
                if status == 404 && says_missing_object(&text) {
                    return Err(Error::MissingObject(key.to_string()));
                }
                return Err(map_write_status(key, status, &text));
            }
            Ok(())
        }).await
    }
}

#[async_trait]
impl BlobRetirement for GcsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::background(), async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let mut walk = rtdb_blob::ListingWalk::begin();
            let mut latest_hold: Option<Timestamp> = None;

            while let Some(after) = walk.asks() {
                let (items, next) = store.listing_page(key, Listing::Retirement, Some(physical.as_str()), after).await?;
                walk.advance(next, Some(key))?;
                for JsonObject(item) in items {
                    if item.name != physical.as_str() {
                        continue;
                    }
                    if item.temporary_hold.unwrap_or(false) {
                        let until = item.hold_until().unwrap_or(Timestamp::MAX);
                        latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                        continue;
                    }
                    let mut del_url = store.object_url(&physical)?;
                    del_url.query_pairs_mut().append_pair("generation", &item.generation);
                    let del = store.send_authed(key, Method::DELETE, &del_url, Bytes::new(), &[]).await?;
                    match del.status().as_u16() {
                        200 | 204 => {}
                        // The version went meanwhile, if the store says so. Without its word nobody knows, and the erase is not done.
                        404 => {
                            let text = refusal_text(key, del).await?;
                            if !says_missing_object(&text) {
                                return Err(map_read_status(key, 404, &text));
                            }
                        }
                        403 => {
                            if let Some(until) = item.hold_until() {
                                latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                            } else {
                                let text = refusal_text(key, del).await?;
                                return Err(map_status(key, 403, &text));
                            }
                        }
                        s => {
                            let text = refusal_text(key, del).await?;
                            return Err(map_status(key, s, &text));
                        }
                    }
                }
            }

            match latest_hold {
                Some(until) => Ok(EraseOutcome::Held { until }),
                None => Ok(EraseOutcome::Settled),
            }
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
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

/// Whether the body of `headers` has a stated end ([`rtdb_blob::object::names_its_end`]).
fn names_its_end(headers: &http::HeaderMap) -> bool {
    let value = |name: http::HeaderName| headers.get(name).map(|value| value.as_bytes());
    rtdb_blob::object::names_its_end(value(http::header::CONTENT_LENGTH), value(http::header::TRANSFER_ENCODING))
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
    fn gcs_inventory_counts_raw_generations_before_projection() {
        let key = ObjectKey::new("dir").unwrap();
        let body = concat!(
            r#"{"kind":"storage#objects","items":[{"name":"dir/key","generation":"1"},"#,
            r#"{"name":"dir/key","generation":"2"}]}"#,
        );
        let read = |limit| serde_json::from_str::<JsonObject<GcsListResponse>>(body).unwrap().0
            .into_page(&key, Some("dir/"), None, Some(limit));
        assert!(matches!(read(1), Err(Error::Remote { .. })));
        assert_eq!(read(2).unwrap().0.len(), 2);
    }

    #[test]
    fn gcs_size_preserves_zero_and_refuses_missing_or_invalid_evidence() {
        let key = super::ObjectKey::new("object").unwrap();
        for size in [serde_json::Value::Null, "-1".into(), "unavailable".into()] {
            let meta: GcsObjectMeta = serde_json::from_value(serde_json::json!({ "size": size })).unwrap();
            assert!(super::gcs_size(meta.size.as_deref(), &key).is_err());
        }
        let empty: GcsObjectMeta = serde_json::from_value(serde_json::json!({ "size": "0" })).unwrap();
        assert_eq!(super::gcs_size(empty.size.as_deref(), &key).unwrap(), 0);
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
        let error = unlisted.open(http.clone(), Arc::new(StaticGcsPort), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root())
            .await.err().unwrap();
        assert!(matches!(error, Error::ProbeRefused { .. }));
        let opened = cfg
            .open(http.clone(), Arc::new(StaticGcsPort), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root())
            .await
            .unwrap();
        assert!(matches!(opened.profile.versioning, Versioning::Versioned(_)));
        let key = ObjectKey::new("staged/item").unwrap();
        let token = opened.immutable.stage(&key, StagePayload::Bytes(Bytes::from_static(b"abc"))).await.unwrap();
        assert_eq!(opened.immutable.abort(&token).await.unwrap(), AbortOutcome::Revoked);
        server.await.unwrap();
    }

    mod http_contract;

    #[tokio::test]
    async fn version_listing_and_retirement_send_distinct_prefixes_and_replay_native_tokens() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serve = async {
            respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
            let listed = respond(&listener, "200 OK", "", concat!(
                r#"{"kind":"storage#objects","items":[{"name":"base/dir/key","size":"7","generation":"17"}],"#,
                r#""nextPageToken":"a+b"}"#,
            )).await;
            assert!(listed.starts_with("get /storage/v1/b/test-bucket/o?versions=true&maxresults=2&prefix=base%2fdir%2f "));

            let first = respond(&listener, "200 OK", "", r#"{"kind":"storage#objects","nextPageToken":"c+d"}"#).await;
            assert!(first.starts_with("get /storage/v1/b/test-bucket/o?versions=true&prefix=base%2fdir%2fkey "));
            let second = respond(&listener, "200 OK", "", concat!(
                r#"{"kind":"storage#objects","items":[{"name":"base/dir/key-neighbor","generation":"19"},"#,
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
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticGcsPort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();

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

    /// Unrun. A missing container answers 404 as a missing object does, and only the text tells them apart. The connection ends
    /// inside the text of the first answer. The second is whole.
    #[tokio::test]
    async fn a_404_whose_text_was_cut_is_no_missing_object() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serve = async {
            respond(&listener, "200 OK", "", r#"{"location":"US","versioning":{"enabled":true}}"#).await;
            let mut request = fixture_request(&listener).await;
            request.reader.get_mut().write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 64\r\nConnection: close\r\n\r\ncut").await.unwrap();
            drop(request);
            respond(&listener, "404 Not Found", "", "No such object: test-bucket/dir/key").await;
        };
        let exercise = async {
            let mut cfg = GcsConfig::new("proj-1", "test-bucket");
            let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
            let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
            let grant = Infrastructure::new(network, vec![origin], None).unwrap();
            let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
            cfg.endpoint = Some(endpoint);
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticGcsPort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();

            let key = ObjectKey::new("dir/key").unwrap();
            let refused = store.get_tagged(&key, &ReadContext::foreground()).await.unwrap_err();
            assert!(matches!(refused, Error::Remote { .. }), "{refused:?}");
            assert!(store.get_tagged(&key, &ReadContext::foreground()).await.unwrap().is_none());
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    /// Unrun. A page of a proxy, an empty body and a missing bucket prove no absence.
    #[test]
    fn only_the_stores_own_word_makes_an_object_missing() {
        let key = ObjectKey::new("dir/key").unwrap();
        for body in [
            "No such object: test-bucket/dir/key",
            r#"{"error":{"code":404,"message":"Not Found","errors":[{"domain":"global","reason":"notFound","message":"Not Found"}]}}"#,
            r#"{"error":{"code":404,"message":"No such object: test-bucket/dir/key"}}"#,
        ] {
            assert!(says_missing_object(body), "{body}");
            assert!(matches!(map_read_status(&key, 404, body), Error::MissingObject(_)), "{body}");
            assert!(matches!(map_listing_status(&key, 404, body), Error::Remote { .. }), "{body}");
        }
        for body in [
            "", "Not Found", "<html>404 Not Found</html>", "The specified bucket does not exist.",
            r#"{"error":{"code":404,"message":"The specified bucket does not exist."}}"#,
            r#"{"error":{"code":404,"message":"The specified bucket does not exist.","errors":[{"reason":"notFound"}]}}"#,
            r#"{"error":{"code":404,"message":"Not Found","errors":[{"reason":"backendError"}]}}"#,
            r#"{"error":{"code":502,"message":"Not Found"}}"#, r#"{"message":"Not Found"}"#,
        ] {
            assert!(!says_missing_object(body), "{body}");
            assert!(matches!(map_read_status(&key, 404, body), Error::Remote { .. }), "{body}");
        }
    }

    struct FixtureRequest {
        reader: BufReader<tokio::net::TcpStream>,
        head: String,
        body: Vec<u8>,
    }

    impl FixtureRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.head.lines().skip(1).filter_map(|line| line.split_once(':'))
                .find_map(|(header, value)| (header == name).then(|| value.trim()))
        }

        async fn reply(mut self, status: &str, extra: &str, body: &str) -> String {
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
                body.len()
            );
            self.reader.get_mut().write_all(response.as_bytes()).await.unwrap();
            self.head
        }
    }

    async fn fixture_request(listener: &TcpListener) -> FixtureRequest {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" { break; }
            head.push_str(&line.to_ascii_lowercase());
        }
        let mut request = FixtureRequest { reader, head, body: Vec::new() };
        let len = request.header("content-length").map_or(0, |value| value.parse::<usize>().unwrap());
        request.body.resize(len, 0);
        request.reader.read_exact(&mut request.body).await.unwrap();
        request
    }

    async fn respond(listener: &TcpListener, status: &str, extra: &str, body: &str) -> String {
        fixture_request(listener).await.reply(status, extra, body).await
    }
}
