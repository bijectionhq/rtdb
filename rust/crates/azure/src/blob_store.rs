//! Native Azure Blob Storage byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses the shared outbound infrastructure client authenticated exclusively through the host-supplied
//! [`AzureCredentialPort`] (SharedKey HMAC-SHA256 or Bearer token). Reads no environment,
//! runs no subprocess, contacts no IMDS, never creates containers during open, probes container
//! properties once at open, and mints an exact [`NamespaceId`] from the probed facts.

use std::{
    collections::{BTreeMap, HashSet},
    num::{NonZeroU64, NonZeroUsize},
    ops::Range,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use http::{Method, Request, header::HeaderMap};
use rtdb_crypto::symmetric::HmacSha256;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest,
    ChildTail, CreateOutcome, DeleteOutcome, Durability, EndedUploadObservation, EraseOutcome,
    ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, TaggedObject, UploadOperationId, UploadToken, VersionEntry, VersionInventory,
    VersionPage, Versioning,
    error::{Error, Result},
    object::ProviderChild,
    settle_ended_upload_observation, sha256, strong_entity_tag,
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
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    AzureConfig,
    connection::resolve_endpoint,
    credential_port::{AzureAuth, AzureCredentialPort},
};

// Full object reads return a buffer through the blob port, including when the origin streams its response.
const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(rtdb_blob::WHOLE_OBJECT_BYTES).unwrap();
const REQUEST_TIMEOUT: NonZeroTimeout = NonZeroTimeout::of_secs(NonZeroU64::new(120).unwrap());

const AZURE_API_VERSION: &str = "2023-11-03";
const AZURE_BLOCK_BYTES: usize = 4 * 1024 * 1024;
const AZURE_MAX_BLOCKS: usize = 50_000;
/// Azure automatically garbage-collects uncommitted blocks after 7 days.
const AZURE_UNCOMMITTED_BLOCK_EXPIRY: Duration = Duration::from_secs(7 * 86_400);
const AZURE_UPLOAD_OP_HEADER: &str = "x-ms-meta-rtdb_upload_op";

#[derive(Serialize, Deserialize)]
struct AzureUploadTokenPayload {
    operation_id: UploadOperationId,
    block_ids: Vec<String>,
    digest: [u8; 32],
    size: u64,
}

enum BlockListCompletion {
    Outcome(CreateOutcome),
    Ended(String),
}

/// Passive native Azure Blob byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
#[derive(Clone)]
pub struct AzureBlobStore {
    client: HttpClient<Infrastructure>,
    container: String,
    container_url: Url,
    prefix: Option<ObjectKey>,
    credentials: Arc<dyn AzureCredentialPort>,
    namespace: NamespaceId,
    azure_namespace: ObjectNamespace,
    versioning: AzureVersioning,
    io: Arc<IoRegion>,
}

#[derive(Clone, Copy)]
enum AzureVersioning {
    Enabled,
    Unversioned,
}

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/azure-upload/v1\0");
const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/azure-fork-upload/v1\0");

impl AzureBlobStore {
    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix {
            Some(prefix) => prefix.join(key),
            None => Ok(key.clone()),
        }
    }

    fn blob_url(&self, physical: &ObjectKey) -> Result<Url> {
        let mut url = self.container_url.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| Error::Unsent("invalid Azure container URL".into()))?;
            segments.pop_if_empty();
            for part in physical.as_str().split('/') {
                segments.push(part);
            }
        }
        Ok(url)
    }

    fn decode_token(&self, token: &UploadToken) -> Result<AzureUploadTokenPayload> {
        token.verify_namespace(&self.namespace)?;
        let payload: AzureUploadTokenPayload = token.body(STAGED_UPLOAD)
            .and_then(|body| serde_json::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("malformed Azure upload token".into()))?;
        if (payload.block_ids.is_empty() && payload.size != 0)
            || payload.block_ids.len() > AZURE_MAX_BLOCKS
            || !payload.block_ids.iter().all(|id| valid_block_id(id))
        {
            return Err(Error::Unsent("Azure upload token carries invalid block IDs".into()));
        }
        Ok(payload)
    }

    fn response_version(&self, physical: &ObjectKey, headers: &HeaderMap) -> Option<PhysicalObjectVersion> {
        headers.get("x-ms-version-id").and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(|value| PhysicalObjectVersion {
                namespace: self.azure_namespace.clone(),
                key: physical.to_string(),
                version: value.to_owned(),
            })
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
            let url = store.blob_url(&physical)?;
            let range_hdr = range.as_ref().map(|r| format!("bytes={}-{}", r.start, r.end - 1));
            let headers: Vec<(&str, &str)> = range_hdr.as_deref().map(|v| ("x-ms-range", v)).into_iter().collect();
            let response = store.send_authed(key, Method::GET, &url, Bytes::new(), &headers).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &headers, &text));
            }
            let ranges = response.headers().get_all("content-range");
            if !rtdb_blob::object::matches_read_response(range.as_ref(), status, ranges.iter().map(|value| value.as_bytes()), names_its_end(response.headers())) {
                return Err(Error::Remote { key: key.to_string(), message: "Unexpected object response status or byte range".into() });
            }
            let version = store.response_version(&physical, response.headers());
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
        let known = known.map(conditional_etag).transpose()?.map(str::to_owned);
        let key = key.clone();
        let store = self.clone();
        let result = self.io.run_async(ctx, async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let url = store.blob_url(&physical)?;
            let headers = known.as_deref().map(|value| [("if-none-match", value)]);
            let response = store.send_authed(key, Method::GET, &url, Bytes::new(), headers.as_ref().map_or(&[], |h| h.as_slice())).await?;
            let status = response.status().as_u16();
            if status == 304 && known.is_some() {
                return Ok(TaggedObject::Unchanged);
            }
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &headers, &text));
            }
            let ranges = response.headers().get_all("content-range");
            if !rtdb_blob::object::matches_read_response(None, status, ranges.iter().map(|value| value.as_bytes()), names_its_end(response.headers())) {
                return Err(Error::Remote { key: key.to_string(), message: "Unexpected object response status or byte range".into() });
            }
            let tag = require_etag(key, response.headers())?;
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
    ) -> Result<(Vec<BlobItem>, Option<ListContinuation>)> {
        let mut url = self.container_url.clone();
        let limit = match listing {
            Listing::Current(n) | Listing::Versions(n) => Some(n.clamp(1, 5000)),
            Listing::Retirement => None,
        };
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("restype", "container");
            query.append_pair("comp", "list");
            if matches!(listing, Listing::Versions(_) | Listing::Retirement) {
                query.append_pair("include", "versions");
            }
            if let Some(limit) = limit {
                query.append_pair("maxresults", &limit.to_string());
            }
            if let Some(prefix) = physical_prefix {
                query.append_pair("prefix", prefix);
            }
            if let Some(marker) = continuation {
                query.append_pair("marker", marker.as_str());
            }
        }
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        let text = refusal_text(key, response).await?;
        let AzureListResponse::EnumerationResults(page) = azure_listing_xml(status, &text, key)?;
        page.into_page(key, &self.container, physical_prefix, continuation, limit)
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
        send_azure_request(
            &self.client,
            &cred.auth,
            key,
            method,
            url,
            body,
            extra_headers,
        )
        .await
    }
}

async fn send_azure_request(
    client: &HttpClient<Infrastructure>,
    auth: &AzureAuth,
    key: &ObjectKey,
    method: Method,
    url: &Url,
    body: Bytes,
    extra_headers: &[(&str, &str)],
) -> Result<HttpStream> {
    let x_ms_date = Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let content_len = body.len();
    let mut headers = HeaderMap::new();
    headers.insert("x-ms-date", x_ms_date.parse().map_err(|error| Error::Unsent(format!("invalid Azure request date: {error}")))?);
    headers.insert("x-ms-version", http::header::HeaderValue::from_static(AZURE_API_VERSION));
    for &(name, value) in extra_headers {
        let hname = http::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| Error::Unsent(format!("invalid header name {name}: {error}")))?;
        let hval = http::header::HeaderValue::from_str(value)
            .map_err(|error| Error::Unsent(format!("invalid header value for {name}: {error}")))?;
        headers.append(hname, hval);
    }

    let auth_header = match auth {
        AzureAuth::BearerToken(token) => format!("Bearer {token}"),
        AzureAuth::SharedKey { account, key: b64_key } => {
            sign_shared_key(account, b64_key, method.as_str(), url, content_len, &headers)
                .map_err(|msg| Error::PermissionDenied { key: key.to_string(), message: msg })?
        }
    };
    headers.insert(
        "authorization",
        auth_header
            .parse()
            .map_err(|error| Error::Unsent(format!("invalid authorization header: {error}")))?,
    );

    let mut request = Request::builder().method(method).uri(url.as_str()).body(body)
        .map_err(|error| Error::Unsent(format!("invalid Azure request: {error}")))?;
    *request.headers_mut() = headers;
    client.stream(request, REQUEST_TIMEOUT, MAXIMUM_RESPONSE_BYTES)
        .await.map_err(|error| Error::Remote { key: key.to_string(), message: error.to_string() })
}

fn sign_shared_key(
    account: &str,
    b64_key: &str,
    method: &str,
    url: &Url,
    content_length: usize,
    headers: &HeaderMap,
) -> std::result::Result<String, String> {
    let key_bytes = Zeroizing::new(base64::engine::general_purpose::STANDARD
        .decode(b64_key)
        .map_err(|error| format!("invalid Azure shared key base64: {error}"))?);
    let h = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    let len_str = if content_length == 0 {
        String::new()
    } else {
        content_length.to_string()
    };

    let mut x_ms = BTreeMap::<&str, Vec<&str>>::new();
    for (name, value) in headers {
        if name.as_str().starts_with("x-ms-") {
            let value = value.to_str().map_err(|_| format!("invalid Azure signing header {name}"))?;
            x_ms.entry(name.as_str()).or_default().push(value.trim());
        }
    }
    let mut canonical_headers = String::new();
    for (name, values) in x_ms {
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(&values.join(","));
        canonical_headers.push('\n');
    }

    let mut canonical_resource = format!("/{account}{}", url.path());
    let mut params: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in url.query_pairs() {
        params.entry(k.to_ascii_lowercase()).or_default().push(v.into_owned());
    }
    for (k, mut vals) in params {
        vals.sort();
        canonical_resource.push('\n');
        canonical_resource.push_str(&k);
        canonical_resource.push(':');
        canonical_resource.push_str(&vals.join(","));
    }

    let string_to_sign = format!(
        "{method}\n{}\n{}\n{len_str}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{canonical_headers}{canonical_resource}",
        h("content-encoding"),
        h("content-language"),
        h("content-md5"),
        h("content-type"),
        h("date"),
        h("if-modified-since"),
        h("if-match"),
        h("if-none-match"),
        h("if-unmodified-since"),
        h("range"),
    );

    let sig = HmacSha256::new(&key_bytes).sign(string_to_sign.as_bytes());
    let b64_sig = base64::engine::general_purpose::STANDARD.encode(sig);
    Ok(format!("SharedKey {account}:{b64_sig}"))
}

pub(crate) async fn open_provider(
    config: &AzureConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn AzureCredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<OpenedProvider> {
    let (store, profile) = open_probed(config, client, credentials, io).await?;
    // The provider's one PUT carries no client barrier: the lease space mounts the leaf itself.
    OpenedProvider::from_probed(profile, store.clone(), store, storage_root)
}

pub(crate) async fn open_retirement(
    config: &AzureConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn AzureCredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<RetirementHandle> {
    let (store, _) = open_probed(config, client, credentials, io).await?;
    RetirementHandle::new(store, storage_root)
}

async fn open_probed(
    config: &AzureConfig,
    client: HttpClient<Infrastructure>,
    credentials: Arc<dyn AzureCredentialPort>,
    io: Arc<IoRegion>,
) -> Result<(Arc<AzureBlobStore>, ProviderProfile)> {
    let resolved = resolve_endpoint(config)?;
    let prefix = config.object_prefix(&StorageRoot::root())?;
    let mut container_url = resolved.endpoint.clone();
    container_url
        .path_segments_mut()
        .map_err(|_| Error::probe_refused("azure", "invalid Azure endpoint path"))?
        .pop_if_empty()
        .push(&config.container);

    client.admit_origin(resolved.endpoint.as_str()).map_err(|error| Error::probe_refused("azure", error.to_string()))?;

    let probe_credentials = credentials.clone();
    let probe_client = client.clone();
    let container = config.container.clone();
    let mut probe_url = container_url.clone();
    probe_url.query_pairs_mut().append_pair("restype", "container");
    let (has_immutability, versioned_header) = io.run_async(&ReadContext::foreground(), async move {
        let cred = probe_credentials
            .credential()
            .await
            .map_err(|error| Error::probe_refused("azure", format!("credential probe failed: {error}")))?;
        let probe_key = ObjectKey::new("probe")?;
        let response = send_azure_request(&probe_client, &cred.auth, &probe_key, Method::GET, &probe_url, Bytes::new(), &[])
            .await
            .map_err(|error| Error::probe_refused("azure", format!("container probe failed: {error}")))?;
        if !response.status().is_success() {
            return Err(Error::probe_refused(
                "azure",
                format!(
                    "container {} probe returned HTTP {} (container creation is a host provisioning command)",
                    container,
                    response.status().as_u16()
                ),
            ));
        }

        let has_immutability = response
            .headers()
            .get("x-ms-has-immutability-policy")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let versioned_header = response
            .headers()
            .get("x-ms-versioning-enabled")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        Ok((has_immutability, versioned_header))
    }).await?;

    let namespace = NamespaceId::from_probe(format!(
        "azure:{}:{}:{}",
        resolved.endpoint, resolved.account, config.container
    ));
    let azure_namespace = ObjectNamespace {
        bucket: config.container.clone(),
        endpoint: Some(resolved.endpoint.to_string()),
        region: Some(resolved.account),
    };

    let store = Arc::new(AzureBlobStore {
        client,
        container: config.container.clone(),
        container_url,
        prefix,
        credentials,
        namespace: namespace.clone(),
        azure_namespace,
        versioning: if versioned_header { AzureVersioning::Enabled } else { AzureVersioning::Unversioned },
        io,
    });

    let profile = ProviderProfile {
        namespace,
        versioning: match store.versioning {
            AzureVersioning::Enabled => Versioning::Versioned(Arc::clone(&store) as Arc<dyn VersionInventory>),
            AzureVersioning::Unversioned => Versioning::Unversioned { observed: "azure:versioning:not-enabled".into() },
        },
        holds: if has_immutability {
            Holds::Retention(Arc::clone(&store) as Arc<dyn RetentionHolds>)
        } else {
            Holds::None { observed: "azure:immutability-policy:false".into() }
        },
        locality: Locality::Remote { observed: "azure".into() },
        durability: Durability::ProviderDurable { observed: "azure".into() },
        stage_expiry: StageExpiry {
            observed: "azure:uncommitted-blocks:7d".into(),
            max_age: AZURE_UNCOMMITTED_BLOCK_EXPIRY,
        },
    };
    Ok((store, profile))
}

fn azure_error_code<'a>(headers: &'a HeaderMap, body: &'a str) -> Option<&'a str> {
    if let Some(code) = headers
        .get("x-ms-error-code")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|code| !code.is_empty())
    {
        return Some(code);
    }
    let (_, rest) = body.split_once("<Code>")?;
    let (code, _) = rest.split_once("</Code>")?;
    let code = code.trim();
    (!code.is_empty()).then_some(code)
}

/// Whether the store itself says that the blob is not there. It gives each refusal a code, also in the header of an answer
/// without a body. A `404` without one, or with another one, says nothing about the blob: the container may be missing, or
/// something on the way may have answered. An archived blob exists and only cannot be read now, so it is not among these.
fn is_missing_blob(headers: &HeaderMap, body: &str) -> bool {
    matches!(azure_error_code(headers, body), Some("BlobNotFound" | "BlockNotFound"))
}

fn is_blob_already_exists(headers: &HeaderMap, body: &str) -> bool {
    azure_error_code(headers, body) == Some("BlobAlreadyExists")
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

fn map_read_status(key: &ObjectKey, status: u16, headers: &HeaderMap, body: &str) -> Error {
    if status == 404 && !is_missing_blob(headers, body) {
        return Error::Remote {
            key: key.to_string(),
            message: format!("HTTP 404 ({:?}): {body}", azure_error_code(headers, body)),
        };
    }
    map_status(key, status, body)
}

/// The error of a failed write or cancellation. A `503` or `408` may follow the write it answers,
/// so unlike a throttled read it proves nothing. A `404` on a create/block/cancel write that does
/// not name a missing blob (e.g. `ContainerNotFound`) stays `Error::Remote`.
fn map_write_status(key: &ObjectKey, status: u16, headers: &HeaderMap, body: &str) -> Error {
    match status {
        408 | 503 => Error::Remote { key: key.to_string(), message: format!("HTTP {status}: {body}") },
        404 => Error::Remote {
            key: key.to_string(),
            message: format!("HTTP 404 ({:?}): {body}", azure_error_code(headers, body)),
        },
        _ => map_status(key, status, body),
    }
}

fn conditional_etag(tag: &Tag) -> Result<&str> {
    let value = tag.0.trim();
    if value == "*" || value.is_empty() || value.starts_with("W/") || value.starts_with("w/") {
        return Err(Error::Unsent("Azure preconditions require a strong ETag".into()));
    }
    Ok(value)
}

fn require_strong_etag(key: &ObjectKey, value: Option<&str>) -> Result<Tag> {
    strong_entity_tag(value).filter(|tag| tag != "*").map(Tag).ok_or_else(|| Error::Remote {
        key: key.to_string(),
        message: "Azure response lacked a strong ETag".into(),
    })
}

fn require_etag(key: &ObjectKey, headers: &HeaderMap) -> Result<Tag> {
    require_strong_etag(key, headers.get("etag").and_then(|value| value.to_str().ok()))
}

fn azure_listing_xml<T: serde::de::DeserializeOwned>(status: u16, text: &str, key: &ObjectKey) -> Result<T> {
    if status == 404 {
        return Err(Error::Remote { key: key.to_string(), message: format!("HTTP 404 to a listing: {text}") });
    }
    if status != 200 {
        return Err(map_status(key, status, text));
    }
    let mut xml = quick_xml::de::Deserializer::from_str(text.trim_end_matches([' ', '\t', '\r', '\n']));
    let listing = T::deserialize(&mut xml).map_err(|error| Error::Remote {
        key: key.to_string(), message: format!("malformed Azure listing XML: {error}"),
    })?;
    if !xml.is_empty() {
        return Err(Error::Remote {
            key: key.to_string(), message: "trailing data after Azure listing".into(),
        });
    }
    Ok(listing)
}

#[derive(Deserialize)]
enum AzureChildResponse {
    EnumerationResults(ChildEnumeration),
}

#[derive(Deserialize)]
struct ChildEnumeration {
    #[serde(rename = "@ContainerName", default)]
    container_name: Option<String>,
    #[serde(rename = "$value", default)]
    fields: Vec<ChildEnumerationField>,
}

#[derive(Deserialize)]
enum ChildEnumerationField {
    Blobs(ChildNames),
    Prefix(ChildNameText),
    Delimiter(ChildNameText),
    Marker(ChildNameText),
    NextMarker(ChildNameText),
    #[serde(other)]
    Other,
}

impl ChildEnumeration {
    fn matches_request(&self, container: &str, directory: &str, continuation: Option<&str>) -> bool {
        if self.container_name.as_deref().is_some_and(|name| name != container) {
            return false;
        }
        let (mut prefix_seen, mut delimiter_seen, mut marker_seen) = (false, false, false);
        for field in &self.fields {
            let (seen, echo, expected) = match field {
                ChildEnumerationField::Prefix(echo) => (&mut prefix_seen, echo, directory),
                ChildEnumerationField::Delimiter(echo) => (&mut delimiter_seen, echo, "/"),
                ChildEnumerationField::Marker(echo) => (&mut marker_seen, echo, continuation.unwrap_or("")),
                _ => continue,
            };
            if *seen || echo.literal() != Some(expected) {
                return false;
            }
            *seen = true;
        }
        true
    }

    fn entries(&self) -> impl Iterator<Item = ProviderChild<'_>> {
        self.fields.iter().filter_map(|field| match field {
            ChildEnumerationField::Blobs(blobs) => Some(&blobs.entries),
            _ => None,
        }).flatten().map(|item| match item {
            ChildItem::Blob(blob) => ProviderChild::Object(blob.unambiguous_name()),
            ChildItem::BlobPrefix(prefix) => ProviderChild::Prefix(prefix.unambiguous_name()),
            ChildItem::Unknown => ProviderChild::Object(None),
        })
    }

    fn missing_names(&self) -> bool {
        let mut containers = self.fields.iter().filter_map(|field| match field {
            ChildEnumerationField::Blobs(blobs) => Some(blobs),
            _ => None,
        });
        match (containers.next(), containers.next()) {
            (Some(blobs), None) => blobs.entries.iter().any(|item| matches!(item, ChildItem::Unknown)),
            _ => true,
        }
    }

    fn tail(&self) -> ChildTail {
        let mut markers = self.fields.iter().filter_map(|field| match field {
            ChildEnumerationField::NextMarker(marker) => Some(marker.literal()),
            _ => None,
        });
        let first = markers.next();
        if markers.next().is_some() {
            return ChildTail::Unknown;
        }
        match first.flatten() {
            Some("") => ChildTail::End,
            Some(marker) => ChildTail::More(ChildCursor::Provider(ListContinuation::new(marker))),
            None => ChildTail::Unknown,
        }
    }
}

#[derive(Deserialize)]
struct ChildNames {
    #[serde(rename = "$value", default)]
    entries: Vec<ChildItem>,
}

#[derive(Deserialize)]
enum ChildItem {
    Blob(ChildName),
    BlobPrefix(ChildName),
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct ChildName {
    #[serde(rename = "$value", default)]
    fields: Vec<ChildNameField>,
}

#[derive(Deserialize)]
enum ChildNameField {
    Name(ChildNameText),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct ChildNameText {
    #[serde(rename = "@Encoded")]
    encoded: Option<bool>,
    #[serde(rename = "$value", default)]
    parts: Vec<ChildNamePart>,
}

#[derive(Deserialize)]
enum ChildNamePart {
    #[serde(rename = "$text")]
    Text(String),
    #[serde(other)]
    Element,
}

impl ChildNameText {
    fn literal(&self) -> Option<&str> {
        if self.encoded == Some(true) {
            return None;
        }
        match self.parts.as_slice() {
            [] => Some(""),
            [ChildNamePart::Text(value)] => Some(value),
            _ => None,
        }
    }

    fn required<'de, D: serde::Deserializer<'de>>(field: D) -> std::result::Result<String, D::Error> {
        let value = Self::deserialize(field)?;
        value.literal().map(str::to_owned).ok_or_else(|| serde::de::Error::custom("expected literal Azure listing text"))
    }
}

impl ChildName {
    fn unambiguous_name(&self) -> Option<&str> {
        let mut names = self.fields.iter().filter_map(|field| match field {
            ChildNameField::Name(name) => Some(name),
            ChildNameField::Other => None,
        });
        let name = names.next()?.literal().filter(|name| !name.is_empty())?;
        names.next().is_none().then_some(name)
    }
}

#[derive(Deserialize)]
enum AzureListResponse {
    EnumerationResults(EnumerationResults),
}

#[derive(Deserialize)]
struct EnumerationResults {
    #[serde(rename = "@ContainerName")]
    container_name: Option<String>,
    #[serde(rename = "Prefix")]
    prefix: Option<ChildNameText>,
    #[serde(rename = "Marker")]
    marker: Option<ChildNameText>,
    #[serde(rename = "Delimiter")]
    delimiter: Option<ChildNameText>,
    #[serde(rename = "MaxResults")]
    max_results: Option<usize>,
    #[serde(rename = "Blobs")]
    blobs: BlobsElement,
    #[serde(rename = "NextMarker", deserialize_with = "ChildNameText::required")]
    next_marker: String,
}

impl EnumerationResults {
    fn into_page(
        self, key: &ObjectKey, container: &str, prefix: Option<&str>, after: Option<&ListContinuation>, limit: Option<usize>,
    ) -> Result<(Vec<BlobItem>, Option<ListContinuation>)> {
        let items = self.blobs.blob;
        let next = (!self.next_marker.is_empty()).then(|| ListContinuation::new(self.next_marker));
        if self.container_name.as_deref().is_some_and(|name| name != container)
            || self.prefix.as_ref().is_some_and(|listed| listed.literal() != Some(prefix.unwrap_or_default()))
            || self.marker.as_ref().is_some_and(|marker| marker.literal() != Some(after.map_or("", ListContinuation::as_str)))
            || self.delimiter.as_ref().is_some_and(|delimiter| delimiter.literal() != Some(""))
            || self.max_results.is_some_and(|max| max == 0 || items.len() > max)
            || limit.is_some_and(|max| items.len() > max)
            || next.as_ref().is_some_and(|marker| Some(marker) == after)
            || items.iter().any(|item| item.name.is_empty() || !item.name.starts_with(prefix.unwrap_or_default()))
        {
            return Err(Error::Remote {
                key: key.to_string(),
                message: "Azure listing does not match the requested scope, page size or marker".into(),
            });
        }
        Ok((items, next))
    }
}

enum Listing {
    Current(usize),
    Versions(usize),
    Retirement,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BlobsElement {
    #[serde(rename = "Blob", default)]
    blob: Vec<BlobItem>,
}

#[derive(Deserialize)]
struct BlobItem {
    #[serde(rename = "Name", deserialize_with = "ChildNameText::required")]
    name: String,
    #[serde(rename = "VersionId", default)]
    version_id: Option<String>,
    #[serde(rename = "IsCurrentVersion", default)]
    is_current_version: Option<bool>,
    #[serde(rename = "Properties", default)]
    properties: Option<BlobProperties>,
}

#[derive(Deserialize)]
struct BlobProperties {
    #[serde(rename = "Content-Length", default)]
    content_length: Option<u64>,
    #[serde(rename = "Etag", default)]
    etag: Option<String>,
    #[serde(rename = "ImmutabilityPolicyUntilDate", default)]
    immutability_until: Option<String>,
}

#[async_trait]
impl BlobStore for AzureBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let url = store.blob_url(&physical)?;
            let response = store
                .send_authed(
                    key,
                    Method::PUT,
                    &url,
                    bytes,
                    &[("x-ms-blob-type", "BlockBlob"), ("if-none-match", "*")],
                )
                .await?;
            let status = response.status().as_u16();
            if status == 412 {
                return Ok(CreateOutcome::Occupied);
            }
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                if status == 409 && is_blob_already_exists(&headers, &text) {
                    return Ok(CreateOutcome::Occupied);
                }
                return Err(map_write_status(key, status, &headers, &text));
            }
            Ok(CreateOutcome::Created(require_etag(key, response.headers())?))
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let key = key.clone();
        let tag = tag.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let tag = &tag;
            let etag = conditional_etag(tag)?;
            let physical = store.physical_key(key)?;
            let url = store.blob_url(&physical)?;
            let response = store
                .send_authed(
                    key,
                    Method::PUT,
                    &url,
                    bytes,
                    &[("x-ms-blob-type", "BlockBlob"), ("if-match", etag)],
                )
                .await?;
            let status = response.status().as_u16();
            if status == 412 {
                return Ok(ReplaceOutcome::Conflict);
            }
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                if status == 404 && is_missing_blob(&headers, &text) {
                    return Ok(ReplaceOutcome::Conflict);
                }
                return Err(map_write_status(key, status, &headers, &text));
            }
            Ok(ReplaceOutcome::Replaced(require_etag(key, response.headers())?))
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let key = key.clone();
        let tag = tag.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let tag = &tag;
            let etag = conditional_etag(tag)?;
            let physical = store.physical_key(key)?;
            let url = store.blob_url(&physical)?;
            let response = store
                .send_authed(key, Method::DELETE, &url, Bytes::new(), &[("if-match", etag)])
                .await?;
            let status = response.status().as_u16();
            match status {
                200 | 202 | 204 => Ok(DeleteOutcome::Deleted),
                412 => Ok(DeleteOutcome::Conflict),
                404 => {
                    let headers = response.headers().clone();
                    let text = refusal_text(key, response).await?;
                    if is_missing_blob(&headers, &text) {
                        Ok(DeleteOutcome::Missing)
                    } else {
                        Err(map_write_status(key, status, &headers, &text))
                    }
                }
                _ => {
                    let headers = response.headers().clone();
                    let text = refusal_text(key, response).await?;
                    Err(map_write_status(key, status, &headers, &text))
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
        self.head_with_operation(key, ctx).await.map(|(meta, _)| meta)
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        match self.read_conditional(key, None, ctx).await? {
            TaggedObject::Changed(bytes, tag) => Ok(Some((bytes, tag))),
            TaggedObject::Missing => Ok(None),
            TaggedObject::Unchanged => Err(Error::Remote {
                key: key.to_string(), message: "unconditional Azure read returned no body".into(),
            }),
        }
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.read_conditional(key, Some(known), ctx).await
    }

    /// Single paged-listing helper for Azure Blob Storage (Pass L §3.1, I01-29).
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
            for item in items {
                let Some(logical) = ObjectKey::from_provider_listing(Some(&item.name), store.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
                let props = item.properties.as_ref();
                let tag = require_strong_etag(&logical, props.and_then(|p| p.etag.as_deref()))?;
                let size = props.and_then(|p| p.content_length).ok_or_else(|| Error::invalid_object_size(&logical))?;
                let version = item.version_id.map(|v| PhysicalObjectVersion {
                    namespace: store.azure_namespace.clone(),
                    key: item.name.clone(),
                    version: v,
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
            let (limit, continuation) = request.provider_page(const { NonZeroUsize::new(5_000).unwrap() }, prefix)?;
            let mut url = store.container_url.clone();
            url.query_pairs_mut().append_pair("restype", "container").append_pair("comp", "list")
                .append_pair("prefix", &directory).append_pair("delimiter", "/")
                .append_pair("maxresults", &limit.to_string());
            if let Some(continuation) = &continuation {
                url.query_pairs_mut().append_pair("marker", continuation.as_str());
            }
            let response = store.send_authed(prefix, Method::GET, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            let text = refusal_text(prefix, response).await?;
            let AzureChildResponse::EnumerationResults(page) = azure_listing_xml(status, &text, prefix)?;
            let bound = page.matches_request(&store.container, &directory, continuation.as_ref().map(ListContinuation::as_str));
            let tail = if bound { page.tail() } else { ChildTail::Unknown };
            Ok(ChildPage::from_provider_entries(
                page.entries(), prefix, store.prefix.as_ref(), &directory, limit, tail, !bound || page.missing_names(),
            ))
        }).await
    }

    /// Stages uncommitted blocks via `Put Block` (`comp=block`), keeping bytes invisible until [`Self::complete`].
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let run_id = Uuid::new_v4();
            let (block_ids, digest, size) = match store.put_blocks(key, &physical, run_id, payload).await {
                Ok(staged) => staged,
                Err((upload_err, uploaded_any)) => {
                    if !uploaded_any {
                        return Err(upload_err);
                    }
                    let run = run_id.simple().to_string();
                    return match store.discard_uncommitted(key, |id| {
                        base64::engine::general_purpose::STANDARD
                            .decode(id)
                            .is_ok_and(|bytes| bytes.starts_with(run.as_bytes()))
                    }).await {
                        Ok(_) => Err(upload_err),
                        Err(abort_err) => Err(Error::MultipartAbort {
                            upload: Box::new(upload_err),
                            abort: Box::new(abort_err),
                        }),
                    };
                }
            };

            let opaque = serde_json::to_vec(&AzureUploadTokenPayload {
                operation_id: UploadOperationId::from_uuid(run_id),
                block_ids,
                digest,
                size,
            })
            .map_err(|error| Error::Task(error.to_string()))?;
            Ok(UploadToken::mint(store.namespace.clone(), key.clone(), STAGED_UPLOAD, &opaque))
        }).await
    }

    /// Commits staged blocks create-only via `Put Block List` (`comp=blocklist`, `if-none-match: *`).
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let AzureUploadTokenPayload { operation_id, block_ids, digest, size } =
            self.decode_token(token)?;
        let key = token.key().clone();
        let store = self.clone();
        let completion = self.io.run_async(&ReadContext::foreground(), async move {
            store.commit_blocks(&key, &block_ids, operation_id).await
        }).await?;
        match completion {
            BlockListCompletion::Outcome(outcome) => Ok(outcome),
            BlockListCompletion::Ended(text) => {
                self.settle_ended_upload(token.key(), operation_id, digest, size, &text).await
            }
        }
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let payload = self.decode_token(token)?;
        if !payload.block_ids.is_empty() {
            let key = token.key().clone();
            let store = self.clone();
            let block_ids = payload.block_ids;
            let _ = self.io.run_async(&ReadContext::foreground(), async move {
                let ids: HashSet<_> = block_ids.iter().map(String::as_str).collect();
                store.discard_uncommitted(&key, |id| ids.contains(id)).await
            }).await?;
        }
        // Only verified completion of THIS single-use upload_op settles termination on Azure.
        // Otherwise a delayed Put Block / Put Block List (or zero-byte `<BlockList/>`) cannot be
        // fenced (matching cancel_fork), so non-owned aborts stay Unconfirmed.
        match self.completed(token).await? {
            Some(meta) => Ok(AbortOutcome::AlreadyEnded { completed: Some(meta) }),
            None => Ok(AbortOutcome::Unconfirmed),
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let payload = self.decode_token(token)?;
        self.verify_owned_upload(token.key(), payload.operation_id, payload.digest, payload.size).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        self.physical_key(key)?;
        let key = key.clone();
        let namespace = self.namespace.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            let run_id = Uuid::new_v4();
            Ok(ForkUploadToken::mint(id, namespace, key, FORK_UPLOAD, run_id.as_bytes()))
        }).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let run_id = self.fork_block_run(token)?;
        let key = token.key().clone();
        let operation_id = UploadOperationId::from_uuid(token.id().0);
        let store = self.clone();
        let (completion, digest, size) = self.io.run_async(&ReadContext::foreground(), async move {
            let physical = store.physical_key(&key)?;
            let (block_ids, digest, size) = store
                .put_blocks(&key, &physical, run_id, payload)
                .await
                .map_err(|(error, _)| error)?;
            expected.check(&key, digest, size)?;
            let completion = store.commit_blocks(&key, &block_ids, operation_id).await?;
            Ok((completion, digest, size))
        }).await?;
        let outcome = match completion {
            BlockListCompletion::Outcome(outcome) => Ok(outcome),
            BlockListCompletion::Ended(text) => {
                self.settle_ended_upload(token.key(), operation_id, digest, size, &text).await
            }
        }?;
        Ok(token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        self.fork_block_run(token)?;
        // Allocation only minted a local run id. Once attached, a delayed Put Block
        // remains possible. A blob-wide DELETE could race a sibling between list
        // and delete, so leave uncommitted blocks to provider expiry.
        Ok(token.reply((), ForkCancellation::AllocationReleased))
    }

    async fn completed_fork(
        &self,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        let _ = self.fork_block_run(token)?;
        let Some(expected_size) = expected.length else {
            return Err(Error::Task(format!(
                "fork upload completion check for {} requires expected length",
                token.key()
            )));
        };
        self.verify_owned_upload(
            token.key(),
            UploadOperationId::from_uuid(token.id().0),
            expected.sha256,
            expected_size,
        )
        .await.map(|observed| token.reply(expected, observed))
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

impl AzureBlobStore {
    async fn head_with_operation(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<(BlobMeta, Option<UploadOperationId>)> {
        let key = key.clone();
        let store = self.clone();
        self.io.run_async(ctx, async move {
            let key = &key;
            let physical = store.physical_key(key)?;
            let url = store.blob_url(&physical)?;
            let response = store.send_authed(key, Method::HEAD, &url, Bytes::new(), &[]).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                return Err(map_read_status(key, status, &headers, &text));
            }
            let size = response
                .headers()
                .get("content-length")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| Error::invalid_object_size(key))?;
            let tag = require_etag(key, response.headers())?;
            let version = store.response_version(&physical, response.headers());
            let operation_id = response
                .headers()
                .get(AZURE_UPLOAD_OP_HEADER)
                .and_then(|v| v.to_str().ok())
                .and_then(UploadOperationId::parse_hex);
            Ok((BlobMeta { key: key.clone(), size, tag, sha256: None, version }, operation_id))
        }).await
    }

    async fn verify_owned_upload(
        &self,
        key: &ObjectKey,
        operation_id: UploadOperationId,
        expected_digest: [u8; 32],
        expected_size: u64,
    ) -> Result<Option<BlobMeta>> {
        let ctx = ReadContext::foreground();
        let (meta, observed_op) = match self.head_with_operation(key, &ctx).await {
            Ok(found) => found,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if meta.size != expected_size || observed_op != Some(operation_id) {
            return Ok(None);
        }
        let tagged = self.get_tagged(key, &ctx).await?;
        Ok(tagged
            .filter(|(bytes, tag)| {
                *tag == meta.tag
                    && bytes.len() as u64 == expected_size
                    && sha256(bytes) == expected_digest
            })
            .map(|_| meta))
    }

    async fn settle_ended_upload(
        &self,
        key: &ObjectKey,
        operation_id: UploadOperationId,
        expected_digest: [u8; 32],
        expected_size: u64,
        text: &str,
    ) -> Result<CreateOutcome> {
        let ctx = ReadContext::foreground();
        let (observation, absent_message) = match self.head_with_operation(key, &ctx).await {
            Err(Error::MissingObject(_)) => (
                EndedUploadObservation::Absent,
                format!("Azure staged block list ended and blob is absent: {text}"),
            ),
            Err(error) => return Err(error),
            Ok((meta, observed_op)) => {
                if meta.size != expected_size {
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
                            format!("Azure staged block list ended and blob disappeared during read-back: {text}"),
                        ),
                        Some((_, tag)) if tag != meta.tag => (
                            EndedUploadObservation::Absent,
                            "Azure blob ETag changed during ended-upload verification".into(),
                        ),
                        Some((bytes, _)) => (
                            EndedUploadObservation::Present {
                                tag: meta.tag,
                                content_matches: bytes.len() as u64 == expected_size
                                    && sha256(&bytes) == expected_digest,
                                operation_matches: observed_op == Some(operation_id),
                            },
                            String::new(),
                        ),
                    }
                }
            }
        };
        settle_ended_upload_observation(
            key,
            observation,
            format!("Azure staged block list ended for {key} without creating the occupying blob"),
            absent_message,
        )
    }
    fn fork_block_run(&self, token: &ForkUploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        token.body(FORK_UPLOAD)
            .and_then(|body| Uuid::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("invalid Azure fork handle".into()))
    }

    async fn put_blocks(
        &self, key: &ObjectKey, physical: &ObjectKey, run_id: Uuid, payload: StagePayload,
    ) -> std::result::Result<(Vec<String>, [u8; 32], u64), (Error, bool)> {
        let url = self.blob_url(physical).map_err(|error| (error, false))?;
        let mut ids = Vec::new();
        let mut digest = Sha256::new();
        let mut size = 0;
        let mut attempted = false;
        match payload {
            StagePayload::Bytes(bytes) => {
                for chunk in bytes.chunks(AZURE_BLOCK_BYTES) {
                    attempted = true;
                    let id = self
                        .put_block(key, &url, run_id, ids.len(), bytes.slice_ref(chunk))
                        .await
                        .map_err(|error| (error, attempted))?;
                    ids.push(id);
                    digest.update(chunk);
                    size += chunk.len() as u64;
                }
            }
            StagePayload::File(path) => {
                let mut file = File::open(&path).await.map_err(|error| (Error::io(&path, error), false))?;
                let mut chunk = Vec::with_capacity(AZURE_BLOCK_BYTES);
                loop {
                    chunk.clear();
                    (&mut file).take(AZURE_BLOCK_BYTES as u64).read_to_end(&mut chunk).await
                        .map_err(|error| (Error::io(&path, error), attempted))?;
                    if chunk.is_empty() { break; }
                    attempted = true;
                    let id = self
                        .put_block(key, &url, run_id, ids.len(), Bytes::copy_from_slice(&chunk))
                        .await
                        .map_err(|error| (error, attempted))?;
                    ids.push(id);
                    digest.update(&chunk);
                    size += chunk.len() as u64;
                }
            }
        }
        Ok((ids, digest.finalize().into(), size))
    }

    async fn put_block(&self, key: &ObjectKey, url: &Url, run_id: Uuid, index: usize, bytes: Bytes) -> Result<String> {
        if index >= AZURE_MAX_BLOCKS {
            return Err(Error::Task("Azure upload exceeds the block count limit".into()));
        }
        let block_id = base64::engine::general_purpose::STANDARD.encode(format!("{}-{index:08}", run_id.simple()));
        let mut url = url.clone();
        url.query_pairs_mut().append_pair("comp", "block").append_pair("blockid", &block_id);
        let response = self.send_authed(key, Method::PUT, &url, bytes, &[]).await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            let text = refusal_text(key, response).await?;
            return Err(map_write_status(key, status, &headers, &text));
        }
        Ok(block_id)
    }

    async fn commit_blocks(
        &self,
        key: &ObjectKey,
        block_ids: &[String],
        operation_id: UploadOperationId,
    ) -> Result<BlockListCompletion> {
        let physical = self.physical_key(key)?;
        let mut blocks = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for id in block_ids {
            blocks.push_str("<Uncommitted>");
            blocks.push_str(id);
            blocks.push_str("</Uncommitted>");
        }
        blocks.push_str("</BlockList>");
        let mut url = self.blob_url(&physical)?;
        url.query_pairs_mut().append_pair("comp", "blocklist");
        let op_hex = operation_id.as_hex();
        let response = self
            .send_authed(
                key,
                Method::PUT,
                &url,
                Bytes::from(blocks),
                &[
                    ("if-none-match", "*"),
                    ("content-type", "application/xml"),
                    (AZURE_UPLOAD_OP_HEADER, &op_hex),
                ],
            )
            .await?;
        let status = response.status().as_u16();
        if status == 412 {
            return Ok(BlockListCompletion::Outcome(CreateOutcome::Occupied));
        }
        if !response.status().is_success() {
            let headers = response.headers().clone();
            let text = refusal_text(key, response).await?;
            if status == 409 && is_blob_already_exists(&headers, &text) {
                return Ok(BlockListCompletion::Outcome(CreateOutcome::Occupied));
            }
            if status == 400
                && matches!(
                    azure_error_code(&headers, &text),
                    None | Some("InvalidBlockList" | "InvalidBlockId")
                )
            {
                return Ok(BlockListCompletion::Ended(text));
            }
            return Err(map_write_status(key, status, &headers, &text));
        }
        Ok(BlockListCompletion::Outcome(CreateOutcome::Created(
            require_etag(key, response.headers())?,
        )))
    }

    /// Returns `Ok(true)` when this call actively deleted the upload's uncommitted blocks and
    /// re-listing confirmed their absence, or `Ok(false)` when the upload had already ended.
    async fn discard_uncommitted(&self, key: &ObjectKey, belongs_to_upload: impl Fn(&str) -> bool) -> Result<bool> {
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let blocks = self.uncommitted_blocks(key, &url).await?;
        if !blocks.iter().any(|block| belongs_to_upload(&block.name)) {
            return Ok(false);
        }
        if blocks.iter().any(|block| !belongs_to_upload(&block.name)) {
            return Err(Error::Remote {
                key: key.to_string(),
                message: format!("Azure uncommitted blocks for {key} include another upload"),
            });
        }

        // Azure can delete an uncommitted-only blob as a whole. The precondition protects
        // a committed blob that wins the race. Only the block inventory proves absence.
        let response = self.send_authed(key, Method::DELETE, &url, Bytes::new(), &[("if-none-match", "*")]).await?;
        let status = response.status().as_u16();
        let deleted_uncommitted = match status {
            200 | 202 | 204 => true,
            412 => false,
            404 => {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                if is_missing_blob(&headers, &text) {
                    false
                } else {
                    return Err(map_write_status(key, status, &headers, &text));
                }
            }
            _ => {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                return Err(map_write_status(key, status, &headers, &text));
            }
        };
        let blocks = self.uncommitted_blocks(key, &url).await?;
        if blocks.iter().any(|block| belongs_to_upload(&block.name)) {
            return Err(Error::Remote {
                key: key.to_string(),
                message: format!("Azure still reports uncommitted blocks for {key}"),
            });
        }
        Ok(deleted_uncommitted)
    }

    async fn uncommitted_blocks(&self, key: &ObjectKey, url: &Url) -> Result<Vec<UncommittedBlock>> {
        let mut url = url.clone();
        url.query_pairs_mut().append_pair("comp", "blocklist").append_pair("blocklisttype", "uncommitted");
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        if status == 404 {
            let text = refusal_text(key, response).await?;
            if is_missing_blob(&headers, &text) {
                return Ok(Vec::new());
            }
            return Err(map_read_status(key, status, &headers, &text));
        }
        let text = response.text().await.map_err(|error| Error::Remote {
            key: key.to_string(), message: error.to_string(),
        })?;
        let AzureBlockListResponse::BlockList(list) = azure_listing_xml(status, &text, key)?;
        Ok(list.uncommitted_blocks.blocks)
    }
}

fn valid_block_id(id: &str) -> bool {
    id.len() <= 88 && base64::engine::general_purpose::STANDARD.decode(id)
        .is_ok_and(|bytes| !bytes.is_empty() && bytes.len() <= 64)
}

#[derive(Deserialize)]
enum AzureBlockListResponse {
    BlockList(UncommittedBlockList),
}

#[derive(Deserialize)]
struct UncommittedBlockList {
    #[serde(default, rename = "UncommittedBlocks")]
    uncommitted_blocks: UncommittedBlocks,
}

#[derive(Default, Deserialize)]
struct UncommittedBlocks {
    #[serde(default, rename = "Block")]
    blocks: Vec<UncommittedBlock>,
}

#[derive(Deserialize)]
struct UncommittedBlock {
    #[serde(rename = "Name")]
    name: String,
}

#[async_trait]
impl VersionInventory for AzureBlobStore {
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
            for item in items {
                let Some(logical) = ObjectKey::from_provider_listing(Some(&item.name), store.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
                let ver = item.version_id.filter(|id| !id.is_empty()).ok_or_else(|| Error::Remote {
                    key: logical.to_string(), message: "Azure version inventory lacks a version identifier".into(),
                })?;
                let size = item.properties.as_ref().and_then(|p| p.content_length)
                    .ok_or_else(|| Error::invalid_object_size(&logical))?;
                entries.push(VersionEntry {
                    key: logical,
                    version: PhysicalObjectVersion {
                        namespace: store.azure_namespace.clone(),
                        key: item.name.clone(),
                        version: ver,
                    },
                    size,
                    is_latest: item.is_current_version.unwrap_or(false),
                    is_delete_marker: false,
                });
            }
            Ok(VersionPage { entries, next })
        }).await
    }
}

#[async_trait]
impl RetentionHolds for AzureBlobStore {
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
            if version.namespace != store.azure_namespace || version.key != physical.as_str() || version.version.is_empty() {
                return Err(Error::InvalidKey(version.key.clone()));
            }
            let mut url = store.blob_url(&physical)?;
            url.query_pairs_mut()
                .append_pair("comp", "immutabilitypolicy")
                .append_pair("versionid", &version.version);
            let secs = retain_until.0.div_euclid(1_000_000);
            let dt = chrono::DateTime::from_timestamp(secs, 0).unwrap_or(chrono::DateTime::UNIX_EPOCH);
            let rfc1123 = dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            let response = store
                .send_authed(
                    key,
                    Method::PUT,
                    &url,
                    Bytes::new(),
                    &[
                        ("x-ms-immutability-policy-until-date", &rfc1123),
                        ("x-ms-immutability-policy-mode", "Locked"),
                    ],
                )
                .await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let headers = response.headers().clone();
                let text = refusal_text(key, response).await?;
                if status == 404 && is_missing_blob(&headers, &text) {
                    return Err(Error::MissingObject(key.to_string()));
                }
                return Err(map_write_status(key, status, &headers, &text));
            }
            Ok(())
        }).await
    }
}

enum RetirementTarget {
    Version(String),
    Current(Tag),
}

impl BlobItem {
    fn retirement_target(self, key: &ObjectKey, versioning: AzureVersioning) -> Result<(RetirementTarget, Option<Timestamp>)> {
        let properties = self.properties.as_ref();
        let target = match self.version_id {
            Some(id) if !id.trim().is_empty() => RetirementTarget::Version(id),
            None if matches!(versioning, AzureVersioning::Unversioned) && self.is_current_version.is_none() => {
                let tag = require_strong_etag(key, properties.and_then(|p| p.etag.as_deref()))?;
                RetirementTarget::Current(tag)
            }
            _ => return Err(Error::Remote {
                key: key.to_string(), message: "Azure retirement lacks a version identifier".into(),
            }),
        };
        let until = properties.and_then(|p| p.immutability_until.as_deref()).and_then(parse_http_date_micros);
        Ok((target, until))
    }
}

#[async_trait]
impl BlobRetirement for AzureBlobStore {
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
                let targets = items.into_iter().filter(|item| item.name == physical.as_str())
                    .map(|item| item.retirement_target(key, store.versioning)).collect::<Result<Vec<_>>>()?;
                for (target, hold) in targets {
                    let mut del_url = store.blob_url(&physical)?;
                    let condition;
                    let headers: &[(&str, &str)] = match &target {
                        RetirementTarget::Version(id) => {
                            del_url.query_pairs_mut().append_pair("versionid", id);
                            &[]
                        }
                        RetirementTarget::Current(tag) => {
                            condition = [("if-match", conditional_etag(tag)?)];
                            &condition
                        }
                    };
                    let del = store.send_authed(key, Method::DELETE, &del_url, Bytes::new(), headers).await?;
                    match del.status().as_u16() {
                        200 | 202 | 204 => {}
                        // The version went meanwhile, if the store says so. Without its word nobody knows, and the erase is not done.
                        404 => {
                            let headers = del.headers().clone();
                            let err_text = refusal_text(key, del).await?;
                            if !is_missing_blob(&headers, &err_text) {
                                return Err(map_read_status(key, 404, &headers, &err_text));
                            }
                        }
                        403 | 409 => {
                            if let Some(until) = hold {
                                latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                            } else {
                                let status = del.status().as_u16();
                                let err_text = refusal_text(key, del).await?;
                                return Err(map_status(key, status, &err_text));
                            }
                        }
                        s => {
                            let err_text = refusal_text(key, del).await?;
                            return Err(map_status(key, s, &err_text));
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

fn parse_http_date_micros(raw: &str) -> Option<Timestamp> {
    let dt = chrono::DateTime::parse_from_rfc2822(raw)
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(raw))
        .ok()?;
    Some(Timestamp(dt.timestamp_micros()))
}

/// Whether the body of `headers` has a stated end ([`rtdb_blob::object::names_its_end`]).
fn names_its_end(headers: &http::HeaderMap) -> bool {
    let value = |name: http::HeaderName| headers.get(name).map(|value| value.as_bytes());
    rtdb_blob::object::names_its_end(value(http::header::CONTENT_LENGTH), value(http::header::TRANSFER_ENCODING))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credential_port::AzureCredential;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct StaticAzurePort;

    #[test]
    fn child_enumeration_reads_blob_names_on_both_sides_of_a_prefix() {
        use ProviderChild::{Object, Prefix};

        let AzureChildResponse::EnumerationResults(page) = quick_xml::de::from_str(concat!(
            "<EnumerationResults><Blobs>",
            "<Blob><Name>pool/a</Name><Properties><Content-Length>unreadable</Content-Length></Properties></Blob>",
            "<BlobPrefix><Name>pool/subdir/</Name></BlobPrefix>",
            "<Unexpected><Name>pool/unknown</Name></Unexpected>",
            "<Blob><Name>pool/duplicate</Name><Properties/><Name>pool/conflict</Name></Blob>",
            "<Blob><Name><UnexpectedTag/></Name></Blob>",
            "<Blob><Name>pool/z</Name></Blob>",
            "</Blobs><NextMarker>next</NextMarker></EnumerationResults>",
        )).unwrap();
        assert_eq!(page.entries().collect::<Vec<_>>(), [Object(Some("pool/a")), Prefix(Some("pool/subdir/")),
            Object(None), Object(None), Object(None), Object(Some("pool/z"))]);
        assert!(page.missing_names());
        assert!(matches!(page.tail(), ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));

        let AzureChildResponse::EnumerationResults(terminal) = quick_xml::de::from_str(
            "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>",
        ).unwrap();
        assert!(!terminal.missing_names());
        assert!(matches!(terminal.tail(), ChildTail::End));

        let AzureChildResponse::EnumerationResults(garbled) = quick_xml::de::from_str(
            "<EnumerationResults><Blobs>garbled</Blobs><NextMarker>next</NextMarker></EnumerationResults>",
        ).unwrap();
        assert!(garbled.missing_names());
        assert!(matches!(garbled.tail(), ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));

        let AzureChildResponse::EnumerationResults(duplicate) = quick_xml::de::from_str(concat!(
            "<EnumerationResults><NextMarker>first</NextMarker><Blobs>",
            "<Blob><Name>pool/healthy</Name></Blob></Blobs><NextMarker>second</NextMarker></EnumerationResults>",
        )).unwrap();
        assert_eq!(duplicate.entries().collect::<Vec<_>>(), [Object(Some("pool/healthy"))]);
        assert!(matches!(duplicate.tail(), ChildTail::Unknown));
        let AzureChildResponse::EnumerationResults(separate) = quick_xml::de::from_str(concat!(
            "<EnumerationResults><Blobs><Blob><Name>pool/a</Name></Blob></Blobs>",
            "<Blobs><Blob><Name>pool/b</Name></Blob></Blobs><NextMarker>next</NextMarker></EnumerationResults>",
        )).unwrap();
        assert_eq!(separate.entries().collect::<Vec<_>>(), [Object(Some("pool/a")), Object(Some("pool/b"))]);
        assert!(separate.missing_names());
        assert!(matches!(separate.tail(), ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));
        assert!(quick_xml::de::from_str::<AzureChildResponse>(
            "<Unexpected><Blobs/><NextMarker/></Unexpected>",
        ).is_err());
    }

    #[test]
    fn child_enumeration_distinguishes_encoded_and_literal_names() {
        let AzureChildResponse::EnumerationResults(page) = quick_xml::de::from_str(concat!(
            r#"<EnumerationResults><Prefix Encoded="true">pool/</Prefix><Blobs>"#,
            r#"<Blob><Name Encoded="true">pool/a%2Fb</Name></Blob>"#,
            r#"<BlobPrefix><Name Encoded="true">pool/a%2Fb/</Name></BlobPrefix>"#,
            r#"<Blob><Name Encoded="false">pool/literal%2F</Name></Blob>"#,
            r#"</Blobs><NextMarker Encoded="true">more</NextMarker></EnumerationResults>"#,
        )).unwrap();
        assert_eq!(page.entries().collect::<Vec<_>>(), [
            ProviderChild::Object(None), ProviderChild::Prefix(None), ProviderChild::Object(Some("pool/literal%2F")),
        ]);
        assert!(!page.matches_request("container", "pool/", None));
        assert!(matches!(page.tail(), ChildTail::Unknown));
    }

    #[test]
    fn a_child_listing_echo_must_match_the_requested_namespace_and_marker() {
        let AzureChildResponse::EnumerationResults(page) = quick_xml::de::from_str(concat!(
            "<EnumerationResults ContainerName=\"container\"><Prefix>pool/</Prefix><Delimiter>/</Delimiter>",
            "<Marker>current</Marker><Blobs/><NextMarker/></EnumerationResults>",
        )).unwrap();
        assert!(page.matches_request("container", "pool/", Some("current")));
        assert!(!page.matches_request("other", "pool/", Some("current")));
        assert!(!page.matches_request("container", "other/", Some("current")));
        assert!(!page.matches_request("container", "pool/", None));
    }
    #[async_trait]
    impl AzureCredentialPort for StaticAzurePort {
        async fn credential(&self) -> rtdb_value::error::Result<AzureCredential> {
            Ok(AzureCredential {
                auth: AzureAuth::SharedKey { account: "acct".into(), key: "a2V5".into() },
                expires_at: None,
            })
        }
    }

    #[tokio::test]
    async fn fork_allocation_sends_no_azure_put_block() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let blocks = AtomicUsize::new(0);
        let serve = async {
            let probe = respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
            assert!(probe.starts_with("get ") && probe.contains("restype=container"));
            let put_block = fixture_request(&listener).await;
            assert!(put_block.request.contains("comp=block&blockid="));
            assert_eq!(put_block.body, b"data");
            blocks.fetch_add(1, Ordering::SeqCst);
            put_block.reply("201 Created", "", "").await;
            let commit = respond(&listener, "201 Created", "ETag: \"az-fork\"\r\n", "").await;
            assert!(commit.contains("comp=blocklist") && commit.contains("if-none-match: *"));
        };
        let exercise = async {
            let mut cfg = AzureConfig::new("acct", "cont");
            let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
            let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
            let grant = Infrastructure::new(network, vec![origin], None).unwrap();
            let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
            cfg.storage_account_endpoint = Some(endpoint);
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("fork").unwrap();
            let empty = store.allocate_fork(&key, ForkUploadId(Uuid::new_v4()), 4).await.unwrap();
            assert_eq!(store.cancel_fork(&empty).await.unwrap().open(&empty, ()).unwrap(), ForkCancellation::AllocationReleased);
            let token = store.allocate_fork(&key, ForkUploadId(Uuid::new_v4()), 4).await.unwrap();
            assert_eq!(blocks.load(Ordering::SeqCst), 0);
            let expected = ExpectedObject { sha256: sha256(b"data"), length: Some(4) };
            let file = tempfile::NamedTempFile::new().unwrap();
            tokio::fs::write(file.path(), b"data").await.unwrap();
            let result = store.transfer_fork(&token, StagePayload::File(file.path().to_owned()), expected).await.unwrap().open(&token, expected).unwrap();
            assert!(matches!(result, CreateOutcome::Created(_)));
            assert_eq!(blocks.load(Ordering::SeqCst), 1);
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    #[tokio::test]
    async fn azure_open_refuses_missing_container_and_handles_staged_blocklist_and_abort() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            // 1. Missing container probe -> 404 refuses open (never creates container)
            respond(&listener, "404 Not Found", "", "").await;
            // 2. Existing container probe -> 200 OK
            respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
            // 3. Stage Put Block
            let req_block = respond(&listener, "201 Created", "", "").await;
            assert!(req_block.contains("comp=block&blockid="));
            // 4. Complete Put Block List with If-None-Match: * and x-ms-meta-rtdb_upload_op
            let commit_req = fixture_request(&listener).await;
            assert!(commit_req.request.contains("comp=blocklist"));
            assert_eq!(commit_req.header("if-none-match"), Some("*"));
            let op_hex = commit_req.header(AZURE_UPLOAD_OP_HEADER).expect("upload op header").to_owned();
            assert_eq!(AZURE_UPLOAD_OP_HEADER, format!("x-ms-meta-{}", rtdb_blob::UPLOAD_OPERATION_METADATA_KEY));
            commit_req.reply("201 Created", "ETag: \"az-1\"\r\n", "").await;
            let blocks = respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
            assert!(blocks.starts_with("get /cont/immutable/staged/blob?comp=blocklist&blocklisttype=uncommitted "));
            let meta_headers = format!("ETag: \"az-1\"\r\n{AZURE_UPLOAD_OP_HEADER}: {op_hex}\r\n");
            let head = respond(&listener, "200 OK", &meta_headers, "data").await;
            assert!(head.starts_with("head /cont/immutable/staged/blob "));
            let get = respond(&listener, "200 OK", &meta_headers, "data").await;
            assert!(get.starts_with("get /cont/immutable/staged/blob "));
        });

        let mut cfg = AzureConfig::new("acct", "cont");
        let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
        let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
        let grant = Infrastructure::new(network, vec![origin], None).unwrap();
        let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
        cfg.storage_account_endpoint = Some(endpoint);
        let mut unlisted = cfg.clone();
        unlisted.storage_account_endpoint = Some("http://unlisted.example:8080".into());
        let error = unlisted.open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root())
            .await.err().unwrap();
        assert!(matches!(error, Error::ProbeRefused { .. }));
        let err = cfg
            .open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root())
            .await
            .err()
            .expect("expected probe refusal");
        assert!(matches!(err, Error::ProbeRefused { .. }));

        let opened = cfg
            .open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root())
            .await
            .unwrap();
        assert!(matches!(opened.profile.holds, Holds::Retention(_)));

        let key = ObjectKey::new("staged/blob").unwrap();
        let token = opened.immutable.stage(&key, StagePayload::Bytes(Bytes::from_static(b"data"))).await.unwrap();
        let published = opened.immutable.complete_staged(&token, sha256(b"data"), 4).await.unwrap();
        let ended = opened.immutable.abort(&token).await.unwrap();
        assert_eq!(ended.completed().map(|meta| (&meta.key, &meta.tag)), Some((&key, &published.tag)));
        server.await.unwrap();
    }

    mod http_contract;

    #[tokio::test]
    async fn version_listing_and_retirement_send_distinct_prefixes_and_replay_native_markers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serve = async {
            respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
            let listed = respond(&listener, "200 OK", "", concat!(
                "<EnumerationResults><Blobs><Blob><Name>base/dir/key</Name><VersionId>v1</VersionId>",
                "<IsCurrentVersion>true</IsCurrentVersion><Properties><Content-Length>7</Content-Length></Properties>",
                "</Blob></Blobs><NextMarker>a+b</NextMarker></EnumerationResults>",
            )).await;
            assert!(listed.starts_with("get /cont?restype=container&comp=list&include=versions&maxresults=2&prefix=base%2fdir%2f "));

            let first = respond(
                &listener, "200 OK", "", "<EnumerationResults><Blobs/><NextMarker>c+d</NextMarker></EnumerationResults>",
            ).await;
            assert!(first.starts_with("get /cont?restype=container&comp=list&include=versions&prefix=base%2fdir%2fkey "));
            let second = respond(&listener, "200 OK", "", concat!(
                "<EnumerationResults><Blobs><Blob><Name>base/dir/key-neighbor</Name><VersionId>v2</VersionId></Blob>",
                "<Blob><Name>base/dir/key</Name><VersionId>v1</VersionId></Blob></Blobs><NextMarker/></EnumerationResults>",
            )).await;
            assert!(second.starts_with("get /cont?restype=container&comp=list&include=versions&prefix=base%2fdir%2fkey&marker=c%2bd "));
            let deleted = respond(&listener, "204 No Content", "", "").await;
            assert!(deleted.starts_with("delete /cont/base/dir/key?versionid=v1 "));
        };
        let exercise = async {
            let mut cfg = AzureConfig::new("acct", "cont");
            let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
            let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
            let grant = Infrastructure::new(network, vec![origin], None).unwrap();
            let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
            cfg.storage_account_endpoint = Some(endpoint);
            cfg.prefix = Some("base".into());
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();

            let directory = ObjectKey::new("dir").unwrap();
            let key = ObjectKey::new("dir/key").unwrap();
            let page = store.list_versions(Some(&directory), None, 2).await.unwrap();
            assert_eq!(page.next.unwrap().as_str(), "a+b");
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].key, key);
            assert_eq!(page.entries[0].version.version, "v1");
            assert_eq!(page.entries[0].size, 7);
            assert!(page.entries[0].is_latest);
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
            respond(&listener, "200 OK", "x-ms-has-immutability-policy: true\r\n", "").await;
            let mut request = fixture_request(&listener).await;
            request.reader.get_mut().write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 64\r\nConnection: close\r\n\r\ncut").await.unwrap();
            drop(request);
            respond(&listener, "404 Not Found", "x-ms-error-code: BlobNotFound\r\n", "").await;
        };
        let exercise = async {
            let mut cfg = AzureConfig::new("acct", "cont");
            let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
            let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
            let grant = Infrastructure::new(network, vec![origin], None).unwrap();
            let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
            cfg.storage_account_endpoint = Some(endpoint);
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();

            let key = ObjectKey::new("dir/key").unwrap();
            let refused = store.get_tagged(&key, &ReadContext::foreground()).await.unwrap_err();
            assert!(matches!(refused, Error::Remote { .. }), "{refused:?}");
            assert!(store.get_tagged(&key, &ReadContext::foreground()).await.unwrap().is_none());
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    /// Unrun. An archived blob exists, so a reader that finds it is not told that nothing is there.
    #[test]
    fn an_archived_blob_is_no_missing_one() {
        let coded = |code: &str| HeaderMap::from_iter([(
            http::HeaderName::from_static("x-ms-error-code"), http::HeaderValue::from_str(code).unwrap(),
        )]);
        for (code, missing) in [("BlobNotFound", true), ("BlobArchived", false), ("ContainerNotFound", false)] {
            assert_eq!(is_missing_blob(&coded(code), ""), missing, "{code}");
            assert_eq!(is_missing_blob(&HeaderMap::new(), &format!("<Error><Code>{code}</Code></Error>")), missing, "{code}");
        }
        for unsaid in ["", "<html>404 Not Found</html>"] {
            assert!(!is_missing_blob(&HeaderMap::new(), unsaid), "a 404 without the store's code proves no absence: {unsaid:?}");
        }
        assert!(matches!(
            map_read_status(&ObjectKey::new("dir/key").unwrap(), 404, &coded("BlobArchived"), ""), Error::Remote { .. },
        ));
    }

    struct FixtureRequest {
        reader: BufReader<tokio::net::TcpStream>,
        request: String,
        target: String,
        body: Vec<u8>,
    }

    async fn fixture_request(listener: &TcpListener) -> FixtureRequest {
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
            req_text.push_str(&line);
        }
        let mut body = vec![0; content_len];
        reader.read_exact(&mut body).await.unwrap();
        let target = req_text.lines().next().unwrap().split_whitespace().nth(1).unwrap().to_owned();
        FixtureRequest { reader, request: req_text.to_ascii_lowercase(), target, body }

    }

    impl FixtureRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.request.lines().skip(1).filter_map(|line| line.split_once(':'))
                .find_map(|(header, value)| (header == name).then(|| value.trim()))
        }

        fn block_id(&self) -> String {
            let url = Url::parse(&format!("http://localhost{}", self.target)).unwrap();
            url.query_pairs().find_map(|(key, value)| (key == "blockid").then(|| value.into_owned())).unwrap()
        }

        async fn reply(mut self, status: &str, extra: &str, body: &str) -> String {
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{}",
                body.len(),
                if self.request.starts_with("head ") { "" } else { body }
            );
            self.reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
            self.request
        }
    }

    async fn respond(listener: &TcpListener, status: &str, extra: &str, body: &str) -> String {
        fixture_request(listener).await.reply(status, extra, body).await
    }
}
