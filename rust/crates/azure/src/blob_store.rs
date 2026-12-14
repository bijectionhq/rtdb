//! Native Azure Blob Storage byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses the shared outbound infrastructure client authenticated exclusively through the host-supplied
//! [`AzureCredentialPort`] (SharedKey HMAC-SHA256 or Bearer token). Reads no environment,
//! runs no subprocess, contacts no IMDS, never creates containers during open, probes container
//! properties once at open, and mints an exact [`NamespaceId`] from the probed facts.

use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    num::NonZeroUsize,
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
    BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome, Durability, EraseOutcome,
    ExpectedObject, ForkCancellation, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, UploadToken, VersionEntry, VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    object::ProviderChild,
    sha256, strong_entity_tag,
};
use rtdb_outbound::{HttpClient, HttpStream, Infrastructure, NonZeroTimeout};
use rtdb_value::{
    position::{PhysicalObjectVersion, S3ObjectNamespace},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

use crate::{
    AzureConfig,
    connection::resolve_endpoint,
    credential_port::{AzureAuth, AzureCredentialPort},
};

// Full object reads return a buffer through the blob port, including when the origin streams its response.
const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(512 << 20).unwrap();
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const AZURE_API_VERSION: &str = "2023-11-03";
const AZURE_BLOCK_BYTES: usize = 4 * 1024 * 1024;
/// Azure automatically garbage-collects uncommitted blocks after 7 days.
const AZURE_UNCOMMITTED_BLOCK_EXPIRY: Duration = Duration::from_secs(7 * 86_400);

#[derive(Serialize, Deserialize)]
struct AzureUploadTokenPayload {
    block_ids: Vec<String>,
    digest: [u8; 32],
    size: u64,
}

/// Passive native Azure Blob byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
pub struct AzureBlobStore {
    client: HttpClient<Infrastructure>,
    account: String,
    container: String,
    container_url: Url,
    prefix: Option<ObjectKey>,
    credentials: Arc<dyn AzureCredentialPort>,
    namespace: NamespaceId,
    azure_namespace: S3ObjectNamespace,
    io: Arc<IoRegion>,
}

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
                .map_err(|_| Error::Task("invalid Azure container URL".into()))?;
            segments.pop_if_empty();
            for part in physical.as_str().split('/') {
                segments.push(part);
            }
        }
        Ok(url)
    }

    fn decode_token(&self, token: &UploadToken) -> Result<AzureUploadTokenPayload> {
        token.verify_namespace(&self.namespace)?;
        serde_json::from_slice(token.opaque())
            .map_err(|error| Error::Task(format!("malformed Azure upload token: {error}")))
    }

    async fn listing_page(
        &self,
        key: &ObjectKey,
        listing: Listing,
        physical_prefix: Option<&str>,
        continuation: Option<&ListContinuation>,
    ) -> Result<EnumerationResults> {
        let mut url = self.container_url.clone();
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("restype", "container");
            query.append_pair("comp", "list");
            let limit = match listing {
                Listing::Current(limit) => Some(limit),
                Listing::Versions(limit) => {
                    query.append_pair("include", "versions");
                    Some(limit)
                }
                Listing::Retirement => {
                    query.append_pair("include", "versions");
                    None
                }
            };
            if let Some(limit) = limit {
                query.append_pair("maxresults", &limit.clamp(1, 5000).to_string());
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
        let text = response.text().await.unwrap_or_default();
        if status < 200 || status >= 300 {
            return Err(map_status(key, status, &text));
        }
        quick_xml::de::from_str(&text).map_err(|error| {
            let name = match listing {
                Listing::Versions(_) => "version list",
                Listing::Current(_) | Listing::Retirement => "list",
            };
            Error::Remote {
                key: key.to_string(),
                message: format!("malformed Azure {name} XML: {error}"),
            }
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
    headers.insert("x-ms-date", x_ms_date.parse().expect("valid date header"));
    headers.insert("x-ms-version", AZURE_API_VERSION.parse().expect("static version"));
    for &(name, value) in extra_headers {
        let hname = http::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| Error::Task(format!("invalid header name {name}: {error}")))?;
        let hval = http::header::HeaderValue::from_str(value)
            .map_err(|error| Error::Task(format!("invalid header value for {name}: {error}")))?;
        headers.insert(hname, hval);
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
            .map_err(|error| Error::Task(format!("invalid authorization header: {error}")))?,
    );

    let mut request = Request::builder().method(method).uri(url.as_str()).body(body)
        .map_err(|error| Error::Task(format!("invalid Azure request: {error}")))?;
    *request.headers_mut() = headers;
    client.stream(request, NonZeroTimeout::new(REQUEST_TIMEOUT).expect("positive timeout"), MAXIMUM_RESPONSE_BYTES)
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
    let key_bytes = base64::engine::general_purpose::STANDARD
        .decode(b64_key)
        .map_err(|error| format!("invalid Azure shared key base64: {error}"))?;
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

    let mut x_ms: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if lower.starts_with("x-ms-") {
            if let Ok(v) = value.to_str() {
                x_ms.insert(lower, v.trim().to_owned());
            }
        }
    }
    let mut canonical_headers = String::new();
    for (k, v) in &x_ms {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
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
    OpenedProvider::from_probed(profile, store, storage_root)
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
    let prefix = match config.prefix.as_deref().filter(|p| !p.is_empty()) {
        Some(p) => Some(ObjectKey::new(p)?),
        None => None,
    };
    let mut container_url = resolved.endpoint.clone();
    container_url
        .path_segments_mut()
        .map_err(|_| Error::probe_refused("azure", "invalid Azure endpoint path"))?
        .pop_if_empty()
        .push(&config.container);

    client.admit_origin(resolved.endpoint.as_str()).map_err(|error| Error::probe_refused("azure", error.to_string()))?;

    let cred = credentials
        .credential()
        .await
        .map_err(|error| Error::probe_refused("azure", format!("credential probe failed: {error}")))?;
    let mut probe_url = container_url.clone();
    probe_url.query_pairs_mut().append_pair("restype", "container");
    let probe_key = ObjectKey::new("probe").expect("valid");
    let response = send_azure_request(&client, &cred.auth, &probe_key, Method::GET, &probe_url, Bytes::new(), &[])
        .await
        .map_err(|error| Error::probe_refused("azure", format!("container probe failed: {error}")))?;
    if !response.status().is_success() {
        return Err(Error::probe_refused(
            "azure",
            format!(
                "container {} probe returned HTTP {} (container creation is a host provisioning command)",
                config.container,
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

    let namespace = NamespaceId::from_probe(format!(
        "azure:{}:{}:{}",
        resolved.endpoint, resolved.account, config.container
    ));
    let azure_namespace = S3ObjectNamespace {
        bucket: config.container.clone(),
        endpoint: Some(resolved.endpoint.to_string()),
        region: Some(resolved.account.clone()),
    };

    let store = Arc::new(AzureBlobStore {
        client,
        account: resolved.account,
        container: config.container.clone(),
        container_url,
        prefix,
        credentials,
        namespace: namespace.clone(),
        azure_namespace,
        io,
    });

    let profile = ProviderProfile {
        namespace,
        versioning: if versioned_header {
            Versioning::Versioned(Arc::clone(&store) as Arc<dyn VersionInventory>)
        } else {
            Versioning::Unversioned { observed: "azure:versioning:not-enabled".into() }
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

fn map_status(key: &ObjectKey, status: u16, body: &str) -> Error {
    match status {
        404 => Error::MissingObject(key.to_string()),
        416 => Error::InvalidRange { key: key.to_string(), start: 0, end: 0, length: 0 },
        401 | 403 => Error::PermissionDenied { key: key.to_string(), message: format!("HTTP {status}: {body}") },
        429 | 503 => Error::IoLaneFull,
        _ => Error::Remote { key: key.to_string(), message: format!("HTTP {status}: {body}") },
    }
}

fn require_write_etag(tag: &Tag) -> Result<&str> {
    let value = tag.0.trim();
    if value == "*" || value.is_empty() || value.starts_with("W/") || value.starts_with("w/") {
        return Err(Error::Task("Azure conditional writes require a strong ETag".into()));
    }
    Ok(value)
}

fn require_etag(key: &ObjectKey, headers: &HeaderMap) -> Result<Tag> {
    strong_entity_tag(headers.get("etag").and_then(|v| v.to_str().ok()))
        .map(Tag)
        .ok_or_else(|| Error::Remote {
            key: key.to_string(),
            message: "Azure response lacked a strong ETag".into(),
        })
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
            let matches = match echo.parts.as_slice() {
                [] => expected.is_empty(),
                [ChildNamePart::Text(value)] => value.as_str() == expected,
                _ => false,
            };
            if *seen || !matches {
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
            ChildEnumerationField::NextMarker(marker) => Some(marker.parts.as_slice()),
            _ => None,
        });
        let first = markers.next();
        if markers.next().is_some() {
            return ChildTail::Unknown;
        }
        match first {
            Some([]) => ChildTail::End,
            Some([ChildNamePart::Text(marker)]) if marker.is_empty() => ChildTail::End,
            Some([ChildNamePart::Text(marker)]) => ChildTail::More(ChildCursor::Provider(ListContinuation::new(marker.as_str()))),
            _ => ChildTail::Unknown,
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

impl ChildName {
    fn unambiguous_name(&self) -> Option<&str> {
        let mut names = self.fields.iter().filter_map(|field| match field {
            ChildNameField::Name(name) => Some(name),
            ChildNameField::Other => None,
        });
        let [ChildNamePart::Text(name)] = names.next()?.parts.as_slice() else { return None };
        names.next().is_none().then_some(name.as_str())
    }
}

#[derive(Deserialize)]
struct EnumerationResults {
    #[serde(rename = "Blobs", default)]
    blobs: Option<BlobsElement>,
    #[serde(rename = "NextMarker", default)]
    next_marker: Option<String>,
}

impl EnumerationResults {
    fn into_page(self) -> (Vec<BlobItem>, Option<ListContinuation>) {
        let items = self.blobs.map_or_else(Vec::new, |blobs| blobs.blob);
        let next = self.next_marker.filter(|marker| !marker.is_empty()).map(ListContinuation::new);
        (items, next)
    }
}

enum Listing {
    Current(usize),
    Versions(usize),
    Retirement,
}

#[derive(Deserialize)]
struct BlobsElement {
    #[serde(rename = "Blob", default)]
    blob: Vec<BlobItem>,
}

#[derive(Deserialize)]
struct BlobItem {
    #[serde(rename = "Name")]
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
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let response = self
            .send_authed(
                key,
                Method::PUT,
                &url,
                bytes,
                &[("x-ms-blob-type", "BlockBlob"), ("if-none-match", "*")],
            )
            .await?;
        let status = response.status().as_u16();
        if status == 409 || status == 412 {
            return Ok(CreateOutcome::Occupied);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        Ok(CreateOutcome::Created(require_etag(key, response.headers())?))
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let etag = require_write_etag(tag)?;
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let response = self
            .send_authed(
                key,
                Method::PUT,
                &url,
                bytes,
                &[("x-ms-blob-type", "BlockBlob"), ("if-match", etag)],
            )
            .await?;
        let status = response.status().as_u16();
        if status == 404 || status == 409 || status == 412 {
            return Ok(ReplaceOutcome::Conflict);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        Ok(ReplaceOutcome::Replaced(require_etag(key, response.headers())?))
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let etag = require_write_etag(tag)?;
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let response = self
            .send_authed(key, Method::DELETE, &url, Bytes::new(), &[("if-match", etag)])
            .await?;
        match response.status().as_u16() {
            200 | 202 | 204 | 404 => Ok(true),
            409 | 412 => Ok(false),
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
        let url = self.blob_url(&physical)?;
        let range_hdr = range.as_ref().map(|r| format!("bytes={}-{}", r.start, r.end - 1));
        let headers: Vec<(&str, &str)> = range_hdr.as_deref().map(|v| ("x-ms-range", v)).into_iter().collect();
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
        let url = self.blob_url(&physical)?;
        let response = self.send_authed(key, Method::HEAD, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let size = response
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| Error::invalid_object_size(key))?;
        let tag = require_etag(key, response.headers())?;
        let version = response
            .headers()
            .get("x-ms-version-id")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
            .map(|v| PhysicalObjectVersion {
                namespace: self.azure_namespace.clone(),
                key: physical.as_str().to_owned(),
                version: v.to_owned(),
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
        let url = self.blob_url(&physical)?;
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let tag = require_etag(key, response.headers())?;
        let bytes = response.bytes().await.map_err(|error| Error::Remote {
            key: key.to_string(),
            message: error.to_string(),
        })?;
        Ok(Some((bytes, tag)))
    }

    /// Single paged-listing helper for Azure Blob Storage (Pass L §3.1, I01-29).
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
            let Some(logical) = ObjectKey::from_provider_listing(Some(&item.name), self.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
            let props = item.properties.as_ref();
            let etag = strong_entity_tag(props.and_then(|p| p.etag.as_deref())).ok_or_else(|| Error::Remote {
                key: logical.to_string(), message: "Azure listing lacks a strong ETag".into(),
            })?;
            let size = props.and_then(|p| p.content_length).ok_or_else(|| Error::invalid_object_size(&logical))?;
            let version = item.version_id.map(|v| PhysicalObjectVersion {
                namespace: self.azure_namespace.clone(),
                key: item.name.clone(),
                version: v,
            });
            entries.push(BlobMeta { key: logical, size, tag: Tag(etag), sha256: None, version });
        }
        Ok(ListPage { entries, next })
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let directory = format!("{}/", self.physical_key(prefix)?.as_str());
        let (limit, continuation) = request.provider_page(NonZeroUsize::new(5_000).unwrap(), prefix)?;
        let mut url = self.container_url.clone();
        url.query_pairs_mut().append_pair("restype", "container").append_pair("comp", "list")
            .append_pair("prefix", &directory).append_pair("delimiter", "/")
            .append_pair("maxresults", &limit.to_string());
        if let Some(continuation) = &continuation {
            url.query_pairs_mut().append_pair("marker", continuation.as_str());
        }
        let response = self.send_authed(prefix, Method::GET, &url, Bytes::new(), &[]).await?;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(map_status(prefix, status, &text));
        }
        let AzureChildResponse::EnumerationResults(page) = quick_xml::de::from_str(&text).map_err(|error| Error::Remote {
            key: prefix.to_string(), message: format!("malformed Azure list XML: {error}"),
        })?;
        let bound = page.matches_request(&self.container, &directory, continuation.as_ref().map(ListContinuation::as_str));
        let tail = if bound { page.tail() } else { ChildTail::Unknown };
        Ok(ChildPage::from_provider_entries(
            page.entries(), prefix, self.prefix.as_ref(), &directory, limit, tail, !bound || page.missing_names(),
        ))
    }

    /// Stages uncommitted blocks via `Put Block` (`comp=block`), keeping bytes invisible until [`Self::complete`].
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let physical = self.physical_key(key)?;
        let bytes = match payload {
            StagePayload::Bytes(b) => b,
            StagePayload::File(path) => {
                let mut file = File::open(&path).map_err(|error| Error::io(&path, error))?;
                let mut out = Vec::new();
                file.read_to_end(&mut out).map_err(|error| Error::io(&path, error))?;
                Bytes::from(out)
            }
        };
        let digest = sha256(&bytes);
        let size = bytes.len() as u64;
        let block_ids = azure_block_ids(Uuid::new_v4(), bytes.len());
        self.put_blocks(key, &physical, &bytes, &block_ids).await?;

        let opaque = serde_json::to_vec(&AzureUploadTokenPayload { block_ids, digest, size })
            .map_err(|error| Error::Task(error.to_string()))?;
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), opaque))
    }

    /// Commits staged blocks create-only via `Put Block List` (`comp=blocklist`, `if-none-match: *`).
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let payload = self.decode_token(token)?;
        self.commit_blocks(token.key(), &payload.block_ids).await
    }

    /// Deletes only an uncommitted staged blob name via `DELETE` with `if-none-match: *`.
    async fn abort(&self, token: &UploadToken) -> Result<()> {
        let _payload = self.decode_token(token)?;
        self.delete_uncommitted(token.key()).await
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
    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        self.physical_key(key)?;
        let run_id = Uuid::new_v4();
        Ok(ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), run_id.as_bytes().to_vec()))
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<CreateOutcome> {
        let run_id = self.fork_block_run(token)?;
        let key = token.key();
        let physical = self.physical_key(key)?;
        let bytes = payload.into_verified_bytes(key, expected).await?;
        let block_ids = azure_block_ids(run_id, bytes.len());
        self.put_blocks(key, &physical, &bytes, &block_ids).await
            .map_err(|_| fork_block_error(key, "fork block transfer did not return a usable reply"))?;
        self.commit_blocks(key, &block_ids).await
            .map_err(|_| fork_block_error(key, "fork block completion did not return a usable reply"))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkCancellation> {
        self.fork_block_run(token)?;
        self.delete_uncommitted(token.key()).await
            .map_err(|_| fork_block_error(token.key(), "fork block cancellation did not return a usable reply"))?;
        // A name delete can race a delayed block request and does not fence its block identity.
        Ok(ForkCancellation::Unconfirmed)
    }
}

impl AzureBlobStore {
    fn fork_block_run(&self, token: &ForkUploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        Uuid::from_slice(token.opaque()).map_err(|_| Error::Task("invalid Azure fork handle".into()))
    }

    async fn put_blocks(
        &self, key: &ObjectKey, physical: &ObjectKey, bytes: &Bytes, block_ids: &[String],
    ) -> Result<()> {
        for (index, block_id) in block_ids.iter().enumerate() {
            let start = index * AZURE_BLOCK_BYTES;
            let end = (start + AZURE_BLOCK_BYTES).min(bytes.len());
            let mut url = self.blob_url(physical)?;
            url.query_pairs_mut().append_pair("comp", "block").append_pair("blockid", block_id);
            let response = self.send_authed(key, Method::PUT, &url, bytes.slice(start..end), &[]).await?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                let text = response.text().await.unwrap_or_default();
                return Err(map_status(key, status, &text));
            }
        }
        Ok(())
    }

    async fn commit_blocks(&self, key: &ObjectKey, block_ids: &[String]) -> Result<CreateOutcome> {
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
        let response = self
            .send_authed(
                key,
                Method::PUT,
                &url,
                Bytes::from(blocks),
                &[("if-none-match", "*"), ("content-type", "application/xml")],
            )
            .await?;
        let status = response.status().as_u16();
        if status == 409 || status == 412 {
            return Ok(CreateOutcome::Occupied);
        }
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        Ok(CreateOutcome::Created(require_etag(key, response.headers())?))
    }

    async fn delete_uncommitted(&self, key: &ObjectKey) -> Result<()> {
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let response = self
            .send_authed(
                key,
                Method::DELETE,
                &url,
                Bytes::new(),
                &[("if-none-match", "*")],
            )
            .await?;
        match response.status().as_u16() {
            200 | 202 | 204 | 404 | 409 | 412 => Ok(()),
            status => {
                let text = response.text().await.unwrap_or_default();
                Err(map_status(key, status, &text))
            }
        }
    }

}

fn azure_block_ids(run_id: Uuid, size: usize) -> Vec<String> {
    (0..size.max(1).div_ceil(AZURE_BLOCK_BYTES))
        .map(|idx| base64::engine::general_purpose::STANDARD.encode(format!("{}-{idx:08}", run_id.simple())))
        .collect()
}

fn fork_block_error(key: &ObjectKey, message: &str) -> Error {
    Error::Remote { key: key.to_string(), message: message.to_owned() }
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
        let physical = self.physical_key(key)?;
        let url = self.blob_url(&physical)?;
        let range_hdr = range.as_ref().and_then(|r| (!r.is_empty()).then(|| format!("bytes={}-{}", r.start, r.end - 1)));
        let headers: Vec<(&str, &str)> = range_hdr.as_deref().map(|v| ("x-ms-range", v)).into_iter().collect();
        let response = self.send_authed(key, Method::GET, &url, Bytes::new(), &headers).await?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        let version = response
            .headers()
            .get("x-ms-version-id")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
            .map(|v| PhysicalObjectVersion {
                namespace: self.azure_namespace.clone(),
                key: physical.as_str().to_owned(),
                version: v.to_owned(),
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
            let Some(logical) = ObjectKey::from_provider_listing(Some(&item.name), self.prefix.as_ref(), physical_prefix.as_deref(), &err_key)? else { continue };
            let ver = item.version_id.filter(|id| !id.is_empty()).ok_or_else(|| Error::Remote {
                key: logical.to_string(), message: "Azure version inventory lacks a version identifier".into(),
            })?;
            let size = item.properties.as_ref().and_then(|p| p.content_length)
                .ok_or_else(|| Error::invalid_object_size(&logical))?;
            entries.push(VersionEntry {
                key: logical,
                version: PhysicalObjectVersion {
                    namespace: self.azure_namespace.clone(),
                    key: item.name.clone(),
                    version: ver,
                },
                size,
                is_latest: item.is_current_version.unwrap_or(false),
                is_delete_marker: false,
            });
        }
        Ok(VersionPage { entries, next })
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
        let physical = self.physical_key(key)?;
        let mut url = self.blob_url(&physical)?;
        url.query_pairs_mut()
            .append_pair("comp", "immutabilitypolicy")
            .append_pair("versionid", &version.version);
        let secs = retain_until.0.div_euclid(1_000_000);
        let dt = chrono::DateTime::from_timestamp(secs, 0).unwrap_or(chrono::DateTime::UNIX_EPOCH);
        let rfc1123 = dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
        let response = self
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
            let text = response.text().await.unwrap_or_default();
            return Err(map_status(key, status, &text));
        }
        Ok(())
    }
}

#[async_trait]
impl BlobRetirement for AzureBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let physical = self.physical_key(key)?;
        let mut continuation = None;
        let mut latest_hold: Option<Timestamp> = None;
        let mut saw_any = false;

        loop {
            let (items, next) = self.listing_page(
                key, Listing::Retirement, Some(physical.as_str()), continuation.as_ref(),
            ).await?.into_page();
            for item in items {
                if item.name != physical.as_str() {
                    continue;
                }
                saw_any = true;
                let mut del_url = self.blob_url(&physical)?;
                if let Some(vid) = &item.version_id {
                    del_url.query_pairs_mut().append_pair("versionid", vid);
                }
                let del = self.send_authed(key, Method::DELETE, &del_url, Bytes::new(), &[]).await?;
                match del.status().as_u16() {
                    200 | 202 | 204 | 404 => {}
                    403 | 409 | 412 => {
                        if let Some(until) = item
                            .properties
                            .as_ref()
                            .and_then(|p| p.immutability_until.as_deref())
                            .and_then(parse_http_date_micros)
                        {
                            latest_hold = Some(latest_hold.map_or(until, |c| c.max(until)));
                        } else {
                            let status = del.status().as_u16();
                            let err_text = del.text().await.unwrap_or_default();
                            return Err(map_status(key, status, &err_text));
                        }
                    }
                    s => {
                        let err_text = del.text().await.unwrap_or_default();
                        return Err(map_status(key, s, &err_text));
                    }
                }
            }
            continuation = next;
            if continuation.is_none() {
                break;
            }
        }

        if !saw_any {
            let del_url = self.blob_url(&physical)?;
            let del = self.send_authed(key, Method::DELETE, &del_url, Bytes::new(), &[]).await?;
            match del.status().as_u16() {
                200 | 202 | 204 | 404 => {}
                s => {
                    let err_text = del.text().await.unwrap_or_default();
                    return Err(map_status(key, s, &err_text));
                }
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

fn parse_http_date_micros(raw: &str) -> Option<Timestamp> {
    let dt = chrono::DateTime::parse_from_rfc2822(raw)
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(raw))
        .ok()?;
    Some(Timestamp(dt.timestamp_micros()))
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
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new()).await.unwrap();
            let key = ObjectKey::new("fork").unwrap();
            let token = store.allocate_fork(&key, ForkUploadId(Uuid::new_v4()), 4).await.unwrap();
            assert_eq!(blocks.load(Ordering::SeqCst), 0);
            let expected = ExpectedObject { sha256: sha256(b"data"), length: Some(4) };
            let result = store.transfer_fork(&token, StagePayload::Bytes(Bytes::from_static(b"data")), expected).await.unwrap();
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
            // 4. Complete Put Block List with If-None-Match: *
            let req_list = respond(&listener, "201 Created", "ETag: \"az-1\"\r\n", "").await;
            assert!(req_list.contains("comp=blocklist"));
            assert!(req_list.contains("if-none-match: *"));
            // 5. Abort DELETE with If-None-Match: *
            let req_del = respond(&listener, "202 Accepted", "", "").await;
            assert!(req_del.starts_with("delete "));
            assert!(req_del.contains("if-none-match: *"));
        });

        let mut cfg = AzureConfig::new("acct", "cont");
        let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
        let origin = rtdb_outbound::InfrastructureEndpoint::new(&endpoint, None).unwrap();
        let grant = Infrastructure::new(network, vec![origin], None).unwrap();
        let http = HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20));
        cfg.storage_account_endpoint = Some(endpoint);
        let mut unlisted = cfg.clone();
        unlisted.storage_account_endpoint = Some("http://unlisted.example:8080".into());
        let error = unlisted.open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(), &StorageRoot::root())
            .await.err().unwrap();
        assert!(matches!(error, Error::ProbeRefused { .. }));
        let err = cfg
            .open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(), &StorageRoot::root())
            .await
            .err()
            .expect("expected probe refusal");
        assert!(matches!(err, Error::ProbeRefused { .. }));

        let opened = cfg
            .open(http.clone(), Arc::new(StaticAzurePort), IoRegion::new(), &StorageRoot::root())
            .await
            .unwrap();
        assert!(matches!(opened.profile.holds, Holds::Retention(_)));

        let key = ObjectKey::new("staged/blob").unwrap();
        let token = opened.immutable.stage(&key, StagePayload::Bytes(Bytes::from_static(b"data"))).await.unwrap();
        opened.immutable.complete_staged(&token, sha256(b"data"), 4).await.unwrap();
        opened.immutable.abort(&token).await.unwrap();
        server.await.unwrap();
    }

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
                &listener, "200 OK", "", "<EnumerationResults><NextMarker>c+d</NextMarker></EnumerationResults>",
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
            let (store, _) = open_probed(&cfg, http, Arc::new(StaticAzurePort), IoRegion::new()).await.unwrap();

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

    struct FixtureRequest {
        reader: BufReader<tokio::net::TcpStream>,
        request: String,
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
            req_text.push_str(&lower);
        }
        if content_len > 0 {
            let mut buf = vec![0u8; content_len];
            reader.read_exact(&mut buf).await.unwrap();
        }
        FixtureRequest { reader, request: req_text }
    }

    impl FixtureRequest {
        async fn reply(mut self, status: &str, extra: &str, body: &str) -> String {
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
                body.len()
            );
            self.reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
            self.request
        }
    }

    async fn respond(listener: &TcpListener, status: &str, extra: &str, body: &str) -> String {
        fixture_request(listener).await.reply(status, extra, body).await
    }
}
