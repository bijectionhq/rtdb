//! Native Amazon S3 byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses ONE native `aws_sdk_s3::Client` authenticated exclusively through the host-supplied
//! [`S3CredentialPort`]. Reads no environment, runs no process, assumes no `"us-east-1"` region,
//! probes bucket existence/region/versioning/object-lock/lifecycle at open, and mints an exact
//! [`NamespaceId`] from the probed facts.

use std::{
    fs::File,
    io::Read,
    ops::Range,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use aws_credential_types::{
    Credentials as AwsCredentials,
    provider::{ProvideCredentials, SharedCredentialsProvider, error::CredentialsError, future as creds_future},
};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Region},
    error::{ProvideErrorMetadata, SdkError},
    primitives::{ByteStream, DateTime as AwsDateTime},
    types::{
        BucketVersioningStatus, ChecksumAlgorithm, ChecksumMode, CompletedMultipartUpload,
        CompletedPart, ExpirationStatus, ObjectLockEnabled, ObjectLockRetention,
        ObjectLockRetentionMode,
    },
};
use base64::Engine as _;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use rtdb_blob::{
    BlobMeta, BlobRetirement, BlobStore, CreateOutcome, Durability, EraseOutcome, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, UploadToken, VersionEntry, VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    sha256, strong_entity_tag,
};
use rtdb_value::{
    position::{PhysicalObjectVersion, S3ObjectNamespace},
    timestamp::Timestamp,
};
use rtdb_outbound::AwsHttpClient;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{S3Config, credential_port::S3CredentialPort};

const MULTIPART_PART_BYTES: usize = 8 * 1024 * 1024;

/// Bridges the host-supplied [`S3CredentialPort`] into `aws-sdk-s3` without touching env or IMDS.
struct PortCredentialsProvider {
    port: Arc<dyn S3CredentialPort>,
}

impl std::fmt::Debug for PortCredentialsProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortCredentialsProvider").finish_non_exhaustive()
    }
}

impl ProvideCredentials for PortCredentialsProvider {
    fn provide_credentials<'a>(&'a self) -> creds_future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let port = Arc::clone(&self.port);
        creds_future::ProvideCredentials::new(async move {
            let resolved = port
                .credential()
                .await
                .map_err(|error| CredentialsError::provider_error(error.to_string()))?;
            let expiry = resolved.expires_at.map(|wt| {
                UNIX_EPOCH + Duration::from_micros(wt.as_micros().max(0) as u64)
            });
            Ok(AwsCredentials::new(
                resolved.access_key_id.clone(),
                resolved.secret_access_key.clone(),
                resolved.session_token.clone(),
                expiry,
                "rtdb-s3-credential-port",
            ))
        })
    }
}

#[derive(Serialize, Deserialize)]
struct S3UploadTokenPayload {
    upload_id: String,
    parts: Vec<(i32, String)>,
    digest: [u8; 32],
    size: u64,
}

/// Passive native S3 byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
pub struct S3BlobStore {
    client: Client,
    bucket: String,
    prefix: Option<ObjectKey>,
    namespace: NamespaceId,
    s3_namespace: S3ObjectNamespace,
    io: Arc<IoRegion>,
}

impl S3BlobStore {
    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix {
            Some(prefix) => prefix.join(key),
            None => Ok(key.clone()),
        }
    }

    fn logical_key(&self, raw: &str) -> Option<ObjectKey> {
        let full = ObjectKey::new(raw).ok()?;
        match &self.prefix {
            Some(prefix) => full.strip_prefix(prefix),
            None => Some(full),
        }
    }

    fn decode_token(&self, token: &UploadToken) -> Result<S3UploadTokenPayload> {
        token.verify_namespace(&self.namespace)?;
        serde_json::from_slice(token.opaque())
            .map_err(|error| Error::Task(format!("malformed S3 upload token: {error}")))
    }
}

pub(crate) async fn open_provider(
    config: &S3Config,
    http: AwsHttpClient,
    credentials: Arc<dyn S3CredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<OpenedProvider> {
    let (store, profile) = open_probed(config, http, credentials, io).await?;
    OpenedProvider::from_probed(profile, store, storage_root)
}

pub(crate) async fn open_retirement(
    config: &S3Config,
    http: AwsHttpClient,
    credentials: Arc<dyn S3CredentialPort>,
    io: Arc<IoRegion>,
    storage_root: &StorageRoot,
) -> Result<RetirementHandle> {
    let (store, _) = open_probed(config, http, credentials, io).await?;
    RetirementHandle::new(store, storage_root)
}

fn validate_endpoint(raw: Option<&str>) -> Result<Option<Url>> {
    let Some(raw) = raw else { return Ok(None) };
    let url = Url::parse(raw).map_err(|_| Error::probe_refused("s3", format!("invalid endpoint URL: {raw}")))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::probe_refused(
            "s3",
            "S3 endpoint must be an HTTPS URL without credentials, query, or fragment",
        ));
    }
    Ok(Some(url))
}

fn build_sdk_client(
    config: &S3Config,
    http: AwsHttpClient,
    region: &str,
    endpoint: Option<&Url>,
    credentials: Arc<dyn S3CredentialPort>,
) -> Client {
    let mut builder = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .http_client(http)
        .region(Region::new(region.to_owned()))
        .credentials_provider(SharedCredentialsProvider::new(PortCredentialsProvider {
            port: credentials,
        }))
        .force_path_style(config.path_style_access_enabled || endpoint.is_some());
    if let Some(url) = endpoint {
        builder = builder.endpoint_url(url.as_str());
    }
    Client::from_conf(builder.build())
}

async fn open_probed(
    config: &S3Config,
    http: AwsHttpClient,
    credentials: Arc<dyn S3CredentialPort>,
    io: Arc<IoRegion>,
) -> Result<(Arc<S3BlobStore>, ProviderProfile)> {
    if config.bucket.is_empty() {
        return Err(Error::probe_refused("s3", "S3 bucket name is empty"));
    }
    let prefix = match config.prefix.as_deref().filter(|p| !p.is_empty()) {
        Some(p) => Some(ObjectKey::new(p)?),
        None => None,
    };
    let endpoint = validate_endpoint(config.endpoint.as_deref())?;
    let initial_region = config
        .region
        .as_deref()
        .filter(|r| !r.is_empty())
        .ok_or_else(|| Error::probe_refused("s3", "S3 region must be explicitly configured (no us-east-1 default)"))?;
    let client = build_sdk_client(config, http.clone(), initial_region, endpoint.as_ref(), Arc::clone(&credentials));

    // Probe 1: HeadBucket — confirm bucket exists and discover exact bucket region.
    let head = client.head_bucket().bucket(&config.bucket).send().await.map_err(|error| {
        Error::probe_refused("s3", format!("HeadBucket failed for {}: {}", config.bucket, describe_sdk_error(&error)))
    })?;
    let probed_region = head
        .bucket_region()
        .filter(|r| !r.is_empty())
        .unwrap_or(initial_region)
        .to_owned();
    let client = if probed_region != initial_region {
        build_sdk_client(config, http, &probed_region, endpoint.as_ref(), credentials)
    } else {
        client
    };

    // Probe 2: GetBucketVersioning — establish Versioning dimension.
    let versioning_out = client
        .get_bucket_versioning()
        .bucket(&config.bucket)
        .send()
        .await
        .map_err(|error| {
            Error::probe_refused(
                "s3",
                format!("GetBucketVersioning failed for {}: {}", config.bucket, describe_sdk_error(&error)),
            )
        })?;
    let is_versioned = versioning_out.status() == Some(&BucketVersioningStatus::Enabled);
    let versioning_observed = match versioning_out.status() {
        Some(status) => format!("s3:versioning:{}", status.as_str()),
        None => "s3:versioning:never-enabled".to_owned(),
    };

    // Probe 3: GetObjectLockConfiguration — establish Holds dimension.
    let (has_retention, holds_observed) = match client
        .get_object_lock_configuration()
        .bucket(&config.bucket)
        .send()
        .await
    {
        Ok(out) => {
            let enabled = out
                .object_lock_configuration()
                .and_then(|c| c.object_lock_enabled())
                == Some(&ObjectLockEnabled::Enabled);
            (enabled, if enabled { "s3:object-lock:enabled".into() } else { "s3:object-lock:disabled".into() })
        }
        Err(error)
            if error.as_service_error().and_then(ProvideErrorMetadata::code)
                == Some("ObjectLockConfigurationNotFoundError")
                || error.raw_response().map(|r| r.status().as_u16()) == Some(404) =>
        {
            (false, "s3:object-lock:not-configured".into())
        }
        Err(error) => {
            return Err(Error::probe_refused(
                "s3",
                format!("GetObjectLockConfiguration failed for {}: {}", config.bucket, describe_sdk_error(&error)),
            ));
        }
    };

    // Probe 4: GetBucketLifecycleConfiguration — require AbortIncompleteMultipartUpload expiry (Pass L §3.1).
    let lifecycle = client
        .get_bucket_lifecycle_configuration()
        .bucket(&config.bucket)
        .send()
        .await
        .map_err(|error| {
            Error::probe_refused(
                "s3",
                format!(
                    "GetBucketLifecycleConfiguration failed (AbortIncompleteMultipartUpload rule required): {}",
                    describe_sdk_error(&error)
                ),
            )
        })?;
    let max_abort_days = lifecycle
        .rules()
        .iter()
        .filter(|rule| rule.status() == &ExpirationStatus::Enabled)
        .filter_map(|rule| rule.abort_incomplete_multipart_upload())
        .filter_map(|abort| abort.days_after_initiation())
        .filter(|days| *days > 0)
        .max()
        .ok_or_else(|| {
            Error::probe_refused(
                "s3",
                format!(
                    "bucket {} has no enabled AbortIncompleteMultipartUpload lifecycle rule",
                    config.bucket
                ),
            )
        })?;
    let stage_expiry = StageExpiry {
        observed: format!("s3:abort-incomplete-multipart:{max_abort_days}d"),
        max_age: Duration::from_secs(max_abort_days as u64 * 86_400),
    };

    let endpoint_str = endpoint.map(|u| u.to_string());
    let ns_text = match &endpoint_str {
        Some(ep) => format!("s3:{ep}:{probed_region}:{}", config.bucket),
        None => format!("s3:aws:{probed_region}:{}", config.bucket),
    };
    let namespace = NamespaceId::from_probe(ns_text);
    let s3_namespace = S3ObjectNamespace {
        bucket: config.bucket.clone(),
        endpoint: endpoint_str,
        region: Some(probed_region),
    };

    let store = Arc::new(S3BlobStore {
        client,
        bucket: config.bucket.clone(),
        prefix,
        namespace: namespace.clone(),
        s3_namespace,
        io,
    });

    let profile = ProviderProfile {
        namespace,
        versioning: if is_versioned {
            Versioning::Versioned(Arc::clone(&store) as Arc<dyn VersionInventory>)
        } else {
            Versioning::Unversioned { observed: versioning_observed }
        },
        holds: if has_retention {
            Holds::Retention(Arc::clone(&store) as Arc<dyn RetentionHolds>)
        } else {
            Holds::None { observed: holds_observed }
        },
        locality: Locality::Remote { observed: "s3".into() },
        durability: Durability::ProviderDurable { observed: "s3".into() },
        stage_expiry,
    };
    Ok((store, profile))
}

fn describe_sdk_error<E: ProvideErrorMetadata + std::fmt::Debug>(error: &SdkError<E>) -> String {
    let status = error.raw_response().map(|r| r.status().as_u16());
    let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
    let msg = error.as_service_error().and_then(ProvideErrorMetadata::message);
    format!("status={status:?} code={code:?} message={msg:?}")
}

fn map_sdk_error<E: ProvideErrorMetadata + std::fmt::Debug>(key: &ObjectKey, error: SdkError<E>) -> Error {
    let status = error.raw_response().map(|r| r.status().as_u16());
    let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
    match (status, code) {
        (Some(404), _) | (_, Some("NoSuchKey" | "NotFound")) => Error::MissingObject(key.to_string()),
        (Some(416), _) | (_, Some("InvalidRange")) => Error::InvalidRange {
            key: key.to_string(),
            start: 0,
            end: 0,
            length: 0,
        },
        (Some(503), _) | (_, Some("SlowDown" | "ServiceUnavailable")) => Error::IoLaneFull,
        (Some(403), _) | (_, Some("AccessDenied")) => Error::PermissionDenied {
            key: key.to_string(),
            message: describe_sdk_error(&error),
        },
        _ => Error::Remote {
            key: key.to_string(),
            message: describe_sdk_error(&error),
        },
    }
}

fn is_precondition_failed<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    matches!(error.raw_response().map(|r| r.status().as_u16()), Some(409 | 412))
        || matches!(
            error.as_service_error().and_then(ProvideErrorMetadata::code),
            Some("PreconditionFailed" | "ConditionalRequestConflict")
        )
}

fn decode_checksum_sha256(encoded: Option<&str>) -> Option<[u8; 32]> {
    let decoded = base64::engine::general_purpose::STANDARD.decode(encoded?).ok()?;
    decoded.try_into().ok()
}

fn require_strong_etag(key: &ObjectKey, raw: Option<&str>) -> Result<Tag> {
    strong_entity_tag(raw)
        .map(Tag::new)
        .ok_or_else(|| Error::Remote {
            key: key.to_string(),
            message: "S3 response did not carry a strong ETag".into(),
        })
}

fn sha256_b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(sha256(bytes))
}

#[async_trait]
impl BlobStore for S3BlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let checksum = sha256_b64(&bytes);
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                match client
                    .put_object()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .if_none_match("*")
                    .checksum_algorithm(ChecksumAlgorithm::Sha256)
                    .checksum_sha256(checksum)
                    .body(ByteStream::from(bytes))
                    .send()
                    .await
                {
                    Ok(out) => Ok(CreateOutcome::Created(require_strong_etag(&key_owned, out.e_tag())?)),
                    Err(error) if is_precondition_failed(&error) => Ok(CreateOutcome::Occupied),
                    Err(error) => Err(map_sdk_error(&key_owned, error)),
                }
            })
            .await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let etag = tag
            .entity_tag()
            .ok_or_else(|| Error::Task("S3 conditional replace requires an ETag".into()))?
            .to_owned();
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let checksum = sha256_b64(&bytes);
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                match client
                    .put_object()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .if_match(etag)
                    .checksum_algorithm(ChecksumAlgorithm::Sha256)
                    .checksum_sha256(checksum)
                    .body(ByteStream::from(bytes))
                    .send()
                    .await
                {
                    Ok(out) => Ok(ReplaceOutcome::Replaced(require_strong_etag(&key_owned, out.e_tag())?)),
                    Err(error) if is_precondition_failed(&error) => Ok(ReplaceOutcome::Conflict),
                    Err(error) => Err(map_sdk_error(&key_owned, error)),
                }
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let etag = tag
            .entity_tag()
            .ok_or_else(|| Error::Task("S3 conditional delete requires an ETag".into()))?
            .to_owned();
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                match client
                    .delete_object()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .if_match(etag)
                    .send()
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(error) => {
                        let status = error.raw_response().map(|r| r.status().as_u16());
                        match status {
                            Some(404) => Ok(true),
                            Some(409 | 412) => Ok(false),
                            _ => Err(map_sdk_error(&key_owned, error)),
                        }
                    }
                }
            })
            .await
    }

    async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        if let Some(r) = &range {
            if r.start > r.end {
                return Err(Error::InvalidRange {
                    key: key.to_string(),
                    start: r.start,
                    end: r.end,
                    length: 0,
                });
            }
            if r.is_empty() {
                let meta = self.head(key, ctx).await?;
                if r.end > meta.size {
                    return Err(Error::InvalidRange {
                        key: key.to_string(),
                        start: r.start,
                        end: r.end,
                        length: meta.size,
                    });
                }
                return Ok(Bytes::new());
            }
        }
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let bytes_hint = range.as_ref().map_or(0, |r| r.end - r.start);
        self.io
            .run_async_sized(ctx, bytes_hint, async move {
                let mut req = client.get_object().bucket(&bucket).key(physical.as_str());
                if let Some(r) = &range {
                    req = req.range(format!("bytes={}-{}", r.start, r.end - 1));
                }
                let out = req.send().await.map_err(|error| map_sdk_error(&key_owned, error))?;
                let collected = out.body.collect().await.map_err(|error| Error::Remote {
                    key: key_owned.to_string(),
                    message: error.to_string(),
                })?;
                let bytes = collected.into_bytes();
                if let Some(r) = &range {
                    if bytes.len() as u64 != r.end - r.start {
                        return Err(Error::InvalidRange {
                            key: key_owned.to_string(),
                            start: r.start,
                            end: r.end,
                            length: r.start + bytes.len() as u64,
                        });
                    }
                }
                Ok(bytes)
            })
            .await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let s3_ns = self.s3_namespace.clone();
        self.io
            .run_async(ctx, async move {
                let out = client
                    .head_object()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .checksum_mode(ChecksumMode::Enabled)
                    .send()
                    .await
                    .map_err(|error| map_sdk_error(&key_owned, error))?;
                let size = u64::try_from(out.content_length().unwrap_or(0)).unwrap_or(0);
                let tag = require_strong_etag(&key_owned, out.e_tag())?;
                let sha256 = decode_checksum_sha256(out.checksum_sha256());
                let version = out
                    .version_id()
                    .filter(|v| crate::valid_object_version(v.as_bytes()))
                    .map(|v| PhysicalObjectVersion {
                        namespace: s3_ns,
                        key: physical.as_str().to_owned(),
                        version: v.to_owned(),
                    });
                Ok(BlobMeta { key: key_owned, size, tag, sha256, version })
            })
            .await
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        self.io
            .run_async(ctx, async move {
                let out = match client.get_object().bucket(&bucket).key(physical.as_str()).send().await {
                    Ok(out) => out,
                    Err(error) => {
                        return match map_sdk_error(&key_owned, error) {
                            Error::MissingObject(_) => Ok(None),
                            other => Err(other),
                        };
                    }
                };
                let tag = require_strong_etag(&key_owned, out.e_tag())?;
                let bytes = out
                    .body
                    .collect()
                    .await
                    .map_err(|error| Error::Remote {
                        key: key_owned.to_string(),
                        message: error.to_string(),
                    })?
                    .into_bytes();
                Ok(Some((bytes, tag)))
            })
            .await
    }

    /// Single paged-listing helper for S3 (Pass L §3.1, I01-23, I01-29).
    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let physical_prefix = match (&self.prefix, prefix) {
            (Some(base), Some(sub)) => Some(format!("{}/", base.join(sub)?.as_str())),
            (Some(base), None) => Some(format!("{}/", base.as_str())),
            (None, Some(sub)) => Some(format!("{}/", sub.as_str())),
            (None, None) => None,
        };
        let max_keys = i32::try_from(limit.clamp(1, 1000)).unwrap_or(1000);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let token = continuation.map(|c| c.as_str().to_owned());
        let base_prefix = self.prefix.clone();
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("list").expect("valid"));
        self.io
            .run_async(ctx, async move {
                let mut req = client.list_objects_v2().bucket(&bucket).max_keys(max_keys);
                if let Some(p) = physical_prefix {
                    req = req.prefix(p);
                }
                if let Some(t) = token {
                    req = req.continuation_token(t);
                }
                let page = req.send().await.map_err(|error| map_sdk_error(&err_key, error))?;
                let mut entries = Vec::new();
                for obj in page.contents() {
                    let Some(raw_key) = obj.key() else { continue };
                    let Ok(full) = ObjectKey::new(raw_key) else { continue };
                    let logical = match &base_prefix {
                        Some(p) => match full.strip_prefix(p) {
                            Some(k) => k,
                            None => continue,
                        },
                        None => full,
                    };
                    let Some(etag) = strong_entity_tag(obj.e_tag()) else { continue };
                    entries.push(BlobMeta {
                        key: logical,
                        size: u64::try_from(obj.size().unwrap_or(0)).unwrap_or(0),
                        tag: Tag::new(etag),
                        sha256: None,
                        version: None,
                    });
                }
                let next = page
                    .is_truncated()
                    .filter(|t| *t)
                    .and_then(|_| page.next_continuation_token())
                    .map(ListContinuation::new);
                Ok(ListPage { entries, next })
            })
            .await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let namespace = self.namespace.clone();
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                let created = client
                    .create_multipart_upload()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .checksum_algorithm(ChecksumAlgorithm::Sha256)
                    .send()
                    .await
                    .map_err(|error| map_sdk_error(&key_owned, error))?;
                let upload_id = created.upload_id().map(str::to_owned).ok_or_else(|| Error::Remote {
                    key: key_owned.to_string(),
                    message: "CreateMultipartUpload returned no upload ID".into(),
                })?;

                let upload_result: Result<(Vec<(i32, String)>, [u8; 32], u64)> = async {
                    let mut parts = Vec::new();
                    let mut hasher = Sha256::new();
                    let mut total_size = 0u64;
                    match payload {
                        StagePayload::Bytes(bytes) => {
                            hasher.update(&bytes);
                            total_size = bytes.len() as u64;
                            if bytes.is_empty() {
                                let part = upload_one_part(&client, &bucket, &physical, &key_owned, &upload_id, 1, Bytes::new()).await?;
                                parts.push((1, part));
                            } else {
                                for (idx, chunk) in bytes.chunks(MULTIPART_PART_BYTES).enumerate() {
                                    let part_no = i32::try_from(idx + 1).map_err(|_| Error::Task("too many multipart parts".into()))?;
                                    let etag = upload_one_part(&client, &bucket, &physical, &key_owned, &upload_id, part_no, bytes.slice_ref(chunk)).await?;
                                    parts.push((part_no, etag));
                                }
                            }
                        }
                        StagePayload::File(path) => {
                            let mut file = File::open(&path).map_err(|error| Error::io(&path, error))?;
                            let mut buf = vec![0u8; MULTIPART_PART_BYTES];
                            let mut part_no = 1i32;
                            loop {
                                let read = read_full_chunk(&mut file, &mut buf).map_err(|error| Error::io(&path, error))?;
                                if read == 0 {
                                    if parts.is_empty() {
                                        let etag = upload_one_part(&client, &bucket, &physical, &key_owned, &upload_id, 1, Bytes::new()).await?;
                                        parts.push((1, etag));
                                    }
                                    break;
                                }
                                hasher.update(&buf[..read]);
                                total_size += read as u64;
                                let etag = upload_one_part(&client, &bucket, &physical, &key_owned, &upload_id, part_no, Bytes::copy_from_slice(&buf[..read])).await?;
                                parts.push((part_no, etag));
                                part_no = part_no.checked_add(1).ok_or_else(|| Error::Task("too many multipart parts".into()))?;
                            }
                        }
                    }
                    let digest: [u8; 32] = hasher.finalize().into();
                    Ok((parts, digest, total_size))
                }
                .await;

                match upload_result {
                    Ok((parts, digest, size)) => {
                        let opaque = serde_json::to_vec(&S3UploadTokenPayload {
                            upload_id,
                            parts,
                            digest,
                            size,
                        })
                        .map_err(|error| Error::Task(error.to_string()))?;
                        Ok(UploadToken::mint(namespace, key_owned, opaque))
                    }
                    Err(upload_err) => {
                        match abort_multipart(&client, &bucket, &physical, &key_owned, &upload_id).await {
                            Ok(()) => Err(upload_err),
                            Err(abort_err) => Err(Error::MultipartAbort {
                                upload: Box::new(upload_err),
                                abort: Box::new(abort_err),
                            }),
                        }
                    }
                }
            })
            .await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let payload = self.decode_token(token)?;
        let physical = self.physical_key(token.key())?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = token.key().clone();
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                let completed_parts: Vec<CompletedPart> = payload
                    .parts
                    .into_iter()
                    .map(|(n, etag)| CompletedPart::builder().part_number(n).e_tag(etag).build())
                    .collect();
                let multipart = CompletedMultipartUpload::builder()
                    .set_parts(Some(completed_parts))
                    .build();
                match client
                    .complete_multipart_upload()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .upload_id(&payload.upload_id)
                    .if_none_match("*")
                    .multipart_upload(multipart)
                    .send()
                    .await
                {
                    Ok(out) => Ok(CreateOutcome::Created(require_strong_etag(&key_owned, out.e_tag())?)),
                    Err(error) if is_precondition_failed(&error) => Ok(CreateOutcome::Occupied),
                    Err(error) => Err(map_sdk_error(&key_owned, error)),
                }
            })
            .await
    }

    async fn abort(&self, token: &UploadToken) -> Result<()> {
        let payload = self.decode_token(token)?;
        let physical = self.physical_key(token.key())?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = token.key().clone();
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                abort_multipart(&client, &bucket, &physical, &key_owned, &payload.upload_id).await
            })
            .await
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
        let observed = match meta.sha256 {
            Some(digest) => digest,
            None => sha256(&self.read(token.key(), None, &ctx).await?),
        };
        Ok((observed == payload.digest).then_some(meta))
    }
}

async fn upload_one_part(
    client: &Client,
    bucket: &str,
    physical: &ObjectKey,
    key: &ObjectKey,
    upload_id: &str,
    part_number: i32,
    bytes: Bytes,
) -> Result<String> {
    let out = client
        .upload_part()
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .part_number(part_number)
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .checksum_sha256(sha256_b64(&bytes))
        .body(ByteStream::from(bytes))
        .send()
        .await
        .map_err(|error| map_sdk_error(key, error))?;
    strong_entity_tag(out.e_tag()).ok_or_else(|| Error::Remote {
        key: key.to_string(),
        message: "UploadPart returned no strong ETag".into(),
    })
}

async fn abort_multipart(
    client: &Client,
    bucket: &str,
    physical: &ObjectKey,
    key: &ObjectKey,
    upload_id: &str,
) -> Result<()> {
    match client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .send()
        .await
    {
        Ok(_) => Ok(()),
        Err(error)
            if error.raw_response().map(|r| r.status().as_u16()) == Some(404)
                || error.as_service_error().and_then(ProvideErrorMetadata::code)
                    == Some("NoSuchUpload") =>
        {
            Ok(())
        }
        Err(error) => Err(map_sdk_error(key, error)),
    }
}

fn read_full_chunk(file: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

#[async_trait]
impl VersionInventory for S3BlobStore {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta> {
        self.head(key, &ReadContext::foreground()).await
    }

    async fn observe_read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let s3_ns = self.s3_namespace.clone();
        let ctx = ReadContext::foreground();
        self.io
            .run_async(&ctx, async move {
                let mut req = client.get_object().bucket(&bucket).key(physical.as_str());
                if let Some(r) = &range {
                    if !r.is_empty() {
                        req = req.range(format!("bytes={}-{}", r.start, r.end - 1));
                    }
                }
                let out = req.send().await.map_err(|error| map_sdk_error(&key_owned, error))?;
                let version = out
                    .version_id()
                    .filter(|v| crate::valid_object_version(v.as_bytes()))
                    .map(|v| PhysicalObjectVersion {
                        namespace: s3_ns,
                        key: physical.as_str().to_owned(),
                        version: v.to_owned(),
                    });
                let bytes = out
                    .body
                    .collect()
                    .await
                    .map_err(|error| Error::Remote {
                        key: key_owned.to_string(),
                        message: error.to_string(),
                    })?
                    .into_bytes();
                Ok((bytes, version))
            })
            .await
    }

    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
    ) -> Result<VersionPage> {
        let physical_prefix = match (&self.prefix, prefix) {
            (Some(base), Some(sub)) => Some(format!("{}/", base.join(sub)?.as_str())),
            (Some(base), None) => Some(format!("{}/", base.as_str())),
            (None, Some(sub)) => Some(format!("{}/", sub.as_str())),
            (None, None) => None,
        };
        let max_keys = i32::try_from(limit.clamp(1, 1000)).unwrap_or(1000);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let s3_ns = self.s3_namespace.clone();
        let base_prefix = self.prefix.clone();
        let err_key = prefix.cloned().unwrap_or_else(|| ObjectKey::new("versions").expect("valid"));
        let cursor = continuation.map(|c| c.as_str().to_owned());
        let ctx = ReadContext::background();
        self.io
            .run_async(&ctx, async move {
                let mut req = client.list_object_versions().bucket(&bucket).max_keys(max_keys);
                if let Some(p) = physical_prefix {
                    req = req.prefix(p);
                }
                if let Some(c) = cursor {
                    if let Some((km, vm)) = c.split_once('\0') {
                        req = req.key_marker(km);
                        if !vm.is_empty() {
                            req = req.version_id_marker(vm);
                        }
                    } else {
                        req = req.key_marker(c);
                    }
                }
                let page = req.send().await.map_err(|error| map_sdk_error(&err_key, error))?;
                let mut entries = Vec::new();
                for v in page.versions() {
                    let Some(raw_key) = v.key() else { continue };
                    let Some(ver_id) = v.version_id().filter(|id| crate::valid_object_version(id.as_bytes())) else {
                        continue;
                    };
                    let Ok(full) = ObjectKey::new(raw_key) else { continue };
                    let logical = match &base_prefix {
                        Some(p) => match full.strip_prefix(p) {
                            Some(k) => k,
                            None => continue,
                        },
                        None => full,
                    };
                    entries.push(VersionEntry {
                        key: logical,
                        version: PhysicalObjectVersion {
                            namespace: s3_ns.clone(),
                            key: raw_key.to_owned(),
                            version: ver_id.to_owned(),
                        },
                        size: u64::try_from(v.size().unwrap_or(0)).unwrap_or(0),
                        is_latest: v.is_latest().unwrap_or(false),
                        is_delete_marker: false,
                    });
                }
                for dm in page.delete_markers() {
                    let Some(raw_key) = dm.key() else { continue };
                    let Some(ver_id) = dm.version_id().filter(|id| crate::valid_object_version(id.as_bytes())) else {
                        continue;
                    };
                    let Ok(full) = ObjectKey::new(raw_key) else { continue };
                    let logical = match &base_prefix {
                        Some(p) => match full.strip_prefix(p) {
                            Some(k) => k,
                            None => continue,
                        },
                        None => full,
                    };
                    entries.push(VersionEntry {
                        key: logical,
                        version: PhysicalObjectVersion {
                            namespace: s3_ns.clone(),
                            key: raw_key.to_owned(),
                            version: ver_id.to_owned(),
                        },
                        size: 0,
                        is_latest: dm.is_latest().unwrap_or(false),
                        is_delete_marker: true,
                    });
                }
                let next = page.is_truncated().filter(|t| *t).and_then(|_| {
                    let km = page.next_key_marker()?;
                    let vm = page.next_version_id_marker().unwrap_or("");
                    Some(ListContinuation::new(format!("{km}\0{vm}")))
                });
                Ok(VersionPage { entries, next })
            })
            .await
    }
}

#[async_trait]
impl RetentionHolds for S3BlobStore {
    async fn place_hold(
        &self,
        key: &ObjectKey,
        version: &PhysicalObjectVersion,
        retain_until: Timestamp,
    ) -> Result<()> {
        if version.namespace != self.s3_namespace {
            return Err(Error::Remote {
                key: key.to_string(),
                message: "version belongs to a different S3 namespace".into(),
            });
        }
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let ver_id = version.version.clone();
        let secs = retain_until.0.div_euclid(1_000_000);
        let nanos = (retain_until.0.rem_euclid(1_000_000) * 1_000) as u32;
        let retain_date = AwsDateTime::from_secs_and_nanos(secs, nanos);
        let ctx = ReadContext::background();
        self.io
            .run_async(&ctx, async move {
                let retention = ObjectLockRetention::builder()
                    .mode(ObjectLockRetentionMode::Compliance)
                    .retain_until_date(retain_date)
                    .build();
                client
                    .put_object_retention()
                    .bucket(&bucket)
                    .key(physical.as_str())
                    .version_id(&ver_id)
                    .retention(retention)
                    .send()
                    .await
                    .map_err(|error| map_sdk_error(&key_owned, error))?;
                Ok(())
            })
            .await
    }
}

#[async_trait]
impl BlobRetirement for S3BlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    /// Exact all-versions physical erasure folded into `erase` (Pass L §3.1).
    /// Returns `EraseOutcome::Held { until }` when any version is protected by an active Object Lock retention hold.
    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let ctx = ReadContext::background();
        self.io
            .run_async(&ctx, async move {
                let mut key_marker: Option<String> = None;
                let mut version_marker: Option<String> = None;
                let mut latest_hold: Option<Timestamp> = None;
                let mut saw_any_version = false;

                loop {
                    let mut req = client
                        .list_object_versions()
                        .bucket(&bucket)
                        .prefix(physical.as_str())
                        .max_keys(1000);
                    if let Some(km) = &key_marker {
                        req = req.key_marker(km);
                    }
                    if let Some(vm) = &version_marker {
                        req = req.version_id_marker(vm);
                    }
                    let page = req.send().await.map_err(|error| map_sdk_error(&key_owned, error))?;
                    let mut targets: Vec<Option<String>> = Vec::new();
                    for v in page.versions() {
                        if v.key() == Some(physical.as_str()) {
                            saw_any_version = true;
                            targets.push(v.version_id().filter(|id| crate::valid_object_version(id.as_bytes())).map(str::to_owned));
                        }
                    }
                    for dm in page.delete_markers() {
                        if dm.key() == Some(physical.as_str()) {
                            saw_any_version = true;
                            targets.push(dm.version_id().filter(|id| crate::valid_object_version(id.as_bytes())).map(str::to_owned));
                        }
                    }
                    for version_id in targets {
                        let mut del = client.delete_object().bucket(&bucket).key(physical.as_str());
                        if let Some(vid) = &version_id {
                            del = del.version_id(vid);
                        }
                        match del.send().await {
                            Ok(_) => {}
                            Err(error)
                                if error.raw_response().map(|r| r.status().as_u16()) == Some(403) =>
                            {
                                // Check whether this 403 is an active Object Lock retention hold.
                                if let Some(vid) = &version_id {
                                    if let Ok(ret) = client
                                        .get_object_retention()
                                        .bucket(&bucket)
                                        .key(physical.as_str())
                                        .version_id(vid)
                                        .send()
                                        .await
                                    {
                                        if let Some(until) = ret
                                            .retention()
                                            .and_then(|r| r.retain_until_date())
                                            .and_then(aws_date_to_timestamp)
                                        {
                                            latest_hold = Some(latest_hold.map_or(until, |cur| cur.max(until)));
                                            continue;
                                        }
                                    }
                                }
                                return Err(map_sdk_error(&key_owned, error));
                            }
                            Err(error)
                                if error.raw_response().map(|r| r.status().as_u16()) == Some(404) => {}
                            Err(error) => return Err(map_sdk_error(&key_owned, error)),
                        }
                    }
                    if !page.is_truncated().unwrap_or(false) {
                        break;
                    }
                    key_marker = page.next_key_marker().map(str::to_owned);
                    version_marker = page.next_version_id_marker().map(str::to_owned);
                    if key_marker.is_none() {
                        break;
                    }
                }

                if !saw_any_version {
                    // Unversioned bucket fallback: delete current key directly if present.
                    match client.delete_object().bucket(&bucket).key(physical.as_str()).send().await {
                        Ok(_) => {}
                        Err(error) if error.raw_response().map(|r| r.status().as_u16()) == Some(404) => {}
                        Err(error) => return Err(map_sdk_error(&key_owned, error)),
                    }
                }

                match latest_hold {
                    Some(until) => Ok(EraseOutcome::Held { until }),
                    None => Ok(EraseOutcome::Settled),
                }
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

fn aws_date_to_timestamp(dt: &AwsDateTime) -> Option<Timestamp> {
    let sys = SystemTime::try_from(*dt).ok()?;
    let dur = sys.duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp(i64::try_from(dur.as_micros()).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credential_port::S3Credential;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    struct StaticPort;
    #[async_trait]
    impl S3CredentialPort for StaticPort {
        async fn credential(&self) -> rtdb_value::error::Result<S3Credential> {
            Ok(S3Credential {
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: None,
                expires_at: None,
            })
        }
    }

    #[tokio::test]
    async fn open_refuses_missing_region_or_missing_lifecycle_rule() {
        let cfg = S3Config::new("test-bucket");
        let err = cfg
            .open(Arc::new(StaticPort), IoRegion::new(), &StorageRoot::root())
            .await
            .err()
            .expect("expected probe refusal");
        assert!(matches!(err, Error::ProbeRefused { .. }), "region must not default to us-east-1");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (status, extra, body) in [
                ("200 OK", "x-amz-bucket-region: eu-west-1\r\n", ""),
                ("200 OK", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
                ("404 Not Found", "", "<Error><Code>ObjectLockConfigurationNotFoundError</Code></Error>"),
                ("200 OK", "", "<LifecycleConfiguration></LifecycleConfiguration>"),
            ] {
                respond_once(&listener, status, extra, body).await;
            }
        });
        let mut cfg = S3Config::new("test-bucket");
        cfg.region = Some("eu-west-1".into());
        cfg.endpoint = Some(endpoint);
        cfg.path_style_access_enabled = true;
        let err = cfg
            .open(Arc::new(StaticPort), IoRegion::new(), &StorageRoot::root())
            .await
            .err()
            .expect("expected probe refusal");
        assert!(matches!(err, Error::ProbeRefused { .. }));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn open_probes_exact_namespace_versioning_and_lifecycle_and_handles_create_cas() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            // 1. HeadBucket
            respond_once(&listener, "200 OK", "x-amz-bucket-region: eu-west-1\r\n", "").await;
            // 2. GetBucketVersioning
            respond_once(&listener, "200 OK", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>").await;
            // 3. GetObjectLockConfiguration
            respond_once(&listener, "200 OK", "", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>").await;
            // 4. GetBucketLifecycleConfiguration
            respond_once(
                &listener,
                "200 OK",
                "",
                "<LifecycleConfiguration><Rule><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
            )
            .await;
            // 5. PUT create (If-None-Match: *)
            let req = respond_once(&listener, "200 OK", "ETag: \"etag-1\"\r\n", "").await;
            assert!(req.contains("if-none-match: *"));
            // 6. PUT replace conflict (412)
            respond_once(&listener, "412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>").await;
        });

        let mut cfg = S3Config::new("cell-bucket");
        cfg.region = Some("eu-west-1".into());
        cfg.endpoint = Some(endpoint.clone());
        cfg.path_style_access_enabled = true;
        let opened = cfg
            .open(Arc::new(StaticPort), IoRegion::new(), &StorageRoot::root())
            .await
            .unwrap();
        assert!(opened.profile.namespace.as_str().contains("eu-west-1:cell-bucket"));
        assert!(matches!(opened.profile.versioning, Versioning::Versioned(_)));
        assert!(matches!(opened.profile.holds, Holds::Retention(_)));
        assert_eq!(opened.profile.stage_expiry.max_age, Duration::from_secs(7 * 86_400));

        let key = ObjectKey::new("head").unwrap();
        let CreateOutcome::Created(tag) = opened.registers.create(&key, Bytes::from_static(b"v1")).await.unwrap() else {
            panic!("expected created");
        };
        assert_eq!(
            opened.registers.replace(&key, &tag, Bytes::from_static(b"v2")).await.unwrap(),
            ReplaceOutcome::Conflict
        );
        server.await.unwrap();
    }

    async fn respond_once(listener: &TcpListener, status: &str, extra: &str, body: &str) -> String {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers_text = String::new();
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
            headers_text.push_str(&lower);
        }
        if content_len > 0 {
            let mut body_buf = vec![0u8; content_len];
            reader.read_exact(&mut body_buf).await.unwrap();
        }
        let reply = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
            body.len()
        );
        reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
        headers_text
    }
}
