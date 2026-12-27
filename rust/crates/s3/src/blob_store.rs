//! Native Amazon S3 byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Uses ONE native `aws_sdk_s3::Client` authenticated exclusively through the host-supplied
//! [`S3CredentialPort`]. Reads no environment, runs no process, assumes no `"us-east-1"` region,
//! probes bucket existence/region/versioning/object-lock/lifecycle at open, and mints an exact
//! [`NamespaceId`] from the probed facts.

use std::{
    error::Error as StdError,
    num::NonZeroUsize,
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
    config::{BehaviorVersion, Region, http::HttpResponse, timeout::TimeoutConfig},
    error::{ProvideErrorMetadata, SdkError},
    operation::{get_bucket_versioning::GetBucketVersioningOutput, list_object_versions::ListObjectVersionsOutput, list_objects_v2::ListObjectsV2Output},
    primitives::{ByteStream, DateTime as AwsDateTime},
    types::{
        BucketVersioningStatus, ChecksumAlgorithm, CompletedMultipartUpload,
        CompletedPart, ExpirationStatus, ObjectLockEnabled, ObjectLockRetention,
        ObjectLockRetentionMode,
    },
};
use base64::Engine as _;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use logkeeper_net::{CompleteS3Read, Continuation, ListError, list_page};
use logkeeper_proto::TaggedObject;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest,
    ChildTail, CreateOutcome, DeleteOutcome, Durability, EndedUploadObservation, EraseOutcome,
    ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile,
    ReadContext, ReplaceOutcome, RetentionHolds, RetirementHandle, StageExpiry, StagePayload,
    StorageRoot, Tag, UPLOAD_OPERATION_METADATA_KEY, UploadOperationId, UploadToken, VersionEntry,
    VersionInventory, VersionPage, Versioning,
    error::{Error, Result},
    object::ProviderChild,
    settle_ended_upload_observation, sha256, strong_entity_tag,
};
use rtdb_value::{
    position::{PhysicalObjectVersion, ObjectNamespace},
    timestamp::Timestamp,
};
use rtdb_outbound::AwsHttpClient;
use serde::{Deserialize, Serialize, de::{DeserializeOwned, IgnoredAny}};
use tokio::{fs::File, io::AsyncReadExt};
use url::Url;

use crate::{
    S3Config, acts,
    blob_store_step::{
        self, ChildPaginationStep, EndedUploadVerdict, EraseDeleteAction, ReadRangeAction,
        SdkErrorAction, VersionPageTail,
    },
    credential_port::S3CredentialPort,
};

const MULTIPART_PART_BYTES: usize = 8 * 1024 * 1024;
/// S3 assembles the parts before it answers a completion, so this one request waits longer than any other without a body.
const COMPLETE_LIMIT: Duration = Duration::from_secs(60);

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
                .map_err(CredentialsError::provider_error)?;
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
struct UploadedPart {
    number: i32,
    etag: String,
    sha256: String,
}

#[derive(Serialize, Deserialize)]
struct S3UploadTokenPayload<Parts> {
    operation_id: UploadOperationId,
    upload_id: String,
    parts: Parts,
    digest: [u8; 32],
    size: u64,
}

enum MultipartCompletion {
    Outcome(CreateOutcome),
    Ended(String),
}

/// Check the response before the SDK hands the caller a streaming body.
#[derive(Debug)]
struct ObjectReadResponse(Option<Range<u64>>);

impl aws_sdk_s3::config::Intercept for ObjectReadResponse {
    fn name(&self) -> &'static str { "ObjectReadResponse" }

    fn read_after_deserialization(
        &self,
        context: &aws_sdk_s3::config::interceptors::AfterDeserializationInterceptorContextRef<'_>,
        _: &aws_sdk_s3::config::RuntimeComponents,
        _: &mut aws_sdk_s3::config::ConfigBag,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let response = context.response();
        if context.output_or_error().is_ok() && !rtdb_blob::object::matches_read_response(
            self.0.as_ref(), response.status().as_u16(), response.headers().get_all_bytes("content-range"),
            rtdb_blob::object::names_its_end(
                response.headers().get("content-length").map(str::as_bytes), response.headers().get("transfer-encoding").map(str::as_bytes),
            ),
        ) {
            return Err("Unexpected S3 object response status or byte range".into());
        }
        Ok(())
    }
}

/// Whether a reply may describe another request than this one. A cache marks what it replays with `Age`, and no conditional
/// request here asks for a range. The absence of both proves no freshness: the provider must still answer directly.
fn replayed(response: &HttpResponse) -> bool {
    response.headers().get("age").is_some() || response.headers().get("content-range").is_some()
}

/// The one reply that says that a conditional write is done. The SDK takes any `2xx` for a success, and a `202` can come
/// before the effect. What fails here is `Error::Remote`, an unknown outcome.
#[derive(Clone, Copy, Debug)]
enum WriteReceipt {
    /// It names the version that it wrote, once.
    Put,
    /// Its tag is in the body.
    Complete,
    Delete,
}

impl WriteReceipt {
    fn settles(self, response: &HttpResponse) -> bool {
        let status = response.status().as_u16();
        let whole = match self {
            Self::Put => status == 200 && response.headers().get_all("etag").count() == 1,
            Self::Complete => status == 200,
            Self::Delete => matches!(status, 200 | 204),
        };
        whole && !replayed(response)
    }
}

impl aws_sdk_s3::config::Intercept for WriteReceipt {
    fn name(&self) -> &'static str { "WriteReceipt" }

    fn read_after_deserialization(
        &self,
        context: &aws_sdk_s3::config::interceptors::AfterDeserializationInterceptorContextRef<'_>,
        _: &aws_sdk_s3::config::RuntimeComponents,
        _: &mut aws_sdk_s3::config::ConfigBag,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if context.output_or_error().is_ok() && !self.settles(context.response()) {
            return Err("Incomplete S3 write receipt".into());
        }
        Ok(())
    }
}

/// Passive native S3 byte store implementing [`BlobStore`], [`BlobRetirement`],
/// [`VersionInventory`], and [`RetentionHolds`].
pub struct S3BlobStore {
    client: Client,
    bucket: String,
    prefix: Option<ObjectKey>,
    namespace: NamespaceId,
    s3_namespace: ObjectNamespace,
    io: Arc<IoRegion>,
}

impl S3BlobStore {
    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey> {
        let physical = match &self.prefix {
            Some(prefix) => prefix.join(key)?,
            None => key.clone(),
        };
        if !blob_store_step::physical_key_len_valid(physical.as_str().len()) {
            return Err(Error::InvalidKey(physical.to_string()));
        }
        Ok(physical)
    }

    async fn read_empty_range(
        &self,
        key: &ObjectKey,
        start: u64,
        end: u64,
        ctx: &ReadContext,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let meta = self.head(key, ctx).await?;
        if !blob_store_step::empty_range_fits_size(end, meta.size) {
            return Err(Error::InvalidRange {
                key: key.to_string(),
                start,
                end,
                length: meta.size,
            });
        }
        Ok((Bytes::new(), meta.version))
    }

    async fn read_observed(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let (has_range, start, end) = match &range {
            Some(r) => (true, r.start, r.end),
            None => (false, 0, 0),
        };
        match blob_store_step::read_range_action(has_range, start, end) {
            ReadRangeAction::Invalid => {
                return Err(Error::InvalidRange { key: key.to_string(), start, end, length: 0 });
            }
            ReadRangeAction::Empty => return self.read_empty_range(key, start, end, ctx).await,
            ReadRangeAction::Full | ReadRangeAction::Bounded => {}
        }
        let physical = self.physical_key(key)?;
        self.read_ranged_body(key, physical, range, ctx).await
    }

    async fn read_ranged_body(
        &self,
        key: &ObjectKey,
        physical: ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let s3_ns = self.s3_namespace.clone();
        let bytes_hint = match &range {
            Some(r) => r.end - r.start,
            None => 0,
        };
        self.io
            .run_async_sized(ctx, bytes_hint, async move {
                let mut req = acts::get_object(&client).bucket(&bucket).key(physical.as_str());
                if let Some(r) = &range {
                    req = req.range(format!("bytes={}-{}", r.start, r.end - 1));
                }
                let out = req.customize().interceptor(ObjectReadResponse(range.clone())).send().await
                    .map_err(|error| map_sdk_error(&key_owned, error))?;
                let version = extract_object_version(out.version_id(), s3_ns, &physical);
                let collected = out.body.collect().await.map_err(|error| Error::Remote {
                    key: key_owned.to_string(),
                    message: error.to_string(),
                })?;
                let bytes = collected.into_bytes();
                check_ranged_read_len(&key_owned, range.as_ref(), bytes.len() as u64)?;
                Ok((bytes, version))
            })
            .await
    }

    async fn read_conditional(
        &self, key: &ObjectKey, known: Option<&Tag>, ctx: &ReadContext,
    ) -> Result<TaggedObject> {
        let physical = self.physical_key(key)?;
        let known = known.map(|tag| require_strong_etag(key, Some(&tag.0))).transpose()?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key = key.clone();
        let result = self.io.run_async(ctx, async move {
            let response = acts::get_object(&client).bucket(bucket).key(physical.as_str())
                .set_if_none_match(known.as_ref().map(|tag| tag.0.clone()))
                .customize().interceptor(ObjectReadResponse(None)).interceptor(CompleteS3Read)
                .send().await;
            match response {
                Ok(out) => {
                    let tag = require_strong_etag(&key, out.e_tag())?;
                    let bytes = out.body.collect().await.map_err(|error| Error::Remote {
                        key: key.to_string(),
                        message: error.to_string(),
                    })?.into_bytes();
                    Ok(TaggedObject::Changed(bytes, tag))
                }
                Err(error) if known.as_ref().is_some_and(|known| confirms(&error, known)) => Ok(TaggedObject::Unchanged),
                // A cache can replay an absence too.
                Err(error) if replayed_failure(&error) && !sdk_denied(&error) => Err(Error::Remote {
                    key: key.to_string(),
                    message: format!("A cached or ranged S3 answer: {}", describe_sdk_error(&error)),
                }),
                Err(error) => Err(map_sdk_error(&key, error)),
            }
        }).await;
        // A missing result remains an error until the I/O region has checked the lease.
        match result {
            Err(Error::MissingObject(_)) => Ok(TaggedObject::Missing),
            result => result,
        }
    }

    fn decode_token<Parts: DeserializeOwned>(&self, token: &UploadToken) -> Result<S3UploadTokenPayload<Parts>> {
        token.verify_namespace(&self.namespace)?;
        token.body(STAGED_UPLOAD)
            .and_then(|body| serde_json::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("malformed S3 upload token".into()))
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
    // The provider's one PUT carries no client barrier: the lease space mounts the leaf itself.
    OpenedProvider::from_probed(profile, store.clone(), store, storage_root)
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

fn extract_object_version(
    version_id: Option<&str>,
    namespace: ObjectNamespace,
    physical: &ObjectKey,
) -> Option<PhysicalObjectVersion> {
    version_id
        .filter(|v| crate::valid_object_version(v.as_bytes()))
        .map(|v| PhysicalObjectVersion {
            namespace,
            key: physical.to_string(),
            version: v.to_owned(),
        })
}

fn check_ranged_read_len(key: &ObjectKey, range: Option<&Range<u64>>, got: u64) -> Result<()> {
    if let Some(r) = range {
        if !blob_store_step::range_read_len_matches(r.start, r.end, got) {
            return Err(Error::InvalidRange {
                key: key.to_string(),
                start: r.start,
                end: r.end,
                length: r.start.saturating_add(got),
            });
        }
    }
    Ok(())
}

fn validate_endpoint(raw: Option<&str>) -> Result<Option<Url>> {
    let Some(raw) = raw else { return Ok(None) };
    let url = Url::parse(raw).map_err(|_| Error::probe_refused("s3", format!("invalid endpoint URL: {raw}")))?;
    if !blob_store_step::endpoint_url_admitted(
        url.scheme() == "https",
        url.host_str().is_some(),
        url.username().is_empty(),
        url.password().is_some(),
        url.query().is_some(),
        url.fragment().is_some(),
    ) {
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

/// One send for a create, a tag CAS or a tagged delete, whatever the client's own policy. The SDK resends after a
/// timeout or a `5xx`, when the first send may have landed. The resend then fails its own condition, and its `412` would
/// report the landed write as another writer's: a read-modify-write would apply its step twice. A lost reply, or one that
/// the transport stopped waiting for, is `Error::Remote`, an unknown outcome to the register layer.
fn single_send() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::new().retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
}

async fn probe_versioning(client: &Client, bucket: &str) -> Result<(bool, String)> {
    // Probe 1: GetBucketVersioning — the bucket exists in the configured region, and the Versioning dimension.
    // HeadBucket is not asked. It needs `s3:ListBucket`, which a role may hold under an `s3:prefix` condition
    // alone, and HeadBucket names no prefix.
    let versioning_out = acts::get_bucket_versioning(client)
        .bucket(bucket)
        .customize().interceptor(CompleteS3Read)
        .send()
        .await
        .map_err(|error| {
            Error::probe_refused(
                "s3",
                format!("GetBucketVersioning failed for {bucket}: {}", describe_sdk_error(&error)),
            )
        })?;
    let is_versioned = may_hold_versions(&versioning_out);
    let versioning_observed = match versioning_out.status() {
        Some(status) => format!("s3:versioning:{}", status.as_str()),
        None => "s3:versioning:never-enabled".to_owned(),
    };
    Ok((is_versioned, versioning_observed))
}

async fn probe_object_lock(client: &Client, bucket: &str) -> Result<(bool, String)> {
    // Probe 2: GetObjectLockConfiguration — establish Holds dimension.
    match acts::get_object_lock_configuration(client)
        .bucket(bucket)
        .customize().interceptor(CompleteS3Read)
        .send()
        .await
    {
        Ok(out) => {
            let enabled = out
                .object_lock_configuration()
                .and_then(|c| c.object_lock_enabled())
                == Some(&ObjectLockEnabled::Enabled);
            let observed = if enabled { "s3:object-lock:enabled" } else { "s3:object-lock:disabled" };
            Ok((enabled, observed.into()))
        }
        Err(error) if missing_response(&error, &["ObjectLockConfigurationNotFoundError"]) => {
            Ok((false, "s3:object-lock:not-configured".into()))
        }
        Err(error) => Err(Error::probe_refused(
            "s3",
            format!("GetObjectLockConfiguration failed for {bucket}: {}", describe_sdk_error(&error)),
        )),
    }
}

async fn probe_lifecycle(client: &Client, bucket: &str) -> Result<StageExpiry> {
    // Probe 3: GetBucketLifecycleConfiguration — require AbortIncompleteMultipartUpload expiry (Pass L §3.1).
    let lifecycle = acts::get_bucket_lifecycle_configuration(client)
        .bucket(bucket)
        .customize().interceptor(CompleteS3Read)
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
                    "bucket {bucket} has no enabled AbortIncompleteMultipartUpload lifecycle rule"
                ),
            )
        })?;
    Ok(StageExpiry {
        observed: format!("s3:abort-incomplete-multipart:{max_abort_days}d"),
        max_age: Duration::from_secs(max_abort_days as u64 * 86_400),
    })
}

fn build_provider_profile(
    store: &Arc<S3BlobStore>,
    namespace: NamespaceId,
    is_versioned: bool,
    versioning_observed: String,
    has_retention: bool,
    holds_observed: String,
    stage_expiry: StageExpiry,
) -> ProviderProfile {
    ProviderProfile {
        namespace,
        versioning: if is_versioned {
            Versioning::Versioned(Arc::clone(store) as Arc<dyn VersionInventory>)
        } else {
            Versioning::Unversioned { observed: versioning_observed }
        },
        holds: if has_retention {
            Holds::Retention(Arc::clone(store) as Arc<dyn RetentionHolds>)
        } else {
            Holds::None { observed: holds_observed }
        },
        locality: Locality::Remote { observed: "s3".into() },
        durability: Durability::ProviderDurable { observed: "s3".into() },
        stage_expiry,
    }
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
    let prefix = config.object_prefix(&StorageRoot::root())?;
    let endpoint = validate_endpoint(config.endpoint.as_deref())?;
    let region = config
        .region
        .as_deref()
        .filter(|r| !r.is_empty())
        .ok_or_else(|| Error::probe_refused("s3", "S3 region must be explicitly configured (no us-east-1 default)"))?
        .to_owned();
    let config_owned = config.clone();
    let region_probe = region.clone();
    let endpoint_for_probe = endpoint.clone();
    let io_probe = Arc::clone(&io);
    let (client, is_versioned, versioning_observed, has_retention, holds_observed, stage_expiry) =
        io_probe
            .run_async(&ReadContext::foreground(), async move {
                let client = build_sdk_client(&config_owned, http, &region_probe, endpoint_for_probe.as_ref(), credentials);
                let (is_versioned, versioning_observed) = probe_versioning(&client, &config_owned.bucket).await?;
                let (has_retention, holds_observed) = probe_object_lock(&client, &config_owned.bucket).await?;
                let stage_expiry = probe_lifecycle(&client, &config_owned.bucket).await?;
                Ok((client, is_versioned, versioning_observed, has_retention, holds_observed, stage_expiry))
            })
            .await?;

    let endpoint_str = endpoint.map(|u| u.to_string());
    let ns_text = match &endpoint_str {
        Some(ep) => format!("s3:{ep}:{region}:{}", config.bucket),
        None => format!("s3:aws:{region}:{}", config.bucket),
    };
    let namespace = NamespaceId::from_probe(ns_text);
    let s3_namespace = ObjectNamespace {
        bucket: config.bucket.clone(),
        endpoint: endpoint_str,
        region: Some(region),
    };
    let store = Arc::new(S3BlobStore {
        client,
        bucket: config.bucket.clone(),
        prefix,
        namespace: namespace.clone(),
        s3_namespace,
        io,
    });
    let profile = build_provider_profile(
        &store, namespace, is_versioned, versioning_observed, has_retention, holds_observed, stage_expiry,
    );
    Ok((store, profile))
}

fn sdk_status<E>(error: &SdkError<E>) -> Option<u16> {
    error.raw_response().map(|response| response.status().as_u16())
}

fn sdk_denied<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    logkeeper_net::s3_denied(sdk_status(error), error.as_service_error().and_then(ProvideErrorMetadata::code))
}

// Only a service code that names the queried resource, never its containing bucket, establishes absence. A 404 without
// one says that something is missing and not what.
fn missing_response<E: ProvideErrorMetadata>(error: &SdkError<E>, absent_codes: &[&str]) -> bool {
    match (sdk_status(error), error.as_service_error().and_then(ProvideErrorMetadata::code)) {
        (Some(400 | 404), Some(code)) => absent_codes.contains(&code),
        _ => false,
    }
}

// The answer to a HEAD has no body, so its 404 means the key or the bucket.
fn missing_unnamed<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    matches!((sdk_status(error), error.as_service_error().and_then(ProvideErrorMetadata::code)), (Some(404), None | Some("NotFound")))
}

fn missing_object<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    missing_response(error, &["NoSuchKey", "NoSuchVersion"])
}

fn condition_status<E: ProvideErrorMetadata>(error: &SdkError<E>) -> Option<u16> {
    sdk_status(error).filter(|status| !sdk_denied(error) && (*status != 404 || missing_object(error)))
}

fn replayed_failure<E>(error: &SdkError<E>) -> bool {
    error.raw_response().is_some_and(replayed)
}

/// [`condition_status`] of a write. A reply that may describe another request proves nothing of this one.
fn write_condition_status<E: ProvideErrorMetadata>(error: &SdkError<E>) -> Option<u16> {
    condition_status(error).filter(|_| !replayed_failure(error))
}

/// Whether a failed read says that the object still has the version `known`: a direct `304` that names no other version. S3
/// may leave the tag out.
fn confirms<E: ProvideErrorMetadata>(error: &SdkError<E>, known: &Tag) -> bool {
    if condition_status(error) != Some(304) || replayed_failure(error) { return false; }
    let Some(response) = error.raw_response() else { return false };
    let mut tags = response.headers().get_all("etag");
    match (tags.next(), tags.next()) {
        (None, _) => true,
        (Some(tag), None) => tag == known.0,
        (Some(_), Some(_)) => false,
    }
}

/// Whether no credentials were found to sign the request, so it was never sent.
fn unsigned<E: ProvideErrorMetadata + StdError + 'static>(error: &SdkError<E>) -> bool {
    error.raw_response().is_none()
        && std::iter::successors(error.source(), |&cause| cause.source()).any(|cause| cause.is::<CredentialsError>())
}

fn missing_bucket<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    missing_response(error, &["NoSuchBucket"]) && sdk_status(error) == Some(404)
}

fn describe_sdk_error<E: ProvideErrorMetadata + std::fmt::Debug>(error: &SdkError<E>) -> String {
    let status = sdk_status(error);
    let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
    let msg = error.as_service_error().and_then(ProvideErrorMetadata::message);
    format!("status={status:?} code={code:?} message={msg:?}")
}

fn map_anomaly_cause(key: &ObjectKey, anomaly: &rtdb_value::error::Anomaly) -> Error {
    match anomaly.category() {
        rtdb_value::error::AnomalyCategory::Unavailable
        | rtdb_value::error::AnomalyCategory::Busy
        | rtdb_value::error::AnomalyCategory::Interrupted => Error::Remote {
            key: key.to_string(),
            message: anomaly.to_string(),
        },
        _ => Error::PermissionDenied {
            key: key.to_string(),
            message: anomaly.to_string(),
        },
    }
}

fn map_error_cause<E: ProvideErrorMetadata + StdError + 'static>(
    key: &ObjectKey,
    error: &SdkError<E>,
) -> Option<Error> {
    let mut source = error.source();
    let mut saw_credentials = None;
    while let Some(cause) = source {
        if let Some(anomaly) = cause.downcast_ref::<rtdb_value::error::Anomaly>() {
            return Some(map_anomaly_cause(key, anomaly));
        }
        if let Some(credentials) = cause.downcast_ref::<CredentialsError>() {
            if matches!(credentials, CredentialsError::ProviderTimedOut(_)) {
                return Some(Error::Remote { key: key.to_string(), message: describe_sdk_error(error) });
            }
            saw_credentials = Some(credentials.to_string());
        }
        source = cause.source();
    }
    saw_credentials.map(|message| Error::PermissionDenied { key: key.to_string(), message })
}

fn map_sdk_error<E: ProvideErrorMetadata + StdError + 'static>(key: &ObjectKey, error: SdkError<E>) -> Error {
    if let Some(mapped) = map_error_cause(key, &error) {
        return mapped;
    }
    let status = sdk_status(&error);
    let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
    let is_throttled = matches!(
        (status, code),
        (Some(429 | 503), _)
            | (_, Some("ConditionalRequestConflict" | "SlowDown" | "ServiceUnavailable" | "Throttling" | "ThrottlingException"))
    );
    let is_invalid_range = matches!((status, code), (Some(416), _) | (_, Some("InvalidRange")));
    match blob_store_step::sdk_error_action(sdk_denied(&error), is_throttled, missing_object(&error), is_invalid_range) {
        SdkErrorAction::PermissionDenied => Error::PermissionDenied { key: key.to_string(), message: describe_sdk_error(&error) },
        SdkErrorAction::IoLaneFull => Error::IoLaneFull,
        SdkErrorAction::MissingObject => Error::MissingObject(key.to_string()),
        SdkErrorAction::InvalidRange => Error::InvalidRange { key: key.to_string(), start: 0, end: 0, length: 0 },
        SdkErrorAction::Remote => Error::Remote { key: key.to_string(), message: describe_sdk_error(&error) },
    }
}

/// Single-send conditional PUT and DELETE only. No generic read error
/// (missing object, range failure or throttling) proves non-application.
fn map_write_error<E: ProvideErrorMetadata + StdError + 'static>(key: &ObjectKey, error: SdkError<E>) -> Error {
    if !replayed_failure(&error)
        && logkeeper_net::s3_conditional_busy(sdk_status(&error), error.as_service_error().and_then(ProvideErrorMetadata::code))
    {
        return Error::IoLaneFull;
    }
    map_multipart_error(key, error)
}

/// A multipart conflict cannot exclude concurrent completion. Only missing
/// credentials, a denial, a pre-admission throttle or a missing bucket
/// positively refuses this send. Any other transport fault may have come
/// after it, so its cause is not read here.
fn map_multipart_error<E: ProvideErrorMetadata + StdError + 'static>(key: &ObjectKey, error: SdkError<E>) -> Error {
    if unsigned(&error) && let Some(mapped) = map_error_cause(key, &error) {
        return mapped;
    }
    if write_condition_status(&error) == Some(429) {
        return Error::IoLaneFull;
    }
    let message = describe_sdk_error(&error);
    if sdk_denied(&error) {
        Error::PermissionDenied { key: key.to_string(), message }
    } else if missing_bucket(&error) && !replayed_failure(&error) {
        Error::probe_refused("s3", format!("The bucket of {key} does not exist: {message}"))
    } else {
        Error::Remote { key: key.to_string(), message }
    }
}

fn s3_size(size: Option<i64>, key: &ObjectKey) -> Result<u64> {
    size.and_then(|size| u64::try_from(size).ok()).ok_or_else(|| Error::invalid_object_size(key))
}

struct VersionMarkers {
    // The provider may append opaque routing data to the listed key.
    key: String,
    version: Option<String>,
    position: String,
}

impl VersionMarkers {
    fn decode(cursor: &ListContinuation, prefix: Option<&str>, key: &ObjectKey) -> Result<Self> {
        let mut fields = cursor.as_str().split('\0');
        match (fields.next(), fields.next(), fields.next(), fields.next()) {
            (Some(marker), Some(version), Some(position), None)
                if blob_store_step::version_marker_fields_valid(
                    !position.is_empty(),
                    prefix.is_none_or(|prefix| position.starts_with(prefix)),
                    marker.starts_with(position),
                    marker == position,
                    !version.is_empty(),
                ) =>
            {
                Ok(Self {
                    key: marker.to_owned(),
                    version: (!version.is_empty()).then(|| version.to_owned()),
                    position: position.to_owned(),
                })
            }
            _ => Err(Error::Remote { key: key.to_string(), message: "invalid S3 version continuation".into() }),
        }
    }

    fn precedes(&self, name: &str, version: Option<&str>) -> bool {
        blob_store_step::version_marker_precedes(
            name > self.position.as_str(),
            name == self.position,
            self.version.is_some(),
            version.is_some(),
            version != self.version.as_deref(),
        )
    }

    fn invalid_listing(key: &ObjectKey) -> Error {
        Error::Remote {
            key: key.to_string(),
            message: "S3 version listing lacks an explicit end or an advancing marker".into(),
        }
    }

    fn scan_listed_max<'a>(
        page: &'a ListObjectVersionsOutput,
        previous: Option<&Self>,
        key: &ObjectKey,
    ) -> Result<Option<&'a str>> {
        let mut last = None;
        for entry in NativeVersion::listed(page) {
            let name = entry.key.filter(|name| !name.is_empty()).ok_or_else(|| Self::invalid_listing(key))?;
            if previous.is_some_and(|prior| !prior.precedes(name, entry.version)) {
                return Err(Self::invalid_listing(key));
            }
            last = last.max(Some(name));
        }
        Ok(last)
    }

    fn matches_last_boundary(page: &ListObjectVersionsOutput, name: &str, id: &str) -> bool {
        let data = page.versions().last().is_some_and(|e| e.key() == Some(name) && e.version_id() == Some(id));
        let deleted = page.delete_markers().last().is_some_and(|e| e.key() == Some(name) && e.version_id() == Some(id));
        data || deleted
    }

    fn boundary_matches(
        page: &ListObjectVersionsOutput,
        last: Option<&str>,
        marker: &str,
        position: &str,
        version: Option<&str>,
    ) -> bool {
        let (starts_last, matches_last) = match (last, version) {
            (Some(name), Some(id)) => (marker.starts_with(name), Self::matches_last_boundary(page, name, id)),
            _ => (false, false),
        };
        blob_store_step::version_boundary_valid(last.is_some(), version.is_some(), starts_last, matches_last, marker == position)
    }

    fn advances_from(&self, position: &str, marker: &str, version: Option<&str>) -> bool {
        self.precedes(position, version) && !(self.key == marker && self.version.as_deref() == version)
    }

    fn require_advances(
        previous: Option<&Self>,
        position: &str,
        marker: &str,
        version: Option<&str>,
        key: &ObjectKey,
    ) -> Result<()> {
        if let Some(prior) = previous {
            if !prior.advances_from(position, marker, version) {
                return Err(Self::invalid_listing(key));
            }
        }
        Ok(())
    }

    fn after(page: &ListObjectVersionsOutput, previous: Option<&Self>, key: &ObjectKey) -> Result<Option<Self>> {
        let last = Self::scan_listed_max(page, previous, key)?;
        let next = page.next_key_marker().filter(|marker| !marker.is_empty());
        let version = page.next_version_id_marker().filter(|marker| !marker.is_empty());
        let marker = match blob_store_step::version_page_continuation_action(page.is_truncated(), next.is_some(), version.is_some()) {
            VersionPageTail::End => return Ok(None),
            VersionPageTail::More => next.ok_or_else(|| Self::invalid_listing(key))?,
            VersionPageTail::Invalid => return Err(Self::invalid_listing(key)),
        };
        let position = match last { Some(name) => name, None => marker };
        Self::require_advances(previous, position, marker, version, key)?;
        if !Self::boundary_matches(page, last, marker, position, version) {
            return Err(Self::invalid_listing(key));
        }
        Ok(Some(Self { key: marker.to_owned(), version: version.map(str::to_owned), position: position.to_owned() }))
    }

    fn encode(&self) -> ListContinuation {
        ListContinuation::new(format!("{}\0{}\0{}", self.key, self.version.as_deref().unwrap_or_default(), self.position))
    }
}

/// The places of one walk over the versions, by the provider's own marker and by the position that it stands for.
struct VersionHistory {
    markers: rtdb_blob::ListingWalk,
    positions: rtdb_blob::ListingWalk,
}

impl VersionHistory {
    fn begin() -> Self { Self { markers: rtdb_blob::ListingWalk::begin(), positions: rtdb_blob::ListingWalk::begin() } }

    fn observe(&mut self, next: &VersionMarkers, key: &ObjectKey) -> Result<()> {
        let version = next.version.as_deref().unwrap_or_default();
        let marker = ListContinuation::new(format!("{}\0{version}", next.key));
        let position = ListContinuation::new(format!("{}\0{version}", next.position));
        self.markers.advance(Some(marker), Some(key))?;
        self.positions.advance(Some(position), Some(key))
    }
}

async fn list_version_page(
    client: &Client,
    bucket: &str,
    physical_prefix: Option<&str>,
    max_keys: i32,
    markers: Option<&VersionMarkers>,
    request_key: &ObjectKey,
) -> Result<ListObjectVersionsOutput> {
    let mut request = acts::list_object_versions(client).bucket(bucket).max_keys(max_keys);
    if let Some(prefix) = physical_prefix {
        request = request.prefix(prefix);
    }
    if let Some(markers) = markers {
        request = request.key_marker(&markers.key);
        if let Some(version) = &markers.version {
            request = request.version_id_marker(version);
        }
    }
    let page = request.customize().interceptor(CompleteS3Read).send().await.map_err(|error| map_sdk_error(request_key, error))?;
    if !version_request_matches(&page, bucket, physical_prefix, markers, max_keys) {
        return Err(Error::Remote {
            key: request_key.to_string(),
            message: "S3 version listing does not match the requested scope, markers or page bound".into(),
        });
    }
    Ok(page)
}

fn version_markers_echo_match(page: &ListObjectVersionsOutput, markers: Option<&VersionMarkers>) -> (bool, bool) {
    let expected_key = match markers { Some(m) => m.key.as_str(), None => "" };
    let expected_ver = match markers.and_then(|m| m.version.as_deref()) { Some(v) => v, None => "" };
    (
        page.key_marker().is_none_or(|key| key == expected_key),
        page.version_id_marker().is_none_or(|id| id == expected_ver),
    )
}

fn version_prefix_entries_match(page: &ListObjectVersionsOutput, prefix: Option<&str>) -> bool {
    let Some(prefix) = prefix else { return true };
    page.next_key_marker().is_none_or(|next| next.is_empty() || next.starts_with(prefix))
        && NativeVersion::listed(page).all(|entry| entry.key.is_some_and(|key| key.starts_with(prefix)))
}

fn version_request_matches(
    page: &ListObjectVersionsOutput,
    bucket: &str,
    prefix: Option<&str>,
    markers: Option<&VersionMarkers>,
    max_keys: i32,
) -> bool {
    let returned = page.versions().len() + page.delete_markers().len();
    if !blob_store_step::version_page_bound_valid(page.max_keys(), max_keys, returned) {
        return false;
    }
    let expected_prefix = match prefix { Some(p) => p, None => "" };
    let (key_marker_ok, version_marker_ok) = version_markers_echo_match(page, markers);
    blob_store_step::version_request_scope_matches(
        page.name().is_none_or(|name| name == bucket),
        page.prefix().is_none_or(|value| value == expected_prefix),
        key_marker_ok,
        version_marker_ok,
        page.encoding_type().is_none(),
        page.delimiter().is_none_or(str::is_empty),
        page.common_prefixes().is_empty(),
        version_prefix_entries_match(page, prefix),
    )
}

struct NativeVersion<'a> {
    key: Option<&'a str>,
    version: Option<&'a str>,
    size: Option<i64>,
    is_latest: bool,
    is_delete_marker: bool,
}

impl<'a> NativeVersion<'a> {
    fn listed(page: &'a ListObjectVersionsOutput) -> impl Iterator<Item = Self> {
        page.versions().iter().map(|version| NativeVersion {
            key: version.key(),
            version: version.version_id(),
            size: version.size(),
            is_latest: version.is_latest().unwrap_or(false),
            is_delete_marker: false,
        }).chain(page.delete_markers().iter().map(|marker| NativeVersion {
            key: marker.key(),
            version: marker.version_id(),
            size: Some(0),
            is_latest: marker.is_latest().unwrap_or(false),
            is_delete_marker: true,
        }))
    }

    fn valid_id(&self) -> Option<&'a str> {
        self.version.filter(|id| crate::valid_object_version(id.as_bytes()))
    }
}

fn require_strong_etag(key: &ObjectKey, raw: Option<&str>) -> Result<Tag> {
    strong_entity_tag(raw)
        .filter(|tag| tag != "*")
        .map(Tag)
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
        let key = key.clone();
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            match acts::create_object(&client).bucket(bucket).key(physical.as_str())
                .body(ByteStream::from(bytes))
                .customize().config_override(single_send()).interceptor(WriteReceipt::Put).send().await
            {
                Ok(out) => Ok(CreateOutcome::Created(require_strong_etag(&key, out.e_tag())?)),
                Err(error) if write_condition_status(&error) == Some(412) => Ok(CreateOutcome::Occupied),
                Err(error) => Err(map_write_error(&key, error)),
            }
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let physical = self.physical_key(key)?;
        let tag = require_strong_etag(key, Some(&tag.0))?;
        let key = key.clone();
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            match acts::replace_object(&client, tag.0).bucket(bucket).key(physical.as_str())
                .body(ByteStream::from(bytes))
                .customize().config_override(single_send()).interceptor(WriteReceipt::Put).send().await
            {
                Ok(out) => Ok(ReplaceOutcome::Replaced(require_strong_etag(&key, out.e_tag())?)),
                Err(error) if matches!(write_condition_status(&error), Some(404 | 412)) => Ok(ReplaceOutcome::Conflict),
                Err(error) => Err(map_write_error(&key, error)),
            }
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let physical = self.physical_key(key)?;
        let tag = require_strong_etag(key, Some(&tag.0))?;
        let key = key.clone();
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        self.io.run_async(&ReadContext::foreground(), async move {
            match acts::delete_object_tagged(&client, tag.0).bucket(bucket).key(physical.as_str())
                .customize().config_override(single_send()).interceptor(WriteReceipt::Delete).send().await
            {
                Ok(_) => Ok(DeleteOutcome::Deleted),
                Err(error) if write_condition_status(&error) == Some(404) => Ok(DeleteOutcome::Missing),
                Err(error) if write_condition_status(&error) == Some(412) => Ok(DeleteOutcome::Conflict),
                Err(error) => Err(map_write_error(&key, error)),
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
            TaggedObject::Unchanged => Err(Error::Remote { key: key.to_string(), message: "Unconditional S3 read returned no body".into() }),
        }
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.read_conditional(key, Some(known), ctx).await
    }

    /// Single paged-listing helper for S3 (Pass L §3.1, I01-23, I01-29).
    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let physical_prefix = ObjectKey::provider_directory_prefix(self.prefix.as_ref(), prefix)?;
        let limit = blob_store_step::clamp_s3_list_limit(limit);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let base_prefix = self.prefix.clone();
        let err_key = prefix.cloned().map_or_else(|| ObjectKey::new("list"), Ok)?;
        let token = continuation
            .map(|after| Continuation::new(after.as_str()))
            .transpose()
            .map_err(|error| Error::Remote { key: err_key.to_string(), message: error.to_string() })?;
        self.io
            .run_async(ctx, async move {
                let page = list_page(&client, &bucket, physical_prefix.as_deref().unwrap_or(""), token, limit)
                    .await
                    .map_err(|error| map_list_error(&err_key, error))?;
                let entries = collect_list_entries(
                    page.keys_with_metadata, base_prefix.as_ref(), physical_prefix.as_deref(), &err_key,
                )?;
                let next = page.next.map(|next| ListContinuation::new(next.into_string()));
                Ok(ListPage { entries, next })
            })
            .await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let directory = format!("{}/", self.physical_key(prefix)?.as_str());
        let (limit, continuation) = request.provider_page(const { NonZeroUsize::new(1_000).unwrap() }, prefix)?;
        let continuation = continuation.map(|cursor| cursor.as_str().to_owned());
        let _admission = self.io.admit_scheduled(ctx, 0).await?;
        let result = async {
            let page = acts::list_objects(&self.client).bucket(&self.bucket).prefix(&directory)
                .delimiter("/").max_keys(limit.get() as i32)
                .set_continuation_token(continuation.clone())
                .customize().interceptor(CompleteS3Read)
                .send().await.map_err(|error| map_sdk_error(prefix, error))?;
            if page.encoding_type().is_some() {
                return Err(Error::Remote {
                    key: prefix.to_string(),
                    message: "S3 child listing returned an unrequested key encoding".into(),
                });
            }
            let bound = s3_child_request_matches(&page, &self.bucket, &directory, continuation.as_deref());
            let (tail, consistent) = s3_child_pagination(&page, bound);
            let entries = page.contents().iter().map(|object| ProviderChild::Object(object.key()))
                .chain(page.common_prefixes().iter().map(|prefix| ProviderChild::Prefix(prefix.prefix())));
            Ok(ChildPage::from_provider_entries(
                entries, prefix, self.prefix.as_ref(),
                &directory, limit, tail, !consistent || !s3_child_return_count_matches(&page),
            ))
        }.await;
        match ctx.lease() {
            Some(lease) => lease.classify(result),
            None => result,
        }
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
                let operation_id = UploadOperationId::mint();
                let upload_id = allocate_multipart(&client, &bucket, &physical, &key_owned, operation_id).await?;
                let upload_result = upload_parts(&client, &bucket, &physical, &key_owned, &upload_id, payload).await;
                match upload_result {
                    Ok((parts, digest, size)) => {
                        let opaque = serde_json::to_vec(&S3UploadTokenPayload {
                            operation_id,
                            upload_id,
                            parts,
                            digest,
                            size,
                        })
                        .map_err(|error| Error::Task(error.to_string()))?;
                        Ok(UploadToken::mint(namespace, key_owned, STAGED_UPLOAD, &opaque))
                    }
                    Err(upload_err) => {
                        match abort_multipart(&client, &bucket, &physical, &key_owned, &upload_id).await {
                            Ok(_) => Err(upload_err),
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
        let S3UploadTokenPayload { operation_id, upload_id, parts, digest, size } =
            self.decode_token(token)?;
        let physical = self.physical_key(token.key())?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = token.key().clone();
        let ctx = ReadContext::foreground();
        let completion = self.io
            .run_async(&ctx, async move {
                complete_multipart(&client, &bucket, &physical, &key_owned, &upload_id, parts).await
            })
            .await?;
        match completion {
            MultipartCompletion::Outcome(outcome) => Ok(outcome),
            MultipartCompletion::Ended(message) => {
                self.settle_ended_upload(token.key(), operation_id, digest, size, &message).await
            }
        }
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let payload = self.decode_token::<IgnoredAny>(token)?;
        let physical = self.physical_key(token.key())?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = token.key().clone();
        let ctx = ReadContext::foreground();
        let _ = self.io
            .run_async(&ctx, async move {
                abort_multipart(&client, &bucket, &physical, &key_owned, &payload.upload_id).await
            })
            .await?;
        // Once THIS single-use upload_id committed (verified via rtdb_upload_op + digest + size),
        // S3 permanently consumed the upload. Otherwise, AbortMultipartUpload + ListParts
        // NoSuchUpload still cannot rule out an already-executing CompleteMultipartUpload racing
        // concurrently on S3 (matching cancel_fork), so non-owned aborts stay Unconfirmed.
        match self.completed(token).await? {
            Some(meta) => Ok(AbortOutcome::AlreadyEnded { completed: Some(meta) }),
            None => Ok(AbortOutcome::Unconfirmed),
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let payload = self.decode_token::<IgnoredAny>(token)?;
        self.verify_owned_upload(token.key(), payload.operation_id, payload.digest, payload.size).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key = key.clone();
        let namespace = self.namespace.clone();
        let ctx = ReadContext::foreground();
        self.io.run_async(&ctx, async move {
            let upload_id = allocate_multipart(
                &client, &bucket, &physical, &key, UploadOperationId::from_uuid(id.0),
            ).await?;
            if upload_id.is_empty() {
                return Err(fork_multipart_error(&key, "fork multipart allocation returned an empty upload ID"));
            }
            Ok(ForkUploadToken::mint(id, namespace, key, FORK_UPLOAD, upload_id.as_bytes()))
        }).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let upload_id = fork_multipart_id(token, &self.namespace)?.to_owned();
        let key = token.key().clone();
        let operation_id = UploadOperationId::from_uuid(token.id().0);
        let physical = self.physical_key(&key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let ctx = ReadContext::foreground();
        let (completion, digest, size) = self.io.run_async(&ctx, async move {
            let (parts, digest, size) = upload_parts(&client, &bucket, &physical, &key, &upload_id, payload)
                .await?;
            expected.check(&key, digest, size)?;
            let completion = complete_multipart(&client, &bucket, &physical, &key, &upload_id, parts).await?;
            Ok((completion, digest, size))
        }).await?;
        let outcome = match completion {
            MultipartCompletion::Outcome(outcome) => Ok(outcome),
            MultipartCompletion::Ended(message) => {
                self.settle_ended_upload(token.key(), operation_id, digest, size, &message).await
            }
        }?;
        Ok(token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let upload_id = fork_multipart_id(token, &self.namespace)?.to_owned();
        let key = token.key().clone();
        let physical = self.physical_key(&key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let ctx = ReadContext::foreground();
        let _ = self.io.run_async(&ctx, async move {
            abort_multipart(&client, &bucket, &physical, &key, &upload_id)
                .await
        }).await?;
        // An abort reply (even after ListParts confirms NoSuchUpload) cannot rule out an
        // already-executing CompleteMultipartUpload finishing concurrently on S3.
        Ok(token.reply((), ForkCancellation::AllocationReleased))
    }

    async fn completed_fork(
        &self,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        let _ = fork_multipart_id(token, &self.namespace)?;
        let Some(expected_size) = expected.length else {
            return Err(fork_multipart_error(
                token.key(),
                "fork upload completion check requires expected length",
            ));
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

impl S3BlobStore {
    async fn head_with_operation(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<(BlobMeta, Option<UploadOperationId>)> {
        let physical = self.physical_key(key)?;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key_owned = key.clone();
        let s3_ns = self.s3_namespace.clone();
        self.io
            .run_async(ctx, async move {
                let out = match acts::head_object(&client).bucket(&bucket).key(physical.as_str()).send().await {
                    Ok(out) => out,
                    // The bucket's versioning says that it is there. HeadBucket needs a listing right without a prefix
                    // (`open_probed`).
                    Err(error) if missing_unnamed(&error) => {
                        acts::get_bucket_versioning(&client).bucket(&bucket).send().await.map_err(|error| Error::Remote {
                            key: key_owned.to_string(),
                            message: format!("HeadObject answered 404 and the bucket did not answer: {}", describe_sdk_error(&error)),
                        })?;
                        return Err(Error::MissingObject(key_owned.to_string()));
                    }
                    Err(error) => return Err(map_sdk_error(&key_owned, error)),
                };
                let size = s3_size(out.content_length(), &key_owned)?;
                let tag = require_strong_etag(&key_owned, out.e_tag())?;
                // S3 HEAD metadata does not establish a full-object SHA-256 commitment across
                // single-part and multipart uploads (multipart SHA-256 headers are composite, and
                // ETag shape alone never establishes a digest). Always require a tag-stable
                // `get_tagged` full-body SHA-256 read-back when content convergence is needed.
                let sha256 = None;
                let operation_id = out
                    .metadata()
                    .and_then(|map| map.get(UPLOAD_OPERATION_METADATA_KEY))
                    .and_then(|raw| UploadOperationId::parse_hex(raw));
                let version = out
                    .version_id()
                    .filter(|v| crate::valid_object_version(v.as_bytes()))
                    .map(|v| PhysicalObjectVersion {
                        namespace: s3_ns,
                        key: physical.as_str().to_owned(),
                        version: v.to_owned(),
                    });
                Ok((BlobMeta { key: key_owned, size, tag, sha256, version }, operation_id))
            })
            .await
    }

    async fn read_tag_stable_body(
        &self,
        key: &ObjectKey,
        meta: &BlobMeta,
        expected_size: u64,
        ctx: &ReadContext,
    ) -> Result<(bool, bool, Option<[u8; 32]>)> {
        if let Some(digest) = meta.sha256 {
            return Ok((true, true, Some(digest)));
        }
        match self.get_tagged(key, ctx).await? {
            Some((bytes, tag)) if tag == meta.tag => {
                let len_ok = bytes.len() as u64 == expected_size;
                Ok((true, len_ok, len_ok.then(|| sha256(&bytes))))
            }
            _ => Ok((false, false, None)),
        }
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
        if !blob_store_step::owned_upload_head_matches(meta.size, expected_size, observed_op == Some(operation_id)) {
            return Ok(None);
        }
        let (_, _, observed) = self.read_tag_stable_body(key, &meta, expected_size, &ctx).await?;
        Ok((observed == Some(expected_digest)).then_some(meta))
    }

    async fn observe_ended_present(
        &self,
        key: &ObjectKey,
        meta: BlobMeta,
        observed_op: Option<UploadOperationId>,
        operation_id: UploadOperationId,
        expected_digest: [u8; 32],
        expected_size: u64,
        message: &str,
        ctx: &ReadContext,
    ) -> Result<(EndedUploadObservation, String)> {
        let size_matches = meta.size == expected_size;
        let (body_present, body_len_matches, digest) = if size_matches {
            self.read_tag_stable_body(key, &meta, expected_size, ctx).await?
        } else {
            (false, false, None)
        };
        let verdict = blob_store_step::ended_upload_verdict(
            size_matches,
            body_present,
            body_len_matches,
            digest == Some(expected_digest),
            observed_op == Some(operation_id),
        );
        Ok(match verdict {
            EndedUploadVerdict::AbsentChanged => (
                EndedUploadObservation::Absent,
                format!("S3 multipart upload ended ({message}) and key changed during read-back"),
            ),
            EndedUploadVerdict::Mismatch | EndedUploadVerdict::ContentMismatch => (
                EndedUploadObservation::Present { tag: meta.tag, content_matches: false, operation_matches: false },
                String::new(),
            ),
            EndedUploadVerdict::ContentAndOpMatch => (
                EndedUploadObservation::Present { tag: meta.tag, content_matches: true, operation_matches: true },
                String::new(),
            ),
            EndedUploadVerdict::ContentOnlyMatch => (
                EndedUploadObservation::Present { tag: meta.tag, content_matches: true, operation_matches: false },
                String::new(),
            ),
        })
    }

    async fn settle_ended_upload(
        &self,
        key: &ObjectKey,
        operation_id: UploadOperationId,
        expected_digest: [u8; 32],
        expected_size: u64,
        message: &str,
    ) -> Result<CreateOutcome> {
        let ctx = ReadContext::foreground();
        let (observation, absent_message) = match self.head_with_operation(key, &ctx).await {
            Err(Error::MissingObject(_)) => (
                EndedUploadObservation::Absent,
                format!("S3 multipart upload ended ({message}) and object is absent"),
            ),
            Err(error) => return Err(error),
            Ok((meta, observed_op)) => {
                self.observe_ended_present(
                    key, meta, observed_op, operation_id, expected_digest, expected_size, message, &ctx,
                ).await?
            }
        };
        settle_ended_upload_observation(
            key,
            observation,
            format!("S3 multipart upload ended for {key} ({message}) without creating the occupying object"),
            absent_message,
        )
    }
}

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/s3-upload/v1\0");
const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/s3-fork-upload/v1\0");

fn fork_multipart_id<'a>(token: &'a ForkUploadToken, namespace: &NamespaceId) -> Result<&'a str> {
    token.verify_namespace(namespace)?;
    token.body(FORK_UPLOAD).and_then(|body| std::str::from_utf8(body).ok()).filter(|id| !id.is_empty())
        .ok_or_else(|| fork_multipart_error(token.key(), "invalid fork multipart handle"))
}

fn fork_multipart_error(key: &ObjectKey, message: &str) -> Error {
    Error::Remote { key: key.to_string(), message: message.to_owned() }
}

async fn allocate_multipart(
    client: &Client,
    bucket: &str,
    physical: &ObjectKey,
    key: &ObjectKey,
    operation_id: UploadOperationId,
) -> Result<String> {
    let created = acts::create_multipart_upload(client)
        .bucket(bucket)
        .key(physical.as_str())
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .metadata(UPLOAD_OPERATION_METADATA_KEY, operation_id.as_hex())
        .send().await.map_err(|error| map_sdk_error(key, error))?;
    created.upload_id().map(str::to_owned)
        .ok_or_else(|| fork_multipart_error(key, "CreateMultipartUpload returned no upload ID"))
}

fn map_list_error(err_key: &ObjectKey, error: ListError) -> Error {
    match error {
        ListError::Denied => Error::PermissionDenied { key: err_key.to_string(), message: error.to_string() },
        ListError::Request(error) => map_sdk_error(err_key, *error),
        error => Error::Remote { key: err_key.to_string(), message: error.to_string() },
    }
}

fn collect_list_entries(
    objects: Vec<logkeeper_net::ListedObject>,
    base_prefix: Option<&ObjectKey>,
    physical_prefix: Option<&str>,
    err_key: &ObjectKey,
) -> Result<Vec<BlobMeta>> {
    let mut entries = Vec::new();
    for obj in objects {
        let Some(logical) = ObjectKey::from_provider_listing(
            Some(&obj.key), base_prefix, physical_prefix, err_key,
        )? else { continue };
        let tag = require_strong_etag(&logical, obj.e_tag.as_deref())?;
        let size = s3_size(obj.size, &logical)?;
        entries.push(BlobMeta { key: logical, size, tag, sha256: None, version: None });
    }
    Ok(entries)
}

async fn upload_bytes_parts(
    client: &Client, bucket: &str, physical: &ObjectKey, key: &ObjectKey, upload_id: &str, bytes: Bytes,
) -> Result<(Vec<UploadedPart>, [u8; 32], u64)> {
    let mut parts = Vec::new();
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let total_size = bytes.len() as u64;
    if bytes.is_empty() {
        parts.push(upload_one_part(client, bucket, physical, key, upload_id, 1, Bytes::new()).await?);
    } else {
        for (idx, chunk) in bytes.chunks(MULTIPART_PART_BYTES).enumerate() {
            let part_no = i32::try_from(idx + 1).map_err(|_| Error::Task("too many multipart parts".into()))?;
            parts.push(upload_one_part(client, bucket, physical, key, upload_id, part_no, bytes.slice_ref(chunk)).await?);
        }
    }
    Ok((parts, digest, total_size))
}

async fn upload_file_parts(
    client: &Client, bucket: &str, physical: &ObjectKey, key: &ObjectKey, upload_id: &str, path: std::path::PathBuf,
) -> Result<(Vec<UploadedPart>, [u8; 32], u64)> {
    let mut file = File::open(&path).await.map_err(|error| Error::io(&path, error))?;
    let mut parts = Vec::new();
    let mut hasher = Sha256::new();
    let mut total_size = 0u64;
    let mut buf = Vec::with_capacity(MULTIPART_PART_BYTES);
    let mut part_no = 1i32;
    loop {
        buf.clear();
        (&mut file).take(MULTIPART_PART_BYTES as u64).read_to_end(&mut buf).await.map_err(|error| Error::io(&path, error))?;
        if buf.is_empty() {
            if parts.is_empty() {
                parts.push(upload_one_part(client, bucket, physical, key, upload_id, 1, Bytes::new()).await?);
            }
            break;
        }
        hasher.update(&buf);
        total_size += buf.len() as u64;
        parts.push(upload_one_part(client, bucket, physical, key, upload_id, part_no, Bytes::copy_from_slice(&buf)).await?);
        part_no = part_no.checked_add(1).ok_or_else(|| Error::Task("too many multipart parts".into()))?;
    }
    Ok((parts, hasher.finalize().into(), total_size))
}

async fn upload_parts(
    client: &Client, bucket: &str, physical: &ObjectKey, key: &ObjectKey, upload_id: &str, payload: StagePayload,
) -> Result<(Vec<UploadedPart>, [u8; 32], u64)> {
    match payload {
        StagePayload::Bytes(bytes) => upload_bytes_parts(client, bucket, physical, key, upload_id, bytes).await,
        StagePayload::File(path) => upload_file_parts(client, bucket, physical, key, upload_id, path).await,
    }
}

/// Completes the upload create-only in a single send (`single_send()`). Disabling SDK retries
/// ensures a lost reply or HTTP 200 XML error stays `Error::Remote` (unknown) rather than turning
/// an internal resend into `412` (`Occupied`) or `NoSuchUpload`. Callers settle `Occupied` and
/// `Error::Remote` by comparing stored content.
async fn complete_multipart(
    client: &Client, bucket: &str, physical: &ObjectKey, key: &ObjectKey, upload_id: &str, parts: Vec<UploadedPart>,
) -> Result<MultipartCompletion> {
    let completed_parts: Vec<CompletedPart> = parts
        .into_iter()
        .map(|part| {
            CompletedPart::builder()
                .part_number(part.number)
                .e_tag(part.etag)
                .checksum_sha256(part.sha256)
                .build()
        })
        .collect();
    let multipart = CompletedMultipartUpload::builder()
        .set_parts(Some(completed_parts))
        .build();
    match acts::complete_multipart_upload(client)
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .multipart_upload(multipart)
        .customize()
        .config_override(single_send().timeout_config(TimeoutConfig::builder().read_timeout(COMPLETE_LIMIT).build()))
        .interceptor(WriteReceipt::Complete)
        .send()
        .await
    {
        Ok(out) => Ok(MultipartCompletion::Outcome(CreateOutcome::Created(
            require_strong_etag(key, out.e_tag())?,
        ))),
        Err(error) if write_condition_status(&error) == Some(412) => {
            Ok(MultipartCompletion::Outcome(CreateOutcome::Occupied))
        }
        Err(error) if missing_response(&error, &["NoSuchUpload"]) => {
            Ok(MultipartCompletion::Ended(describe_sdk_error(&error)))
        }
        Err(error) => Err(map_multipart_error(key, error)),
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
) -> Result<UploadedPart> {
    let sha256 = sha256_b64(&bytes);
    let out = acts::upload_part(client)
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .part_number(part_number)
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .checksum_sha256(sha256.clone())
        .body(ByteStream::from(bytes))
        .send()
        .await
        .map_err(|error| map_multipart_error(key, error))?;
    let etag = strong_entity_tag(out.e_tag()).ok_or_else(|| Error::Remote {
        key: key.to_string(),
        message: "UploadPart returned no strong ETag".into(),
    })?;
    Ok(UploadedPart { number: part_number, etag, sha256 })
}

/// Returns `Ok(true)` when this call actively revoked the upload (`204` + `ListParts NoSuchUpload`),
/// or `Ok(false)` when S3 reported `NoSuchUpload` (already ended).
async fn abort_multipart(
    client: &Client,
    bucket: &str,
    physical: &ObjectKey,
    key: &ObjectKey,
    upload_id: &str,
) -> Result<bool> {
    match acts::abort_multipart_upload(client)
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .customize()
        .config_override(single_send())
        .send()
        .await
    {
        Ok(_) => confirm_abort_absent(client, bucket, physical, key, upload_id).await,
        Err(error) if missing_response(&error, &["NoSuchUpload"]) => Ok(false),
        Err(error) => Err(map_multipart_error(key, error)),
    }
}

async fn confirm_abort_absent(
    client: &Client,
    bucket: &str,
    physical: &ObjectKey,
    key: &ObjectKey,
    upload_id: &str,
) -> Result<bool> {
    // Verify via ListParts that no concurrent UploadPart kept the upload alive on S3.
    match acts::list_parts(client)
        .bucket(bucket)
        .key(physical.as_str())
        .upload_id(upload_id)
        .max_parts(1)
        .customize()
        .config_override(single_send())
        .send()
        .await
    {
        Err(error) if missing_response(&error, &["NoSuchUpload"]) => Ok(true),
        Ok(_) => Err(Error::Remote {
            key: key.to_string(),
            message: "S3 multipart upload remained active after AbortMultipartUpload".into(),
        }),
        Err(error) => Err(map_multipart_error(key, error)),
    }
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
        self.read_observed(key, range, &ReadContext::foreground()).await
    }

    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
    ) -> Result<VersionPage> {
        let physical_prefix = ObjectKey::provider_directory_prefix(self.prefix.as_ref(), prefix)?;
        let max_keys = blob_store_step::clamp_s3_list_limit(limit) as i32;
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let s3_ns = self.s3_namespace.clone();
        let base_prefix = self.prefix.clone();
        let err_key = prefix.cloned().map_or_else(|| ObjectKey::new("versions"), Ok)?;
        let markers = continuation.map(|cursor| VersionMarkers::decode(cursor, physical_prefix.as_deref(), &err_key)).transpose()?;
        let ctx = ReadContext::background();
        self.io
            .run_async(&ctx, async move {
                let page = list_version_page(
                    &client, &bucket, physical_prefix.as_deref(), max_keys, markers.as_ref(), &err_key,
                ).await?;
                let entries = collect_version_entries(
                    &page, &s3_ns, base_prefix.as_ref(), physical_prefix.as_deref(), &err_key,
                )?;
                let next = VersionMarkers::after(&page, markers.as_ref(), &err_key)?.as_ref().map(VersionMarkers::encode);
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
        let physical = self.physical_key(key)?;
        if version.namespace != self.s3_namespace
            || version.key != physical.as_str()
            || !crate::valid_object_version(version.version.as_bytes())
        {
            return Err(Error::Remote {
                key: key.to_string(),
                message: "version does not match this S3 object".into(),
            });
        }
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
                acts::put_object_retention(&client)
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
                erase_all_versions(&client, &bucket, physical.as_str(), &key_owned).await
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

fn collect_version_entries(
    page: &ListObjectVersionsOutput,
    s3_ns: &ObjectNamespace,
    base_prefix: Option<&ObjectKey>,
    physical_prefix: Option<&str>,
    err_key: &ObjectKey,
) -> Result<Vec<VersionEntry>> {
    let mut entries = Vec::new();
    for version in NativeVersion::listed(page) {
        let raw_key = version.key;
        let Some(logical) = ObjectKey::from_provider_listing(raw_key, base_prefix, physical_prefix, err_key)? else { continue };
        let ver_id = version.valid_id().ok_or_else(|| Error::Remote {
            key: logical.to_string(), message: "S3 version inventory lacks a valid version identifier".into(),
        })?;
        let raw_key = raw_key.ok_or_else(|| Error::Remote {
            key: logical.to_string(), message: "S3 version inventory lacks an object name".into(),
        })?;
        let size = s3_size(version.size, &logical)?;
        entries.push(VersionEntry {
            key: logical,
            version: PhysicalObjectVersion {
                namespace: s3_ns.clone(),
                key: raw_key.to_owned(),
                version: ver_id.to_owned(),
            },
            size,
            is_latest: version.is_latest,
            is_delete_marker: version.is_delete_marker,
        });
    }
    Ok(entries)
}

fn collect_erase_targets<'a>(
    page: &'a ListObjectVersionsOutput,
    physical: &str,
    key: &ObjectKey,
) -> Result<Vec<&'a str>> {
    let mut targets = Vec::new();
    for entry in NativeVersion::listed(page) {
        let name = entry.key.filter(|name| !name.is_empty()).ok_or_else(|| Error::Remote {
            key: key.to_string(), message: "S3 version inventory lacks a key".into(),
        })?;
        if name != physical {
            continue;
        }
        // The null version is a delete selector, but cannot prove durable identity.
        let vid = entry.version.filter(|id| !id.is_empty()).ok_or_else(|| Error::Remote {
            key: key.to_string(), message: "S3 erasure lacks a version identifier".into(),
        })?;
        targets.push(vid);
    }
    Ok(targets)
}

async fn probe_retention_hold(client: &Client, bucket: &str, physical: &str, vid: &str) -> Option<Timestamp> {
    if vid == "null" {
        return None;
    }
    let ret = acts::get_object_retention(client).bucket(bucket).key(physical).version_id(vid).send().await.ok()?;
    ret.retention().and_then(|r| r.retain_until_date()).and_then(aws_date_to_timestamp)
}

async fn erase_page_versions(
    client: &Client,
    bucket: &str,
    physical: &str,
    page: &ListObjectVersionsOutput,
    key: &ObjectKey,
    latest_hold: &mut Option<Timestamp>,
) -> Result<()> {
    for vid in collect_erase_targets(page, physical, key)? {
        if let Some(until) = erase_version_entry(client, bucket, physical, vid, key).await? {
            *latest_hold = Some(latest_hold.map_or(until, |cur| cur.max(until)));
        }
    }
    Ok(())
}

async fn erase_all_versions(
    client: &Client,
    bucket: &str,
    physical: &str,
    key: &ObjectKey,
) -> Result<EraseOutcome> {
    let mut markers = None;
    let mut history = VersionHistory::begin();
    let mut latest_hold: Option<Timestamp> = None;
    loop {
        let page = list_version_page(client, bucket, Some(physical), 1000, markers.as_ref(), key).await?;
        let next = VersionMarkers::after(&page, markers.as_ref(), key)?;
        if let Some(cursor) = &next {
            history.observe(cursor, key)?;
        }
        erase_page_versions(client, bucket, physical, &page, key, &mut latest_hold).await?;
        markers = next;
        if markers.is_none() {
            break;
        }
    }
    match latest_hold {
        Some(until) => Ok(EraseOutcome::Held { until }),
        None => Ok(EraseOutcome::Settled),
    }
}

async fn erase_version_entry(
    client: &Client, bucket: &str, physical: &str, vid: &str, key: &ObjectKey,
) -> Result<Option<Timestamp>> {
    let Err(error) = acts::delete_object_version(client, vid).bucket(bucket).key(physical).send().await else {
        return Ok(None);
    };
    let status = sdk_status(&error);
    let hold = if status == Some(403) {
        probe_retention_hold(client, bucket, physical, vid).await
    } else {
        None
    };
    match blob_store_step::erase_delete_error_action(status, condition_status(&error) == Some(404), vid == "null", hold.is_some()) {
        EraseDeleteAction::RecordHold => Ok(hold),
        EraseDeleteAction::IgnoreMissing => Ok(None),
        EraseDeleteAction::Fail => Err(map_sdk_error(key, error)),
    }
}

/// Whether the bucket may hold earlier versions. S3 reports no status only for a bucket whose versioning was never
/// enabled. A suspended bucket keeps the versions it already has.
fn may_hold_versions(reported: &GetBucketVersioningOutput) -> bool {
    reported.status().is_some() || reported.mfa_delete().is_some()
}

fn s3_child_request_matches(page: &ListObjectsV2Output, bucket: &str, directory: &str, continuation: Option<&str>) -> bool {
    blob_store_step::child_request_scope_matches(
        page.name().is_none_or(|name| name == bucket),
        page.prefix().is_none_or(|prefix| prefix == directory),
        page.delimiter().is_none_or(|delimiter| delimiter == "/"),
        page.continuation_token().is_none_or(|token| Some(token) == continuation),
        page.start_after().is_none_or(str::is_empty),
        page.next_continuation_token().is_none_or(|next| Some(next) != continuation),
    )
}

fn s3_child_pagination(page: &ListObjectsV2Output, bound: bool) -> (ChildTail, bool) {
    let cursor = page.next_continuation_token().filter(|cursor| !cursor.is_empty());
    match (blob_store_step::child_pagination_step(bound, page.is_truncated(), cursor.is_some()), cursor) {
        (ChildPaginationStep::End, _) => (ChildTail::End, true),
        (ChildPaginationStep::MoreConsistent, Some(c)) => (ChildTail::More(ChildCursor::Provider(ListContinuation::new(c))), true),
        (ChildPaginationStep::MoreInconsistent, Some(c)) => (ChildTail::More(ChildCursor::Provider(ListContinuation::new(c))), false),
        _ => (ChildTail::Unknown, false),
    }
}

fn s3_child_return_count_matches(page: &ListObjectsV2Output) -> bool {
    let returned = page.contents().len() + page.common_prefixes().len();
    let declared = page.key_count().and_then(|count| usize::try_from(count).ok());
    declared == Some(returned)
        && page.max_keys().is_none_or(|max| usize::try_from(max).is_ok_and(|n| n > 0 && returned <= n))
}

fn aws_date_to_timestamp(dt: &AwsDateTime) -> Option<Timestamp> {
    let sys = SystemTime::try_from(*dt).ok()?;
    let dur = sys.duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp(i64::try_from(dur.as_micros()).ok()?))
}

#[cfg(test)]
mod minio_contract;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    struct ForkTestCredentials;

    #[async_trait]
    impl S3CredentialPort for ForkTestCredentials {
        async fn credential(&self) -> rtdb_value::error::Result<crate::credential_port::S3Credential> {
            Ok(crate::credential_port::S3Credential {
                access_key_id: "fixture".into(),
                secret_access_key: "test-secret".into(),
                session_token: None,
                expires_at: None,
            })
        }
    }

    /// The requests and answers of one admitted [`open_probed`].
    const PROBES: [(&str, &str, &str); 3] = [
        ("GET /test-bucket?versioning", "", "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
        ("GET /test-bucket?object-lock", "", "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"),
        ("GET /test-bucket?lifecycle", "", concat!(
            "<LifecycleConfiguration><Rule><ID>abort</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>",
            "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>",
            "</AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        )),
    ];

    /// An in-memory HTTPS origin for `https://s3.example`, and a client granted only that origin.
    pub(crate) async fn fixture_origin() -> (Box<dyn rtdb_net::BoundListener>, rtdb_net::Acceptance, AwsHttpClient, String) {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
        use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
        use rtdb_outbound::{HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

        let host = "s3.example";
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec![host.into()]).unwrap().signed_by(&key, &issuer).unwrap();
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
            .with_single_cert(vec![leaf.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()))).unwrap();
        let acceptance = Acceptance::Tls(Arc::new(tls));
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("s3.example:443")).await.unwrap();
        let origin = format!("https://{host}");
        let anchors = TrustAnchors::new(vec![ca.der().as_ref().to_vec()]).unwrap();
        let endpoint = InfrastructureEndpoint::new(&origin, Some(anchors)).unwrap();
        let grant = Infrastructure::new(network, vec![endpoint], None).unwrap();
        let http = AwsHttpClient::new(
            HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(1 << 20).unwrap(),
        );
        (listener, acceptance, http, origin)
    }

    #[derive(Clone, Copy, Debug)]
    enum Conditional { Create, Replace, Delete }

    /// A conditional write whose reply is lost is an unknown outcome, never a conflict. The origin answers `500` or `503`
    /// (the write may have landed) and would answer a resend `412`. Control: a first answer of `412` is proof, and `429`
    /// refuses the write before it applies.
    #[tokio::test]
    async fn a_conditional_write_is_sent_once_and_a_server_error_leaves_it_unknown() {
        for write in [Conditional::Create, Conditional::Replace, Conditional::Delete] {
            for first in [("500 Internal Server Error", "InternalError"), ("503 Slow Down", "SlowDown"), ("409 Conflict", "InvalidBucketState")] {
                assert!(matches!(first_answer(write, first).await, Err(Error::Remote { .. })), "{write:?} {first:?}");
            }
            assert!(!first_answer(write, ("412 Precondition Failed", "PreconditionFailed")).await.unwrap(), "{write:?}");
            assert!(matches!(first_answer(write, ("429 Too Many Requests", "TooManyRequests")).await, Err(Error::IoLaneFull)));
        }
    }

    /// Sends `write` to an origin whose first answer is `first`, and says whether it was applied.
    async fn first_answer(write: Conditional, first: (&'static str, &'static str)) -> Result<bool> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let condition = match write {
            Conditional::Create => "\r\nif-none-match: *\r\n",
            Conditional::Replace | Conditional::Delete => "\r\nif-match: \"held\"\r\n",
        };
        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let error = |code: &str| format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
            let replies = PROBES.into_iter().map(|(_, _, body)| ("200 OK", body.to_owned())).chain([
                (first.0, error(first.1)),
                ("412 Precondition Failed", error("PreconditionFailed")),
            ]);
            for (status, body) in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    // The client may close the connection once it has its answer: that is not a second send.
                    let Ok(byte) = connection.read_u8().await else { return std::future::pending().await };
                    head.push(byte);
                }
                let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                assert_eq!(head.contains(condition), status != "200 OK", "{head}");
                let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                connection.read_exact(&mut vec![0; size]).await.unwrap();
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}", body.len()
                );
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let sent = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("register").unwrap();
            let next = Bytes::from_static(b"next");
            let held = Tag("\"held\"".into());
            match write {
                Conditional::Create => store.create(&key, next).await.map(|outcome| matches!(outcome, CreateOutcome::Created(_))),
                Conditional::Replace => store.replace(&key, &held, next).await.map(|outcome| outcome != ReplaceOutcome::Conflict),
                Conditional::Delete => store.delete_tagged(&key, &held).await.map(DeleteOutcome::is_deleted),
            }
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                _ = serve => panic!("the client sent the write twice"),
                applied = sent => applied,
            }
        }).await.unwrap()
    }

    #[tokio::test]
    async fn fork_allocation_sends_no_s3_upload_part_and_erasure_targets_only_listed_versions() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let part_sha256 = "Om6weQ85rIfJTzhWst0sXREOaBFgImGpqSPTuyOtyLc=";
        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let parts = AtomicUsize::new(0);
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let replies = PROBES.into_iter().chain([
                ("POST /test-bucket/fork?uploads", "", "<InitiateMultipartUploadResult><UploadId>fixture-upload</UploadId></InitiateMultipartUploadResult>"),
                ("PUT /test-bucket/fork?", "ETag: \"fixture-part\"\r\n", ""),
                ("POST /test-bucket/fork?uploadId=fixture-upload", "", "<CompleteMultipartUploadResult><ETag>\"fixture-unit\"</ETag></CompleteMultipartUploadResult>"),
                ("GET /test-bucket?list-type=2", "", concat!(
                    "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
                    "<Contents><Key>fork/a%20b</Key><Size>4</Size><ETag>&quot;data&quot;</ETag></Contents></ListBucketResult>",
                )),
                ("GET /test-bucket?list-type=2", "", concat!(
                    "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
                    "<Contents><Key>fork/a%20b</Key></Contents></ListBucketResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId><Size>4</Size></Version>",
                    "<DeleteMarker><Key>fork</Key><VersionId>marker</VersionId></DeleteMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated><MaxKeys>1</MaxKeys>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version>",
                    "<DeleteMarker><Key>fork</Key><VersionId>marker</VersionId></DeleteMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version>",
                    "<DeleteMarker><Key>fork</Key><VersionId>marker</VersionId></DeleteMarker></ListVersionsResult>",
                )),
                ("DELETE /test-bucket/fork?versionId=data", "", ""),
                ("DELETE /test-bucket/fork?versionId=marker", "", ""),
                ("GET /test-bucket?versions", "", "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>"),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated><Prefix>other</Prefix>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>other</Key><VersionId>data</VersionId></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version>",
                    "<DeleteMarker><Key>other</Key><VersionId>marker</VersionId></DeleteMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>forked</Key><VersionId>other</VersionId></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>data</VersionId></Version>",
                    "<DeleteMarker><VersionId>unknown</VersionId></DeleteMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>false</IsTruncated>",
                    "<Version><Key>fork</Key><VersionId>null</VersionId></Version></ListVersionsResult>",
                )),
                ("DELETE /test-bucket/fork?versionId=null", "", ""),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>fork</NextKeyMarker>",
                    "<NextVersionIdMarker>a</NextVersionIdMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>fork</NextKeyMarker>",
                    "<NextVersionIdMarker>b</NextVersionIdMarker></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", concat!(
                    "<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>fork</NextKeyMarker>",
                    "<NextVersionIdMarker>a</NextVersionIdMarker>",
                    "<Version><Key>fork</Key><VersionId>a</VersionId></Version></ListVersionsResult>",
                )),
                ("GET /test-bucket?versions", "", "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>"),
            ]);
            for (method_and_path, headers, body) in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
                let head = String::from_utf8(head).unwrap();
                let request = head.lines().next().unwrap().replace("/?", "?").replace("?x-id=DeleteObject&", "?");
                assert!(request.starts_with(method_and_path), "{request}");
                let size = head.lines().find_map(|line| {
                    line.to_ascii_lowercase().strip_prefix("content-length:")?.trim().parse::<usize>().ok()
                }).unwrap_or(0);
                let mut input = vec![0; size];
                connection.read_exact(&mut input).await.unwrap();
                if request.starts_with("PUT ") {
                    assert!(request.contains("partNumber=1") && request.contains("uploadId=fixture-upload"));
                    assert_eq!(input, b"data");
                    assert!(head.contains(&format!("\r\nx-amz-checksum-sha256: {part_sha256}\r\n")));
                    parts.fetch_add(1, Ordering::SeqCst);
                }
                if method_and_path.contains("?uploads") { assert!(input.is_empty()); }
                if method_and_path.contains("?uploadId=") {
                    assert!(head.to_ascii_lowercase().contains("\r\nif-none-match: *\r\n"));
                    let xml = String::from_utf8(input).unwrap();
                    assert!(xml.contains("fixture-part"));
                    assert!(xml.contains("<PartNumber>1</PartNumber>"));
                    assert!(xml.contains(&format!("<ChecksumSHA256>{part_sha256}</ChecksumSHA256>")));
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\n{headers}Content-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let exercise = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("fork").unwrap();
            let id = ForkUploadId("00000000-0000-0000-0000-000000000001".parse().unwrap());
            let token = store.allocate_fork(&key, id, 4).await.unwrap();
            assert_eq!(parts.load(Ordering::SeqCst), 0);
            assert_eq!(token.body(FORK_UPLOAD), Some(b"fixture-upload".as_slice()));
            assert_eq!(token.body(STAGED_UPLOAD), None);
            let expected = ExpectedObject { sha256: sha256(b"data"), length: Some(4) };
            let result = store.transfer_fork(&token, StagePayload::Bytes(Bytes::from_static(b"data")), expected).await.unwrap().open(&token, expected).unwrap();
            assert!(matches!(result, CreateOutcome::Created(_)));
            assert_eq!(parts.load(Ordering::SeqCst), 1);
            assert!(matches!(store.list_page(Some(&key), None, 1, &ReadContext::foreground()).await, Err(Error::Remote { .. })));
            let children = ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
            assert!(matches!(store.list_children(&key, children, &ReadContext::foreground()).await, Err(Error::Remote { .. })));
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert!(matches!(store.list_versions(None, None, 1).await, Err(Error::Remote { .. })));
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
            assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
            assert!(matches!(store.erase(&key).await, Err(Error::Remote { .. })));
            assert_eq!(store.erase(&key).await.unwrap(), EraseOutcome::Settled);
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    #[test]
    fn a_zero_capacity_version_page_cannot_settle_erasure() {
        let page = ListObjectVersionsOutput::builder().prefix("fork").is_truncated(false);
        let accepts = |page| version_request_matches(&page, "bucket", Some("fork"), None, 1);
        assert!(!accepts(page.clone().max_keys(0).build()));
        assert!(accepts(page.max_keys(1).build()));
    }

    #[test]
    fn version_listing_counts_versions_and_delete_markers_against_both_limits() {
        use aws_sdk_s3::types::{DeleteMarkerEntry, ObjectVersion};

        let page = ListObjectVersionsOutput::builder()
            .versions(ObjectVersion::builder().key("dir/a").version_id("data").build())
            .delete_markers(DeleteMarkerEntry::builder().key("dir/a").version_id("marker").build());
        let accepts = |page, limit| version_request_matches(&page, "bucket", Some("dir/"), None, limit);
        assert!(accepts(page.clone().build(), 2));
        assert!(accepts(page.clone().max_keys(2).build(), 3));
        assert!(!accepts(page.clone().max_keys(3).build(), 1));
        assert!(!accepts(page.clone().max_keys(1).build(), 2));
        assert!(!accepts(page.max_keys(-1).build(), 2));
    }

    #[test]
    fn version_listing_requires_matching_scope_and_request_markers() {
        let start = ListObjectVersionsOutput::builder().prefix("").key_marker("").version_id_marker("").build();
        assert!(version_request_matches(&start, "bucket", None, None, 1));
        let markers = VersionMarkers { key: "dir/a".into(), position: "dir/a".into(), version: Some("two".into()) };
        let request = ListObjectVersionsOutput::builder().name("bucket").prefix("dir/")
            .key_marker("dir/a").version_id_marker("two");
        let matches = |page| version_request_matches(&page, "bucket", Some("dir/"), Some(&markers), 1);
        assert!(matches(request.clone().next_key_marker("dir/b").build()));
        assert!(matches(request.clone().build()));
        for page in [
            request.clone().next_key_marker("dir2/a").build(),
            request.clone().name("elsewhere").build(),
            request.clone().prefix("").build(),
            request.clone().key_marker("dir/b").build(),
            request.clone().version_id_marker("one").build(),
            request.clone().delimiter("/").build(),
            request.clone().encoding_type(aws_sdk_s3::types::EncodingType::Url).build(),
            request.common_prefixes(aws_sdk_s3::types::CommonPrefix::builder().prefix("dir/sub/").build()).build(),
        ] {
            assert!(!matches(page));
        }
    }

    #[test]
    fn a_suspended_bucket_may_hold_versions() {
        let reported = |status| GetBucketVersioningOutput::builder().set_status(status).build();
        assert!(!may_hold_versions(&reported(None)));
        for status in [BucketVersioningStatus::Enabled, BucketVersioningStatus::Suspended] {
            assert!(may_hold_versions(&reported(Some(status))));
        }
    }

    #[test]
    fn version_inventory_needs_an_explicit_end_without_a_next_marker() {
        let key = ObjectKey::new("directory").unwrap();
        let end = ListObjectVersionsOutput::builder().is_truncated(false);
        assert!(VersionMarkers::after(&end.clone().build(), None, &key).unwrap().is_none());
        for page in [
            ListObjectVersionsOutput::builder().build(),
            end.clone().next_key_marker("directory/key").build(),
            end.next_version_id_marker("version").build(),
        ] {
            assert!(matches!(VersionMarkers::after(&page, None, &key), Err(Error::Remote { .. })));
        }
    }

    #[test]
    fn version_inventory_refuses_incomplete_or_misplaced_continuations() {
        let key = ObjectKey::new("dir").unwrap();
        for token in [
            "dir/item", "dir/item\0id", "dir/item\0id\0", "dir/item\0id\0dir/item\0extra",
            "dir/item\0id\0dir/other", "other/item\0id\0other/item", "dir/item[cache]\0\0dir/item",
        ] {
            assert!(VersionMarkers::decode(&ListContinuation::new(token), Some("dir/"), &key).is_err());
        }
    }

    #[test]
    fn version_inventory_erasure_tracks_provider_and_physical_cycles() {
        let key = ObjectKey::new("dir").unwrap();
        let cursor = |position: &str, marker: &str, id: &str| VersionMarkers {
            key: marker.into(), position: position.into(), version: Some(id.into()),
        };
        for repeated in [
            cursor("dir/a", "dir/a[new]", "one"),
            cursor("dir/a[old]", "dir/a[old]", "one"),
        ] {
            let mut history = VersionHistory::begin();
            history.observe(&cursor("dir/a", "dir/a[old]", "one"), &key).unwrap();
            history.observe(&cursor("dir/a", "dir/a[other]", "two"), &key).unwrap();
            assert!(history.observe(&repeated, &key).is_err());
        }
    }

    #[test]
    fn version_inventory_orders_listed_keys_independently_of_provider_marker_suffixes() {
        use aws_sdk_s3::types::{DeleteMarkerEntry, ObjectVersion};

        let key = ObjectKey::new("dir").unwrap();
        let first = ListObjectVersionsOutput::builder().is_truncated(true)
            .delete_markers(DeleteMarkerEntry::builder().key("dir/item").version_id("m").build())
            .next_key_marker("dir/item[return]").next_version_id_marker("m").build();
        let first = VersionMarkers::after(&first, None, &key).unwrap().unwrap();
        let cursor = first.encode();
        let previous = VersionMarkers::decode(&cursor, Some("dir/"), &key).unwrap();
        assert_eq!(previous.key, "dir/item[return]");
        let page = |name: &str, id: &str, marker: &str| ListObjectVersionsOutput::builder()
            .is_truncated(true).next_key_marker(marker).next_version_id_marker(id)
            .versions(ObjectVersion::builder().key(name).version_id(id).build()).build();
        let advance = |page| VersionMarkers::after(&page, Some(&previous), &key);
        let next = advance(page("dir/item", "a", "dir/item[cache]")).unwrap().unwrap();
        assert_eq!(next.key, "dir/item[cache]");
        assert_eq!(next.version.as_deref(), Some("a"));
        assert!(advance(page("dir/item-neighbor", "b", "dir/item-neighbor")).is_ok());
        assert!(advance(page("dir/item", "m", "dir/item[z]")).is_err());
        assert!(advance(page("dir/i", "b", "dir/item[z]")).is_err());
        assert!(advance(page("dir/item", "a", "dir/other")).is_err());
        let replay = ListObjectVersionsOutput::builder().is_truncated(false)
            .versions(ObjectVersion::builder().key("dir/item").version_id("m").build()).build();
        assert!(advance(replay).is_err());
        let wrong_id = ListObjectVersionsOutput::builder().is_truncated(true)
            .versions(ObjectVersion::builder().key("dir/item").version_id("a").build())
            .next_key_marker("dir/item").next_version_id_marker("missing").build();
        assert!(advance(wrong_id).is_err());
    }

    #[test]
    fn version_inventory_rejects_a_regressing_key_but_accepts_another_version() {
        let key = ObjectKey::new("directory").unwrap();
        let previous = VersionMarkers { key: "directory/b".into(), position: "directory/b".into(), version: Some("two".into()) };
        let page = ListObjectVersionsOutput::builder().is_truncated(true).next_version_id_marker("one");
        let earlier = page.clone().next_key_marker("directory/a").build();
        assert!(VersionMarkers::after(&earlier, Some(&previous), &key).is_err());
        let same = page.next_key_marker("directory/b").build();
        let next = VersionMarkers::after(&same, Some(&previous), &key).unwrap().unwrap();
        assert_eq!(next.version.as_deref(), Some("one"));
    }

    #[test]
    fn truncated_version_inventory_requires_an_advancing_key_marker() {
        let key = ObjectKey::new("directory").unwrap();
        let truncated = ListObjectVersionsOutput::builder().is_truncated(true).build();
        assert!(VersionMarkers::after(&truncated, None, &key).is_err());
        let repeated = ListObjectVersionsOutput::builder().is_truncated(true)
            .next_key_marker("directory/key").next_version_id_marker("version").build();
        let first = VersionMarkers::after(&repeated, None, &key).unwrap();
        assert!(VersionMarkers::after(&repeated, first.as_ref(), &key).is_err());
    }

    #[test]
    fn response_statuses_cannot_turn_denials_into_absence_or_precondition_outcomes() {
        use aws_sdk_s3::{error::ErrorMetadata, operation::get_object::GetObjectError, primitives::SdkBody};

        let reply = |status: u16, code: &str| {
            let response = HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
            let metadata = ErrorMetadata::builder().code(code).build();
            SdkError::service_error(GetObjectError::generic(metadata), response)
        };
        let key = ObjectKey::new("one").unwrap();
        for absent in ["NoSuchUpload", "ObjectLockConfigurationNotFoundError"] {
            assert!(missing_response(&reply(400, absent), &[absent]));
            assert!(!missing_response(&reply(403, absent), &[absent]));
            assert!(!missing_response(&reply(404, "AccessDenied"), &[absent]));
        }
        for status in [304, 404, 409, 412] {
            let error = reply(status, "SignatureDoesNotMatch");
            assert_eq!(condition_status(&error), None);
            assert!(matches!(map_sdk_error(&key, error), Error::PermissionDenied { .. }));
        }
    }

    #[test]
    fn absence_belongs_to_the_requested_s3_resource() {
        use aws_sdk_s3::{error::ErrorMetadata, operation::get_object::GetObjectError, primitives::SdkBody};

        let reply = |status: u16, code: &str| {
            let response = HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
            let metadata = ErrorMetadata::builder().code(code).build();
            SdkError::service_error(GetObjectError::generic(metadata), response)
        };
        let key = ObjectKey::new("one").unwrap();
        let bucket = reply(404, "NoSuchBucket");
        assert_eq!(condition_status(&bucket), None);
        assert!(!missing_response(&bucket, &["NoSuchUpload"]));
        assert!(!missing_response(&bucket, &["ObjectLockConfigurationNotFoundError"]));
        assert!(matches!(map_sdk_error(&key, bucket), Error::Remote { .. }));
        assert!(!missing_response(&reply(404, "NoSuchKey"), &["NoSuchUpload"]));
        assert!(!missing_object(&reply(404, "NoSuchUpload")));
        assert!(!missing_object(&reply(500, "NoSuchKey")));
        for code in ["NoSuchKey", "NoSuchVersion"] {
            let absent = reply(404, code);
            assert_eq!(condition_status(&absent), Some(404));
            assert!(!missing_unnamed(&absent));
            assert!(matches!(map_sdk_error(&key, absent), Error::MissingObject(_)));
        }
        let unnamed = reply(404, "NotFound");
        assert!(missing_unnamed(&unnamed));
        assert_eq!(condition_status(&unnamed), None);
        assert!(!missing_unnamed(&reply(404, "NoSuchBucket")));
        assert!(matches!(map_sdk_error(&key, unnamed), Error::Remote { .. }));
    }

    #[test]
    fn response_statuses_preserve_permission_and_throttling() {
        use aws_sdk_s3::{operation::get_object::GetObjectError, primitives::SdkBody};

        let key = ObjectKey::new("key").unwrap();
        let reply = |status: u16| {
            let response = HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
            SdkError::<GetObjectError>::response_error("fixture error", response)
        };
        assert!(matches!(map_sdk_error(&key, reply(404)), Error::Remote { .. }), "it names neither the key nor the bucket");
        assert!(matches!(map_sdk_error(&key, reply(401)), Error::PermissionDenied { .. }));
        assert!(matches!(map_sdk_error(&key, reply(429)), Error::IoLaneFull));
        assert!(matches!(map_sdk_error(&key, reply(503)), Error::IoLaneFull));
        for refused in [429] {
            assert!(matches!(map_write_error(&key, reply(refused)), Error::IoLaneFull), "{refused}");
        }
        for unknown in [200, 404, 409, 416, 500, 503] {
            assert!(matches!(map_write_error(&key, reply(unknown)), Error::Remote { .. }), "{unknown}");
        }
        assert!(matches!(map_write_error(&key, reply(403)), Error::PermissionDenied { .. }));
    }

    #[test]
    fn credential_resolution_errors_are_permission_denials() {
        use aws_sdk_s3::operation::get_object::GetObjectError;
        let error = SdkError::<GetObjectError>::construction_failure(CredentialsError::not_loaded("fixture"));
        assert!(matches!(map_sdk_error(&ObjectKey::new("key").unwrap(), error),
            Error::PermissionDenied { .. }));
    }

    #[test]
    fn a_write_that_was_never_signed_or_has_no_bucket_is_refused_for_good() {
        use aws_sdk_s3::{error::ErrorMetadata, operation::put_object::PutObjectError, primitives::SdkBody};

        let key = ObjectKey::new("key").unwrap();
        let unloaded = || SdkError::<PutObjectError>::construction_failure(CredentialsError::not_loaded("fixture"));
        let no_bucket = || SdkError::service_error(
            PutObjectError::generic(ErrorMetadata::builder().code("NoSuchBucket").build()),
            HttpResponse::new(404u16.try_into().unwrap(), SdkBody::empty()),
        );
        for (unsigned, bucketless) in [
            (map_write_error(&key, unloaded()), map_write_error(&key, no_bucket())),
            (map_multipart_error(&key, unloaded()), map_multipart_error(&key, no_bucket())),
        ] {
            assert!(matches!(unsigned, Error::PermissionDenied { .. }) && !unsigned.is_unknown_write());
            assert!(matches!(bucketless, Error::ProbeRefused { .. }) && !bucketless.is_unknown_write());
        }
        // A transport that failed says nothing of what it had sent.
        let lost = SdkError::<PutObjectError>::construction_failure(rtdb_value::error::Anomaly::from_code(
            rtdb_blob::error::PERMISSION_DENIED, "fixture transport",
        ));
        assert!(map_write_error(&key, lost).is_unknown_write());
    }

    #[test]
    fn a_cached_or_ranged_reply_settles_no_conditional_write() {
        use aws_sdk_s3::{error::ErrorMetadata, operation::put_object::PutObjectError, primitives::SdkBody};

        let reply = |status: u16, headers: &[(&'static str, &'static str)]| {
            let mut response = HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
            for (name, value) in headers { response.headers_mut().append(*name, *value); }
            response
        };
        let tag = ("etag", "\"v1\"");
        assert!(WriteReceipt::Put.settles(&reply(200, &[tag])));
        for (status, headers) in [
            (200, &[][..]), (202, &[tag][..]), (200, &[tag, ("etag", "\"v2\"")][..]),
            (200, &[tag, ("age", "0")][..]), (200, &[tag, ("content-range", "bytes 0-1/2")][..]),
        ] {
            assert!(!WriteReceipt::Put.settles(&reply(status, headers)), "{status} {headers:?}");
        }
        assert!(WriteReceipt::Complete.settles(&reply(200, &[])) && WriteReceipt::Delete.settles(&reply(204, &[])));
        assert!(!WriteReceipt::Delete.settles(&reply(202, &[])) && !WriteReceipt::Delete.settles(&reply(204, &[("age", "1")])));

        let key = ObjectKey::new("key").unwrap();
        let failed = |status, code: &str, headers: &[(&'static str, &'static str)]| {
            let metadata = ErrorMetadata::builder().code(code).build();
            SdkError::service_error(PutObjectError::generic(metadata), reply(status, headers))
        };
        for (status, code) in [
            (412, "PreconditionFailed"), (404, "NoSuchKey"), (404, "NoSuchBucket"), (409, "ConditionalRequestConflict"),
            (429, "TooManyRequests"),
        ] {
            let cached = failed(status, code, &[("age", "1")]);
            assert_eq!(write_condition_status(&cached), None, "{status} {code}");
            assert!(map_write_error(&key, cached).is_unknown_write(), "{status} {code}");
        }
        assert_eq!(write_condition_status(&failed(412, "PreconditionFailed", &[])), Some(412));
        assert!(matches!(map_write_error(&key, failed(403, "AccessDenied", &[("age", "1")])), Error::PermissionDenied { .. }));
    }

    #[test]
    fn a_not_modified_answer_confirms_only_the_version_that_was_asked_for() {
        use aws_sdk_s3::{operation::get_object::GetObjectError, primitives::SdkBody};

        let reply = |status: u16, headers: &[(&'static str, &'static str)]| {
            let mut response = HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
            for (name, value) in headers { response.headers_mut().append(*name, *value); }
            SdkError::<GetObjectError>::response_error("fixture error", response)
        };
        let known = Tag("\"old\"".into());
        let old = ("etag", "\"old\"");
        assert!(confirms(&reply(304, &[]), &known) && confirms(&reply(304, &[old]), &known));
        for headers in [
            &[("etag", "\"new\"")][..], &[old, ("etag", "\"new\"")][..], &[("etag", "W/\"old\"")][..], &[old, ("age", "1")][..],
        ] {
            assert!(!confirms(&reply(304, headers), &known), "{headers:?}");
        }
        assert!(!confirms(&reply(412, &[old]), &known));
    }

    #[test]
    fn staged_upload_token_without_part_checksums_supports_abort_and_lookup_only() {
        let digest = sha256(b"data");
        let operation_id = UploadOperationId::mint();
        let old_payload = serde_json::json!({
            "operation_id": operation_id,
            "upload_id": "fixture-upload",
            "parts": [[1, "fixture-part"]],
            "digest": digest,
            "size": 4,
        });
        let metadata: S3UploadTokenPayload<IgnoredAny> = serde_json::from_value(old_payload.clone()).unwrap();
        assert_eq!(metadata.operation_id, operation_id);
        assert_eq!(metadata.upload_id, "fixture-upload");
        assert_eq!(metadata.digest, digest);
        assert_eq!(metadata.size, 4);
        assert!(serde_json::from_value::<S3UploadTokenPayload<Vec<UploadedPart>>>(old_payload).is_err());
    }

    #[test]
    fn version_inventory_carries_native_markers_and_delete_entries() {
        use aws_sdk_s3::types::{DeleteMarkerEntry, ObjectVersion};

        let page = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .next_key_marker("directory/key")
            .next_version_id_marker("marker-version")
            .versions(ObjectVersion::builder()
                .key("directory/key").version_id("data-version").size(17).build())
            .delete_markers(DeleteMarkerEntry::builder()
                .key("directory/key").version_id("marker-version").is_latest(true).build())
            .build();
        let cursor = VersionMarkers::after(&page, None, &ObjectKey::new("directory").unwrap()).unwrap().unwrap().encode();
        assert_eq!(cursor.as_str(), "directory/key\0marker-version\0directory/key");
        let markers = VersionMarkers::decode(&cursor, None, &ObjectKey::new("directory").unwrap()).unwrap();
        assert_eq!(markers.key, "directory/key");
        assert_eq!(markers.version.as_deref(), Some("marker-version"));

        let entries = NativeVersion::listed(&page).collect::<Vec<_>>();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].valid_id(), Some("data-version"));
        assert_eq!(entries[0].size, Some(17));
        assert!(!entries[0].is_delete_marker);
        assert_eq!(entries[1].key, Some("directory/key"));
        assert_eq!(entries[1].valid_id(), Some("marker-version"));
        assert_eq!(entries[1].size, Some(0));
        assert!(entries[1].is_latest && entries[1].is_delete_marker);
    }

    #[test]
    fn child_coverage_rejects_an_unrequested_start_and_repeated_cursor() {
        let page = ListObjectsV2Output::builder().key_count(0);
        let skipped = page.clone().is_truncated(false).start_after("members/alice").build();
        assert!(!s3_child_request_matches(&skipped, "bucket", "members/", None));
        let repeats = page.is_truncated(true).next_continuation_token("cursor").build();
        let bound = s3_child_request_matches(&repeats, "bucket", "members/", Some("cursor"));
        assert!(matches!(s3_child_pagination(&repeats, bound), (ChildTail::Unknown, false)));
    }

    #[test]
    fn child_coverage_requires_a_positive_maximum_covering_the_returned_names() {
        let end = ListObjectsV2Output::builder().is_truncated(false);
        assert!(!s3_child_return_count_matches(&end.clone().key_count(0).max_keys(0).build()));
        let page = end.key_count(2)
            .contents(aws_sdk_s3::types::Object::builder().key("members/live").build())
            .common_prefixes(aws_sdk_s3::types::CommonPrefix::builder().prefix("members/nested/").build());
        assert!(!s3_child_return_count_matches(&page.clone().max_keys(1).build()));
        assert!(s3_child_return_count_matches(&page.max_keys(2).build()));
    }

    #[test]
    fn terminal_child_listing_echoes_must_match_the_request() {
        let response = ListObjectsV2Output::builder().name("bucket").prefix("members/")
            .delimiter("/").continuation_token("cursor").key_count(0).is_truncated(false).build();
        assert!(s3_child_request_matches(&response, "bucket", "members/", Some("cursor")));
        assert!(!s3_child_request_matches(&response, "bucket", "other/", Some("cursor")));
        assert!(!s3_child_request_matches(&response, "other", "members/", Some("cursor")));
        assert!(!s3_child_request_matches(&response, "bucket", "members/", None));
    }

    #[test]
    fn a_conflicting_truncation_flag_preserves_the_cursor_with_uncertain_coverage() {
        let response = ListObjectsV2Output::builder().next_continuation_token("next");
        let (tail, consistent) = s3_child_pagination(&response.clone().is_truncated(false).build(), true);
        assert!(matches!(tail, ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "next"));
        assert!(!consistent);
        let (_, consistent) = s3_child_pagination(&response.is_truncated(true).build(), true);
        assert!(consistent);
    }

    #[test]
    fn child_coverage_requires_the_returned_objects_and_prefixes_to_match_the_count() {
        use aws_sdk_s3::types::{CommonPrefix, Object};

        let response = ListObjectsV2Output::builder().is_truncated(false)
            .contents(Object::builder().key("members/live").build())
            .common_prefixes(CommonPrefix::builder().prefix("members/nested/").build());
        assert!(s3_child_return_count_matches(&response.clone().key_count(2).build()));
        assert!(!s3_child_return_count_matches(&response.clone().key_count(3).build()));
        assert!(!s3_child_return_count_matches(&response.clone().key_count(-1).build()));
        assert!(!s3_child_return_count_matches(&response.build()));
    }

    /// `complete_multipart` sends once (`single_send`), so a `500`, `503`, `409`, or HTTP 200 XML
    /// `<Error>` stays `Error::Remote` (unknown) rather than retrying into a false `412`.
    #[tokio::test]
    async fn s3_complete_multipart_is_sent_once_and_preserves_unknown_outcomes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let error = |code: &str| format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
        for (status, body, expected_occupied, expected_lane_full) in [
            ("500 Internal Server Error", error("InternalError"), false, false),
            ("503 Slow Down", error("SlowDown"), false, false),
            ("409 Conflict", error("ConditionalRequestConflict"), false, false),
            ("200 OK", error("InternalError"), false, false),
            ("412 Precondition Failed", error("PreconditionFailed"), true, false),
            ("429 Too Many Requests", error("TooManyRequests"), false, true),
        ] {
            let (mut listener, acceptance, http, origin) = fixture_origin().await;
            let serve = async {
                let mut connection = listener.accept().await.unwrap()
                    .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
                let replies = PROBES.into_iter().map(|(_, _, b)| ("200 OK", b.to_owned())).chain([
                    (status, body.clone()),
                    ("412 Precondition Failed", error("PreconditionFailed")),
                ]);
                for (reply_status, reply_body) in replies {
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") {
                        let Ok(byte) = connection.read_u8().await else { return std::future::pending().await };
                        head.push(byte);
                    }
                    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                    let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                    connection.read_exact(&mut vec![0; size]).await.unwrap();
                    let response = format!(
                        "HTTP/1.1 {reply_status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{reply_body}",
                        reply_body.len()
                    );
                    connection.write_all(response.as_bytes()).await.unwrap();
                }
            };
            let exercise = async {
                let mut config = S3Config::new("test-bucket");
                config.region = Some("us-east-1".into());
                config.endpoint = Some(origin);
                let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
                let key = ObjectKey::new("staged/item").unwrap();
                let payload = S3UploadTokenPayload {
                    operation_id: UploadOperationId::mint(),
                    upload_id: "u1".into(),
                    parts: vec![UploadedPart { number: 1, etag: "\"p1\"".into(), sha256: sha256_b64(b"data") }],
                    digest: sha256(b"data"),
                    size: 4,
                };
                let token = UploadToken::mint(store.namespace().clone(), key, STAGED_UPLOAD, &serde_json::to_vec(&payload).unwrap());
                store.complete(&token).await
            };
            let outcome = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::select! {
                    _ = serve => panic!("complete_multipart resent after {status}"),
                    outcome = exercise => outcome,
                }
            }).await.unwrap();
            if expected_occupied {
                assert_eq!(outcome.unwrap(), CreateOutcome::Occupied, "{status}");
            } else if expected_lane_full {
                assert!(matches!(outcome, Err(Error::IoLaneFull)), "{status}: {outcome:?}");
            } else {
                assert!(matches!(outcome, Err(Error::Remote { .. })), "{status}: {outcome:?}");
            }
        }
    }

    /// S3 `NoSuchUpload` on completion settles strictly by operation identity and content:
    /// owning operation + matching digest -> `Created`, another operation's matching object ->
    /// `Closed`, rival bytes -> `ConflictingObject`, absent key -> `Remote` (unknown).
    #[tokio::test]
    async fn s3_complete_no_such_upload_settles_by_operation_and_content() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let error = |code: &str| format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
        let op = UploadOperationId::mint();
        let other_op = UploadOperationId::mint();
        let checksum = sha256_b64(b"data");
        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let head_reply = |etag: &str, op_id: UploadOperationId| {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"{etag}\"\r\nx-amz-meta-{UPLOAD_OPERATION_METADATA_KEY}: {}\r\n\r\n",
                    op_id.as_hex()
                )
            };
            let get_reply = |etag: &str, body: &str| {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"{etag}\"\r\n\r\n{body}",
                    body.len()
                )
            };
            let xml_reply = |status: &str, body: String| {
                format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            };
            let replies: Vec<String> = PROBES
                .into_iter()
                .map(|(_, _, b)| xml_reply("200 OK", b.to_owned()))
                .chain([
                    // 1. NoSuchUpload + owning op & tag-stable body digest -> Created("e1")
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    head_reply("e1", op),
                    get_reply("e1", "data"),
                    // 2. NoSuchUpload + different op with identical bytes -> Closed
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    head_reply("e2", other_op),
                    get_reply("e2", "data"),
                    // 3. NoSuchUpload + rival bytes -> ConflictingObject
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    head_reply("e3", other_op),
                    get_reply("e3", "diff"),
                    // 4. NoSuchUpload + absent key -> Remote (unknown)
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_owned(),
                    xml_reply("200 OK", String::new()), // The bucket is there.
                ])
                .collect();
            for response in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
                let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                connection.read_exact(&mut vec![0; size]).await.unwrap();
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let exercise = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("staged/item").unwrap();
            let payload = S3UploadTokenPayload {
                operation_id: op,
                upload_id: "u1".into(),
                parts: vec![UploadedPart { number: 1, etag: "\"p1\"".into(), sha256: checksum }],
                digest: sha256(b"data"),
                size: 4,
            };
            let token = UploadToken::mint(store.namespace().clone(), key, STAGED_UPLOAD, &serde_json::to_vec(&payload).unwrap());
            assert_eq!(store.complete(&token).await.unwrap(), CreateOutcome::Created(Tag("\"e1\"".into())));
            assert!(matches!(store.complete(&token).await, Err(Error::Closed(_))));
            assert!(matches!(store.complete(&token).await, Err(Error::ConflictingObject(_))));
            assert!(matches!(store.complete(&token).await, Err(Error::Remote { .. })));
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    /// A `HEAD` that finds nothing says so only if the bucket is there. A bucket that is gone does not read as empty.
    #[tokio::test]
    async fn a_head_without_an_object_asks_for_the_bucket() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let replies = PROBES.into_iter().map(|(request, _, body)| (request, "200 OK", body)).chain([
                ("HEAD /test-bucket/one", "404 Not Found", ""),
                ("GET /test-bucket?versioning", "200 OK", "<VersioningConfiguration/>"),
                ("HEAD /test-bucket/one", "404 Not Found", ""),
                ("GET /test-bucket?versioning", "404 Not Found", "<Error><Code>NoSuchBucket</Code></Error>"),
            ]);
            for (request, status, body) in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
                let head = String::from_utf8(head).unwrap();
                assert!(head.replace("/?", "?").starts_with(request), "{head}");
                let reply = format!("HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}", body.len());
                connection.write_all(reply.as_bytes()).await.unwrap();
            }
        };
        let exercise = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("one").unwrap();
            assert!(matches!(store.head(&key, &ReadContext::foreground()).await, Err(Error::MissingObject(_))));
            assert!(matches!(store.head(&key, &ReadContext::foreground()).await, Err(Error::Remote { .. })));
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    /// `abort_multipart` distinguishes active revocation (`204` + `ListParts NoSuchUpload`) from
    /// already-ended uploads (`NoSuchUpload`, carrying operation-bound `completed`), refuses
    /// still-active uploads (`ListParts 200`), and maps interrupted cancellation (`503`) to `Error::Remote`.
    #[tokio::test]
    async fn s3_abort_verifies_upload_absence_and_surfaces_interrupted_cancellation() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let error = |code: &str| format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
        let op = UploadOperationId::mint();
        let checksum = sha256_b64(b"data");
        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let xml_reply = |status: &str, body: String| {
                format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            };
            let replies: Vec<String> = PROBES
                .into_iter()
                .map(|(_, _, b)| xml_reply("200 OK", b.to_owned()))
                .chain([
                    xml_reply("204 No Content", String::new()),
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    // 1. Clean abort: DELETE 204 + ListParts 404 NoSuchUpload + HEAD 404 -> Unconfirmed
                    //    (S3 cannot rule out a racing CompleteMultipartUpload).
                    xml_reply("204 No Content", String::new()),
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_owned(),
                    xml_reply("200 OK", String::new()), // The bucket is there.
                    // 2. Already ended (aborted/absent): DELETE 404 NoSuchUpload + HEAD 404 -> Unconfirmed
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_owned(),
                    xml_reply("200 OK", String::new()), // The bucket is there.
                    // 3. Already ended (completed by this op): DELETE 404 NoSuchUpload + HEAD 200 + tag-stable GET 200 -> AlreadyEnded { completed: Some(meta) }
                    xml_reply("404 Not Found", error("NoSuchUpload")),
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"e9\"\r\nx-amz-meta-{UPLOAD_OPERATION_METADATA_KEY}: {}\r\n\r\n",
                        op.as_hex()
                    ),
                    "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"e9\"\r\n\r\ndata".to_owned(),
                    // 4. Still active after abort (in-flight part race): DELETE 204 + ListParts 200 -> Remote
                    xml_reply("204 No Content", String::new()),
                    xml_reply("200 OK", "<ListPartsResult><UploadId>u1</UploadId></ListPartsResult>".to_owned()),
                    // 5. Interrupted cancellation: DELETE 503 -> Remote (not IoLaneFull)
                    xml_reply("503 Slow Down", error("SlowDown")),
                ])
                .collect();
            for response in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
                let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                connection.read_exact(&mut vec![0; size]).await.unwrap();
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let exercise = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("staged/item").unwrap();
            let empty = ForkUploadToken::mint(ForkUploadId(UploadOperationId::mint().0), store.namespace().clone(),
                key.clone(), FORK_UPLOAD, b"empty");
            assert_eq!(store.cancel_fork(&empty).await.unwrap().open(&empty, ()).unwrap(), ForkCancellation::AllocationReleased);
            assert_eq!(store.cancel_fork(&empty).await.unwrap().open(&empty, ()).unwrap(), ForkCancellation::AllocationReleased);
            let payload = S3UploadTokenPayload {
                operation_id: op,
                upload_id: "u1".into(),
                parts: vec![UploadedPart { number: 1, etag: "\"p1\"".into(), sha256: checksum }],
                digest: sha256(b"data"),
                size: 4,
            };
            let token = UploadToken::mint(store.namespace().clone(), key, STAGED_UPLOAD, &serde_json::to_vec(&payload).unwrap());
            assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Unconfirmed);
            assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Unconfirmed);
            let ended = store.abort(&token).await.unwrap();
            assert_eq!(ended.completed().map(|meta| &meta.tag), Some(&Tag("\"e9\"".into())));
            assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
            assert!(matches!(store.abort(&token).await, Err(Error::Remote { .. })));
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    /// `head_with_operation` never trusts `x-amz-checksum-sha256` headers regardless of ETag shape
    /// (neither multipart `"mp-1"` nor non-hyphenated `"e1"`). `completed_fork` always requires a
    /// tag-stable full-body `get_tagged` SHA-256 verification, distinguishing an owned commit from
    /// rival bytes, tag changes, and other-operation identical bytes.
    #[tokio::test]
    async fn s3_completed_fork_ignores_head_checksum_regardless_of_etag_shape_and_verifies_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let my_op = UploadOperationId::mint();
        let fork_id = ForkUploadId(my_op.0);
        let other_op = UploadOperationId::mint();
        let forged_header = sha256_b64(b"data");
        let composite_like = sha256_b64(b"composite-digest-not-full-body");
        let (mut listener, acceptance, http, origin) = fixture_origin().await;
        let serve = async {
            let mut connection = listener.accept().await.unwrap()
                .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            let xml_reply = |status: &str, body: String| {
                format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
            };
            let head_with_header = |etag: &str, checksum: &str, op_hex: &str| {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"{etag}\"\r\nx-amz-checksum-sha256: {checksum}\r\nx-amz-meta-{UPLOAD_OPERATION_METADATA_KEY}: {op_hex}\r\n\r\n"
                )
            };
            let get_reply = |etag: &str, body: &str| {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"{etag}\"\r\n\r\n{body}",
                    body.len()
                )
            };
            let my_hex = my_op.as_hex();
            let replies: Vec<String> = PROBES
                .into_iter()
                .map(|(_, _, b)| xml_reply("200 OK", b.to_owned()))
                .chain([
                    // 1. Owned multipart object: composite header ignored, GET body SHA-256 verifies -> Some(meta)
                    head_with_header("mp-1", &composite_like, &my_hex),
                    get_reply("mp-1", "data"),
                    // 2. Non-hyphenated ETag with matching header but rival body: header NOT trusted -> None
                    head_with_header("e1", &forged_header, &my_hex),
                    get_reply("e1", "diff"),
                    // 3. Tag change between HEAD and GET -> None (version/tag-stable read required)
                    head_with_header("mp-2", &composite_like, &my_hex),
                    get_reply("mp-2-changed", "data"),
                    // 4. Other-operation identical bytes: HEAD fast-rejects on op mismatch -> None
                    head_with_header("mp-3", &composite_like, &other_op.as_hex()),
                ])
                .collect();
            for response in replies {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
                let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
                let size = head.lines().find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()).unwrap_or(0);
                connection.read_exact(&mut vec![0; size]).await.unwrap();
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        };
        let exercise = async {
            let mut config = S3Config::new("test-bucket");
            config.region = Some("us-east-1".into());
            config.endpoint = Some(origin);
            let (store, _) = open_probed(&config, http, Arc::new(ForkTestCredentials), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
            let key = ObjectKey::new("staged/mp-item").unwrap();
            let token = ForkUploadToken::mint(fork_id, store.namespace().clone(), key, FORK_UPLOAD, b"u-mp");
            let expected = ExpectedObject { sha256: sha256(b"data"), length: Some(4) };
            let owned = store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap().expect("owned multipart commit");
            assert_eq!(owned.tag, Tag("\"mp-1\"".into()));
            assert_eq!(owned.sha256, None);
            assert_eq!(store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap(), None);
            assert_eq!(store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap(), None);
            assert_eq!(store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap(), None);
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
    }

    #[test]
    fn non_conflict_409_on_s3_write_is_not_classified_as_definite_busy() {
        use aws_sdk_s3::{error::ErrorMetadata, operation::put_object::PutObjectError, primitives::SdkBody};

        let key = ObjectKey::new("key").unwrap();
        let reply = |code: &str| {
            let response = HttpResponse::new(409u16.try_into().unwrap(), SdkBody::empty());
            let metadata = ErrorMetadata::builder().code(code).build();
            SdkError::service_error(PutObjectError::generic(metadata), response)
        };
        assert!(matches!(map_write_error(&key, reply("ConditionalRequestConflict")), Error::IoLaneFull));
        assert!(matches!(map_write_error(&key, reply("OperationAborted")), Error::IoLaneFull));
        assert!(matches!(map_write_error(&key, reply("InvalidBucketState")), Error::Remote { .. }));
    }
}
