//! The deployment owns credentials and requires a bounded lifetime for abandoned uploads.
use std::{sync::Arc, time::{Duration, UNIX_EPOCH}};

use aws_credential_types::{
    Credentials as AwsCredentials,
    provider::{ProvideCredentials, SharedCredentialsProvider, error::CredentialsError, future as creds_future},
};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Region},
    error::{ProvideErrorMetadata, SdkError},
    types::{ExpirationStatus, ObjectLockEnabled},
};
use bijection_object_store::{Bucket, ObjectStore, Versioning, s3::{CompleteS3Read, S3Objects}};
use rtdb_blob::{StorageRoot, provider::{Driver, Provider}};
use rtdb_blob::{Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, Tag};
use rtdb_outbound::AwsHttpClient;
use url::Url;

use crate::{S3Config, acts, credential_port::S3CredentialPort};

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


fn sdk_status<E>(error: &SdkError<E>) -> Option<u16> {
    error.raw_response().map(|response| response.status().as_u16())
}

fn missing_response<E: ProvideErrorMetadata>(error: &SdkError<E>, absent_codes: &[&str]) -> bool {
    match (sdk_status(error), error.as_service_error().and_then(ProvideErrorMetadata::code)) {
        (Some(400 | 404), Some(code)) => absent_codes.contains(&code),
        _ => false,
    }
}
fn describe_sdk_error<E: ProvideErrorMetadata + std::fmt::Debug>(error: &SdkError<E>) -> String {
    let status = sdk_status(error);
    let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
    let msg = error.as_service_error().and_then(ProvideErrorMetadata::message);
    format!("status={status:?} code={code:?} message={msg:?}")
}

struct S3(Arc<S3Objects>);

#[async_trait::async_trait]
impl Driver for S3 {
    fn check_precondition(&self, tag: &Tag) -> Result<()> { conditional_etag(tag) }

    async fn objects(&self) -> Result<Arc<dyn ObjectStore>> { Ok(self.0.clone()) }
}

pub(super) async fn probe(
    config: &S3Config, http: AwsHttpClient, credentials: Arc<dyn S3CredentialPort>, io: Arc<IoRegion>,
) -> Result<Arc<Provider>> {
    if config.bucket.is_empty() { return Err(Error::probe_refused("s3", "Empty bucket")); }
    let region = config.region.as_deref().filter(|r| !r.is_empty())
        .ok_or_else(|| Error::probe_refused("s3", "Explicit region required"))?;
    let endpoint = config.endpoint.as_deref().map(|raw| {
        Url::parse(raw).ok().filter(|url| url.scheme() == "https" && url.host_str().is_some()
            && url.username().is_empty() && url.password().is_none() && url.query().is_none() && url.fragment().is_none())
            .ok_or_else(|| Error::probe_refused("s3", "Invalid HTTPS endpoint"))
    }).transpose()?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let namespace = NamespaceId::from_probe(format!("s3:{}:{region}:{}", endpoint.as_ref().map_or("aws", Url::as_str), config.bucket));
    let client = build_sdk_client(config, http, region, endpoint.as_ref(), credentials);
    let objects = Arc::new(S3Objects::new(client.clone(), config.bucket.clone(), Arc::clone(io.monotonic())));
    let probe = objects.clone();
    let (holds, expiry) = io.run_async(&ReadContext::foreground(), async move {
        if !matches!(probe.versioning().await, Ok(Versioning::Unversioned)) {
            return Err(Error::probe_refused("s3", "Need evidence of a never-versioned bucket"));
        }
        let (locked, observed) = probe_object_lock(&client, probe.name()).await?;
        if locked { return Err(Error::probe_refused("s3", "Bucket requires physical retention operations")); }
        Ok((observed, probe_lifecycle(&client, probe.name()).await?))
    }).await?;
    Provider::remote(Arc::new(S3(objects)), prefix, io, namespace, "s3", holds, expiry)
}

fn conditional_etag(tag: &Tag) -> Result<()> {
    let value = tag.0.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
    if value.is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_graphic() && b != b',' && b != b'"')) {
        return Ok(());
    }
    Err(Error::Unsent("S3 preconditions require one strong ETag".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_preconditions_are_unsent() {
        for raw in ["", "*", "W/\"weak\"", "w/\"weak\"", " leading", "\"a\",\"b\""] {
            assert!(matches!(conditional_etag(&Tag(raw.into())), Err(Error::Unsent(_))));
        }
        assert!(conditional_etag(&Tag("\"held\"".into())).is_ok());
    }
}
