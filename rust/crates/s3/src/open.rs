//! The deployment owns credentials and requires a bounded lifetime for abandoned uploads.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_w47_step;
use open_w47_step as step;

use std::{sync::Arc, time::{Duration, UNIX_EPOCH}};

use aws_credential_types::{
    Credentials as AwsCredentials,
    provider::{ProvideCredentials, SharedCredentialsProvider, error::CredentialsError, future as creds_future},
};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Region},
    error::{ProvideErrorMetadata, SdkError},
    types::ExpirationStatus,
};
use bijection_object_store::{Bucket, ObjectStore, VersionedObjects, Versioning, s3::{CompleteS3Read, S3Objects}};
use rtdb_blob::{StorageRoot, provider::{Driver, Provider, Storage, versions::VersionDriver}};
use rtdb_blob::{Error, IoRegion, NamespaceId, ReadContext, Result, StageExpiry, Tag};
use rtdb_outbound::AwsHttpClient;
use rtdb_storage_encoding::position::ObjectNamespace;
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
                UNIX_EPOCH + Duration::from_micros(step::expiry_micros(wt.as_micros()))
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

fn parse_endpoint(raw: &str) -> Result<Url> {
    let invalid = || Error::probe_refused("s3", "Invalid HTTPS endpoint");
    let url = Url::parse(raw).map_err(|_| invalid())?;
    if !step::valid_endpoint(
        url.scheme() == "https", url.host_str().is_some(), !url.username().is_empty(),
        url.password().is_some(), url.query().is_some(), url.fragment().is_some(),
    ) {
        return Err(invalid());
    }
    Ok(url)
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
        .force_path_style(step::path_style(config.path_style_access_enabled, endpoint.is_some()));
    if let Some(url) = endpoint {
        builder = builder.endpoint_url(url.as_str());
    }
    Client::from_conf(builder.build())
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
    let max_abort_days = lifecycle.rules().iter().fold(0, |held, rule| {
        let days = rule.abort_incomplete_multipart_upload().and_then(|abort| abort.days_after_initiation());
        step::abort_days(held, rule.status() == &ExpirationStatus::Enabled, days)
    });
    if max_abort_days == 0 {
        return Err(Error::probe_refused(
            "s3",
            format!("bucket {bucket} has no enabled AbortIncompleteMultipartUpload lifecycle rule"),
        ));
    }
    Ok(StageExpiry {
        observed: format!("s3:abort-incomplete-multipart:{max_abort_days}d"),
        max_age: Duration::from_secs(step::abort_seconds(max_abort_days)),
    })
}

fn sdk_status<E>(error: &SdkError<E>) -> Option<u16> {
    error.raw_response().map(|response| response.status().as_u16())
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

#[async_trait::async_trait]
impl VersionDriver for S3 {
    async fn versions(&self) -> Result<Arc<dyn VersionedObjects>> { Ok(self.0.clone()) }

    fn check_selector(&self, version: &str) -> Result<()> {
        if step::is_null_version(version.as_bytes()) {
            return Err(Error::Unsent("S3 null version requires exclusive write admission".into()));
        }
        Ok(())
    }
}

async fn probe_bucket(client: Client, objects: Arc<S3Objects>) -> Result<(Versioning, String, StageExpiry)> {
    let versioning = objects.versioning().await
        .map_err(|e| Error::probe_refused("s3", format!("GetBucketVersioning failed: {e:?}")))?;
    let lock = objects.object_lock_configuration().await
        .map_err(|e| Error::probe_refused("s3", format!("GetObjectLockConfiguration failed: {e:?}")))?;
    let observed = match lock {
        None => "s3:object-lock:not-configured",
        Some(config) if config.object_lock_enabled().is_some() => {
            return Err(Error::probe_refused("s3", "Bucket requires physical retention operations"));
        }
        Some(_) => "s3:object-lock:disabled",
    };
    Ok((versioning, observed.into(), probe_lifecycle(&client, objects.name()).await?))
}

pub(super) async fn probe(
    config: &S3Config, http: AwsHttpClient, credentials: Arc<dyn S3CredentialPort>, io: Arc<IoRegion>,
    entropy: Arc<dyn bijection_effects::Entropy>,
) -> Result<Arc<Provider>> {
    if config.bucket.is_empty() { return Err(Error::probe_refused("s3", "Empty bucket")); }
    let region = config.region.as_deref().filter(|r| !r.is_empty())
        .ok_or_else(|| Error::probe_refused("s3", "Explicit region required"))?;
    let endpoint = config.endpoint.as_deref().map(parse_endpoint).transpose()?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let namespace = NamespaceId::from_probe(format!("s3:{}:{region}:{}", endpoint.as_ref().map_or("aws", Url::as_str), config.bucket));
    let client = build_sdk_client(config, http, region, endpoint.as_ref(), credentials);
    let objects = S3Objects::new(client.clone(), config.bucket.clone(), Arc::clone(io.monotonic()));
    let objects = Arc::new(if config.requester_pays { objects.with_requester_pays() } else { objects });
    let (versioning, holds, expiry) = io.run_async(&ReadContext::foreground(), probe_bucket(client, objects.clone())).await?;
    let driver = Arc::new(S3(objects));
    let storage = match versioning {
        Versioning::Unversioned => Storage::Unversioned(driver),
        Versioning::Versioned => Storage::Versioned {
            driver,
            namespace: ObjectNamespace {
                bucket: config.bucket.clone(), endpoint: endpoint.map(|url| url.to_string()), region: Some(region.into()),
            },
        },
        Versioning::Unknown => return Err(Error::probe_refused("s3", "Unknown bucket versioning state")),
    };
    Ok(Provider::remote(storage, prefix, io, entropy, namespace, "s3", holds, expiry))
}

fn conditional_etag(tag: &Tag) -> Result<()> {
    if step::strong_etag(tag.0.as_bytes()) {
        return Ok(());
    }
    Err(Error::Unsent("S3 preconditions require one strong ETag".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_refuses_only_the_exact_null_selector() {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .build();
        let driver = S3(Arc::new(S3Objects::new(
            Client::from_conf(config), "test-bucket", rtdb_effects::system::monotonic(),
        )));
        assert!(matches!(driver.check_selector("null"), Err(Error::Unsent(_))));
        for version in ["nul", "null1", "Null", "nUll", "nuLl", "nulL", "v123"] {
            assert!(driver.check_selector(version).is_ok(), "{version}");
        }
    }

    #[test]
    fn invalid_preconditions_are_unsent() {
        for raw in [
            "", "*", "W/\"weak\"", "w/\"weak\"", " leading", "\"a\",\"b\"",
            "\"\"", "\"a b\"", "\"a,b\"", "\"a\"b\"", "\"\u{7f}\"", "\"é\"",
        ] {
            assert!(matches!(conditional_etag(&Tag(raw.into())), Err(Error::Unsent(_))));
        }
        for raw in ["\"!\"", "\"~\"", "\"held\""] {
            assert!(conditional_etag(&Tag(raw.into())).is_ok());
        }
    }

    #[test]
    fn custom_endpoint_accepts_a_path_but_no_credentials_query_or_fragment() {
        assert!(parse_endpoint("https://store.example:8443/prefix").is_ok());
        for raw in [
            "http://store.example", "https://user@store.example", "https://:pass@store.example",
            "https://store.example/?", "https://store.example/#", "not a URL",
        ] {
            assert!(parse_endpoint(raw).is_err());
        }
    }

    #[test]
    fn lifecycle_uses_the_longest_enabled_positive_limit() {
        let rules = [(true, None), (false, Some(99)), (true, Some(-1)), (true, Some(0))];
        let empty = rules.into_iter().fold(0, |held, (enabled, days)| step::abort_days(held, enabled, days));
        assert_eq!(empty, 0);
        let days = [2, 7, 3].into_iter().fold(empty, |held, n| step::abort_days(held, true, Some(n)));
        assert_eq!(step::abort_seconds(days), 604_800);
    }
}
