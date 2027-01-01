//! The deployment owns credentials and requires a bounded lifetime for abandoned uploads.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_w47_step;
use open_w47_step as step;

use std::{sync::Arc, time::Duration};

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Region},
    error::{ProvideErrorMetadata, SdkError},
    types::{ExpirationStatus, LifecycleRule},
};
use bijection_object_store::{Bucket, Versioning, s3::{CompleteS3Read, S3Objects}};
use rtdb_unit_contract::{ObjectKey, StorageRoot};
use rtdb_blob::provider::{Provider, Storage, versions::{History, Source}};
use rtdb_unit_contract::{Error, Result};
use rtdb_blob::{IoRegion, NamespaceId, ReadContext, StageExpiry, Tag};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use rtdb_storage_encoding::position::ObjectNamespace;
use url::Url;

use crate::{S3Config, acts};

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

/// The deployment grants a single HTTP transport and signing identity for this bucket.
pub struct S3Transport {
    pub http: SharedHttpClient,
    pub credentials: SharedCredentialsProvider,
}

fn build_sdk_client(
    config: &S3Config,
    transport: S3Transport,
    region: &str,
    endpoint: Option<&Url>,
) -> Client {
    let mut builder = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .http_client(transport.http)
        .region(Region::new(region.to_owned()))
        .credentials_provider(transport.credentials)
        .force_path_style(step::path_style(config.path_style_access_enabled, endpoint.is_some()));
    if let Some(url) = endpoint {
        builder = builder.endpoint_url(url.as_str());
    }
    Client::from_conf(builder.build())
}

/// What `rule` says of the keys that it reaches, as S3 reports it.
fn rule_scope(rule: &LifecycleRule) -> step::RuleScope<'_> {
    #[allow(deprecated)]
    let legacy = rule.prefix();
    step::RuleScope {
        legacy: legacy.map(str::as_bytes),
        filter: rule.filter().map(|filter| step::FilterScope {
            own: step::Selection {
                prefix: filter.prefix().map(str::as_bytes),
                tagged: filter.tag().is_some(),
                larger: filter.object_size_greater_than().is_some(),
                smaller: filter.object_size_less_than().is_some(),
            },
            both: filter.and().map(|and| step::Selection {
                prefix: and.prefix().map(str::as_bytes),
                tagged: !and.tags().is_empty(),
                larger: and.object_size_greater_than().is_some(),
                smaller: and.object_size_less_than().is_some(),
            }),
        }),
    }
}

fn lifecycle_abort_days(rules: &[LifecycleRule], rtdb_prefix: &str) -> i32 {
    rules.iter().fold(0, |held, rule| {
        let days = rule
            .abort_incomplete_multipart_upload()
            .and_then(|abort| abort.days_after_initiation());
        step::abort_days(
            held,
            rule.status() == &ExpirationStatus::Enabled,
            step::rule_covers(&rule_scope(rule), rtdb_prefix.as_bytes()),
            days,
        )
    })
}

async fn probe_lifecycle(client: &Client, bucket: &str, mount: Option<String>) -> Result<StageExpiry> {
    let rtdb_prefix = mount.unwrap_or_default();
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
    let min_abort_days = lifecycle_abort_days(lifecycle.rules(), &rtdb_prefix);
    let seconds = step::abort_seconds(min_abort_days).ok_or_else(|| Error::probe_refused(
        "s3",
        format!("bucket {bucket} has no enabled AbortIncompleteMultipartUpload lifecycle rule covering prefix {rtdb_prefix:?}"),
    ))?;
    Ok(StageExpiry {
        observed: format!("s3:abort-incomplete-multipart:{min_abort_days}d"),
        max_age: Duration::from_secs(seconds),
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

fn exact_version(version: &str) -> Result<()> {
    if step::is_null_version(version.as_bytes()) {
        return Err(Error::Unsent("S3 null version requires exclusive write admission".into()));
    }
    Ok(())
}

async fn probe_bucket(client: Client, objects: Arc<S3Objects>, mount: Option<String>) -> Result<(Versioning, String, StageExpiry)> {
    let versioning = objects.versioning().await
        .map_err(|e| Error::probe_refused("s3", format!("GetBucketVersioning failed: {e:?}")))?;
    let lock = objects.object_lock_configuration().await
        .map_err(|e| Error::probe_refused("s3", format!("GetObjectLockConfiguration failed: {e:?}")))?;
    let observed = match step::lock_policy(lock.map(|config| config.object_lock_enabled().is_some())) {
        step::LockPolicy::NotConfigured => "s3:object-lock:not-configured",
        step::LockPolicy::Disabled => "s3:object-lock:disabled",
        step::LockPolicy::Refuse => {
            return Err(Error::probe_refused("s3", "Bucket requires physical retention operations"));
        }
    };
    Ok((versioning, observed.into(), probe_lifecycle(&client, objects.name(), mount).await?))
}

pub async fn probe(
    config: &S3Config, transport: S3Transport, region: &str, io: Arc<IoRegion>,
    entropy: Arc<dyn bijection_effects::Entropy>,
) -> Result<Arc<Provider>> {
    step::check_location(config.bucket.is_empty(), region.is_empty()).map_err(|missing| match missing {
        step::Missing::Bucket => Error::probe_refused("s3", "Empty bucket"),
        step::Missing::Region => Error::probe_refused("s3", "Explicit region required"),
    })?;
    let endpoint = config.endpoint.as_deref().map(parse_endpoint).transpose()?;
    let prefix = StorageRoot::root().object_prefix(config.prefix.as_deref())?;
    let mount = ObjectKey::provider_directory_prefix(prefix.as_ref(), None)?;
    let namespace = NamespaceId::from_probe(format!("s3:{}:{region}:{}", endpoint.as_ref().map_or("aws", Url::as_str), config.bucket));
    let client = build_sdk_client(config, transport, region, endpoint.as_ref());
    let objects = S3Objects::new(client.clone(), config.bucket.clone(), Arc::clone(io.monotonic()));
    let objects = Arc::new(if config.requester_pays { objects.with_requester_pays() } else { objects });
    let (versioning, holds, expiry) = io.run_async(&ReadContext::foreground(), probe_bucket(client, objects.clone(), mount)).await?;
    let history = bucket_history(versioning, config, endpoint, region)?;
    let storage = Storage::Cloud(Source::S3 { objects, precondition: conditional_etag, selector: exact_version }, history);
    Ok(Provider::remote(storage, prefix, io, entropy, namespace, "s3", holds, expiry))
}

fn bucket_history(versioning: Versioning, config: &S3Config, endpoint: Option<Url>, region: &str) -> Result<History> {
    let observed = match versioning {
        Versioning::Unversioned => Some(false),
        Versioning::Versioned => Some(true),
        Versioning::Unknown => None,
    };
    let versions = step::version_history(observed).map_err(|()| Error::probe_refused("s3", "Unknown bucket versioning state"))?;
    if versions {
        Ok(History::Versions(ObjectNamespace {
            bucket: config.bucket.clone(), endpoint: endpoint.map(|url| url.to_string()), region: Some(region.into()),
        }))
    } else {
        Ok(History::Current)
    }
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
    fn location_reports_the_bucket_before_the_region() {
        assert!(matches!(step::check_location(true, true), Err(step::Missing::Bucket)));
        assert!(matches!(step::check_location(true, false), Err(step::Missing::Bucket)));
        assert!(matches!(step::check_location(false, true), Err(step::Missing::Region)));
        assert!(step::check_location(false, false).is_ok());
    }

    #[test]
    fn only_enabled_object_lock_requires_physical_retention() {
        assert!(matches!(step::lock_policy(None), step::LockPolicy::NotConfigured));
        assert!(matches!(step::lock_policy(Some(false)), step::LockPolicy::Disabled));
        assert!(matches!(step::lock_policy(Some(true)), step::LockPolicy::Refuse));
    }

    #[test]
    fn retirement_refuses_only_the_exact_null_selector() {
        assert!(matches!(exact_version("null"), Err(Error::Unsent(_))));
        for version in ["nul", "null1", "Null", "nUll", "nuLl", "nulL", "v123"] {
            assert!(exact_version(version).is_ok(), "{version}");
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
    fn lifecycle_uses_the_tightest_enabled_covering_positive_limit() {
        let rules = [
            (true, true, None),
            (false, true, Some(1)),
            (true, false, Some(1)),
            (true, true, Some(-1)),
            (true, true, Some(0)),
        ];
        let empty = rules.into_iter().fold(0, |held, (enabled, covering, days)| {
            step::abort_days(held, enabled, covering, days)
        });
        assert_eq!(empty, 0);
        assert_eq!(step::abort_seconds(empty), None);
        assert_eq!(step::abort_seconds(-1), None);
        let days = [7, 2, 3]
            .into_iter()
            .fold(empty, |held, n| step::abort_days(held, true, true, Some(n)));
        assert_eq!(step::abort_seconds(days), Some(172_800));
    }

    #[test]
    fn lifecycle_rules_must_unconditionally_cover_the_rtdb_prefix() {
        use aws_sdk_s3::types::{
            AbortIncompleteMultipartUpload, LifecycleRuleAndOperator, LifecycleRuleFilter, Tag as S3Tag,
        };

        let abort = |days| AbortIncompleteMultipartUpload::builder().days_after_initiation(days).build();
        let filtered = |filter: LifecycleRuleFilter, days| {
            LifecycleRule::builder()
                .status(ExpirationStatus::Enabled)
                .filter(filter)
                .abort_incomplete_multipart_upload(abort(days))
                .build()
                .unwrap()
        };

        let unrelated = filtered(LifecycleRuleFilter::builder().prefix("logs/").build(), 1);
        assert_eq!(lifecycle_abort_days(&[unrelated.clone()], "rtdb/"), 0);
        assert_eq!(lifecycle_abort_days(&[unrelated.clone()], ""), 0);

        let narrower = filtered(LifecycleRuleFilter::builder().prefix("rtdb/sub/").build(), 1);
        assert_eq!(lifecycle_abort_days(&[narrower], "rtdb/"), 0);

        let tagged = filtered(
            LifecycleRuleFilter::builder()
                .tag(S3Tag::builder().key("env").value("prod").build().unwrap())
                .build(),
            1,
        );
        assert_eq!(lifecycle_abort_days(&[tagged.clone()], "rtdb/"), 0);

        let sized = filtered(LifecycleRuleFilter::builder().object_size_greater_than(1024).build(), 1);
        assert_eq!(lifecycle_abort_days(&[sized.clone()], "rtdb/"), 0);

        let and_tagged = filtered(
            LifecycleRuleFilter::builder()
                .and(
                    LifecycleRuleAndOperator::builder()
                        .prefix("rtdb/")
                        .tags(S3Tag::builder().key("k").value("v").build().unwrap())
                        .build(),
                )
                .build(),
            1,
        );
        assert_eq!(lifecycle_abort_days(&[and_tagged.clone()], "rtdb/"), 0);

        let bucket_wide = filtered(LifecycleRuleFilter::builder().build(), 7);
        let covering_prefix = filtered(LifecycleRuleFilter::builder().prefix("rtdb/").build(), 3);
        let covering_and = filtered(
            LifecycleRuleFilter::builder()
                .and(LifecycleRuleAndOperator::builder().prefix("rtdb").build())
                .build(),
            5,
        );

        assert_eq!(lifecycle_abort_days(&[covering_prefix.clone()], "rtdb/"), 3);
        assert_eq!(lifecycle_abort_days(&[covering_prefix.clone()], ""), 0);
        assert_eq!(lifecycle_abort_days(&[bucket_wide.clone()], ""), 7);
        assert_eq!(
            lifecycle_abort_days(
                &[unrelated, tagged, sized, and_tagged, bucket_wide, covering_and, covering_prefix],
                "rtdb/",
            ),
            3,
        );

        let conjoined = |own: Option<&str>| {
            LifecycleRuleFilter::builder()
                .set_prefix(own.map(Into::into))
                .and(LifecycleRuleAndOperator::builder().prefix("rtdb/").build())
                .build()
        };
        assert_eq!(lifecycle_abort_days(&[filtered(conjoined(None), 2)], "rtdb/"), 2);
        assert_eq!(lifecycle_abort_days(&[filtered(conjoined(Some("rtdb/")), 2)], "rtdb/"), 0);
    }

    #[test]
    fn a_mount_ends_at_its_separator() {
        let key = ObjectKey::new("cell-a/rtdb").unwrap();
        assert_eq!(ObjectKey::provider_directory_prefix(Some(&key), None).unwrap().as_deref(), Some("cell-a/rtdb/"));
        assert_eq!(ObjectKey::provider_directory_prefix(None, None).unwrap(), None);
    }
}
