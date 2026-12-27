//! The look at one head with the caller's own AWS credentials.

use bijection_object_store::s3::S3Objects;
use rtdb_head_look::{AskedHead, BirthLook, Looked, look, look_at_birth, told_end::NamedPlace};
use rtdb_effects::Effects;
use rtdb_identity_aws::network::{AwsService, AwsSettings, sdk_config};
use rtdb_value::error::Result;

use crate::secret::Environment;

#[path = "head_look_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_look_step;
use head_look_step as step;

/// Reads the head of `asked` from Logkeeper's registers bucket `bucket` in `region`. It uses the AWS settings of `environment`, takes no
/// configuration of a deployment and needs `s3:GetObject` on the one key.
pub async fn look_at_head(
    bucket: &str, region: &str, asked: &AskedHead, named: NamedPlace, environment: &Environment, effects: &Effects,
) -> Result<Looked> {
    let (target, asked, head_version, position) = step::head_request(bucket, region, asked, named.head_version, named.position);
    let objects = registers(target, environment, effects).await?;
    Ok(look(&objects, asked, NamedPlace { head_version, position }).await)
}

/// Reads the signed birth of `asked` from the same key with the same right ([`look_at_head`]).
pub async fn look_at_signed_birth(
    bucket: &str, region: &str, asked: &AskedHead, environment: &Environment, effects: &Effects,
) -> Result<BirthLook> {
    let (target, asked) = step::birth_request(bucket, region, asked);
    let objects = registers(target, environment, effects).await?;
    Ok(look_at_birth(&objects, asked).await)
}

async fn registers(target: step::Target<'_>, environment: &Environment, effects: &Effects) -> Result<S3Objects> {
    let settings = AwsSettings::decode(|name| step::setting(environment.get(name).map(|s| (s, s.len()))).map(str::to_owned));
    let (settings, target) = step::decoded(settings, target)?;
    let (aws, target) = step::bound(super::bind_aws(&settings, effects).await, target)?;
    let (scope, bucket) = step::scoped(aws.scope(AwsService::S3 { bucket: target.bucket }, target.region), target)?;
    Ok(S3Objects::new(aws_sdk_s3::Client::new(&sdk_config(&scope)), bucket, std::sync::Arc::clone(effects.monotonic())))
}
