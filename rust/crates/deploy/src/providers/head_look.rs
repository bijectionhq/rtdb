//! The look at one head with the caller's own AWS credentials.

use logkeeper_net::S3Objects;
use rtdb_head_look::{AskedHead, BirthLook, Looked, look, look_at_birth, told_end::NamedPlace};
use rtdb_effects::Effects;
use rtdb_identity_aws::network::{AwsService, AwsSettings, sdk_config};
use rtdb_value::error::Result;

use crate::secret::Environment;

/// Reads the head of `asked` from the registers bucket `bucket` in `region`. It uses the AWS settings of `environment`, takes no
/// configuration of a deployment and needs `s3:GetObject` on the one key.
pub async fn look_at_head(
    bucket: &str, region: &str, asked: &AskedHead, named: NamedPlace, environment: &Environment, effects: &Effects,
) -> Result<Looked> {
    Ok(look(&registers(bucket, region, environment, effects).await?, asked, named).await)
}

/// Reads the signed birth of `asked` from the same key with the same right ([`look_at_head`]).
pub async fn look_at_signed_birth(
    bucket: &str, region: &str, asked: &AskedHead, environment: &Environment, effects: &Effects,
) -> Result<BirthLook> {
    Ok(look_at_birth(&registers(bucket, region, environment, effects).await?, asked).await)
}

async fn registers(bucket: &str, region: &str, environment: &Environment, effects: &Effects) -> Result<S3Objects> {
    let settings = AwsSettings::decode(|name| environment.get(name).map(str::to_owned))?;
    let scope = super::bind_aws(&settings, effects).await?.scope(AwsService::S3 { bucket }, region)?;
    Ok(S3Objects::new(aws_sdk_s3::Client::new(&sdk_config(&scope)), bucket))
}
