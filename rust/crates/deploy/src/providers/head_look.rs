//! The look at one head with the caller's own AWS credentials.

use logkeeper_net::S3Objects;
use rtdb_cell::head_look::{AskedHead, Looked, look};
use rtdb_cell_records::told_end::NamedPlace;
use rtdb_effects::Effects;
use rtdb_identity_aws::network::{AwsService, AwsSettings, sdk_config};
use rtdb_value::error::Result;

use crate::secret::Environment;

/// Reads the head of `asked` from the registers bucket `bucket` in `region`. It uses the AWS settings of `environment`, takes no
/// configuration of a deployment and needs `s3:GetObject` on the one key.
pub async fn look_at_head(
    bucket: &str, region: &str, asked: &AskedHead, named: NamedPlace, environment: &Environment, effects: &Effects,
) -> Result<Looked> {
    let settings = AwsSettings::decode(|name| environment.get(name).map(str::to_owned))?;
    let scope = super::bind_aws(&settings, effects).await?.scope(AwsService::S3 { bucket }, region)?;
    Ok(look(&S3Objects::new(aws_sdk_s3::Client::new(&sdk_config(&scope)), bucket), asked, named).await)
}
