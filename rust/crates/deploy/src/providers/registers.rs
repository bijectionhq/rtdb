//! The cell's registers in an S3 bucket: compare-and-set over the provider's register space.

use std::sync::Arc;

use rtdb_blob::StorageRoot;
use rtdb_effects::Effects;
use rtdb_store::ObjectStore;
use rtdb_value::error::Result;

use crate::deployment::S3Location;

/// The registers under `location`, with conditional puts.
pub(super) async fn s3(location: &S3Location, effects: &Effects) -> Result<Arc<dyn ObjectStore>> {
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
    let mut cfg = rtdb_s3::S3Config::new(location.bucket.clone());
    cfg.region = aws.region().map(|r| r.as_ref().to_owned());
    cfg.endpoint = aws.endpoint_url().map(str::to_owned);
    let creds = Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_env_chain(Arc::clone(effects.wall())).await?);
    let storage_root = match location.prefix.as_deref() {
        None | Some("") => StorageRoot::root(),
        Some(prefix) => StorageRoot::parse(prefix)?,
    };
    let opened = cfg.open(creds, rtdb_blob::IoRegion::new(), &storage_root).await?;
    Ok(Arc::new(rtdb_store::register_space::RegisterSpaceStore::new(opened.registers)))
}
