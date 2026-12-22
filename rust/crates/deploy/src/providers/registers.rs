//! Opens the cell's register namespace and the bucket-root Logkeeper objects over the shared S3 adapter.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_blob::StorageRoot;
use rtdb_cell_records::records::{ControlRecords, Pool};
use rtdb_effects::Effects;
use rtdb_identity::KEEPERS_POOL;
use rtdb_identity_aws::network::{Aws, AwsService};
use rtdb_outbound::AwsScope;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{DomainName, PoolName}};

use super::Bound;
use crate::deployment::{Deployment, RegistersBucket};

/// Binds a pool before its AWS task roles or service can use the cell's domain.
pub async fn bind_pool_domain(deployment: &Deployment, name: &str, effects: &Effects) -> Result<()> {
    let pool = data_pool(name)?;
    DomainName::try_from(deployment.domain().to_owned())?;
    let bound = Bound::open(deployment, effects.clone()).await?;
    let records = ControlRecords::new(super::register_store(&bound).await?);
    records.bind_pool_domain(&pool, &deployment.binding()).await
}

/// Binds every pool of `from`'s storage domain to the media `to` names, after the operator stopped the pools and copied the
/// media. Both documents name the same registers.
pub async fn move_domain_media<'a>(
    from: &Deployment, to: &Deployment, names: impl IntoIterator<Item = &'a str>, effects: &Effects,
) -> Result<()> {
    let same = match (from, to) {
        (Deployment::Cloud(from), Deployment::Cloud(to)) => from.registers == to.registers,
        (Deployment::Local(from), Deployment::Local(to)) => from.directory == to.directory,
        _ => false,
    };
    if !same {
        return Err(crate::deployment::invalid("Both documents must name the registers that hold the pools' bindings"));
    }
    let pools = names.into_iter().map(data_pool).collect::<Result<BTreeSet<_>>>()?;
    let bound = Bound::open(to, effects.clone()).await?;
    let records = ControlRecords::new(super::register_store(&bound).await?);
    records.move_domain_media(&pools, &from.binding(), &to.binding()).await
}

/// Reads the durable bindings for the pools included in an IAM deployment.
pub async fn pool_domains<'a>(
    deployment: &Deployment, names: impl IntoIterator<Item = &'a str>, effects: &Effects,
) -> Result<BTreeMap<String, DomainName>> {
    let pools = names.into_iter().map(data_pool).collect::<Result<Vec<_>>>()?;
    let bound = Bound::open(deployment, effects.clone()).await?;
    let records = ControlRecords::new(super::register_store(&bound).await?);
    bound_domains(&records, pools).await
}

fn data_pool(name: &str) -> Result<Pool> {
    let pool = PoolName::try_from(name.to_owned())?;
    if pool.as_str() == KEEPERS_POOL {
        return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "keepers is reserved for Logkeeper"));
    }
    Ok(Pool::new(pool.as_str()))
}

async fn bound_domains(records: &ControlRecords, pools: Vec<Pool>) -> Result<BTreeMap<String, DomainName>> {
    let mut bindings = BTreeMap::new();
    for pool in pools {
        let binding = records.pool_domain(&pool).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::POOL_DOMAIN, format!("Pool {pool} has no storage domain binding"))
        })?;
        bindings.insert(pool.to_string(), DomainName::try_from(binding.domain.0)?);
    }
    Ok(bindings)
}

/// Opens the RTDB control records and the Logkeeper objects used by the process.
pub(super) async fn with_log_objects(
    bound: &Bound<'_>,
) -> Result<(rtdb_blob::RegisterSpace, Arc<dyn logkeeper_proto::Bucket>, Arc<dyn logkeeper::Objects>)> {
    match bound.deployment() {
        Deployment::Cloud(cloud) => {
            let (controls, media) = aws_register_spaces(&cloud.registers, bound.effects(), bound.aws()?).await?;
            Ok((controls, media.clone(), media))
        }
        Deployment::Local(local) => {
            let controls = super::register_store(bound).await?;
            let root = local.directory.join("logkeeper");
            let heads = Arc::new(keyhome::FileKeyBucket::with_sync_policy(
                "logkeeper-heads",
                &root,
                super::keyhome_sync_policy()?,
            ));
            let hints = Arc::new(LocalHints(root));
            Ok((controls, heads, hints))
        }
    }
}

async fn aws_register_spaces(
    location: &RegistersBucket, effects: &Effects, aws: &Aws,
) -> Result<(rtdb_blob::RegisterSpace, Arc<logkeeper_net::S3Objects>)> {
    let scope = aws.scope(AwsService::S3 { bucket: &location.bucket }, aws.region()?)?;
    register_spaces(location, effects, &scope, &rtdb_identity_aws::network::sdk_config(&scope)).await
}

/// RTDB's control registers and Logkeeper's bucket-root objects over one bound S3 scope and its SDK configuration.
async fn register_spaces(
    location: &RegistersBucket, effects: &Effects, scope: &AwsScope, sdk: &aws_config::SdkConfig,
) -> Result<(rtdb_blob::RegisterSpace, Arc<logkeeper_net::S3Objects>)> {
    let controls = controls(location, effects, scope, sdk.endpoint_url()).await?;
    // Logkeeper's keepers and IAM use the bucket's head/ and hint/ namespaces.
    let media = Arc::new(logkeeper_net::S3Objects::new(aws_sdk_s3::Client::new(sdk), &location.bucket));
    Ok((controls, media))
}

/// The RTDB control registers at the register bucket's root, in the process's region and scoped to that bucket.
pub(super) async fn s3(location: &RegistersBucket, effects: &Effects, aws: &Aws) -> Result<rtdb_blob::RegisterSpace> {
    let scope = aws.scope(AwsService::S3 { bucket: &location.bucket }, aws.region()?)?;
    controls(location, effects, &scope, None).await
}

async fn controls(
    location: &RegistersBucket, effects: &Effects, scope: &AwsScope, endpoint: Option<&str>,
) -> Result<rtdb_blob::RegisterSpace> {
    let mut cfg = rtdb_s3::S3Config::new(location.bucket.clone());
    cfg.region = Some(scope.region().to_owned());
    cfg.endpoint = endpoint.map(str::to_owned);
    let creds = Arc::new(crate::aws_credentials::AwsBoundCredentials::from_provider(
        scope.credentials().clone(), Arc::clone(effects.wall()),
    ));
    let opened = cfg.open(scope.http().clone(), creds, rtdb_blob::IoRegion::new(Arc::clone(effects.monotonic())), &StorageRoot::root()).await?;
    Ok(opened.registers)
}

/// Read the raw files published by local Logkeeper servers in their configured hint directory.
struct LocalHints(std::path::PathBuf);

impl logkeeper::Objects for LocalHints {
    fn get<'a>(
        &'a self, key: &'a str,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
        Box::pin(async move {
            let key = rtdb_blob::ObjectKey::new(key)
                .map_err(|error| logkeeper::RegisterError::Failed(error.to_string()))?;
            match tokio::fs::read(self.0.join(key.as_str())).await {
                Ok(data) => {
                    let digest = logkeeper_contract::root_digest(&data);
                    let tag = digest.iter().fold(String::with_capacity(64), |mut tag, byte| {
                        use std::fmt::Write as _;
                        write!(&mut tag, "{byte:02x}").expect("writing to a string");
                        tag
                    });
                    Ok(Some((data.into(), logkeeper::Tag(tag))))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                    Err(logkeeper::RegisterError::denied(logkeeper_contract::ObjectOperation::Get, key.as_str()))
                }
                Err(error) => Err(logkeeper::RegisterError::Failed(error.to_string())),
            }
        })
    }

    fn put_if<'a>(
        &'a self, _: &'a str, _: bytes::Bytes, _: logkeeper::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
        Box::pin(async { Err(logkeeper::RegisterError::Failed("Local keeper hints are published by Logkeeper".into())) })
    }
}


#[cfg(test)]
mod iam_parity;

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::register::RegisterStore;

    #[tokio::test]
    async fn policy_input_reads_each_durable_binding_and_refuses_an_unbound_pool() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let first = data_pool("first").unwrap();
        let second = data_pool("second").unwrap();
        let main = rtdb_identity::issuer_records::PoolDomainRecord::in_memory("main");
        let other = rtdb_identity::issuer_records::PoolDomainRecord::in_memory("other");
        records.bind_pool_domain(&first, &main).await.unwrap();
        records.bind_pool_domain(&second, &other).await.unwrap();
        records.bind_pool_domain(&first, &main).await.unwrap();
        assert_eq!(records.bind_pool_domain(&first, &other).await.unwrap_err().code, rtdb_cell_records::errors::POOL_DOMAIN);
        assert_eq!(
            serde_json::to_value(bound_domains(&records, vec![first, second]).await.unwrap()).unwrap(),
            serde_json::json!({"first": "main", "second": "other"}),
        );
        assert_eq!(
            bound_domains(&records, vec![data_pool("missing").unwrap()]).await.unwrap_err().code,
            rtdb_cell_records::errors::POOL_DOMAIN,
        );
        assert!(data_pool("control").is_err());
        assert!(data_pool("keepers").is_err());
    }
}
