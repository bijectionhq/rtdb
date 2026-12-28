//! Opens the cell's control registers and Logkeeper's own registers, each in a bucket of its own.

#[path = "registers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_step;
use registers_step as step;

use std::{collections::BTreeMap, sync::Arc};

use {logkeeper_contract::{KeeperId, Signer, StoreIncarnation}, logkeeper_proto::StoreDestroyed};
use rtdb_blob::StorageRoot;
use rtdb_cell_registers::records::{ControlRecords, Pool};
use rtdb_effects::Effects;
use rtdb_identity_records::KEEPERS_POOL;
use rtdb_identity_aws::network::{Aws, AwsService};
use rtdb_outbound::AwsScope;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{CellName, DomainName, PoolName}};
use uuid::Uuid;

use super::Bound;
use crate::deployment::{Deployment, RegistersBucket};

/// Binds a pool before its AWS task roles or service can use the cell's domain.
pub async fn bind_pool_domain(deployment: &Deployment, name: &str, effects: &Effects) -> Result<()> {
    let pool = data_pool(name)?;
    DomainName::try_from(deployment.domain().to_owned())?;
    let bound = Bound::open(deployment, effects.clone()).await?;
    let records = ControlRecords::new(super::register_store(&bound).await?);
    records.bind_pool_domain(&pool, &deployment.binding()?).await
}

/// Signs with the operator's key at `seed` that `store` of `keeper` was destroyed, and keeps that word for every node of the
/// deployment's storage domain in `cell`. A word is never taken back, and saying it again changes nothing.
pub async fn attest_destroyed_store(
    deployment: &Deployment, cell: &str, keeper: Uuid, store: Uuid, seed: &std::path::Path, effects: &Effects,
) -> Result<()> {
    let cell = CellName::try_from(cell.to_owned())?;
    let domain = DomainName::try_from(deployment.domain().to_owned())?;
    let word = destroyed_word(deployment.keepers().resolved_operator_key()?, &cell, keeper.as_u128(), store.as_u128(), &crate::secret::file(seed)?)?;
    let bound = Bound::open(deployment, effects.clone()).await?;
    let (_, objects, _) = with_log_objects(&bound).await?;
    let key = logkeeper::destroyed_store_key(&rtdb_log::log_address::scope_id(&domain), word.keeper, word.store);
    match bijection_object_store::create_idempotent(objects.as_ref(), &key, word.bytes().into()).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(crate::deployment::invalid("Another operator key signed for this store before. That word stands")),
        Err(bijection_object_store::RegisterError::Denied { operation, object }) => Err(rtdb_log::refusal::storage_denied(operation, object)),
        Err(error) => Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, format!("The word was not kept for certain: {error:?}. Say it again"))),
    }
}

/// The word that the nodes of this deployment count: signed for its cell, by the operator whose public key it names.
fn destroyed_word(
    operator: Option<[u8; 32]>, cell: &CellName, keeper: u128, store: u128, seed: &crate::secret::Secret,
) -> Result<StoreDestroyed> {
    let operator = operator.ok_or_else(|| crate::deployment::invalid("The deployment names no keepers.operatorKey, so its nodes count no such word"))?;
    let seed = zeroize::Zeroizing::new(rtdb_storage_encoding::ordered_hex::parse_hex_bytes::<32>(seed.expose())
        .ok_or_else(|| crate::deployment::invalid("The operator's key file must hold an Ed25519 seed in 64 lowercase hex digits"))?);
    let word = StoreDestroyed::sign(
        rtdb_log::log_address::cluster(cell), KeeperId(keeper), StoreIncarnation(store), &Signer::from_seed(&seed),
    );
    if !word.verifies(&operator) {
        return Err(crate::deployment::invalid("The operator's key file is not the key of keepers.operatorKey"));
    }
    Ok(word)
}

/// Gives `from`'s storage domain the media `to` names, after the operator stopped every pool of it and copied the media.
/// Both documents name the same registers of RTDB and of Logkeeper.
pub async fn move_domain_media(from: &Deployment, to: &Deployment, effects: &Effects) -> Result<()> {
    if step::refuse_move(from.same_registers(to)?) {
        return Err(crate::deployment::invalid("Both documents must name the registers that hold the pools' bindings and the logs' heads"));
    }
    let bound = Bound::open(to, effects.clone()).await?;
    let records = ControlRecords::new(super::register_store(&bound).await?);
    records.move_domain_media(&from.binding()?, &to.binding()?, effects.monotonic().as_ref()).await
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
    if !step::data_pool(pool.as_str() == KEEPERS_POOL) {
        return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "keepers is reserved for Logkeeper"));
    }
    Ok(Pool::new(pool.as_str()))
}

async fn bound_domains(records: &ControlRecords, pools: Vec<Pool>) -> Result<BTreeMap<String, DomainName>> {
    let mut bindings = BTreeMap::new();
    for pool in pools {
        let binding = records.pool_domain(&pool).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::POOL_DOMAIN, format!("Pool {pool} has no storage domain binding"))
        })?;
        bindings.insert(pool.to_string(), DomainName::try_from(binding.domain.0)?);
    }
    Ok(bindings)
}

/// Opens the RTDB control records and the Logkeeper objects used by the process.
pub(super) async fn with_log_objects(
    bound: &Bound<'_>,
) -> Result<(rtdb_blob::RegisterSpace, Arc<dyn bijection_object_store::Bucket>, Arc<dyn bijection_object_store::Objects>)> {
    match bound.deployment() {
        Deployment::Cloud(cloud) => {
            let aws = bound.aws()?;
            let controls = s3(&cloud.registers, bound.effects(), aws).await?;
            let log = &cloud.log.registers;
            let objects = log_objects(log, &aws.sdk_config(AwsService::S3 { bucket: &log.bucket }, aws.region()?)?, bound.effects());
            Ok((controls, objects.clone(), objects))
        }
        Deployment::Local(local) => {
            let controls = super::register_store(bound).await?;
            let root = local.directory.join("logkeeper");
            let heads = Arc::new(logkeeper_objects_fs::FileKeyBucket::with_sync_policy(
                "logkeeper-heads",
                &root,
                super::keyhome_sync_policy()?,
                Arc::clone(bound.effects().monotonic()),
            ));
            let hints = Arc::new(HintReader(bijection_object_store::fs::FileObjects::new(root, Arc::clone(bound.effects().monotonic()))));
            Ok((controls, heads, hints))
        }
    }
}

/// Logkeeper's objects at the root of its own bucket: the heads, which this process puts under a condition, and the
/// keepers' hints. One handle serves both, so a head and the judge of its next version read one bucket.
fn log_objects(location: &RegistersBucket, sdk: &aws_config::SdkConfig, effects: &Effects) -> Arc<bijection_object_store::s3::S3Objects> {
    Arc::new(bijection_object_store::s3::S3Objects::new(aws_sdk_s3::Client::new(sdk), &location.bucket, Arc::clone(effects.monotonic())))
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
    let creds = Arc::new(rtdb_s3::aws_credentials::AwsBoundCredentials::from_provider(
        scope.credentials().clone(), Arc::clone(effects.wall()),
    ));
    let opened = cfg.open(scope.http().clone(), creds, rtdb_blob::IoRegion::new(Arc::clone(effects.monotonic())), Arc::clone(effects.entropy()), &StorageRoot::root()).await?;
    Ok(opened.registers)
}

/// Logkeeper owns the on-disk format and publication. RTDB only discovers keepers.
struct HintReader(bijection_object_store::fs::FileObjects);

impl bijection_object_store::Objects for HintReader {
    fn get<'a>(
        &'a self, key: &'a str,
    ) -> logkeeper_proto::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, bijection_object_store::Tag)>, bijection_object_store::RegisterError>> {
        bijection_object_store::Objects::get(&self.0, key)
    }

    fn put_if<'a>(
        &'a self, key: &'a str, _: bytes::Bytes, _: bijection_object_store::Condition,
    ) -> logkeeper_proto::BoxFuture<'a, std::result::Result<bijection_object_store::Tag, bijection_object_store::RegisterError>> {
        Box::pin(async move { Err(bijection_object_store::RegisterError::denied(bijection_object_store::ObjectOperation::Put, key)) })
    }
}

#[cfg(test)]
mod iam_parity;

#[cfg(test)]
mod tests {
    use super::*;
    use bijection_object_store::Objects as _;
    use rtdb_store::register::RegisterStore;

    #[tokio::test]
    async fn local_discovery_reads_the_keepers_hint_but_cannot_replace_it() {
        let directory = tempfile::tempdir().unwrap();
        let objects = || bijection_object_store::fs::FileObjects::new(directory.path().to_owned(), Arc::clone(rtdb_effects::system::effects().monotonic()));
        let hints = HintReader(objects());
        let key = "hint/c1/_admission";
        let bytes = bytes::Bytes::from_static(b"raw");
        let tag = objects().put_if(key, bytes.clone(), bijection_object_store::Condition::Absent).await.unwrap();
        assert_eq!(hints.get(key).await.unwrap(), Some((bytes.clone(), tag)));
        assert!(hints.get("hint/c1/_keepers/none").await.unwrap().is_none());
        assert_eq!(
            hints.put_if(key, bytes, bijection_object_store::Condition::Absent).await,
            Err(bijection_object_store::RegisterError::denied(bijection_object_store::ObjectOperation::Put, key)),
        );
    }

    #[test]
    fn a_word_counts_only_from_the_operator_and_for_the_store_that_it_names() {
        use rtdb_storage_encoding::ordered_hex::hex_bytes;

        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let operator = Signer::from_seed(&[7; 32]).public_key();
        let seed = |byte: u8| crate::secret::Secret::new(hex_bytes(&[byte; 32]));
        let word = destroyed_word(Some(operator), &cell, 3, 9, &seed(7)).unwrap();
        assert!(word.verifies(&operator));
        assert_eq!((word.keeper, word.store, word.cluster.as_str()), (KeeperId(3), StoreIncarnation(9), "c1"));
        assert_eq!(StoreDestroyed::decode(&word.bytes()), Some(word));
        assert!(destroyed_word(Some(operator), &cell, 3, 9, &seed(8)).is_err(), "another key");
        assert!(destroyed_word(None, &cell, 3, 9, &seed(7)).is_err(), "nobody would count it");
        assert!(destroyed_word(Some(operator), &cell, 3, 9, &crate::secret::Secret::new("no key")).is_err());
    }

    #[tokio::test]
    async fn policy_input_reads_each_durable_binding_and_refuses_an_unbound_pool() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let first = data_pool("first").unwrap();
        let second = data_pool("second").unwrap();
        let main = rtdb_identity_records::issuer_records::StorageBinding::in_memory("main");
        let other = rtdb_identity_records::issuer_records::StorageBinding::in_memory("other");
        records.bind_pool_domain(&first, &main).await.unwrap();
        records.bind_pool_domain(&second, &other).await.unwrap();
        records.bind_pool_domain(&first, &main).await.unwrap();
        assert_eq!(records.bind_pool_domain(&first, &other).await.unwrap_err().code, rtdb_cell_registers::errors::POOL_DOMAIN);
        assert_eq!(
            serde_json::to_value(bound_domains(&records, vec![first, second]).await.unwrap()).unwrap(),
            serde_json::json!({"first": "main", "second": "other"}),
        );
        assert_eq!(
            bound_domains(&records, vec![data_pool("missing").unwrap()]).await.unwrap_err().code,
            rtdb_cell_registers::errors::POOL_DOMAIN,
        );
        assert!(data_pool("control").is_err());
        assert!(data_pool("keepers").is_err());
    }
}
