//! Only the cell owns these control registers.

#[path = "registers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_step;
use registers_step as step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_log::{MutationError, Operator, OperatorError, SourceId, StorageRefusal, StoreAdmin, StoreId};
use rtdb_crypto::{Signer, SigningKey};
use crate::deployment::KeeperBounds;
use rtdb_blob::StorageRoot;
use rtdb_cell_registers::records::{ControlRecords, Pool};
use rtdb_effects::Effects;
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

/// Bind a one-operation signer to exactly the declaration the operator requested.
pub async fn attest_destroyed_store(
    admin: StoreAdmin, deployment: &Deployment, cell: &str, keeper: Uuid, store: Uuid, seed: &std::path::Path,
) -> Result<()> {
    let cell = CellName::try_from(cell.to_owned())?;
    let domain = DomainName::try_from(deployment.domain().to_owned())?;
    let operator = deployment.keepers().resolved_operator_key()?
        .ok_or_else(|| crate::deployment::invalid("The deployment names no operator key"))?;
    let secret = crate::secret::file(seed)?;
    let seed = zeroize::Zeroizing::new(rtdb_storage_encoding::ordered_hex::parse_hex_bytes::<32>(secret.expose())
        .ok_or_else(|| crate::deployment::invalid("Expected a 32-byte Ed25519 seed in lowercase hex"))?);
    let key = SigningKey::from_ed25519_seed(&seed);
    if key.public_key().raw() != operator {
        return Err(crate::deployment::invalid("The key does not match keepers.operatorKey"));
    }
    let source = SourceId(keeper.as_u128());
    let store = StoreId(store.as_u128());
    let authority = Declaration { cell, domain: domain.clone(), source, store, key };
    admin.with_operator(Arc::new(authority)).map_err(StorageRefusal::anomaly)?
        .declare_store_destroyed(&domain, source, store).await.map_err(MutationError::anomaly)
}

struct Declaration {
    cell: CellName,
    domain: DomainName,
    source: SourceId,
    store: StoreId,
    key: SigningKey,
}

#[async_trait::async_trait]
impl Operator for Declaration {
    async fn destruction_signature(
        &self, cell: &CellName, domain: &DomainName, source: SourceId, store: StoreId,
    ) -> std::result::Result<[u8; 64], OperatorError> {
        let declared = step::Destroyed {
            cell: self.cell.as_str(), domain: self.domain.as_str(), source: self.source.0, store: self.store.0,
        };
        let asked = step::Destroyed { cell: cell.as_str(), domain: domain.as_str(), source: source.0, store: store.0 };
        if !step::signs_for(declared, asked) {
            return Err(OperatorError::Unauthorized);
        }
        let message = rtdb_log::destruction_message(cell, source, store);
        self.key.sign(&message).map_err(|_| OperatorError::Unavailable)?
            .try_into().map_err(|_| OperatorError::Unavailable)
    }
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

/// The RTDB control registers at the register bucket's root, in the process's region and scoped to that bucket.
pub(super) async fn s3(location: &RegistersBucket, effects: &Effects, aws: &Aws) -> Result<rtdb_blob::RegisterSpace> {
    let scope = aws.scope(AwsService::S3 { bucket: &location.bucket }, aws.region()?)?;
    controls(location, effects, &scope, None).await
}

async fn controls(
    location: &RegistersBucket, effects: &Effects, scope: &AwsScope, endpoint: Option<&str>,
) -> Result<rtdb_blob::RegisterSpace> {
    let mut cfg = rtdb_s3::S3Config::new(location.bucket.clone());
    cfg.endpoint = endpoint.map(str::to_owned);
    let io = rtdb_blob::IoRegion::new(Arc::clone(effects.monotonic()));
    let opened = rtdb_s3::open::probe(&cfg, scope, io, Arc::clone(effects.entropy())).await?.open(&StorageRoot::root())?;
    Ok(opened.registers)
}

#[cfg(test)]
mod iam_parity;

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::register::RegisterStore;

    #[tokio::test]
    async fn a_declaration_cannot_sign_for_another_scope_or_incarnation() {
        let declaration = Declaration {
            cell: "cell".to_owned().try_into().unwrap(),
            domain: "storage".to_owned().try_into().unwrap(),
            source: SourceId(3), store: StoreId(4), key: SigningKey::from_ed25519_seed(&[7; 32]),
        };
        let other = "other".to_owned().try_into().unwrap();
        let sign = |domain, store| declaration.destruction_signature(&declaration.cell, domain, declaration.source, store);
        let another = "another".to_owned().try_into().unwrap();
        assert!(sign(&declaration.domain, declaration.store).await.is_ok());
        assert!(matches!(sign(&other, declaration.store).await, Err(OperatorError::Unauthorized)));
        assert!(matches!(sign(&declaration.domain, StoreId(5)).await, Err(OperatorError::Unauthorized)));
        for (cell, source) in [(&another, declaration.source), (&declaration.cell, SourceId(4))] {
            let asked = declaration.destruction_signature(cell, &declaration.domain, source, declaration.store).await;
            assert!(matches!(asked, Err(OperatorError::Unauthorized)));
        }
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
