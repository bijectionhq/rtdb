//! The deployment supplies Logkeeper's cluster bootstrap and renewable credentials.
//! The pool directory never opens a bucket or issues transport requests.
use std::{collections::BTreeMap, path::{Path, PathBuf}, sync::Arc, time::Duration};

use bijection_object_store::Objects;
use logkeeper::{ClusterBootstrap, ClusterConfig, ClusterId, KeeperEndpoint, KeeperId, LogConfig, LogKeyHome,
    Member, NodeCredentials, NodePorts, ScopeId, StoreIncarnation, Zone};
use logkeeper_net::{ReloadingIdentity, RetiredCaFile};
use rtdb_identity::cell_authority::EvidenceVerifier;
use rtdb_identity_aws::network::AwsService;
use rtdb_identity_records::PoolAddress;
use serde::Deserialize;
use uuid::Uuid;

use super::Bound;
use crate::deployment::{Deployment, KeeperBounds, invalid};

use rtdb_cell_custody::pools::Directory;
use rtdb_domain::placement::Scope;
use rtdb_log::{ClusterConnection, RtdbLog, SourceId, StorageRefusal};
use rtdb_pool_feed::KeeperRoster;
use rtdb_value::error::Result;

#[path = "keepers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keepers_step;
use keepers_step as step;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Bootstrap {
    scope: Scope,
    certificate: PathBuf,
    private_key: PathBuf,
    ca: PathBuf,
    #[serde(default)]
    retired: Vec<(PathBuf, u64)>,
    members: Vec<Endpoint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    keeper: Uuid,
    store: Uuid,
    zone: String,
    addresses: Vec<String>,
}

fn registers(bound: &Bound<'_>) -> Result<Arc<dyn Objects>> {
    let clock = bound.effects().monotonic().clone();
    match bound.deployment() {
        Deployment::Cloud(cloud) => {
            let aws = bound.aws()?;
            let bucket = &cloud.log.registers.bucket;
            let sdk = aws.sdk_config(AwsService::S3 { bucket }, aws.region()?)?;
            let client = aws_sdk_s3::Client::new(&sdk);
            Ok(Arc::new(bijection_object_store::s3::S3Objects::new(client, bucket, clock)))
        }
        Deployment::Local(local) => Ok(Arc::new(bijection_object_store::fs::FileObjects::new(
            local.directory.join("logkeeper"), clock,
        ))),
    }
}

/// The members of a bootstrap with their sources, in the order of the document. A zone is one of `zones`.
fn members(entries: Vec<Endpoint>, zones: &[String]) -> Result<(Vec<KeeperEndpoint>, Vec<SourceId>)> {
    let mut endpoints = Vec::new();
    let mut sources = Vec::new();
    for entry in entries {
        let source = SourceId(entry.keeper.as_u128());
        let store = entry.store.as_u128();
        if !step::admits_member(sources.contains(&source), zones.contains(&entry.zone), source.0, store) {
            return Err(invalid("Invalid or repeated keeper identity or unexpected zone"));
        }
        let zone = Zone::new(entry.zone).ok_or_else(|| invalid("Invalid Logkeeper zone"))?;
        let member = Member { keeper: KeeperId(source.0), store: StoreIncarnation(store), zone };
        endpoints.push(KeeperEndpoint { member, addresses: entry.addresses });
        sources.push(source);
    }
    Ok((endpoints, sources))
}

pub struct PoolConnection {
    pub cluster: ClusterConnection,
    pub sources: Vec<SourceId>,
    /// Who certifies the keepers and writers of the pool, also those that a retired CA certified.
    pub identities: Arc<dyn EvidenceVerifier>,
}

impl PoolConnection {
    /// The connection of a pool of `cell`. The bootstrap of another cell is refused.
    pub(crate) async fn of_cell(bound: &Bound<'_>, file: &Path, cell: &str) -> Result<Self> {
        let (scope, connection) = Self::open(bound, file).await?;
        if !step::names_same(scope.cell.as_str(), cell) {
            return Err(StorageRefusal::Unauthorized.anomaly());
        }
        Ok(connection)
    }

    pub async fn open(bound: &Bound<'_>, file: &Path) -> Result<(Scope, Self)> {
        let config: Bootstrap = serde_json::from_slice(&super::read(file)?)
            .map_err(|_| invalid("Invalid Logkeeper bootstrap document"))?;
        let scope = config.scope;
        if !step::names_same(scope.pool.domain.as_str(), bound.deployment().domain()) {
            return Err(StorageRefusal::Unauthorized.anomaly());
        }
        let cluster = ClusterId::new(scope.cell.as_str()).ok_or_else(|| invalid("Invalid Logkeeper cluster"))?;
        let domain = ScopeId::new(scope.pool.domain.as_str()).ok_or_else(|| invalid("Invalid Logkeeper scope"))?;
        let settings = bound.deployment().keepers();
        let (endpoints, sources) = members(config.members, &settings.zones)?;
        let mut policy = LogConfig::new(Duration::from_millis(settings.quiet_ms));
        policy.operator_key = settings.resolved_operator_key()?;
        let cluster = ClusterConfig::new(cluster, endpoints, policy);
        let effects = bound.effects();
        let ports = NodePorts {
            wall: effects.wall().clone(), entropy: effects.entropy().clone(), monotonic: effects.monotonic().clone(),
        };
        let retired = config.retired.iter().map(|(pem, at)| RetiredCaFile { pem: pem.clone(), retired_at_ms: *at }).collect();
        let identities = ReloadingIdentity::load_with_retired(
            config.certificate.clone(), config.private_key.clone(), config.ca.clone(), retired, ports.wall.clone(),
        ).map_err(|_| StorageRefusal::Unauthorized.anomaly())?;
        let credentials = NodeCredentials::from_pem_files(
            config.certificate, config.private_key, config.ca, config.retired, ports.wall.clone(),
        ).map_err(|_| StorageRefusal::Unauthorized.anomaly())?;
        let (primary, secondary, _, kms) = super::key_home::log_home(bound)?;
        let keys = LogKeyHome::open(&domain, primary, secondary, rtdb_keys::custody::SERVING_LOG, kms, &ports)
            .await.map_err(|error| rtdb_keys::keyrings::custody_error(domain.as_str(), error))?;
        let bootstrap = ClusterBootstrap::new(cluster, registers(bound)?, keys, ports)
            .map_err(|error| invalid(error.to_string()))?;
        let cluster = ClusterConnection { bootstrap: Arc::new(bootstrap), credentials };
        Ok((scope, Self { cluster, sources, identities: Arc::new(identities) }))
    }
}

pub struct HostedLogs {
    pub pools: BTreeMap<Scope, PoolConnection>,
    pub pool_keks: Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks>,
}

impl HostedLogs {
    pub async fn open(bound: &Bound<'_>, files: &[&Path]) -> Result<Self> {
        let mut pools = BTreeMap::new();
        for file in files {
            let (scope, connection) = PoolConnection::open(bound, file).await?;
            if pools.insert(scope, connection).is_some() {
                return Err(invalid("Repeated Logkeeper bootstrap scope"));
            }
        }
        let domain = rtdb_domain::storage_domain::StorageDomain::new(bound.deployment().domain())?;
        let (primary, secondary, _, kms) = super::key_home::log_home(bound)?;
        let keks = rtdb_keys::custody::LogPoolKeks::open(
            domain.as_str(), primary, secondary, rtdb_keys::custody::SERVING_LOG, kms,
            rtdb_keys::keyrings::key_runtime(bound.effects()),
        ).await?;
        Ok(Self {
            pools,
            pool_keks: Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks(Arc::new(keks))),
        })
    }

    fn pool(&self, scope: &Scope) -> Result<&PoolConnection> {
        self.pools.get(scope).ok_or_else(|| StorageRefusal::Unauthorized.anomaly())
    }

    /// Who certifies the keepers and writers of the pool that `scope` is an identity of.
    pub(super) fn identities(&self, scope: &PoolAddress) -> Result<Arc<dyn EvidenceVerifier>> {
        self.pools.iter()
            .find(|(held, _)| step::matches_address(
                held.cell.as_str(), held.pool.name.as_str(), scope.cell.as_str(), scope.pool.as_str(),
            ))
            .map(|(_, connection)| Arc::clone(&connection.identities))
            .ok_or_else(|| StorageRefusal::Unauthorized.anomaly())
    }
}

#[async_trait::async_trait]
impl Directory for HostedLogs {
    async fn connect(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        let client = self.pool(scope)?.cluster.connect(scope).await
            .map_err(StorageRefusal::anomaly)?;
        Ok(Arc::new(client))
    }

    async fn sources(&self, scope: &Scope) -> Result<KeeperRoster> {
        // A configured roster supplies hints. Only a sweep proves coverage.
        Ok(KeeperRoster { keepers: self.pool(scope)?.sources.clone(), complete: false })
    }
}
