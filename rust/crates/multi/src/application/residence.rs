//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_db::DomainStorage`, built by
//! `rtdb_server::multi::domain_storage`), which own objects, keys, install
//! and disposal. The control plane only says which log, at which epoch.

use std::sync::Arc;
use std::time::Duration;

use rtdb_db::{DomainStorage, MultiDatabase};
use rtdb_node::StampSource;
use rtdb_directory::{Domain, NodeId, Read, Table};
use rtdb_identity::{NodeIdentity, Role, admit_roles};
use rtdb_journal_logkeeper::{Epoch, Keepers, LogHandle};
use rtdb_server::config::NodeConfiguration;
use rtdb_types::{MemoryBudget, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::agent::Residences;
use crate::candidates::{self, now_ms};
use crate::peer::{Inc, stream};
use crate::worker::JobService;

/// A node's residences: databases over its own keepers handle, so every claim
/// and append carries the node's certificate.
pub async fn residences(configuration: &NodeConfiguration, identity: &NodeIdentity, keepers: &Keepers, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn Residences>> {
    let stamps: Arc<dyn StampSource> = Arc::new(rtdb_node::KeeperStamps(keepers.clone()));
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope(), stamps, memory).await?;
    Ok(Arc::new(DomainResidences { storage, keepers: Some(keepers.clone()) }))
}

/// The restore drill's residences (SPEC §5.11 step 6): scratch installs only.
/// The reconciler has no keepers handle of its own, so its scratch installs
/// read the archive through storage and never reach a keeper.
pub async fn scratch_residences(configuration: &NodeConfiguration, identity: &NodeIdentity, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn Residences>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope(), Arc::new(NoStamps), memory).await?;
    Ok(Arc::new(DomainResidences { storage, keepers: None }))
}

/// A worker's job service: compaction jobs from the pool's holders, over the
/// worker's verified listener, and the domain's collection. Only `node`
/// certificates of the cell may send jobs (OD-SP14).
pub async fn jobs(configuration: &NodeConfiguration, identity: &NodeIdentity, table: Arc<dyn Table>, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn JobService>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope(), Arc::new(NoStamps), memory).await?;
    let every = configuration.domain_storage.as_ref().map_or(COLLECT_EVERY, |settings| settings.collection_interval);
    Ok(Arc::new(Jobs { storage, table, every }))
}

/// How often a worker considers a collection pass over its domain, before
/// jitter, when `domainStorage.collectionInterval` does not say.
const COLLECT_EVERY: Duration = Duration::from_secs(300);

/// The stamp source of a process with no keepers handle: scratch installs and
/// workers never decide timed or funded writes, so a stamp is never owed and
/// any request for one refuses.
struct NoStamps;

#[async_trait::async_trait]
impl StampSource for NoStamps {
    async fn stamp(&self, _challenge: [u8; 32]) -> Result<rtdb_node::SignedTime> {
        Err(rtdb_types::Anomaly::new(
            rtdb_types::AnomalyCategory::Unavailable,
            "rtdb.clock/unavailable",
            "This process holds no keepers handle and signs no time",
        ))
    }
}

struct DomainResidences {
    storage: DomainStorage,
    keepers: Option<Keepers>,
}

impl DomainResidences {
    fn log(&self, inc: Inc) -> Option<LogHandle> {
        self.keepers.as_ref().map(|keepers| keepers.log(stream(inc)))
    }
}

#[async_trait::async_trait]
impl Residences for DomainResidences {
    async fn residence(&self, inc: Inc, log: LogHandle, epoch: Epoch) -> Result<MultiDatabase> {
        self.storage.residence(inc.0, log, epoch).await
    }

    async fn scratch(&self, inc: Inc) -> Result<MultiDatabase> {
        self.storage.scratch(inc.0, self.log(inc)).await
    }

    async fn dispose(&self, inc: Inc) -> Result<()> {
        self.storage.dispose(inc.0, self.log(inc)).await
    }
}

struct Jobs {
    storage: DomainStorage,
    table: Arc<dyn Table>,
    every: Duration,
}

#[async_trait::async_trait]
impl JobService for Jobs {
    fn domain(&self) -> Domain {
        Domain::new(self.storage.domain().as_str())
    }

    /// Serves jobs and drives the domain's collection until `cancellation`.
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()> {
        let tls = identity.server_config(admit_roles(identity.scope().cell, &[Role::Node]))?;
        tokio::select! {
            served = self.storage.serve_jobs(listener, tls, cancellation.clone()) => served,
            () = self.collect(&identity, cancellation.clone()) => Ok(()),
        }
    }
}

impl Jobs {
    /// The node serving a domain's jobs drives its `collect`, every
    /// `domainStorage.collectionInterval` with jitter, until `cancellation`.
    ///
    /// Only the worker that `rank`s first for the domain over the domain's
    /// worker roster (`worker#<domain>#…`, every worker pool of the domain)
    /// collects. The gate is a load hint, not a safety gate:
    /// `DomainStorage::collect` is duplicate-safe, because db merges the
    /// candidate ledger and the root registries conditionally and re-checks
    /// the registered roots before each delete. Two workers with different
    /// views of the members may both collect, at the cost of a second walk.
    async fn collect(&self, identity: &NodeIdentity, cancellation: CancellationToken) {
        let me = NodeId::new(identity.node().to_string());
        let domain = JobService::domain(self);
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(jittered(self.every)) => {}
            }
            match self.collector(&me, &domain).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    tracing::warn!(code = %error.code, "Could not read the domain's worker roster to pick its collector");
                    continue;
                }
            }
            tokio::select! {
                () = cancellation.cancelled() => return,
                collected = self.storage.collect() => match collected {
                    Ok(collected) => tracing::info!(domain = domain.as_str(), reachable = collected.reachable,
                        deleted = collected.deleted, pending = collected.pending, "Collected the storage domain"),
                    Err(error) => tracing::warn!(domain = domain.as_str(), code = %error.code, "A collection pass failed"),
                },
            }
        }
    }

    /// Whether this worker ranks first for `domain` in the domain's roster.
    async fn collector(&self, me: &NodeId, domain: &Domain) -> Result<bool> {
        let workers = candidates::workers(self.table.as_ref(), domain, Read::Eventual).await?;
        Ok(candidates::collector(domain, &workers, now_ms()).is_some_and(|first| first.node == *me))
    }
}

/// `base` scaled by a factor drawn from [0.5, 1.5), so a pool's workers do not
/// collect in step.
fn jittered(base: Duration) -> Duration {
    let fraction = (uuid::Uuid::new_v4().as_u128() % 1_000) as u32;
    base / 2 + base * fraction / 1_000
}

/// How long a node reuses a domain's worker list before reading the roster again.
const WORKERS_FRESH: std::time::Duration = std::time::Duration::from_secs(5);

/// The holder's view of a domain's workers for `rtdb_db::JobDispatcher`: the
/// domain's worker roster (`worker#<domain>#…`), Serving and unexpired only,
/// read eventually consistently and cached for `WORKERS_FRESH`. The roster is
/// a hint: two holders may route one job differently, which is safe because a
/// worker's output takes effect only through the holder's own `Publish`.
pub struct RosterWorkers {
    table: Arc<dyn Table>,
    cache: parking_lot::Mutex<std::collections::HashMap<String, (std::time::Instant, Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>)>>,
}

impl RosterWorkers {
    pub fn new(table: Arc<dyn Table>) -> Arc<Self> {
        Arc::new(Self { table, cache: parking_lot::Mutex::default() })
    }
}

#[async_trait::async_trait]
impl rtdb_db::WorkerDirectory for RosterWorkers {
    async fn workers(&self, domain: &rtdb_db::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> {
        let key = domain.as_str().to_owned();
        if let Some((at, workers)) = self.cache.lock().get(&key)
            && at.elapsed() < WORKERS_FRESH
        {
            return Ok(workers.clone());
        }
        let now = now_ms();
        let members = self.table.query_workers(&Domain::new(key.as_str()), Read::Eventual).await?;
        let workers: Vec<_> = members
            .into_iter()
            .filter(|(_, member)| {
                member.value.role == rtdb_directory::MemberRole::Worker
                    && member.value.state == rtdb_directory::MemberState::Serving
                    && member.value.expires_at > now
            })
            .filter_map(|(node, member)| {
                let node = uuid::Uuid::parse_str(node.as_str()).ok().map(rtdb_identity::NodeId)?;
                let addr = member.value.addr.parse().ok()?;
                Some((node, addr))
            })
            .collect();
        self.cache.lock().insert(key, (std::time::Instant::now(), workers.clone()));
        Ok(workers)
    }
}

/// The holder's TLS client for job dispatch: presents the node certificate and
/// admits only `worker` certificates of the node's own cell, the mirror of the
/// worker's `admit_roles(cell, [Node])`.
pub fn worker_client_tls(identity: &NodeIdentity) -> Result<Arc<tokio_rustls::rustls::ClientConfig>> {
    identity.client_config(admit_roles(identity.scope().cell, &[Role::Worker]))
}
