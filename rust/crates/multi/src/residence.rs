//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_db::DomainStorage`, built by
//! `rtdb_server::multi::domain_storage`), which own objects, keys, install
//! and disposal. A writer's seat comes from its own CAS on the head register
//! (`MultiDatabase::open_writer(Won)`), never from a keepers claim.

use std::sync::Arc;

use rtdb_db::{DomainStorage, MultiDatabase};
use rtdb_node::StampSource;
use rtdb_directory::{Domain, Pool, Registers, now_ms};
use rtdb_identity::{NodeIdentity, Role, admit_roles};
use rtdb_journal_logkeeper::{Keepers, LogHandle};
use rtdb_server::config::NodeConfiguration;
use rtdb_storage::disk_cache::DiskCache;
use rtdb_types::{MemoryBudget, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::agent::Residences;
use crate::peer::{Inc, stream};
use crate::worker::JobService;

/// A node's residences, built once the serving node is open. Its writers:
/// - tell `erasure_observer` (`Node::erasure_observer`) of each database an erasure deadline leaves unreadable;
/// - arm a `due/` timer for a parked descendant that owes one of their erasure notices (`waker::PoolWaker`, as
///   `DomainStorage::with_waker`);
/// - arm what a commit owes before acknowledging it, through `obligation_sink` (`cell::timers::TimerSink`, as
///   `DomainStorage::with_obligation_sink`);
/// - raise a log's format floor only once every member of the pool reads it (`format_gate::PoolFormatGate` over
///   `member/`, as `DomainStorage::with_format_gate`).
///
/// Scratch residences use the node's keepers handle only to read a parked log's tail.
#[allow(clippy::too_many_arguments)]
pub async fn residences(
    configuration: &NodeConfiguration, identity: &NodeIdentity, keepers: &Keepers, memory: &Arc<MemoryBudget>,
    registers: &Registers, pool: &Pool, erasure_observer: Arc<dyn rtdb_db::ErasureObserver>, cache: Option<&Arc<DiskCache>>,
    obligation_sink: Arc<dyn rtdb_db::ObligationSink>,
) -> Result<Arc<dyn Residences>> {
    // TODO(r4-api): `rtdb_server::multi::domain_storage` still takes a `StampSource`; once storage drops it, so do
    // `rtdb_node::KeeperStamps`, `NoStamps` and the keepers' `stamp`.
    let stamps: Arc<dyn StampSource> = Arc::new(rtdb_node::KeeperStamps(keepers.clone()));
    let node = identity.node().to_string();
    let gate = crate::format_gate::PoolFormatGate::new(registers.clone(), pool.clone());
    let waker = crate::waker::PoolWaker::new(registers.clone(), pool.clone(), node);
    let storage = rtdb_server::multi::observed_domain_storage(configuration, &identity.scope(), stamps, memory, erasure_observer, cache)
        .await?
        .with_waker(waker)
        .with_obligation_sink(obligation_sink)
        .with_format_gate(gate);
    Ok(Arc::new(DomainResidences { storage, keepers: Some(keepers.clone()), signer: Some(identity.signer()) }))
}

/// A worker's job service: compaction jobs from the pool's holders, over the
/// worker's verified listener. Only `node` certificates of the cell may send
/// jobs (OD-SP14). Workers never collect: their role cannot delete, so the
/// domain's nodes do (`agent::collect`). With `cache`, the worker's own disk cache, jobs read their inputs through it
/// and the zone's peers.
pub async fn jobs(
    configuration: &NodeConfiguration, identity: &NodeIdentity, memory: &Arc<MemoryBudget>, cache: Option<&Arc<DiskCache>>,
) -> Result<Arc<dyn JobService>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope(), Arc::new(NoStamps), memory, cache).await?;
    Ok(Arc::new(Jobs { storage }))
}

/// The stamp source of a process with no keepers handle: workers never decide
/// timed or funded writes, so a stamp is never owed and any request for one
/// refuses. TODO(r4-api): goes when `domain_storage` drops its `StampSource`.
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
    /// Read only: a scratch residence reads a parked log's tail through it, and disposal names the log.
    keepers: Option<Keepers>,
    /// The tenure key that signs a writer's grants; scratch residences never write and hold none.
    signer: Option<Arc<dyn rtdb_identity::Signer>>,
}

impl DomainResidences {
    fn log(&self, inc: Inc) -> Option<LogHandle> {
        self.keepers.as_ref().map(|keepers| keepers.log(stream(inc)))
    }
}

#[async_trait::async_trait]
impl Residences for DomainResidences {
    async fn residence(&self, inc: Inc) -> Result<MultiDatabase> {
        let signer = self.signer.clone().ok_or_else(|| {
            rtdb_types::Anomaly::incorrect("rtdb.multi/no-signer", "A scratch residence cannot open a writer")
        })?;
        self.storage.residence(inc.0, signer).await
    }

    async fn newest_root(&self, inc: Inc) -> Result<Option<rtdb_db::ColdImage>> {
        self.storage.newest_root(inc.0).await
    }

    async fn scratch(&self, inc: Inc) -> Result<MultiDatabase> {
        self.storage.scratch(inc.0, self.log(inc)).await
    }

    async fn dispose(&self, inc: Inc) -> Result<()> {
        self.storage.dispose(inc.0, self.log(inc)).await
    }

    fn storage(&self) -> &DomainStorage {
        &self.storage
    }
}

struct Jobs {
    storage: DomainStorage,
}

#[async_trait::async_trait]
impl JobService for Jobs {
    fn domain(&self) -> Domain {
        Domain::new(self.storage.domain().as_str())
    }

    /// Serves jobs until `cancellation`.
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()> {
        let tls = identity.server_config(admit_roles(identity.scope().cell, &[Role::Node]))?;
        self.storage.serve_jobs(listener, tls, cancellation).await
    }
}

/// How long a node reuses its pool's worker list before listing `member/` again.
const WORKERS_FRESH: std::time::Duration = std::time::Duration::from_secs(5);

/// The writer's view of its pool's workers for `rtdb_db::JobDispatcher`: the worker records under `member/<pool>/`,
/// serving and unexpired by this node's clock, cached for `WORKERS_FRESH`. A worker belongs to one pool and serves
/// that pool's storage domain, so the domain a dispatch names is the pool's. The list is a hint: two writers may route
/// one job differently, which is safe because a worker's output takes effect only through the writer's own `Publish`.
pub struct MemberWorkers {
    registers: Registers,
    pool: Pool,
    cache: parking_lot::Mutex<Option<(std::time::Instant, Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>)>>,
}

impl MemberWorkers {
    pub fn new(registers: Registers, pool: Pool) -> Arc<Self> {
        Arc::new(Self { registers, pool, cache: parking_lot::Mutex::default() })
    }
}

#[async_trait::async_trait]
impl rtdb_db::WorkerDirectory for MemberWorkers {
    async fn workers(&self, _domain: &rtdb_db::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> {
        if let Some((at, workers)) = self.cache.lock().as_ref()
            && at.elapsed() < WORKERS_FRESH
        {
            return Ok(workers.clone());
        }
        let now = now_ms();
        let workers: Vec<_> = self.registers.members(&self.pool).await?
            .into_iter()
            .filter(|(_, record)| record.is_worker(now))
            .filter_map(|(key, record)| {
                let node = uuid::Uuid::parse_str(key.node.as_str()).ok().map(rtdb_identity::NodeId)?;
                let addr = record.addr.parse().ok()?;
                Some((node, addr))
            })
            .collect();
        *self.cache.lock() = Some((std::time::Instant::now(), workers.clone()));
        Ok(workers)
    }
}

/// The holder's TLS client for job dispatch: presents the node certificate and
/// admits only `worker` certificates of the node's own cell, the mirror of the
/// worker's `admit_roles(cell, [Node])`.
pub fn worker_client_tls(identity: &NodeIdentity) -> Result<Arc<tokio_rustls::rustls::ClientConfig>> {
    identity.client_config(admit_roles(identity.scope().cell, &[Role::Worker]))
}
