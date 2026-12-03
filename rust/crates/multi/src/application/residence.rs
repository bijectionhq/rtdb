//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_db::DomainStorage`, built by
//! `rtdb_server::multi::domain_storage`), which own objects, keys, install
//! and disposal. The control plane only says which log, at which epoch.

use std::sync::Arc;

use rtdb_db::{DomainStorage, MultiDatabase};
use rtdb_node::StampSource;
use rtdb_directory::{Domain, Read, Table};
use rtdb_identity::{NodeIdentity, Role, admit_roles};
use rtdb_journal_logkeeper::{Epoch, Keepers, LogHandle};
use rtdb_server::config::NodeConfiguration;
use rtdb_storage::disk_cache::DiskCache;
use rtdb_types::{MemoryBudget, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::agent::Residences;
use crate::candidates::now_ms;
use crate::peer::{Inc, stream};
use crate::worker::JobService;

/// A node's residences: databases over its own keepers handle, so every claim
/// and append carries the node's certificate. Built once the serving node is
/// open: its holders tell `erasure_observer` (`Node::erasure_observer`) of
/// each incarnation an erasure deadline leaves unreadable, and wake a parked
/// descendant that owes one of their erasure notices with `Activate` in its
/// pool (`waker::PoolWaker`, as `DomainStorage::with_waker`, which every
/// residence's `MultiOptions.waker` copies). Its holders also arm what a
/// database owes when a commit changes it, before acknowledging the commit,
/// through `obligation_sink` (`agent::OwedSink`, as
/// `DomainStorage::with_obligation_sink`), and raise a log's format floor
/// only once every member of the pool reads it (`format_gate::PoolFormatGate`,
/// as `DomainStorage::with_format_gate`). Scratch residences and worker jobs
/// keep `domain_storage`, with none of these.
#[allow(clippy::too_many_arguments)]
pub async fn residences(
    configuration: &NodeConfiguration, identity: &NodeIdentity, keepers: &Keepers, memory: &Arc<MemoryBudget>,
    table: Arc<dyn Table>, erasure_observer: Arc<dyn rtdb_db::ErasureObserver>, cache: Option<&Arc<DiskCache>>,
    obligation_sink: Arc<dyn rtdb_db::ObligationSink>,
) -> Result<Arc<dyn Residences>> {
    let stamps: Arc<dyn StampSource> = Arc::new(rtdb_node::KeeperStamps(keepers.clone()));
    let gate = crate::format_gate::PoolFormatGate::new(identity, Arc::clone(&table))?;
    let waker = crate::waker::PoolWaker::new(identity, table, keepers.clone())?;
    let storage = rtdb_server::multi::observed_domain_storage(configuration, &identity.scope(), stamps, memory, erasure_observer, cache)
        .await?
        .with_waker(waker)
        .with_obligation_sink(obligation_sink)
        .with_format_gate(gate);
    Ok(Arc::new(DomainResidences { storage, keepers: Some(keepers.clone()), signer: Some(identity.signer()) }))
}

/// The restore drill's residences (SPEC §5.11 step 6): scratch installs only.
/// The reconciler has no keepers handle of its own, so its scratch installs
/// read the archive through storage and never reach a keeper.
pub async fn scratch_residences(configuration: &NodeConfiguration, identity: &NodeIdentity, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn Residences>> {
    let storage = rtdb_server::multi::domain_storage(configuration, &identity.scope(), Arc::new(NoStamps), memory, None).await?;
    Ok(Arc::new(DomainResidences { storage, keepers: None, signer: None }))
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
        let log = self.log(inc).ok_or_else(|| {
            rtdb_types::Anomaly::incorrect("rtdb.multi/no-keepers", "A scratch residence cannot open a writer")
        })?;
        // TODO(r4-api): `DomainStorage::residence` still takes a keepers `LogHandle` and an epoch; the writer's seat
        // comes from `MultiDatabase::open_writer(Won)`, so epoch 0, as storage's seated tests do.
        self.storage.residence(inc.0, log, Epoch(0), signer).await
    }

    async fn newest_root(&self, inc: Inc) -> Result<Option<rtdb_db::ColdImage>> {
        // TODO(r4-api): `rtdb_db::newest_root(store, db)` needs the domain's object store, which `DomainStorage` does
        // not expose; storage to add `DomainStorage::newest_root(db) -> Option<ColdImage>`.
        Err(rtdb_types::Anomaly::unsupported("rtdb.multi/r4-api", format!("{inc}: the newest root is not readable through DomainStorage yet")))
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
