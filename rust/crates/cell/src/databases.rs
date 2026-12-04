//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_writer::DomainStorage`, which the process opens
//! with `rtdb_host::domain::domain_storage`), which own objects, keys, install
//! and disposal. A writer's seat comes from its own CAS on the head register
//! (`SeatLifecycle::open_writer(Won)`), never from a keeper grant.

use std::sync::Arc;

use rtdb_store::directory::log_ended::LogEnded;
use rtdb_index::placed_roots::{ColdImage};
use rtdb_writer::parent_roots::ParentRoots;
use rtdb_writer::{DomainStorage, MultiDatabase};
use rtdb_store::directory::{Domain, Pool, Registers};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::member::{MemberKey, MemberRecord, MemberRole};
use rtdb_identity::{NodeIdentity, admit_pool};
use rtdb_types::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use rtdb_types::lineage::LineageDbId;

/// What the node needs from storage to build and dispose of databases.
#[async_trait::async_trait]
pub trait WriterDatabases: Send + Sync {
    /// A database over `db_id`'s storage, not yet seated: `SeatLifecycle::open_writer` seats it on a head this node won.
    async fn writer_database(&self, db_id: LineageDbId) -> Result<MultiDatabase>;
    /// A database over `db_id` that never writes: a cold restore's, a cold fork's and the drill's.
    async fn reader_database(&self, db_id: LineageDbId) -> Result<MultiDatabase>;
    /// Disposal by reachability of the database whose log `ended`. Idempotent.
    async fn dispose(&self, ended: LogEnded) -> Result<()>;
    /// The newest root object of `db_id` (`rtdb_index::placed_roots::newest_root`), from which a failover or a move opens.
    async fn newest_root(&self, db_id: LineageDbId) -> Result<Option<ColdImage>>;
    /// The storage domain itself: the node collects it and dispatches its writers' jobs over it.
    fn storage(&self) -> &DomainStorage;
    /// The pool's worker list, shared with the format gate; `None` reads one of the agent's own.
    fn workers(&self) -> Option<Arc<MemberWorkers>> { None }
}

/// Storage's job service, served on the worker's verified listener.
#[async_trait::async_trait]
pub trait JobService: Send + Sync {
    /// The storage domain the jobs are for.
    fn domain(&self) -> Domain;
    async fn serve(&self, listener: TcpListener, identity: NodeIdentity, cancellation: CancellationToken) -> Result<()>;
}

/// A node's databases, built once the serving node is open. Its writers:
/// - arm what a commit owes before acknowledging it, through `obligation_sink` (`cell::timers::TimerSink`, as
///   `DomainStorage::with_obligation_sink`);
/// - advance each database's masking mark in `registers` before acknowledging an erase or revocation, which every
///   database of a descendant reads in place of listing the ledgers (`DomainStorage::with_masking_marks`);
/// - raise a log's format floor only once every node of its ring neighbourhood and every worker of the pool reads it
///   (`format_gate::PoolFormatGate`, as `DomainStorage::with_format_gate`), from the same worker list job dispatch
///   reads (`MemberWorkers`).
///
/// Its collection judges history pins on a fresh witness round of `own_log`, the node's log of its own pool
/// (`rtdb_log::KeeperWitness`, as `DomainStorage::with_collection_witnesses`), so a parked database's expired pin lets its
/// roots go without waking it.
pub fn writer_databases(
    storage: DomainStorage, identity: &NodeIdentity, registers: &Registers, pool: &Pool,
    obligation_sink: Arc<dyn rtdb_store::directory::obligations::ObligationSink>,
    parent_roots: Option<Arc<ParentRoots>>,
    own_log: rtdb_log::PoolLog,
) -> Arc<dyn WriterDatabases> {
    // A witness round names no database: the pool's clock, scope and verifier are all it reads.
    let witnesses = Arc::new(rtdb_log::KeeperWitness::new(&own_log.database(uuid::Uuid::nil())));
    let node = rtdb_store::directory::NodeId::new(identity.node().to_string());
    let workers = MemberWorkers::new(registers.clone(), pool.clone(), storage.options().runtime_clock);
    let gate = crate::format_gate::PoolFormatGate::new(registers.clone(), pool.clone(), node, Arc::clone(&workers));
    let storage = storage
        .with_obligation_sink(obligation_sink)
        .with_masking_marks(registers.clone())
        .with_quarantine_registers(registers.clone())
        .with_format_gate(gate)
        .with_collection_witnesses(witnesses);
    let storage = match parent_roots {
        Some(roots) => storage.with_parent_roots(roots),
        None => storage,
    };
    Arc::new(DomainDatabases { storage, workers })
}

/// A worker's job service: compaction jobs from the pool's writers, over the
/// worker's verified listener. Only `node` certificates of the cell may send
/// jobs (OD-SP14). Workers never collect: their role cannot delete, so the
/// domain's nodes do (`agent::collect`). When `storage` was opened over the worker's own disk cache, jobs read their
/// inputs through it and the zone's peers.
pub fn jobs(storage: DomainStorage) -> Arc<dyn JobService> {
    Arc::new(Jobs { storage })
}

struct DomainDatabases {
    storage: DomainStorage,
    workers: Arc<MemberWorkers>,
}

#[async_trait::async_trait]
impl WriterDatabases for DomainDatabases {
    async fn writer_database(&self, db_id: LineageDbId) -> Result<MultiDatabase> {
        self.storage.writer_database(db_id.0).await
    }

    async fn newest_root(&self, db_id: LineageDbId) -> Result<Option<ColdImage>> {
        self.storage.newest_root(db_id.0).await
    }

    async fn reader_database(&self, db_id: LineageDbId) -> Result<MultiDatabase> {
        self.storage.reader_database(db_id.0).await
    }

    async fn dispose(&self, ended: LogEnded) -> Result<()> {
        self.storage.dispose(ended).await
    }

    fn storage(&self) -> &DomainStorage {
        &self.storage
    }

    fn workers(&self) -> Option<Arc<MemberWorkers>> { Some(Arc::clone(&self.workers)) }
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
        let tls = identity.server_config(admit_pool(identity.scope()))?;
        self.storage.serve_jobs(listener, tls, cancellation).await
    }
}

/// How long a node reuses its pool's worker list before listing `member/` again.
const WORKERS_FRESH: std::time::Duration = std::time::Duration::from_secs(5);

/// The pool's workers as `member/<pool>/` holds them, read for `rtdb_writer::JobDispatcher` and for the format gate
/// (`format_gate::PoolFormatGate`), cached for `WORKERS_FRESH`. Member keys do not name a role, so it is the one reader
/// of the whole pool, and the node's job dispatch and format gate share it. A worker belongs to one pool and serves
/// that pool's storage domain, so the domain a dispatch names is the pool's. The list is a hint: two writers may route
/// one job differently, which is safe because a worker's output takes effect only through the writer's own `Publish`.
pub struct MemberWorkers {
    pub(crate) clock: &'static dyn rtdb_types::HostClock,
    registers: Registers,
    pool: Pool,
    /// Every worker record of the pool, draining or expired included, and when they were read.
    cache: parking_lot::Mutex<Option<WorkersRead>>,
}

/// The pool's worker records and when they were read.
type WorkersRead = (std::time::Instant, Vec<(MemberKey, MemberRecord)>);

impl MemberWorkers {
    pub fn new(registers: Registers, pool: Pool, clock: &'static dyn rtdb_types::HostClock) -> Arc<Self> {
        Arc::new(Self { registers, pool, clock, cache: parking_lot::Mutex::default() })
    }

    /// Every worker record of the pool, as the last listing within `WORKERS_FRESH` found them.
    pub async fn records(&self) -> Result<Vec<(MemberKey, MemberRecord)>> {
        if let Some((at, workers)) = self.cache.lock().as_ref()
            && self.clock.runtime_now().saturating_duration_since(*at) < WORKERS_FRESH
        {
            return Ok(workers.clone());
        }
        let workers: Vec<_> = self.registers.members().members(&self.pool).await?
            .into_iter()
            .filter(|(_, record)| record.role == MemberRole::Worker)
            .collect();
        *self.cache.lock() = Some((self.clock.runtime_now(), workers.clone()));
        Ok(workers)
    }
}

#[async_trait::async_trait]
impl rtdb_writer::WorkerDirectory for MemberWorkers {
    /// The workers serving and unexpired by this node's clock.
    async fn workers(&self, _domain: &rtdb_writer::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> {
        let now = self.clock.unix_millis();
        Ok(self.records().await?
            .into_iter()
            .filter(|(_, record)| record.is_worker(now))
            .filter_map(|(key, record)| {
                let node = uuid::Uuid::parse_str(key.node.as_str()).ok().map(rtdb_identity::NodeId)?;
                let addr = record.addr.parse().ok()?;
                Some((node, addr))
            })
            .collect())
    }
}

/// The writer's TLS client for job dispatch: presents the node certificate and
/// admits only certificates of the node's own pool, as the worker admits the writer.
/// Which members of the pool are workers is the registers' to say (`MemberWorkers`).
pub fn worker_client_tls(identity: &NodeIdentity) -> Result<Arc<tokio_rustls::rustls::ClientConfig>> {
    identity.client_config(admit_pool(identity.scope()))
}
