//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! storage entry points (`rtdb_writer::DomainStorage`, which the process opens
//! with `rtdb_host::process::domain_storage`), which own objects, keys, install
//! and disposal. A writer's seat comes from its own CAS on the head register
//! (`SeatLifecycle::open_writer(Won)`), never from a keeper grant.

use std::sync::Arc;

use rtdb_fold_persisted::placed_roots::{ColdImage};
use rtdb_fold_persisted::placed_roots::ParentRoots;
use rtdb_writer::{DomainStorage, WriterHandle};
use rtdb_store::register::{Cell, Domain, Pool};
use crate::registers::Registers;
use crate::membership::Membership;
use rtdb_identity::{NodeIdentity, PeerPolicy};
use rtdb_value::error::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use rtdb_value::coord::DatabaseId;

/// What the node needs from storage to build and dispose of databases.
#[async_trait::async_trait]
pub trait WriterDatabases: Send + Sync {
    /// A database over `db_id`'s storage, not yet seated: `WriterHandle::open_writer` seats it on a head this node won.
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// A database over `db_id` that never writes: a cold restore's, a cold fork's and the drill's.
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// The newest root object of `db_id` (`rtdb_fold_persisted::placed_roots::newest_root`), from which a failover or a move opens.
    async fn newest_root(&self, db_id: DatabaseId) -> Result<Option<ColdImage>>;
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
/// - report what a commit owes and arm Amendment 7 row deadlines through Pass C's `DueReporter`
///   (`cell::due_runner::CellDueReporter`, via `DomainStorage::with_due_reporter`);
/// - advance each database's masking mark in `registers` before acknowledging an erase or revocation, which every
///   database of a descendant reads in place of listing the ledgers (`DomainStorage::with_masking_marks`).
pub fn writer_databases(
    storage: DomainStorage, identity: &NodeIdentity, registers: &Registers, pool: &Pool,
    parent_roots: Option<Arc<ParentRoots>>,
    own_log: rtdb_log::PoolLog,
    membership: Arc<Membership>,
) -> Arc<dyn WriterDatabases> {
    let node = rtdb_store::register::NodeId::new(identity.node().to_string());
    let workers = MemberWorkers::new(membership, pool.clone(), Arc::clone(&storage.options().wall));
    let cell = Cell::new(own_log.scope.cell.as_str());
    let storage = writer_storage(storage, registers, cell, pool, &node);
    let storage = match parent_roots {
        Some(roots) => storage.with_parent_roots(roots),
        None => storage,
    };
    Arc::new(DomainDatabases { storage, workers })
}

struct CellTerminalRetentionReader {
    registers: Registers,
    cell: Cell,
}

#[async_trait::async_trait]
impl rtdb_writer::TerminalRetentionReader for CellTerminalRetentionReader {
    async fn retains_terminal_root(&self, database: uuid::Uuid, through: u64) -> Result<bool> {
        Ok(self.registers.shared().terminals().terminal(&self.cell, rtdb_store::register::Db(database)).await?
            .is_some_and(|kept| kept.value.retain_until.is_some()
                && kept.value.record.replay().is_some_and(|decision| decision.expected.position == through)))
    }
}

/// Installs the pool's Pass C due reporter, row-deadline object store, and control-plane readers in a writer's storage.
pub fn writer_storage(
    storage: DomainStorage, registers: &Registers, cell: Cell, pool: &Pool, node: &rtdb_store::register::NodeId,
) -> DomainStorage {
    let due_reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), node.as_str());
    storage.with_due_reporter(due_reporter)
        .with_masking_marks(registers.shared().clone())
        .with_row_deadline_store(registers.shared().objects().clone())
        .with_census_fence_reader(Arc::new(registers.control_records()))
        .with_terminal_retention_reader(Arc::new(CellTerminalRetentionReader { registers: registers.clone(), cell }))
        .with_reclaim_registers(registers.shared().clone())
}

/// A worker's job service: compaction jobs from the pool's writers, over the
/// worker's verified listener. Only `node` certificates of the cell may send
/// jobs (OD-SP14). Workers never collect: their role cannot delete, so the
/// domain's nodes do (`agent::disposal`). When `storage` was opened over the worker's own disk cache, jobs read their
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
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.storage.writer_database(db_id.uuid()).await
    }

    async fn newest_root(&self, db_id: DatabaseId) -> Result<Option<ColdImage>> {
        self.storage.newest_root(db_id.uuid()).await
    }

    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.storage.reader_database(db_id.uuid()).await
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
        let tls = identity.server_config(PeerPolicy::Pool(identity.scope()))?;
        self.storage.serve_jobs(listener, tls, cancellation).await
    }
}

/// How long a node reuses its pool's worker list before listing `member/` again.
/// The pool's workers in its published membership version.
pub struct MemberWorkers {
    pub(crate) wall: Arc<dyn rtdb_effects::WallClock>,
    membership: Arc<Membership>,
    pool: Pool,
}

impl MemberWorkers {
    pub fn new(membership: Arc<Membership>, pool: Pool, wall: Arc<dyn rtdb_effects::WallClock>) -> Arc<Self> {
        Arc::new(Self { membership, pool, wall })
    }

    pub fn membership(&self) -> &Arc<Membership> { &self.membership }
}

#[async_trait::async_trait]
impl rtdb_maintenance::jobs::WorkerDirectory for MemberWorkers {
    async fn workers(&self, _domain: &rtdb_writer::DomainId) -> Result<Vec<(rtdb_value::names::NodeId, std::net::SocketAddr)>> {
        let now = self.wall.now().as_millis().max(0);
        let Some(snapshot) = self.membership.pool(&self.pool) else { return Ok(Vec::new()); };
        Ok(snapshot.workers.iter()
            .filter(|record| record.is_worker(now))
            .filter_map(|record| {
                let node = uuid::Uuid::parse_str(record.node.as_str()).ok().and_then(|id| rtdb_value::names::NodeId::new(id).ok())?;
                let addr = record.addr().parse().ok()?;
                Some((node, addr))
            })
            .collect())
    }
}

/// The writer's TLS client for job dispatch: presents the node certificate and
/// admits only certificates of the node's own pool, as the worker admits the writer.
/// Which members of the pool are workers is the registers' to say (`MemberWorkers`).
pub fn worker_client_tls(identity: &NodeIdentity) -> Result<Arc<tokio_rustls::rustls::ClientConfig>> {
    identity.client_config(PeerPolicy::Pool(identity.scope()))
}
