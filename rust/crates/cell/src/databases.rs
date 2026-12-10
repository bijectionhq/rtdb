//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! domain's opener (`rtdb_writer::DatabaseOpener`) and collection ([`DomainCollection`]), which the process
//! assembles with `rtdb_host::process::node_domain`. A writer's seat comes from its own CAS on the head register
//! (`SeatLifecycle::open_writer(Won)`), never from a keeper grant.

use std::sync::Arc;

use rtdb_fold_persisted::placed_roots::{ColdImage};
use rtdb_maintenance::jobs::DomainJobs;
use rtdb_writer::{DatabaseOpener, PoolPorts, WriterHandle};
use rtdb_store::register::{Cell, Pool};
use rtdb_unit_store::{crypt::StorageDomain, keyrings::LeaseClock};
use crate::erasure_bridge::DomainCollection;
use crate::registers::Registers;
use crate::membership::Membership;
use rtdb_identity::{NodeIdentity, PeerPolicy};
use rtdb_value::error::Result;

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
    /// The domain's opener, through which the node opens readers at a head.
    fn opener(&self) -> &DatabaseOpener;
    /// The domain's collection: the node collects, disposes and erases through it.
    fn collection(&self) -> &DomainCollection;
    /// The domain's job planning, which the node dispatches its writers' jobs over.
    fn jobs(&self) -> &Arc<DomainJobs>;
    /// The pool's worker list, shared with the format gate; `None` reads one of the agent's own.
    fn workers(&self) -> Option<Arc<MemberWorkers>> { None }
}

/// A node's databases over the opener, collection and jobs the process assembled for its pool's storage domain.
pub fn writer_databases(
    opener: DatabaseOpener, collection: Arc<DomainCollection>, jobs: Arc<DomainJobs>, pool: &Pool,
    membership: Arc<Membership>,
) -> Arc<dyn WriterDatabases> {
    let workers = MemberWorkers::new(membership, pool.clone(), Arc::clone(&opener.settings().wall));
    Arc::new(DomainDatabases { opener, collection, jobs, workers })
}

/// The pool's ports a node's writers are opened with:
/// - they report what a commit owes and arm Amendment 7 row deadlines through Pass C's `DueReporter`
///   (`cell::due_runner::CellDueReporter`) and stage row-deadline pages in the shared registers;
/// - they advance each database's masking mark in `registers` before acknowledging an erase or revocation, which every
///   database of a descendant reads in place of listing the ledgers, held for `lease`'s key lease;
/// - they honour the census read fence the control records serve.
pub fn pool_ports(
    registers: &Registers, pool: &Pool, node: &rtdb_store::register::NodeId, domain: &StorageDomain,
    lease: Arc<dyn LeaseClock>,
) -> PoolPorts {
    PoolPorts {
        due_reporter: Some(crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), node.as_str())),
        masking_marks: Some(rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            registers.shared().clone(), domain.as_str().to_owned(), lease,
        )),
        census_fence_reader: Some(Arc::new(registers.control_records())),
        row_deadline_store: Some(registers.shared().objects().clone()),
        shard_node: Some(node.as_str().to_owned()),
    }
}

/// The cell's terminal decisions, as its domain's collection asks whether one retains a database's root.
pub fn terminal_retention(registers: &Registers, cell: Cell) -> Arc<dyn crate::erasure_bridge::TerminalRetentionReader> {
    Arc::new(CellTerminalRetentionReader { registers: registers.clone(), cell })
}

struct CellTerminalRetentionReader {
    registers: Registers,
    cell: Cell,
}

#[async_trait::async_trait]
impl crate::erasure_bridge::TerminalRetentionReader for CellTerminalRetentionReader {
    async fn retains_terminal_root(&self, database: uuid::Uuid, through: u64) -> Result<bool> {
        Ok(self.registers.shared().terminals().terminal(&self.cell, rtdb_store::register::Db(database)).await?
            .is_some_and(|kept| kept.value.retain_until.is_some()
                && kept.value.record.replay().is_some_and(|decision| decision.expected.position == through)))
    }
}

struct DomainDatabases {
    opener: DatabaseOpener,
    collection: Arc<DomainCollection>,
    jobs: Arc<DomainJobs>,
    workers: Arc<MemberWorkers>,
}

#[async_trait::async_trait]
impl WriterDatabases for DomainDatabases {
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.writer_database(db_id.uuid()).await
    }

    async fn newest_root(&self, db_id: DatabaseId) -> Result<Option<ColdImage>> {
        self.opener.newest_root(db_id.uuid()).await
    }

    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.reader_database(db_id.uuid()).await
    }

    fn opener(&self) -> &DatabaseOpener {
        &self.opener
    }

    fn collection(&self) -> &DomainCollection {
        &self.collection
    }

    fn jobs(&self) -> &Arc<DomainJobs> {
        &self.jobs
    }

    fn workers(&self) -> Option<Arc<MemberWorkers>> { Some(Arc::clone(&self.workers)) }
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
    async fn workers(&self, _domain: &StorageDomain) -> Result<Vec<(rtdb_value::names::NodeId, std::net::SocketAddr)>> {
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
pub fn worker_client_tls(identity: &NodeIdentity) -> Result<Arc<rustls::ClientConfig>> {
    identity.client_config(PeerPolicy::Pool(identity.scope()))
}
