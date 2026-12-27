//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! domain's opener (`rtdb_writer::DatabaseOpener`) and collection ([`DomainCollection`]), which the process
//! assembles with `rtdb_host::process::node_domain`. A writer's seat comes from its own CAS on the head register
//! (`SeatLifecycle::open_writer(Won)`), never from a keeper grant.

#[path = "databases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod databases_step;

use std::sync::Arc;

use rtdb_cell_bridge::writer_ports::WriterPorts;
use rtdb_maintenance::jobs::{DomainJobs, JobReply, JobRequest, JobWorkers, Renewals, request_job};
use rtdb_writer::{DatabaseOpener, PoolPorts, WriterHandle};
use rtdb_store::register::{Cell, Pool};
use {rtdb_domain::storage_domain::StorageDomain, rtdb_keys::keyrings::LeaseClock};
use rtdb_erasure::DomainCollection;
use rtdb_cell_due::due_store::DueStore;
use rtdb_cell_membership::membership::{Membership, WorkerPeer};
use rtdb_identity::network_caps::{Job, MemberDialer};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::NodeId};

use rtdb_value::coord::DatabaseId;

/// The name the node's catalog attaches a database id under, and the key `rank` orders candidates by: its simple hex.
pub fn catalog_name(db_id: DatabaseId) -> String {
    let mut name = String::with_capacity(databases_step::catalog_width(db_id.0.len()));
    name.extend(db_id.0.into_iter().flat_map(|byte| {
        let (high, low) = databases_step::catalog_pair(byte);
        [char::from(high), char::from(low)]
    }));
    name
}

/// What the node needs from storage to build and dispose of databases.
#[async_trait::async_trait]
pub trait WriterDatabases: Send + Sync {
    /// A database over `db_id`'s storage, not yet seated: `WriterHandle::open_writer` seats it on a head this node won.
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// A database over `db_id` that never writes: a cold restore's, a cold fork's and the drill's.
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// The domain's opener, through which the node opens readers at a head.
    fn opener(&self) -> &DatabaseOpener;
    /// The domain's collection: the node collects, disposes and erases through it.
    fn collection(&self) -> &DomainCollection;
    /// The domain's job planning, which the node dispatches its writers' jobs over.
    fn jobs(&self) -> &Arc<DomainJobs>;
    /// The pool membership shared with the format gate.
    fn membership(&self) -> Option<Arc<Membership>>;
}

/// A node's databases over the opener, collection and jobs the process assembled for its pool's storage domain.
pub fn writer_databases(
    opener: DatabaseOpener, collection: Arc<DomainCollection>, jobs: Arc<DomainJobs>,
    membership: Arc<Membership>,
) -> Arc<dyn WriterDatabases> {
    Arc::new(DomainDatabases { opener, collection, jobs, membership })
}

/// The pool's ports a node's writers are opened with:
/// - they report what a commit owes and arm Amendment 7 row deadlines through Pass C's `DueReporter`
///   (`cell::due_runner::CellDueReporter`) and stage row-deadline pages in the shared registers;
/// - they advance each database's masking mark in `registers` before acknowledging an erase or revocation, which every
///   database of a descendant reads in place of listing the ledgers, held for `lease`'s key lease;
/// - they honour the census read fence the control records serve;
/// - they drop a segment that every keeper lost once the operator recorded the destroyed stores.
pub fn pool_ports(
    registers: &DueStore, cell: &Cell, pool: &Pool, node: &rtdb_store::register::NodeId, domain: &StorageDomain,
    lease: Arc<dyn LeaseClock>,
) -> PoolPorts {
    PoolPorts {
        due_reporter: Some(rtdb_cell_due::due_runner::CellDueReporter::new(registers.clone(), cell.clone(), pool.clone(), node.as_str())),
        masking_marks: Some(rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            registers.directory().shared().clone(), domain.as_str().to_owned(), lease,
        )),
        census_fence_reader: Some(census_fence_reader(registers.control_records())),
        reservation_policy: rtdb_writer::ReservationPolicy::Controlled(Arc::new(WriterPorts::new(registers.control_records()))),
        row_deadline_store: Some(registers.deadlines().clone()),
        fence_registers: None,
        principal_revocations: Some(Arc::new(WriterPorts::new(registers.control_records()))),
        // The serving host injects the cell's grant-root observation (`rtdb_host::process::node_domain`).
        admission_roots: None,
        // The serving host injects the pool's recorder, which needs the pool's logs.
        equivocations: None,
        destroyed_stores: Arc::new(crate::disposal::RecordedStores::new(registers.control_records(), cell.clone())),
    }
}

/// The cell's terminal decisions, as its domain's collection asks whether one retains a database's root.
pub fn terminal_retention(registers: &DueStore, cell: Cell) -> Arc<dyn rtdb_erasure::TerminalRetentionReader> {
    Arc::new(CellTerminalRetentionReader { registers: registers.clone(), cell })
}

struct CellTerminalRetentionReader {
    registers: DueStore,
    cell: Cell,
}

#[async_trait::async_trait]
impl rtdb_erasure::TerminalRetentionReader for CellTerminalRetentionReader {
    async fn retains_terminal_root(&self, database: uuid::Uuid, through: u64) -> Result<bool> {
        Ok(rtdb_log::terminal_register::TerminalRegisters::new(self.registers.directory().shared()).terminal(&self.cell, rtdb_store::register::Db(database)).await?
            .is_some_and(|kept| kept.value.retain_until.is_some()
                && kept.value.record.replay().is_some_and(|decision| decision.expected.position == through)))
    }
}

struct DomainDatabases {
    opener: DatabaseOpener,
    collection: Arc<DomainCollection>,
    jobs: Arc<DomainJobs>,
    membership: Arc<Membership>,
}

#[async_trait::async_trait]
impl WriterDatabases for DomainDatabases {
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.writer_database(db_id.uuid()).await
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

    fn membership(&self) -> Option<Arc<Membership>> { Some(self.membership.clone()) }
}

/// Jobs reach live workers of the writer's pool under mutual TLS.
pub struct MemberWorkers {
    dialer: MemberDialer<Job>,
    membership: Arc<Membership>,
    wall: Arc<dyn logkeeper_effects::WallClock>,
}

impl MemberWorkers {
    pub fn new(
        dialer: MemberDialer<Job>,
        membership: Arc<Membership>,
        wall: Arc<dyn logkeeper_effects::WallClock>,
    ) -> Self {
        Self { dialer, membership, wall }
    }

    fn worker_peers(&self) -> Vec<WorkerPeer> {
        self.membership.resolve_workers(&self.dialer.scope(), rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()))
    }

    async fn request_to(&self, worker: &WorkerPeer, request: &JobRequest, renewals: &mut Renewals<'_>) -> Result<JobReply> {
        let mut channel = self.dialer.open(worker.target()).await.map_err(worker_unreachable)?;
        if !self.membership.still_routes_worker(worker, rtdb_cell_registers::timing::wall_millis(self.wall.as_ref())) {
            return Err(worker_unreachable(format!("Worker {} no longer matches the published membership", worker.node())));
        }
        let reply = request_job(&mut channel, request, renewals).await;
        channel.check_live().map_err(worker_unreachable)?;
        reply
    }
}

#[async_trait::async_trait]
impl JobWorkers for MemberWorkers {
    async fn workers(&self, _domain: &StorageDomain) -> Result<Vec<NodeId>> {
        Ok(self.worker_peers().iter().map(WorkerPeer::node).collect())
    }

    async fn request(
        &self, worker: NodeId, request: &JobRequest, renewals: &mut Renewals<'_>, cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<JobReply> {
        let member = self.worker_peers().into_iter().find(|member| {
            databases_step::selected_worker(member.node().as_uuid().as_u128(), worker.as_uuid().as_u128())
        })
            .ok_or_else(|| worker_unreachable(format!("Worker {worker} is absent from the live pool membership")))?;
        tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(Anomaly::from_code(rtdb_unit_store::errors::MAINTENANCE_CLOSED, "Maintenance scope ended")),
            result = self.request_to(&member, request, renewals) => result,
        }
    }
}

fn worker_unreachable(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::WORKER_UNREACHABLE, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::atomic::{AtomicI64, AtomicUsize, Ordering}, time::Duration};
    use rtdb_identity::{
        NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority,
        network_caps::{self as network, JobClient, JobServer, MemberContext},
    };
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobRoot, serve_connection};
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use rtdb_value::{id::TableRef, timestamp::Timestamp};
    use tokio_util::sync::CancellationToken;

    fn unrenewed() -> Renewals<'static> { Renewals::none(rtdb_effects::system::monotonic()) }

    struct Unoffered<'a>(&'a AtomicUsize);

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered<'_> {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<rtdb_catalog::PublishRecord>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_job_frame_requires_the_selected_worker_and_fresh_membership() {
        use rtdb_cell_registers::records::{MemberRecord, MemberRole};
        let now = rtdb_effects::system::wall().now();
        let micros = Arc::new(AtomicI64::new(now.as_micros()));
        let wall = rtdb_effects::manual::SharedWall::over(micros.clone());
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall.clone(), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let scope = PoolAddress::new("cell", "pool").unwrap();
        let issue = |node| authority.caller(NodeSubject::member(node, scope.clone()));
        let writer_id = NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let worker_id = NodeId::new(uuid::Uuid::from_u128(2)).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let writer = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &issue(writer_id), authority.trust(), now).await.unwrap();
        let worker = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &issue(worker_id), authority.trust(), now).await.unwrap();
        let net: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let address = "worker.test:7000";
        let listener = net.bind(NetAddress::memory(address)).await.unwrap();
        let jobs = network::bind(JobServer, &net, &MemberContext { identity: worker, wall: wall.clone() }).unwrap();
        let cancel = CancellationToken::new();
        let dispatched = Arc::new(AtomicUsize::new(0));
        let route = jobs.route({
            let dispatched = Arc::clone(&dispatched);
            let cancel = cancel.clone();
            move |mut channel| {
                let dispatched = Arc::clone(&dispatched);
                let cancel = cancel.clone();
                async move {
                    let builder = Unoffered(&dispatched);
                    serve_connection(&mut channel, |channel| channel.check_live(), &builder, &cancel).await.unwrap();
                }
            }
        });
        let serving = tokio::spawn(network::serve_member_routes(listener, Arc::default(), vec![route], net.monotonic().clone(), cancel.clone()));

        let pool = Pool::new("pool");
        let now = wall.now().as_millis();
        let refresh_by = now + 1_000;
        let advertised = |node: NodeId| MemberRecord {
            node: rtdb_store::register::NodeId::new(node.to_string()),
            role: MemberRole::Worker {
                addr: address.into(), serves_cache: false, cache: None, schemas: Default::default(), draining: false,
            },
            instance: Default::default(), revision: None, zone: "zone".into(),
            expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
        };
        let membership = Arc::new(Membership::default());
        let publish = |version, updated, refresh, member| {
            let current = membership.pool(&pool);
            membership.install_fixture(&pool, current.as_deref(), rtdb_cell_membership::membership::PoolView::published(&pool,
                version, updated, refresh, vec![advertised(member)],
            ));
        };
        let dialer = network::bind(JobClient, &net, &MemberContext { identity: writer, wall: wall.clone() }).unwrap();
        let workers = MemberWorkers::new(dialer, membership.clone(), wall);
        let request = JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            held: Default::default(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        publish(1, now, refresh_by, writer_id);
        assert_eq!(workers.request(writer_id, &request, &mut unrenewed(), &cancel).await.unwrap_err().code, rtdb_cell_registers::errors::WORKER_UNREACHABLE);

        publish(2, now, refresh_by, worker_id);
        let [selected]: [WorkerPeer; 1] = membership.resolve_workers(&scope, now).try_into().ok().unwrap();
        assert_eq!(selected.node(), worker_id);
        micros.store(refresh_by * 1_000, Ordering::SeqCst);
        assert!(workers.worker_peers().is_empty());
        publish(3, refresh_by, now + 60_000, worker_id);
        assert_eq!(workers.request_to(&selected, &request, &mut unrenewed()).await.unwrap_err().code, rtdb_cell_registers::errors::WORKER_UNREACHABLE);
        let domain = StorageDomain::new("pool").unwrap();
        assert_eq!(workers.workers(&domain).await.unwrap(), [worker_id]);
        assert!(matches!(workers.request(worker_id, &request, &mut unrenewed(), &cancel).await.unwrap(), JobReply::NotOffered));
        cancel.cancel();
        serving.await.unwrap().unwrap();
        assert_eq!(dispatched.load(Ordering::SeqCst), 1);
    }
}

/// Bind the writer's census fence to the same control records as the cell.
pub fn census_fence_reader(records: rtdb_cell_registers::records::ControlRecords) -> Arc<dyn rtdb_writer::CensusFenceReader> {
    Arc::new(WriterPorts::new(records))
}
