//! Where a node's databases come from: the storage domain of its pool (SPEC
//! §2 P2, P5). Everything here is glue from the control plane's ports to the
//! domain's opener (`rtdb_writer::DatabaseOpener`) and collection ([`DomainCollection`]), which the process
//! assembles with `rtdb_host::process::node_domain`. A writer's seat comes from its own CAS on the head register
//! (`SeatLifecycle::open_writer(Won)`), never from a keeper grant.

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::durable_roots::{ColdImage};
use rtdb_maintenance::jobs::{DomainJobs, JobReply, JobRequest, JobWorkers, request_job};
use rtdb_net::{Network, dial_name, timeout};
use rtdb_writer::{DatabaseOpener, PoolPorts, WriterHandle};
use rtdb_store::register::{Cell, Pool};
use {rtdb_keys::StorageDomain, rtdb_unit_store::keyrings::LeaseClock};
use crate::erasure_bridge::DomainCollection;
use crate::registers::Registers;
use crate::membership::{Membership, WorkerPeer};
use rtdb_identity::{NodeIdentity, PeerPolicy, PoolAddress};
use rtdb_value::{error::{Anomaly, Result}, names::NodeId};

use rtdb_value::coord::DatabaseId;

/// What the node needs from storage to build and dispose of databases.
#[async_trait::async_trait]
pub trait WriterDatabases: Send + Sync {
    /// A database over `db_id`'s storage, not yet seated: `WriterHandle::open_writer` seats it on a head this node won.
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// A database over `db_id` that never writes: a cold restore's, a cold fork's and the drill's.
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle>;
    /// The newest root object of `db_id` (`rtdb_fold_persisted::durable_roots::newest_root`), from which a failover or a move opens.
    async fn newest_root(&self, db_id: DatabaseId) -> Result<Option<ColdImage>>;
    /// The domain's opener, through which the node opens readers at a head.
    fn opener(&self) -> &DatabaseOpener;
    /// The domain's collection: the node collects, disposes and erases through it.
    fn collection(&self) -> &DomainCollection;
    /// The domain's job planning, which the node dispatches its writers' jobs over.
    fn jobs(&self) -> &Arc<DomainJobs>;
    /// The pool membership shared with the format gate.
    fn membership(&self) -> Option<Arc<Membership>> { None }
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
/// - they honour the census read fence the control records serve.
pub fn pool_ports(
    registers: &Registers, pool: &Pool, node: &rtdb_store::register::NodeId, domain: &StorageDomain,
    lease: Arc<dyn LeaseClock>,
) -> PoolPorts {
    PoolPorts {
        due_reporter: Some(crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), node.as_str())),
        masking_marks: Some(rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            registers.shared().clone(), domain.as_str().to_owned(), lease,
        )),
        census_fence_reader: Some(Arc::new(registers.control_records())),
        reservation_limits: Some(Arc::new(registers.control_records())),
        row_deadline_store: Some(registers.shared().objects().clone()),
        fence_registers: Some(Arc::new(crate::fences::HostedFenceRegisters::new(registers.shared().objects().clone()))),
        principal_revocations: Some(Arc::new(registers.control_records())),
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
    membership: Arc<Membership>,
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

    fn membership(&self) -> Option<Arc<Membership>> { Some(self.membership.clone()) }
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Jobs reach live workers of the writer's pool under mutual TLS.
pub struct MemberWorkers {
    network: Arc<dyn Network>,
    membership: Arc<Membership>,
    scope: PoolAddress,
    wall: Arc<dyn rtdb_effects::WallClock>,
    tls: Arc<rustls::ClientConfig>,
    trust: rtdb_identity::Trust,
}

impl MemberWorkers {
    pub fn new(
        network: Arc<dyn Network>,
        membership: Arc<Membership>,
        identity: &NodeIdentity,
        wall: Arc<dyn rtdb_effects::WallClock>,
    ) -> Result<Self> {
        let scope = identity.scope();
        crate::peer::own_pool(&scope)?;
        let tls = identity.client_config(PeerPolicy::Pool(scope.clone()))?;
        Ok(Self { network, membership, scope, wall, tls, trust: identity.trust().clone() })
    }

    fn worker_peers(&self) -> Vec<WorkerPeer> {
        self.membership.resolve_workers(&self.scope, crate::wall_millis(self.wall.as_ref()))
    }

    async fn request_to(&self, worker: &WorkerPeer, request: &JobRequest) -> Result<JobReply> {
        let address = worker.addr();
        let (mut stream, peer) = timeout(self.network.monotonic().as_ref(), CONNECT_TIMEOUT, async {
            let stream = dial_name(self.network.as_ref(), address, CONNECT_TIMEOUT).await?;
            let name = rustls::pki_types::ServerName::try_from("rtdb-peer").expect("valid peer name");
            let stream = stream.secure_client(name, self.tls.clone(), CONNECT_TIMEOUT).await?;
            crate::peer::admit_tls_peer(stream, &self.trust, Arc::clone(&self.wall), rtdb_identity::Usage::Server)
        }).await.ok_or_else(|| worker_unreachable(format!("Connecting to {address} timed out")))?
            .map_err(worker_unreachable)?;
        if !worker.authenticates(&peer, crate::wall_millis(self.wall.as_ref())) {
            return Err(worker_unreachable(format!("Worker {} no longer matches the published membership", worker.node())));
        }
        request_job(&mut stream, request).await
    }
}

#[async_trait::async_trait]
impl JobWorkers for MemberWorkers {
    async fn workers(&self, _domain: &StorageDomain) -> Result<Vec<NodeId>> {
        Ok(self.worker_peers().iter().map(WorkerPeer::node).collect())
    }

    async fn request(&self, worker: NodeId, request: &JobRequest) -> Result<JobReply> {
        let member = self.worker_peers().into_iter().find(|member| member.node() == worker)
            .ok_or_else(|| worker_unreachable(format!("Worker {worker} is absent from the live pool membership")))?;
        self.request_to(&member, request).await
    }
}

fn worker_unreachable(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::WORKER_UNREACHABLE, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_identity::{NodeSubject, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobRoot, serve_connection};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress};
    use rtdb_value::{id::TableRef, timestamp::Timestamp};
    use tokio::io::AsyncReadExt;
    use tokio_util::sync::CancellationToken;

    struct Unoffered;

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<rtdb_catalog::PublishRecord>> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_job_frame_requires_the_selected_worker_and_fresh_membership() {
        use crate::records::{MemberRecord, MemberRole};
        let now = rtdb_effects::system::wall().now();
        let micros = Arc::new(AtomicI64::new(now.as_micros()));
        let wall = rtdb_effects::manual::SharedWall::over(micros.clone());
        let authority = LocalAuthority::new(wall.clone(), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let scope = PoolAddress::new("cell", "pool").unwrap();
        let issue = |node| authority.caller(NodeSubject::member(node, scope.clone()));
        let writer_id = NodeId::new(uuid::Uuid::from_u128(1)).unwrap();
        let worker_id = NodeId::new(uuid::Uuid::from_u128(2)).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let writer = NodeIdentity::obtain(&issue(writer_id), authority.trust(), now).await.unwrap();
        let worker = NodeIdentity::obtain(&issue(worker_id), authority.trust(), now).await.unwrap();
        let net = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let address = "worker.test:7000";
        let mut listener = net.bind(NetAddress::memory(address)).await.unwrap();
        let tls = Acceptance::Tls(worker.server_config(PeerPolicy::Pool(scope.clone())).unwrap());
        let serving = tokio::spawn(async move {
            for _ in 0..2 {
                let mut stream = listener.accept().await.unwrap().secure_server(&tls, CONNECT_TIMEOUT).await.unwrap();
                let mut byte = [0];
                assert_eq!(stream.read(&mut byte).await.unwrap_or(0), 0);
            }
            let mut stream = listener.accept().await.unwrap().secure_server(&tls, CONNECT_TIMEOUT).await.unwrap();
            serve_connection(&mut stream, &Unoffered, &CancellationToken::new()).await.unwrap();
        });

        let pool = Pool::new("pool");
        let now = wall.now().as_millis();
        let refresh_by = now + 1_000;
        let advertised = |node: NodeId| MemberRecord {
            node: rtdb_store::register::NodeId::new(node.to_string()),
            role: MemberRole::Worker {
                addr: address.into(), peer_cache: None, cache: None, schemas: Default::default(), draining: false,
            },
            instance: Default::default(), zone: "zone".into(),
            expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None,
        };
        let membership = Arc::new(Membership::default());
        let publish = |version, updated, refresh, member| {
            let current = membership.pool(&pool);
            membership.replace(&pool, current.as_deref(), Some(crate::membership::PoolView::published(
                version, updated, refresh, vec![advertised(member)],
            )));
        };
        let workers = MemberWorkers::new(net, membership.clone(), &writer, wall).unwrap();
        let request = JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        publish(1, now, refresh_by, writer_id);
        assert_eq!(workers.request(writer_id, &request).await.unwrap_err().code, crate::errors::WORKER_UNREACHABLE);

        publish(2, now, refresh_by, worker_id);
        let [selected]: [WorkerPeer; 1] = membership.resolve_workers(&scope, now).try_into().ok().unwrap();
        assert_eq!(selected.node(), worker_id);
        micros.store(refresh_by * 1_000, Ordering::SeqCst);
        assert!(workers.worker_peers().is_empty());
        assert_eq!(workers.request_to(&selected, &request).await.unwrap_err().code, crate::errors::WORKER_UNREACHABLE);

        publish(3, refresh_by, now + 60_000, worker_id);
        let domain = StorageDomain::new("pool").unwrap();
        assert_eq!(workers.workers(&domain).await.unwrap(), [worker_id]);
        assert!(matches!(workers.request(worker_id, &request).await.unwrap(), JobReply::NotOffered));
        serving.await.unwrap();
    }
}
