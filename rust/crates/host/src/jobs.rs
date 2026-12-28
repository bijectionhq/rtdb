//! The worker's side of the job protocol: the `rtdb-jobs/1` route on its peer listener that a pool's writers dispatch
//! their jobs to (`rtdb_maintenance::jobs::JobDispatcher`). Transport is the host's; what a job builds is storage's
//! (`rtdb_maintenance::jobs::JobBuilder`).

use std::sync::Arc;

use bijection_effects::WallClock;
use rtdb_catalog::PublishRecord;
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_registers::{errors::WRITER_UNSEEN, records::ControlRecords};
use rtdb_identity::network_caps::{Job, MemberAcceptor, MemberRoute};
use rtdb_identity_records::Certified;
use rtdb_maintenance::jobs::{JobBuilder, JobReply, JobRequest, serve_connection};
use rtdb_unit_store::publication::lease::UploadLease;
use rtdb_store::register::{Cell, Pool};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod jobs_step;

/// The writers that a worker builds for: the live nodes of its own pool.
#[derive(Clone)]
pub(crate) struct PoolWriters {
    pub(crate) records: ControlRecords,
    pub(crate) cell: Cell,
    pub(crate) pool: Pool,
    pub(crate) wall: Arc<dyn WallClock>,
}

impl PoolWriters {
    async fn require(&self, peer: &Certified) -> Result<()> {
        let read = Membership::admits_data_peer(&self.records, &self.cell, &self.pool, self.wall.as_ref(), peer).await;
        jobs_step::admitted(read).map_err(|why| unseen(peer, why))
    }
}

/// Logs why the job of a writer was refused, and names the refusal.
fn unseen(peer: &Certified, why: jobs_step::Refused<Anomaly>) -> Anomaly {
    match why {
        jobs_step::Refused::Unheld => {
            tracing::warn!(node = %peer.node, code = %WRITER_UNSEEN, "The pool holds no live entry of a writer, so its job was refused");
            Anomaly::from_code(WRITER_UNSEEN, "The pool's membership holds no live entry of the writer that sent this job")
        }
        jobs_step::Refused::Unread(error) => {
            tracing::warn!(node = %peer.node, code = %error.code, "The entry of a writer could not be read, so its job was refused");
            Anomaly::from_code(WRITER_UNSEEN, "The entry of the writer that sent this job cannot be read")
        }
    }
}

/// Passive Object: the builder as one writer reaches it. Each job reads the entry of its writer, so one that left the pool
/// has nothing built, on a connection that it opened before too.
struct ForWriter {
    writers: PoolWriters,
    peer: Certified,
    builder: Arc<dyn JobBuilder>,
}

#[async_trait::async_trait]
impl JobBuilder for ForWriter {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
        self.writers.require(&self.peer).await?;
        self.builder.build(request, cancellation).await
    }

    async fn build_reply(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<JobReply> {
        self.writers.require(&self.peer).await?;
        self.builder.build_reply(request, cancellation).await
    }

    async fn build_under(&self, request: &JobRequest, uploads: &UploadLease, cancellation: &CancellationToken) -> Result<JobReply> {
        self.writers.require(&self.peer).await?;
        self.builder.build_under(request, uploads, cancellation).await
    }
}

/// The route that serves the pool writers' jobs on the worker's peer listener.
pub(crate) fn route(
    acceptor: MemberAcceptor<Job>, builder: Arc<dyn JobBuilder>, writers: PoolWriters, cancel: CancellationToken,
) -> MemberRoute {
    acceptor.route(move |mut channel| {
        let builder = ForWriter { writers: writers.clone(), peer: channel.peer().clone(), builder: builder.clone() };
        let cancel = cancel.clone();
        async move {
            if let Err(error) = serve_connection(&mut channel, |channel| channel.check_live(), &builder, &cancel).await {
                tracing::warn!(peer = %channel.peer_addr(), code = %error.code.name, "A job connection ended in error");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use rtdb_net::{NetAddress, MemoryNetwork, Network};

    use rtdb_cell_registers::records::{MemberRecord, MemberRole};
    use rtdb_identity_records::member::NamedMember;
    use rtdb_identity::{NodeIdentity, PeerPolicy, UrnSubjectCodec, local::LocalAuthority, network_caps::{self, JobClient, JobServer, MemberContext}};
    use rtdb_identity_records::{NodeSubject, PoolAddress};
    use rtdb_maintenance::jobs::{JobKind, JobRoot, Renewals, request_job};
    use rtdb_store::register::RegisterStore;
    use {rtdb_value::{error::AnomalyCategory, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
    use rtdb_domain::{names::NodeId};
    use uuid::Uuid;
    struct Unoffered;

    fn unrenewed() -> Renewals<'static> { Renewals::none(rtdb_effects::system::monotonic()) }

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> { Ok(None) }
    }

    async fn identity(authority: &Arc<LocalAuthority>, cell: &str) -> NodeIdentity {
        let subject = NodeSubject::member(NodeId::new(Uuid::new_v4()).unwrap(), PoolAddress::new(cell, "pool").unwrap());
        NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn ask(network: &dyn Network, address: &NetAddress, mut tls: Arc<rustls::ClientConfig>, request: &JobRequest) -> Result<JobReply> {
        Arc::make_mut(&mut tls).alpn_protocols = vec![b"rtdb-jobs/1".to_vec()];
        let within = Duration::from_secs(5);
        let mut stream = network.dial(address, within).await?
            .secure_client(rustls::pki_types::ServerName::try_from("rtdb-peer").unwrap(), tls, within).await?;
        request_job(&mut stream, request, &mut unrenewed()).await
    }

    #[tokio::test]
    async fn a_worker_builds_only_for_a_writer_that_its_pool_holds_as_live() {
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap();
        let (worker, writer, stranger) =
            (identity(&authority, "cell").await, identity(&authority, "cell").await, identity(&authority, "other").await);
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("worker")).await.unwrap();
        let address = listener.local_addr();
        let worker_node = worker.node();
        let cancellation = CancellationToken::new();
        let context = |identity| MemberContext { identity, wall: rtdb_effects::system::wall() };
        let (records, pool) = (ControlRecords::on(RegisterStore::in_memory()), Pool::new("pool"));
        let writers = PoolWriters {
            records: records.clone(), cell: Cell::new("cell"), pool: pool.clone(), wall: rtdb_effects::system::wall(),
        };
        let jobs = route(
            network_caps::bind(JobServer, &network, &context(worker)).unwrap(), Arc::new(Unoffered), writers, cancellation.clone(),
        );
        let served = tokio::spawn(network_caps::serve_member_routes(
            listener, Arc::default(), vec![jobs], network.monotonic().clone(), cancellation.clone(),
        ));
        let request = JobRequest {
            database_id: *Uuid::from_u128(1).as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            held: Default::default(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let now = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
        let node = rtdb_store::register::NodeId::new(writer.node().to_string());
        let entry = MemberRecord {
            node: node.clone(), instance: Uuid::nil(), revision: None, zone: "zone".into(),
            role: MemberRole::Node {
                writer_key: writer.key().digest(), addr: "[::1]:7000".into(), client: None, serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
            expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
        };
        let admitted = network_caps::bind(JobClient, &network, &context(writer)).unwrap();
        let mut channel = admitted.open(NamedMember {
            scope: &admitted.scope(), node: worker_node, address: "mem://worker", key: None,
        }).await.unwrap();
        assert_eq!(request_job(&mut channel, &request, &mut unrenewed()).await.unwrap_err().category(), AnomalyCategory::Unavailable);
        let standing = records.member_standing(&pool, &node);
        let entered = standing.cas(None, &entry, now).await.unwrap().applied().unwrap();
        assert!(matches!(request_job(&mut channel, &request, &mut unrenewed()).await.unwrap(), JobReply::NotOffered));
        assert!(standing.withdraw(&entered, now).await.unwrap());
        assert_eq!(request_job(&mut channel, &request, &mut unrenewed()).await.unwrap_err().category(), AnomalyCategory::Unavailable);
        let refused = stranger.client_config(PeerPolicy::Any).unwrap();
        assert!(ask(network.as_ref(), &address, refused, &request).await.is_err());
        cancellation.cancel();
        served.await.unwrap().unwrap();
    }
}
