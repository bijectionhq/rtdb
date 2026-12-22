//! The worker's side of the job protocol: the `rtdb-jobs/1` route on its peer listener that a pool's writers dispatch
//! their jobs to (`rtdb_maintenance::jobs::JobDispatcher`). Transport is the host's; what a job builds is storage's
//! (`rtdb_maintenance::jobs::JobBuilder`).

use std::sync::Arc;

use rtdb_identity::network_caps::{Job, MemberAcceptor, MemberRoute};
use rtdb_maintenance::jobs::{JobBuilder, serve_connection};
use tokio_util::sync::CancellationToken;

/// The route that serves the pool writers' jobs on the worker's peer listener.
pub(crate) fn route(acceptor: MemberAcceptor<Job>, builder: Arc<dyn JobBuilder>, cancel: CancellationToken) -> MemberRoute {
    acceptor.route(move |mut channel| {
        let (builder, cancel) = (builder.clone(), cancel.clone());
        async move {
            if let Err(error) = serve_connection(&mut channel, |channel| channel.check_live(), builder.as_ref(), &cancel).await {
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

    use rtdb_catalog::PublishRecord;
    use rtdb_identity::{
        NodeIdentity, NodeSubject, PeerPolicy, PoolAddress, UrnSubjectCodec, local::LocalAuthority,
        network_caps::{self, JobClient, JobServer, MemberContext, NamedMember},
    };
    use rtdb_maintenance::jobs::{JobKind, JobReply, JobRequest, JobRoot, request_job};
    use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};
    use rtdb_domain::{names::NodeId};
    use uuid::Uuid;
    struct Unoffered;

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> { Ok(None) }
    }

    async fn identity(authority: &Arc<LocalAuthority>, cell: &str) -> NodeIdentity {
        let subject = NodeSubject::member(NodeId::new(Uuid::new_v4()).unwrap(), PoolAddress::new(cell, "pool").unwrap());
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn ask(network: &dyn Network, address: &NetAddress, mut tls: Arc<rustls::ClientConfig>, request: &JobRequest) -> Result<JobReply> {
        Arc::make_mut(&mut tls).alpn_protocols = vec![b"rtdb-jobs/1".to_vec()];
        let within = Duration::from_secs(5);
        let mut stream = network.dial(address, within).await?
            .secure_client(rustls::pki_types::ServerName::try_from("rtdb-peer").unwrap(), tls, within).await?;
        request_job(&mut stream, request).await
    }

    #[tokio::test]
    async fn a_writer_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused() {
        let authority = LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap();
        let (worker, writer, stranger) =
            (identity(&authority, "cell").await, identity(&authority, "cell").await, identity(&authority, "other").await);
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("worker")).await.unwrap();
        let address = listener.local_addr();
        let worker_node = worker.node();
        let cancellation = CancellationToken::new();
        let context = |identity| MemberContext { identity, wall: rtdb_effects::system::wall() };
        let jobs = route(network_caps::bind(JobServer, &network, &context(worker)).unwrap(), Arc::new(Unoffered), cancellation.clone());
        let served = tokio::spawn(network_caps::serve_member_routes(
            listener, vec![jobs], network.monotonic().clone(), cancellation.clone(),
        ));
        let request = JobRequest {
            database_id: *Uuid::from_u128(1).as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            withheld: Vec::new(), tried: Vec::new(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let admitted = network_caps::bind(JobClient, &network, &context(writer)).unwrap();
        let mut channel = admitted.open(NamedMember {
            scope: &admitted.scope(), node: worker_node, address: "mem://worker", key: None,
        }).await.unwrap();
        assert!(matches!(request_job(&mut channel, &request).await.unwrap(), JobReply::NotOffered));
        let refused = stranger.client_config(PeerPolicy::Any).unwrap();
        assert!(ask(network.as_ref(), &address, refused, &request).await.is_err());
        cancellation.cancel();
        served.await.unwrap().unwrap();
    }
}
