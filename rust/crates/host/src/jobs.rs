//! The worker's side of the job protocol over TLS: the listener a pool's writers dispatch their jobs to
//! (`rtdb_maintenance::jobs::JobDispatcher`). Transport is the host's; what a job builds is storage's
//! (`rtdb_maintenance::jobs::JobBuilder`).

use std::sync::Arc;

use rtdb_identity::network::{Job, MemberListener};
use rtdb_maintenance::jobs::{JobBuilder, serve_connection};
use rtdb_net::BoundListener;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

/// Serves jobs over the worker's mutually authenticated listener.
pub(crate) async fn serve(
    listener: Box<dyn BoundListener>,
    endpoint: MemberListener<Job>,
    builder: Arc<dyn JobBuilder>,
    cancel: CancellationToken,
) -> Result<()> {
    endpoint.run(listener, cancel.clone(), move |mut channel| {
        let (builder, cancel) = (builder.clone(), cancel.clone());
        async move {
            if let Err(error) = serve_connection(&mut channel, |channel| channel.check_live(), builder.as_ref(), &cancel).await {
                tracing::warn!(peer = %channel.peer_addr(), code = %error.code.name, "A job connection ended in error");
            }
        }
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use rtdb_net::{NetAddress, MemoryNetwork, Network};

    use rtdb_catalog::PublishRecord;
    use rtdb_identity::{
        NodeIdentity, NodeSubject, PeerPolicy, PoolAddress, UrnSubjectCodec, local::LocalAuthority,
        network::{self, JobClient, JobServer, MemberContext, NamedMember},
    };
    use rtdb_maintenance::jobs::{JobKind, JobReply, JobRequest, JobRoot, request_job};
    use rtdb_value::{id::TableRef, names::NodeId, timestamp::Timestamp};
    use uuid::Uuid;
    struct Unoffered;

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> { Ok(None) }
    }

    async fn identity(authority: &Arc<LocalAuthority>, cell: &str) -> NodeIdentity {
        let subject = NodeSubject { node: NodeId::new(Uuid::new_v4()).unwrap(), scope: PoolAddress::new(cell, "pool").unwrap(), role: rtdb_identity::PoolRole::Member };
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn ask(network: &dyn Network, address: &NetAddress, tls: Arc<rustls::ClientConfig>, request: &JobRequest) -> Result<JobReply> {
        let within = Duration::from_secs(5);
        let mut stream = network.dial(address, within).await?
            .secure_client(rustls::pki_types::ServerName::try_from("rtdb-peer").unwrap(), tls, within).await?;
        request_job(&mut stream, request).await
    }

    #[tokio::test]
    async fn a_writer_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused() {
        let authority = LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::rtdb()).unwrap();
        let (worker, writer, stranger) =
            (identity(&authority, "cell").await, identity(&authority, "cell").await, identity(&authority, "other").await);
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("worker")).await.unwrap();
        let address = listener.local_addr();
        let worker_node = worker.node();
        let cancellation = CancellationToken::new();
        let context = |identity| MemberContext { identity, wall: rtdb_effects::system::wall() };
        let endpoint = network::bind(JobServer, &network, &context(worker)).unwrap();
        let served = tokio::spawn(serve(listener, endpoint, Arc::new(Unoffered), cancellation.clone()));
        let request = JobRequest {
            database_id: *Uuid::from_u128(1).as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let admitted = network::bind(JobClient, &network, &context(writer)).unwrap();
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
