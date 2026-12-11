//! The worker's side of the job protocol over TLS: the listener a pool's writers dispatch their jobs to
//! (`rtdb_maintenance::jobs::JobDispatcher`). Transport is the host's; what a job builds is storage's
//! (`rtdb_maintenance::jobs::JobBuilder`).

use std::sync::Arc;

use rtdb_effects::{Monotonic, WallClock};
use rtdb_identity::{Trust, Usage};
use rtdb_maintenance::jobs::{JobBuilder, serve_connection};
use rtdb_net::{Acceptance, BoundListener, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
use rtdb_value::error::Result;
use rustls::ServerConfig;
use tokio_util::sync::CancellationToken;

/// Serves jobs over the worker's mutually authenticated listener.
pub(crate) async fn serve(
    listener: Box<dyn BoundListener>,
    tls: Arc<ServerConfig>,
    trust: Trust,
    builder: Arc<dyn JobBuilder>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    cancel: CancellationToken,
) -> Result<()> {
    let listening = Listening::new(
        listener,
        ListenerMode::Tls { acceptance: Acceptance::Tls(tls), alpn_protocols: Vec::new() },
        AcceptConfig::default(),
        Arc::new(AcceptMetrics::default()),
        monotonic,
        cancel.clone(),
    );
    listening.run(move |stream| {
        let (builder, cancel) = (builder.clone(), cancel.clone());
        let (trust, wall) = (trust.clone(), Arc::clone(&wall));
        async move {
            let Ok((mut stream, _)) = rtdb_cell::peer::admit_tls_peer(stream, &trust, wall, Usage::Client) else { return; };
            if let Err(error) = serve_connection(&mut stream, builder.as_ref(), &cancel).await {
                tracing::warn!(peer = %stream.peer_addr(), code = %error.code.name, "A job connection ended in error");
            }
        }
    }, |_| async {}).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use rtdb_net::{NetAddress, MemoryNetwork, Network};

    use rtdb_fold_persisted::catalog::PublishRecord;
    use rtdb_identity::{NodeIdentity, NodeSubject, PeerPolicy, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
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
        let clock = rtdb_effects::system::monotonic();
        let network = MemoryNetwork::new(clock.clone());
        let listener = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let address = listener.local_addr();
        let cancellation = CancellationToken::new();
        let served = tokio::spawn({
            let cancellation = cancellation.clone();
            let tls = worker.server_config(PeerPolicy::Pool(PoolAddress::new("cell", "pool").unwrap())).unwrap();
            let trust = worker.trust().clone();
            async move { serve(listener, tls, trust, Arc::new(Unoffered), clock, rtdb_effects::system::wall(), cancellation).await }
        });
        let request = JobRequest {
            database_id: *Uuid::from_u128(1).as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let admitted = writer.client_config(PeerPolicy::Pool(PoolAddress::new("cell", "pool").unwrap())).unwrap();
        assert!(matches!(ask(&network, &address, admitted, &request).await.unwrap(), JobReply::NotOffered),
            "the worker answers a writer of its cell");
        let refused = stranger.client_config(PeerPolicy::Any).unwrap();
        assert!(ask(&network, &address, refused, &request).await.is_err(), "the worker refuses a peer of another cell");
        cancellation.cancel();
        served.await.unwrap().unwrap();
    }
}
