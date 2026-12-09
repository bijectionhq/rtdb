//! The worker's side of the job protocol over TLS: the listener a pool's writers dispatch their jobs to
//! (`rtdb_maintenance::jobs::JobDispatcher`). Transport is the host's; what a job builds is storage's
//! (`rtdb_maintenance::jobs::JobBuilder`).

use std::sync::Arc;

use rtdb_maintenance::jobs::{JobBuilder, serve_connection};
use rtdb_value::error::{Anomaly, Result};
use tokio::net::TcpListener;
use tokio_rustls::rustls::ServerConfig;
use tokio_util::sync::CancellationToken;

/// Serves `builder`'s jobs on `listener` until `cancel`, one connection at a time per peer, all at once across peers.
/// `tls` requires and verifies each peer's certificate: only a peer it admits sends a job.
pub(crate) async fn serve(
    listener: TcpListener, tls: Arc<ServerConfig>, builder: &dyn JobBuilder, cancel: CancellationToken,
) -> Result<()> {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let mut connections = futures::stream::FuturesUnordered::new();
    loop {
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            Some(()) = futures::StreamExt::next(&mut connections), if !connections.is_empty() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let (acceptor, cancel) = (acceptor.clone(), &cancel);
                    connections.push(async move {
                        let served = match acceptor.accept(stream).await {
                            Ok(mut stream) => serve_connection(&mut stream, builder, cancel).await,
                            Err(error) => Err(Anomaly::from_code(crate::errors::HANDSHAKE, error.to_string())),
                        };
                        if let Err(error) = served {
                            tracing::warn!(%peer, code = %error.code.name, "A job connection ended in error");
                        }
                    });
                }
                Err(error) => tracing::warn!(%error, "A job connection could not be accepted"),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use rtdb_fold_persisted::catalog::PublishRecord;
    use rtdb_identity::{NodeIdentity, NodeSubject, PeerPolicy, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_maintenance::jobs::{JobKind, JobReply, JobRequest, JobRoot, request_job};
    use rtdb_value::{id::TableRef, names::NodeId, timestamp::Timestamp};
    use uuid::Uuid;
    const CONNECT: rtdb_value::error::Code = rtdb_value::error::Code::new("test/connect", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    const HANDSHAKE: rtdb_value::error::Code = rtdb_value::error::Code::new("test/handshake", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

    struct Unoffered;

    #[async_trait::async_trait]
    impl JobBuilder for Unoffered {
        async fn build(&self, _: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> { Ok(None) }
    }

    async fn identity(authority: &Arc<LocalAuthority>, cell: &str) -> NodeIdentity {
        let subject = NodeSubject { node: NodeId::new(Uuid::new_v4()).unwrap(), scope: PoolAddress::new(cell, "pool").unwrap(), role: rtdb_identity::PoolRole::Member };
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn ask(address: std::net::SocketAddr, tls: Arc<tokio_rustls::rustls::ClientConfig>, request: &JobRequest) -> Result<JobReply> {
        let stream = tokio::net::TcpStream::connect(address).await.map_err(|error| Anomaly::from_code(CONNECT, error.to_string()))?;
        let mut stream = tokio_rustls::TlsConnector::from(tls)
            .connect(tokio_rustls::rustls::pki_types::ServerName::from(address.ip()), stream).await
            .map_err(|error| Anomaly::from_code(HANDSHAKE, error.to_string()))?;
        request_job(&mut stream, request).await
    }

    #[tokio::test]
    async fn a_writer_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused() {
        let authority = LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::rtdb()).unwrap();
        let (worker, writer, stranger) =
            (identity(&authority, "cell").await, identity(&authority, "cell").await, identity(&authority, "other").await);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let cancellation = CancellationToken::new();
        let served = tokio::spawn({
            let cancellation = cancellation.clone();
            let tls = worker.server_config(PeerPolicy::Pool(PoolAddress::new("cell", "pool").unwrap())).unwrap();
            async move { serve(listener, tls, &Unoffered, cancellation).await }
        });
        let request = JobRequest {
            database_id: *Uuid::from_u128(1).as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let admitted = writer.client_config(PeerPolicy::Pool(PoolAddress::new("cell", "pool").unwrap())).unwrap();
        assert!(matches!(ask(address, admitted, &request).await.unwrap(), JobReply::NotOffered),
            "the worker answers a writer of its cell");
        let refused = stranger.client_config(PeerPolicy::Any).unwrap();
        assert!(ask(address, refused, &request).await.is_err(), "the worker refuses a peer of another cell");
        cancellation.cancel();
        served.await.unwrap().unwrap();
    }
}
