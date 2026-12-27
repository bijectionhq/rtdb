//! The node terminates client TLS for its pool and hands the accepted stream to pgwire or its gRPC listener in-process.

use std::{sync::Arc, time::Duration};

use logkeeper_effects::Monotonic;
use rtdb_net::{Acceptance, BoundListener, Hello, HelloPolicy, NetStream};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use rtdb_value::error::{Anomaly, Result};
use rustls::ServerConfig;
use tokio_util::sync::CancellationToken;

use super::opening_step::{Served, select_ingress};

#[path = "front_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod front_step;

use front_step::{Refusal, admitted, required};

/// ALPN of pgwire over direct TLS (PostgreSQL 17 `sslnegotiation=direct`).
pub const PGWIRE_ALPN: &[u8] = b"postgresql";
/// ALPN of the gRPC listener's HTTP/2, which serves Flight SQL and RTDB's gRPC services.
pub const GRPC_ALPN: &[u8] = b"h2";

/// How long a client may take to send its ClientHello.
const HELLO_WITHIN: Duration = Duration::from_secs(10);

impl<P, G> Served<P, G> {
    /// The protocol the client's ALPN offers that the node serves, pgwire first. A node that serves no pgwire (its
    /// `process.node.pgwire` is off) never chooses it, so a client offering both speaks gRPC.
    fn chosen(offered: &[&[u8]], pgwire: Option<P>, grpc: Option<G>) -> Option<Self> {
        select_ingress(pgwire, grpc, offered.contains(&PGWIRE_ALPN), offered.contains(&GRPC_ALPN))
    }

    fn alpn(&self) -> &'static [u8] {
        match self {
            Served::Pgwire(_) => PGWIRE_ALPN,
            Served::Grpc(_) => GRPC_ALPN,
        }
    }
}

pub trait PgwireIngress: Send + Sync {
    fn client(&self, stream: NetStream) -> Result<()>;
}

pub trait GrpcIngress: Send + Sync {
    fn client(&self, stream: NetStream) -> Result<()>;
}

pub struct Front {
    pub pool: String,
    /// The certificate for the pool hostname.
    pub tls: Arc<ServerConfig>,
    pub pgwire: Option<Arc<dyn PgwireIngress>>,
    pub grpc: Option<Arc<dyn GrpcIngress>>,
}

/// Serves client connections on `listener` until cancelled, and counts them in `accepts`.
pub async fn serve(
    listener: Box<dyn BoundListener>,
    accepts: Arc<AcceptMetrics>,
    front: Arc<Front>,
    monotonic: Arc<dyn Monotonic>,
    cancellation: CancellationToken,
) -> Result<()> {
    let listening = Listening::new(
        listener,
        ListenerMode::Tls {
            acceptance: Acceptance::ByHello(front.clone()),
            alpn_protocols: vec![PGWIRE_ALPN.to_vec(), GRPC_ALPN.to_vec()],
        },
        AcceptConfig { handshake_timeout: HELLO_WITHIN, ..Default::default() },
        accepts,
        monotonic,
        cancellation,
    );
    listening.run(move |stream| {
        let front = front.clone();
        async move {
            if let Err(error) = front.dispatch(stream) {
                tracing::debug!(target: "crate::edge::front", code = %error.code.name, "Client connection ended");
            }
        }
    }, |_| async {}).await
}

impl HelloPolicy for Front {
    fn choose(&self, hello: &Hello<'_>) -> Result<Arc<ServerConfig>> {
        let own_pool = hello.server_name.and_then(crate::edge::ingress::sni_pool).map(|pool| pool == self.pool);
        let served = Served::chosen(&hello.alpn, self.pgwire.as_ref(), self.grpc.as_ref());
        let served = admitted(own_pool, served).map_err(refused)?;
        let mut config = (*self.tls).clone();
        config.alpn_protocols = vec![served.alpn().to_vec()];
        Ok(Arc::new(config))
    }
}

impl Front {
    fn dispatch(&self, stream: NetStream) -> Result<()> {
        let alpn = required(stream.alpn_protocol(), Refusal::Unnegotiated).map_err(refused)?;
        let served = Served::chosen(&[alpn], self.pgwire.as_ref(), self.grpc.as_ref());
        match required(served, Refusal::Unserved).map_err(refused)? {
            Served::Pgwire(pgwire) => pgwire.client(stream),
            Served::Grpc(grpc) => grpc.client(stream),
        }
    }
}

fn refused(refusal: Refusal) -> Anomaly { Anomaly::from_code(crate::edge::errors::FRONT_REFUSED, message(refusal).to_owned()) }

fn message(refusal: Refusal) -> &'static str {
    match refusal {
        Refusal::OtherPool => "The client must name this node's pool by SNI",
        Refusal::NoOffer => "The client offered no ALPN this node serves (postgresql or h2)",
        Refusal::Unnegotiated => "No ALPN was negotiated",
        Refusal::Unserved => "The negotiated ALPN is unavailable",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alpn_chooses_a_served_protocol_pgwire_first() {
        let chosen = |alpn: &[&'static [u8]], pgwire: bool, grpc: bool| {
            Served::chosen(alpn, pgwire.then_some("pgwire"), grpc.then_some("grpc"))
        };
        assert_eq!(chosen(&[b"h2", b"postgresql"], true, true), Some(Served::Pgwire("pgwire")));
        assert_eq!(chosen(&[b"h2"], true, true), Some(Served::Grpc("grpc")));
        assert_eq!(chosen(&[b"http/1.1"], true, true), None);
        assert_eq!(chosen(&[b"h2", b"postgresql"], false, true), Some(Served::Grpc("grpc")), "pgwire off");
        assert_eq!(chosen(&[b"postgresql"], false, true), None, "a node with pgwire off never speaks it");
        assert_eq!(chosen(&[b"h2", b"postgresql"], true, false), Some(Served::Pgwire("pgwire")));
        assert_eq!(chosen(&[b"h2", b"postgresql"], false, false), None);
        assert_eq!(chosen(&[], true, true), None);
    }
    struct UnexpectedPgwire;

    impl PgwireIngress for UnexpectedPgwire {
        fn client(&self, _: NetStream) -> Result<()> { panic!("Wrong SNI reached pgwire") }
    }

    #[tokio::test]
    async fn a_wrong_pool_sni_closes_before_any_server_handshake_bytes() {
        use rtdb_net::{MemoryNetwork, NetAddress, Network};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let clock = rtdb_effects::system::monotonic();
        let net = MemoryNetwork::new(clock.clone());
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let tls = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth().with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new()));
        let front = Arc::new(Front {
            pool: "pool-a".into(), tls: Arc::new(tls), pgwire: Some(Arc::new(UnexpectedPgwire)), grpc: None,
        });
        let mut client = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        client.alpn_protocols = vec![PGWIRE_ALPN.to_vec()];
        let mut hello = rustls::ClientConnection::new(
            Arc::new(client), rustls::pki_types::ServerName::try_from("pool-b.cell.example").unwrap(),
        ).unwrap();
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let address = listener.local_addr();
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve(listener, Arc::new(AcceptMetrics::default()), front, clock, cancellation.clone()));
        let mut conn = net.dial(&address, HELLO_WITHIN).await.unwrap();
        let mut bytes = Vec::new();
        hello.write_tls(&mut bytes).unwrap();
        conn.write_all(&bytes).await.unwrap();
        assert_eq!(conn.read(&mut [0; 1]).await.unwrap(), 0);
        cancellation.cancel();
        server.await.unwrap().unwrap();
    }

}
