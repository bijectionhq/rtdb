//! Lazy gRPC channels share the admitted origin, injected network and TLS identity.

use std::{fmt, net::SocketAddr, sync::Arc, time::Duration};

use rtdb_net::Network;
use rtdb_value::error::Result;
use tonic::transport::{Channel, Uri};

use crate::{
    Destination, DestinationScheme, TransportSecurity, egress::egress_denied, http_client::pool,
    infrastructure::configured, outbound_step::plaintext_connection_admitted,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct GrpcOrigin {
    client: bijection_outbound::HttpClient,
    origin: Uri,
}

impl fmt::Debug for GrpcOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcOrigin").field("origin", &self.origin).finish_non_exhaustive()
    }
}

impl GrpcOrigin {
    pub fn tls(network: Arc<dyn Network>, url: &str, security: TransportSecurity) -> Result<Self> {
        if url.contains('#') { return Err(egress_denied("A gRPC origin cannot include a fragment")); }
        let destination = Destination::parse_http(url)?;
        if destination.scheme() != DestinationScheme::Https || !security.is_verified_tls() {
            return Err(egress_denied("A secure gRPC origin requires HTTPS and verified TLS"));
        }
        Self::of(network, destination, security)
    }

    pub fn loopback(network: Arc<dyn Network>, address: SocketAddr) -> Result<Self> {
        if !plaintext_connection_admitted(true, address.ip().is_loopback()) {
            return Err(egress_denied("Only a loopback address is reached without TLS"));
        }
        Self::of(network, Destination::parse_http(&format!("http://{address}"))?, TransportSecurity::Plaintext)
    }

    fn of(network: Arc<dyn Network>, destination: Destination, security: TransportSecurity) -> Result<Self> {
        let origin = destination.uri()?;
        if origin.path() != "/" || origin.query().is_some() {
            return Err(egress_denied("A gRPC origin cannot include a path or query"));
        }
        let client = pool(network, &destination, &security, configured(destination.host()))?;
        Ok(Self { client, origin })
    }

    /// Each lane gets a distinct lazy channel. Call inside a Tokio runtime.
    pub fn channel(&self) -> Result<Channel> {
        self.client.grpc_channel(self.origin.clone(), CONNECT_TIMEOUT).map_err(crate::errors::outbound)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_effects::system;
    use rtdb_net::MemoryNetwork;
    use tokio::io::AsyncReadExt;
    use tower::ServiceExt as _;

    use super::*;
    use crate::TrustAnchors;

    fn network() -> Arc<MemoryNetwork> { Arc::new(MemoryNetwork::new(system::monotonic())) }

    #[test]
    fn an_origin_without_tls_is_on_this_machine() {
        for local in ["127.0.0.1:7000", "[::1]:7000"] {
            assert!(GrpcOrigin::loopback(network(), local.parse().unwrap()).is_ok(), "{local}");
        }
        assert!(GrpcOrigin::loopback(network(), "10.0.0.1:7000".parse().unwrap()).is_err());
        assert!(GrpcOrigin::tls(network(), "https://cell.example:7000", TransportSecurity::Plaintext).is_err());
        let anchors = TrustAnchors::new(vec![vec![1, 2, 3]]).unwrap();
        let security = TransportSecurity::VerifiedTls { anchors, server_name: None, client_identity: None };
        assert!(GrpcOrigin::tls(network(), "http://cell.example:7000", security.clone()).is_err());
        assert!(GrpcOrigin::tls(network(), "https://cell.example:7000", security).is_err(), "the anchor is no certificate");
    }

    #[tokio::test]
    async fn a_channel_dials_the_injected_network_again_after_its_connection_ended() {
        let network = network();
        let address: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let mut listener = network.bind(address.into()).await.unwrap();
        let channel = GrpcOrigin::loopback(network, address).unwrap().channel().unwrap();
        for _ in 0..2 {
            let call = http::Request::post("/rtdb.test/Call").body(tonic::body::Body::empty()).unwrap();
            let answer = tokio::spawn(channel.clone().oneshot(call));
            let mut stream = listener.accept().await.unwrap();
            let mut preface = [0; 24];
            stream.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
            drop(stream);
            assert!(answer.await.unwrap().is_err());
        }
    }
}
