//! Lazy gRPC channels share the admitted origin, injected network and TLS identity.

use std::{fmt, io, net::SocketAddr, sync::Arc, time::Duration};

use bijection_effects::WallClock;
use rtdb_net::{NetAddress, Network};
use rtdb_value::error::Result;
use rustls::pki_types::UnixTime;
use tonic::transport::{Channel, Uri};

use crate::{
    Destination, DestinationScheme, TransportSecurity, egress::egress_denied, http_client::pool,
    infrastructure::configured, outbound_step,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

struct WallTimeProvider(Arc<dyn WallClock>);

impl fmt::Debug for WallTimeProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WallTimeProvider")
    }
}

impl rustls::time_provider::TimeProvider for WallTimeProvider {
    fn current_time(&self) -> Option<UnixTime> {
        let micros = outbound_step::grpc_tls_micros(self.0.now().as_micros())?;
        Some(UnixTime::since_unix_epoch(Duration::from_micros(micros)))
    }
}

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
        let is_https = destination.scheme() == DestinationScheme::Https;
        if !outbound_step::grpc_tls_admitted(is_https, security.is_verified_tls()) {
            return Err(egress_denied("A secure gRPC origin requires HTTPS and verified TLS"));
        }
        Self::of(network, destination, security)
    }

    /// TLS origin over `network` dialing `address` and validating certificates against `wall` and `server_name`.
    pub fn tls_at(
        network: Arc<dyn Network>,
        address: NetAddress,
        server_name: &str,
        security: TransportSecurity,
        wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let tcp_loopback = address.as_tcp().map(|socket| socket.ip().is_loopback());
        if !outbound_step::grpc_address_admitted(tcp_loopback) {
            return Err(egress_denied("Only a loopback or memory address is reached by network address"));
        }
        let (base_config, name) = security.build_rustls_config(server_name)?;
        let mut tls_config = (*base_config).clone();
        tls_config.alpn_protocols = vec![b"h2".to_vec()];
        tls_config.time_provider = Arc::new(WallTimeProvider(wall));
        let tls_config = Arc::new(tls_config);
        let destination = Destination::parse_http("http://127.0.0.1:1")?;
        let origin = destination.uri()?;
        let policy = bijection_outbound::EgressPolicy {
            hosts: vec![crate::HostRule::Exact(destination.host().into())],
            ports: vec![destination.port()],
            allow_private: true,
            allow_loopback: true,
            allow_http: true,
        };
        let clock = network.monotonic().clone();
        let client = bijection_outbound::HttpClient::with_dialer(policy, None, clock, move |within: Duration| {
            let (network, address, tls_config, name) = (
                Arc::clone(&network), address.clone(), Arc::clone(&tls_config), name.clone(),
            );
            async move {
                let stream = network.dial(&address, within).await.map_err(io::Error::other)?;
                stream.secure_client(name, tls_config, within).await.map_err(io::Error::other)
            }
        }).map_err(crate::errors::outbound)?;
        Ok(Self { client, origin })
    }

    pub fn loopback(network: Arc<dyn Network>, address: SocketAddr) -> Result<Self> {
        if !outbound_step::plaintext_connection_admitted(true, address.ip().is_loopback()) {
            return Err(egress_denied("Only a loopback address is reached without TLS"));
        }
        Self::of(network, Destination::parse_http(&format!("http://{address}"))?, TransportSecurity::Plaintext)
    }

    fn of(network: Arc<dyn Network>, destination: Destination, security: TransportSecurity) -> Result<Self> {
        let origin = destination.uri()?;
        if !outbound_step::grpc_origin_admitted(origin.path() == "/", origin.query().is_some()) {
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
    fn tls_time_starts_at_the_epoch() {
        use outbound_step::grpc_tls_micros;

        assert_eq!(grpc_tls_micros(i64::MIN), None);
        assert_eq!(grpc_tls_micros(-1), None);
        assert_eq!(grpc_tls_micros(0), Some(0));
        assert_eq!(grpc_tls_micros(i64::MAX), Some(i64::MAX as u64));
    }

    #[test]
    fn only_memory_and_loopback_reach_direct_dial_tls_setup() {
        use crate::errors::{OUTBOUND_EGRESS, OUTBOUND_TLS};

        for (address, expected) in [
            (NetAddress::memory("cell"), OUTBOUND_TLS),
            (NetAddress::Tcp("[::1]:7000".parse().unwrap()), OUTBOUND_TLS),
            (NetAddress::Tcp("10.0.0.1:7000".parse().unwrap()), OUTBOUND_EGRESS),
        ] {
            let result = GrpcOrigin::tls_at(network(), address, "cell", TransportSecurity::Plaintext, system::wall());
            assert_eq!(result.unwrap_err().code, expected);
        }
    }

    #[test]
    fn secure_origins_require_https_and_verified_tls() {
        use outbound_step::grpc_tls_admitted;

        assert!(grpc_tls_admitted(true, true));
        assert!(!grpc_tls_admitted(true, false));
        assert!(!grpc_tls_admitted(false, true));
        assert!(!grpc_tls_admitted(false, false));
    }

    #[test]
    fn rpc_origin_cannot_supply_a_path_or_query() {
        for url in ["http://127.0.0.1:7000/method", "http://127.0.0.1:7000/?query"] {
            let destination = Destination::parse_http(url).unwrap();
            let result = GrpcOrigin::of(network(), destination, TransportSecurity::Plaintext);
            assert_eq!(result.unwrap_err().code, crate::errors::OUTBOUND_EGRESS);
        }
    }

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
