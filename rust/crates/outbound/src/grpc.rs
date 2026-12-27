//! The client half of gRPC to one origin, over the injected network.
//!
//! [`GrpcOrigin`] owns what every channel to a service of RTDB shares: the admitted destination, its TLS, the bounds of a dial
//! and the windows and pings of HTTP/2. A channel opens its connection when it is first used, and again after it ends.

use std::{fmt, io, net::SocketAddr, num::NonZeroU64, sync::Arc, time::Duration};

use hyper_util::rt::TokioIo;
use rtdb_net::{NetStream, Network};
use rtdb_value::error::{Anomaly, Result};
use tonic::transport::{Channel, Endpoint, Uri};

use crate::{
    Destination, DestinationScheme, NonZeroTimeout, TransportSecurity,
    connector::{dial_resolved, secure},
    egress::egress_denied,
    infrastructure::{check_host, check_ip},
    outbound_step::{plaintext_connection_admitted, scheme_matches_security},
};

/// The bound of a dial, and of the TLS handshake after it.
const CONNECT_TIMEOUT: NonZeroTimeout = NonZeroTimeout::of_secs(NonZeroU64::MIN.saturating_add(9));
/// A connection with an open stream that answers no ping for this long is given up.
const PING_EVERY: Duration = Duration::from_secs(15);
const PING_TIMEOUT: Duration = Duration::from_secs(5);
/// The largest window that HTTP/2 has. Each stream is bounded on its own, so a stalled one never holds up the others.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;
const STREAM_WINDOW: u32 = 256 << 10;
/// The protocol that a TLS peer has to select.
const HTTP2: &[u8] = b"h2";

struct Target {
    network: Arc<dyn Network>,
    destination: Destination,
    security: TransportSecurity,
}

impl Target {
    async fn connect(&self) -> Result<NetStream> {
        let stream = dial_resolved(self.network.as_ref(), &self.destination, CONNECT_TIMEOUT, |address| check_ip(address.ip())).await?;
        match self.security {
            TransportSecurity::Plaintext => Ok(stream),
            TransportSecurity::VerifiedTls { .. } => {
                secure(stream, &self.destination, &self.security, &[HTTP2], CONNECT_TIMEOUT).await
            }
        }
    }
}

/// One origin that serves gRPC, as an operator or a caller configured it. Every origin is authenticated or on this machine.
#[derive(Clone)]
pub struct GrpcOrigin {
    target: Arc<Target>,
    endpoint: Endpoint,
}

impl fmt::Debug for GrpcOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcOrigin").field("destination", &self.target.destination).finish_non_exhaustive()
    }
}

impl GrpcOrigin {
    /// The origin `url`, over HTTPS with [`TransportSecurity::VerifiedTls`].
    pub fn tls(network: Arc<dyn Network>, url: &str, security: TransportSecurity) -> Result<Self> {
        let destination = Destination::parse_http(url)?;
        check_host(&destination)?;
        if !scheme_matches_security(destination.scheme() == DestinationScheme::Https, true) {
            return Err(egress_denied("An origin that is not on this machine is reached over https"));
        }
        // A trust anchor, a name or a certificate that cannot be used is refused here and not at each dial.
        security.build_rustls_config(destination.host())?;
        Self::of(network, destination, security)
    }

    /// An origin of this machine without TLS.
    pub fn loopback(network: Arc<dyn Network>, address: SocketAddr) -> Result<Self> {
        if !plaintext_connection_admitted(true, address.ip().is_loopback()) {
            return Err(egress_denied("Only a loopback address is reached without TLS"));
        }
        Self::of(network, Destination::parse_http(&format!("http://{address}"))?, TransportSecurity::Plaintext)
    }

    fn of(network: Arc<dyn Network>, destination: Destination, security: TransportSecurity) -> Result<Self> {
        let authority = destination.http_authority();
        let uri = |scheme: &str| format!("{scheme}://{authority}").parse::<Uri>()
            .map_err(|error| egress_denied(format!("Invalid gRPC origin: {error}")));
        // The stream is secure before tonic has it, so its endpoint names no `https`. The calls tell the scheme of the origin.
        let origin = uri(match destination.scheme() { DestinationScheme::Https => "https", DestinationScheme::Http => "http" })?;
        let endpoint = Endpoint::from(uri("http")?).origin(origin)
            .initial_connection_window_size(CONNECTION_WINDOW).initial_stream_window_size(STREAM_WINDOW)
            .http2_keep_alive_interval(PING_EVERY).keep_alive_timeout(PING_TIMEOUT);
        Ok(Self { target: Arc::new(Target { network, destination, security }), endpoint })
    }

    /// One connection. Call it inside a Tokio runtime, which then drives the connection.
    pub fn channel(&self) -> Channel {
        let target = Arc::clone(&self.target);
        self.endpoint.connect_with_connector_lazy(tower::service_fn(move |_: Uri| {
            let target = Arc::clone(&target);
            async move { target.connect().await.map(TokioIo::new).map_err(|error: Anomaly| io::Error::other(error)) }
        }))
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
        let channel = GrpcOrigin::loopback(network, address).unwrap().channel();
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
