use std::{fmt, sync::Arc};

use rtdb_net::{NetStream, Network};
use rtdb_value::error::{Anomaly, Result};

use crate::{Destination, EgressPolicy, NonZeroTimeout, TransportSecurity};

/// Passive connector for destinations admitted by the node's egress policy.
#[derive(Clone)]
pub struct External {
    policy: Arc<EgressPolicy>,
    network: Arc<dyn Network>,
}

impl fmt::Debug for External {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("External").field("policy", &self.policy).finish_non_exhaustive()
    }
}

impl External {
    pub fn new(policy: Arc<EgressPolicy>, network: Arc<dyn Network>) -> Self {
        Self { policy, network }
    }

    pub fn policy(&self) -> &EgressPolicy {
        &self.policy
    }

    pub(crate) fn network(&self) -> Arc<dyn Network> {
        self.network.clone()
    }

    /// Admits the entire resolution before dialing any of its addresses.
    /// A named memory address represents the same admitted origin on in-process networks.
    pub async fn connect_tcp(
        &self,
        destination: &Destination,
        connect_timeout: NonZeroTimeout,
    ) -> Result<NetStream> {
        self.policy.check_destination(destination)?;
        dial_resolved(self.network.as_ref(), destination, connect_timeout, |address| {
            self.policy.admit_socket_addr(address).map(drop)
        }).await
    }

    pub async fn connect(
        &self,
        destination: &Destination,
        security: &TransportSecurity,
        connect_timeout: NonZeroTimeout,
    ) -> Result<NetStream> {
        if !crate::outbound_step::plaintext_connection_admitted(
            matches!(security, TransportSecurity::Plaintext),
            self.policy.allow_plaintext,
        ) {
            return Err(crate::egress::egress_denied("Plaintext outbound connection is forbidden"));
        }
        let stream = self.connect_tcp(destination, connect_timeout).await?;
        match security {
            TransportSecurity::Plaintext => Ok(stream),
            TransportSecurity::VerifiedTls { .. } => {
                self.upgrade_tls(stream, destination, security, connect_timeout).await
            }
        }
    }

    /// Upgrades a connected stream after an in-protocol request such as Postgres SSLRequest.
    pub async fn upgrade_tls(
        &self,
        stream: NetStream,
        destination: &Destination,
        security: &TransportSecurity,
        handshake_timeout: NonZeroTimeout,
    ) -> Result<NetStream> {
        let (config, server_name) = security.build_rustls_config(destination.host())?;
        stream.secure_client(server_name, config, handshake_timeout.as_duration()).await
            .map_err(|error| transport_error(format!("TLS handshake failed for {}: {error}", destination.authority())))
    }
}

fn validate_resolved_addresses(
    addresses: &[rtdb_net::NetAddress],
    destination: &Destination,
    check: impl Fn(std::net::SocketAddr) -> Result<()>,
) -> Result<()> {
    let literal = destination.host().parse::<std::net::IpAddr>().ok();
    for address in addresses {
        if let Some(socket) = address.as_tcp() {
            if !crate::outbound_step::resolved_port_matches(socket.port(), destination.port()) {
                return Err(crate::egress::egress_denied("Resolved address changed the admitted port"));
            }
            if literal.is_some_and(|ip| ip != socket.ip()) {
                return Err(crate::egress::egress_denied("Resolution changed the admitted IP address"));
            }
            check(socket)?;
        }
    }
    Ok(())
}

async fn dial_addresses(
    network: &dyn Network,
    addresses: Vec<rtdb_net::NetAddress>,
    deadline: bijection_effects::Tick,
    authority: &str,
) -> Result<NetStream> {
    let clock = network.monotonic();
    let mut last_error = transport_error(format!("No reachable address for {authority}"));
    for address in addresses {
        let remaining = deadline - clock.now();
        if remaining.is_zero() {
            return Err(transport_error(format!("Connection timed out for {authority}")));
        }
        match network.dial(&address, remaining).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = transport_error(format!("Failed to dial {address}: {error}")),
        }
    }
    Err(last_error)
}

pub(crate) async fn dial_resolved(
    network: &dyn Network,
    destination: &Destination,
    timeout: NonZeroTimeout,
    check: impl Fn(std::net::SocketAddr) -> Result<()>,
) -> Result<NetStream> {
    let authority = destination.authority();
    let within = timeout.as_duration();
    let deadline = network.monotonic().now().saturating_add(within);
    let addresses = network.resolve(destination.host(), destination.port(), within).await
        .map_err(|error| transport_error(format!("DNS lookup failed for {authority}: {error}")))?;
    validate_resolved_addresses(&addresses, destination, check)?;
    dial_addresses(network, addresses, deadline, &authority).await
}

pub(crate) fn transport_error(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::OUTBOUND_TRANSPORT, message)
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::{AtomicUsize, Ordering}, time::Duration};

    use async_trait::async_trait;
    use bijection_effects::Monotonic;
    use rtdb_effects::system;
    use rtdb_net::{BoundListener, NetAddress};

    use super::*;

    struct TestNetwork {
        clock: Arc<dyn Monotonic>,
        answers: Vec<NetAddress>,
        resolutions: AtomicUsize,
        dials: AtomicUsize,
    }

    #[async_trait]
    impl Network for TestNetwork {
        fn monotonic(&self) -> &Arc<dyn Monotonic> { &self.clock }

        async fn bind(&self, _: NetAddress) -> Result<Box<dyn BoundListener>> {
            panic!("outbound does not bind listeners");
        }

        async fn resolve(&self, host: &str, port: u16, _: Duration) -> Result<Vec<NetAddress>> {
            assert_eq!((host, port), ("service.example", 443));
            assert_eq!(self.resolutions.fetch_add(1, Ordering::SeqCst), 0);
            Ok(self.answers.clone())
        }

        async fn dial(&self, address: &NetAddress, _: Duration) -> Result<NetStream> {
            assert_eq!(address, &NetAddress::from("203.0.113.8:443".parse::<std::net::SocketAddr>().unwrap()));
            self.dials.fetch_add(1, Ordering::SeqCst);
            Ok(NetStream::plain(tokio::io::duplex(128).0, address.clone(), self.clock.clone()))
        }
    }

    #[test]
    fn resolution_cannot_redirect_a_loopback_literal_or_change_the_port() {
        let local = Destination::parse_http("http://127.0.0.1:7000").unwrap();
        for answer in ["10.0.0.1:7000", "127.0.0.1:7001"] {
            let addresses = [NetAddress::Tcp(answer.parse().unwrap())];
            assert!(validate_resolved_addresses(&addresses, &local, |_| Ok(())).is_err());
        }
    }

    #[tokio::test]
    async fn dials_only_the_one_resolution_and_refuses_mixed_answers_before_dialing() {
        for (answers, expected_dials) in [
            (vec!["203.0.113.8:443"], 1),
            (vec!["203.0.113.8:443", "10.0.0.1:443"], 0),
            (vec!["203.0.113.8:443", "169.254.169.254:443"], 0),
        ] {
            let network = Arc::new(TestNetwork {
                clock: system::monotonic(),
                answers: answers.into_iter().map(|address| NetAddress::Tcp(address.parse().unwrap())).collect(),
                resolutions: AtomicUsize::new(0),
                dials: AtomicUsize::new(0),
            });
            let policy = Arc::new(EgressPolicy::exact_hosts(["service.example"]));
            let destination = policy.admit_url("https://service.example").unwrap();
            let connector = External::new(policy, network.clone());
            let result = connector.connect_tcp(&destination, NonZeroTimeout::from_secs(2).unwrap()).await;
            assert_eq!(result.is_ok(), expected_dials == 1);
            assert_eq!(network.resolutions.load(Ordering::SeqCst), 1);
            assert_eq!(network.dials.load(Ordering::SeqCst), expected_dials);
        }
    }
}
