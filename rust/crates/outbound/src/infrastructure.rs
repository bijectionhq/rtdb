use std::{net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr}, sync::Arc};

use http::uri::PathAndQuery;
use rtdb_net::{NetStream, Network};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    Destination, DestinationScheme, NonZeroTimeout, TransportSecurity, TrustAnchors,
    connector::{dial_resolved, transport_error},
    egress::{EgressPolicy, egress_denied},
};

#[path = "http_client_w47_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod http_client_w47_step;

/// Each grant has its own pool. A dial resolves exactly once on the injected
/// network and checks the entire answer before trying the first address.
pub(crate) fn pool(
    network: Arc<dyn Network>, destination: &Destination, security: &TransportSecurity, grant: crate::EgressPolicy,
) -> Result<bijection_outbound::HttpClient> {
    grant.check_destination(destination)?;
    let server_name = match security {
        TransportSecurity::VerifiedTls { server_name, .. } => server_name.as_deref().map(str::as_bytes),
        TransportSecurity::Plaintext => None,
    };
    if !http_client_w47_step::admits_server_name(server_name, destination.host().as_bytes()) {
        return Err(crate::egress::egress_denied("HTTP TLS identity must match the admitted origin"));
    }
    let policy = bijection_outbound::EgressPolicy {
        hosts: vec![bijection_outbound::HostRule::Exact(destination.host().into())],
        ports: vec![destination.port()],
        allow_private: grant.allow_private,
        allow_loopback: grant.allow_loopback,
        allow_http: destination.scheme() == DestinationScheme::Http,
    };
    let origin = destination.clone();
    let clock = network.monotonic().clone();
    bijection_outbound::HttpClient::with_dialer(policy, security.foundation()?, clock, move |within: std::time::Duration| {
        let (network, origin, grant) = (network.clone(), origin.clone(), grant.clone());
        async move {
            let timeout = NonZeroTimeout::new(within).map_err(std::io::Error::other)?;
            dial_resolved(network.as_ref(), &origin, timeout, |address| grant.admit_socket_addr(address))
                .await.map_err(std::io::Error::other)
        }
    }).map_err(crate::errors::outbound)
}

/// One exact HTTP origin named by operator configuration.
#[derive(Clone, Debug)]
pub struct InfrastructureEndpoint {
    origin: Destination,
    security: TransportSecurity,
}

impl InfrastructureEndpoint {
    pub fn new(url: &str, anchors: Option<TrustAnchors>) -> Result<Self> {
        let origin = Destination::parse_http(url)?;
        check_host(&origin)?;
        if !crate::outbound_step::infrastructure_security_admitted(
            origin.scheme() == DestinationScheme::Https,
            anchors.is_some(),
        ) {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS,
                "Infrastructure HTTPS requires explicit trust anchors and HTTP requires explicit plaintext"));
        }
        let security = match anchors {
            Some(anchors) => {
                let security = TransportSecurity::VerifiedTls { anchors, server_name: None, client_identity: None };
                security.build_rustls_config(origin.host())?;
                security
            }
            None => TransportSecurity::Plaintext,
        };
        Ok(Self { origin, security })
    }

    /// One pinned pool for a foundation driver that never changes origin.
    pub fn bind(&self, network: Arc<dyn Network>) -> Result<bijection_outbound::HttpClient> {
        pool(network, &self.origin, &self.security, configured(self.origin.host()))
    }
}

/// An operating environment's instance-metadata service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetadataService {
    Ec2Ipv4,
    Ec2Ipv6,
    Ecs,
}

impl MetadataService {
    fn address(self) -> SocketAddr {
        let ip = match self {
            Self::Ec2Ipv4 => IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
            Self::Ec2Ipv6 => IpAddr::V6(Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)),
            Self::Ecs => IpAddr::V4(Ipv4Addr::new(169, 254, 170, 2)),
        };
        SocketAddr::new(ip, 80)
    }
}

/// A metadata request target minted by an explicitly configured infrastructure grant.
#[derive(Clone, Debug)]
pub(crate) struct MetadataDestination {
    service: MetadataService,
    http: Destination,
}

/// Passive connector for exactly the configured origins and optional metadata service.
#[derive(Clone)]
pub struct Infrastructure {
    network: Arc<dyn Network>,
    pub(crate) endpoints: Arc<[(Destination, bijection_outbound::HttpClient)]>,
    metadata: Option<MetadataService>,
}

impl Infrastructure {
    pub fn new(
        network: Arc<dyn Network>,
        endpoints: Vec<InfrastructureEndpoint>,
        metadata: Option<MetadataService>,
    ) -> Result<Self> {
        for (index, endpoint) in endpoints.iter().enumerate() {
            if endpoints.iter().take(index).any(|other| endpoint.origin.same_origin(&other.origin)) {
                return Err(egress_denied("Infrastructure origin is configured more than once"));
            }
        }
        let endpoints = endpoints.into_iter().map(|endpoint| {
            let client = endpoint.bind(network.clone())?;
            Ok((endpoint.origin, client))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Self { network, endpoints: endpoints.into(), metadata })
    }

    pub(crate) fn network(&self) -> &dyn Network {
        self.network.as_ref()
    }

    pub(crate) fn admit_url(&self, url: &str) -> Result<(Destination, &bijection_outbound::HttpClient)> {
        let destination = Destination::parse_http(url)?;
        check_host(&destination)?;
        let (_, client) = self.endpoints.iter().find(|(origin, _)| origin.same_origin(&destination))
            .ok_or_else(|| egress_denied("HTTP origin is outside the configured infrastructure grant"))?;
        Ok((destination, client))
    }

    pub(crate) fn metadata(&self, path: PathAndQuery) -> Result<MetadataDestination> {
        let service = self.metadata.ok_or_else(|| egress_denied("No instance metadata service is configured"))?;
        if !crate::outbound_step::metadata_path_valid(path.path().starts_with('/'), path.path().starts_with("//")) {
            return Err(egress_denied("Metadata requires an origin-form request path"));
        }
        let host = service.address().ip().to_string();
        let http = Destination { scheme: DestinationScheme::Http, host, port: service.address().port(), path_and_query: Some(path.to_string()) };
        Ok(MetadataDestination { service, http })
    }

    pub(crate) fn admit_metadata<'a>(&self, destination: &'a MetadataDestination) -> Result<&'a Destination> {
        if self.metadata != Some(destination.service) {
            return Err(egress_denied("Metadata destination is outside the configured infrastructure grant"));
        }
        Ok(&destination.http)
    }

    pub(crate) async fn connect_metadata(&self, destination: &MetadataDestination, timeout: NonZeroTimeout) -> Result<NetStream> {
        self.network.dial(&destination.service.address().into(), timeout.as_duration()).await
            .map_err(|error| transport_error(format!("Instance metadata connection failed: {error}")))
    }
}

pub(crate) fn configured(host: &str) -> EgressPolicy {
    EgressPolicy {
        allow_private: true,
        allow_loopback: true,
        allow_plaintext: true,
        ..EgressPolicy::exact_hosts([host])
    }
}

pub(crate) fn check_host(destination: &Destination) -> Result<()> {
    configured(destination.host()).check_destination(destination)
}

#[cfg(test)]
mod tests {
    #[test]
    fn tls_override_matches_only_the_complete_host_under_ascii_case_folding() {
        use super::http_client_w47_step::admits_server_name;

        let host = b"example.org";
        assert!(admits_server_name(None, host));
        assert!(admits_server_name(Some(b"EXAMPLE.Org"), host));
        assert!(!admits_server_name(Some(b"example.or"), host));
        assert!(!admits_server_name(Some(b"example.org."), host));
        assert!(!admits_server_name(Some(b"example-org"), host));
        for a in 0..=u8::MAX {
            for b in 0..=u8::MAX {
                assert_eq!(admits_server_name(Some(&[a]), &[b]), a.eq_ignore_ascii_case(&b));
            }
        }
    }

    use std::{num::NonZeroUsize, time::Duration};

    use http::{HeaderMap, Method};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_net::{MemoryNetwork, NetAddress};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::HttpClient;

    #[test]
    fn infrastructure_matches_exact_origins_without_admitting_metadata_urls() {
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let endpoint = InfrastructureEndpoint::new("http://provider.example:8080/objects", None).unwrap();
        let grant = Infrastructure::new(network, vec![endpoint], Some(MetadataService::Ec2Ipv4)).unwrap();
        assert!(grant.admit_url("http://provider.example:8080/object?version=1").is_ok());
        for url in [
            "http://provider.example/object",
            "https://provider.example:8080/object",
            "http://sub.provider.example:8080/object",
            "http://169.254.169.254/latest",
            "http://metadata.google.internal/latest",
            "http://[fd00:ec2::254]/latest",
        ] {
            assert!(grant.admit_url(url).is_err(), "{url}");
        }
        assert!(InfrastructureEndpoint::new("https://provider.example/", None).is_err());
    }

    #[tokio::test]
    async fn only_a_configured_infrastructure_metadata_destination_dials_metadata() {
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let service = MetadataService::Ec2Ipv4;
        let mut listener = network.bind(NetAddress::Tcp(service.address())).await.unwrap();
        let grant = Infrastructure::new(network.clone(), vec![], Some(service)).unwrap();
        let without = Infrastructure::new(network, vec![], None).unwrap();
        let external = configured("169.254.169.254");
        assert!(external.admit_url("http://169.254.169.254/latest").is_err());
        assert!(external.admit_url("http://[fd00:ec2::254]/latest").is_err());
        let path: PathAndQuery = "/latest".parse().unwrap();
        assert!(without.metadata(path.clone()).is_err());
        let destination = grant.metadata(path).unwrap();
        assert!(without.admit_metadata(&destination).is_err());
        assert!(grant.admit_url("http://169.254.169.254/latest").is_err());
        let client = HttpClient::new(grant, MemoryBudget::new(1024));
        let timeout = NonZeroTimeout::new(Duration::from_secs(2)).unwrap();
        let server = async {
            let mut stream = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            assert!(head.starts_with(b"GET /latest HTTP/1.1\r\n"));
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await.unwrap();
        };
        let response = client.send_metadata(
            "/latest".parse().unwrap(), Method::GET, HeaderMap::new(), timeout, NonZeroUsize::new(64).unwrap(),
        );
        let (response, ()) = tokio::join!(response, server);
        assert_eq!(response.unwrap().into_body(), "ok");
    }
}
