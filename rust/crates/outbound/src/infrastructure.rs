use std::{net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr}, sync::Arc};

use http::uri::PathAndQuery;
use rtdb_net::{NetStream, Network};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    Destination, DestinationScheme, NonZeroTimeout, TransportSecurity, TrustAnchors,
    connector::{dial_resolved, secure, transport_error},
    egress::{egress_denied, is_reserved_ip, is_metadata_host},
};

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
        let security = match (origin.scheme(), anchors) {
            (DestinationScheme::Https, Some(anchors)) => {
                let security = TransportSecurity::VerifiedTls { anchors, server_name: None, client_identity: None };
                security.build_rustls_config(origin.host())?;
                security
            }
            (DestinationScheme::Http, None) => TransportSecurity::Plaintext,
            _ => return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS,
                "Infrastructure HTTPS requires explicit trust anchors and HTTP requires explicit plaintext")),
        };
        Ok(Self { origin, security })
    }
}

/// An operating environment's instance-metadata service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetadataService {
    Ec2Ipv4,
    Ec2Ipv6,
    Ecs,
    Azure,
    AzureAppService(AzureAppAddress),
    Google,
}

/// Exact local address supplied by the Azure App Service platform.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AzureAppAddress(SocketAddr);

impl AzureAppAddress {
    pub fn new(address: SocketAddr) -> Result<Self> {
        let ip = address.ip().to_canonical();
        let local = ip.is_loopback() || match ip {
            IpAddr::V4(ip) => ip.is_link_local(),
            IpAddr::V6(ip) => ip.is_unicast_link_local(),
        };
        if !local || address.port() == 0 {
            return Err(egress_denied("Azure App Service metadata requires a local IP address and nonzero port"));
        }
        Ok(Self(address))
    }
}

impl MetadataService {
    fn address(self) -> SocketAddr {
        let ip = match self {
            Self::Ec2Ipv4 | Self::Azure | Self::Google => IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
            Self::Ec2Ipv6 => IpAddr::V6(Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)),
            Self::Ecs => IpAddr::V4(Ipv4Addr::new(169, 254, 170, 2)),
            Self::AzureAppService(address) => return address.0,
        };
        SocketAddr::new(ip, 80)
    }
}

/// A metadata request target minted by an explicitly configured infrastructure grant.
#[derive(Clone, Debug)]
pub struct MetadataDestination {
    service: MetadataService,
    http: Destination,
}

/// Passive connector for exactly the configured origins and optional metadata service.
#[derive(Clone)]
pub struct Infrastructure {
    network: Arc<dyn Network>,
    endpoints: Arc<[InfrastructureEndpoint]>,
    metadata: Option<MetadataService>,
}

impl Infrastructure {
    pub(crate) fn aws_metadata<B>(&self, request: &http::Request<B>) -> Result<MetadataDestination> {
        let service = match self.metadata {
            Some(service @ (MetadataService::Ec2Ipv4 | MetadataService::Ec2Ipv6 | MetadataService::Ecs)) => service,
            _ => return Err(egress_denied("AWS instance or task credentials require a configured metadata grant")),
        };
        let uri = request.uri();
        let path = uri.path_and_query().cloned()
            .ok_or_else(|| egress_denied("AWS metadata request requires a path"))?;
        let destination = self.metadata(path)?;
        let matches_service = uri.authority().is_some_and(|authority| {
            authority.as_str() == destination.http.http_authority() || authority.as_str() == service.address().to_string()
        });
        if uri.scheme() != Some(&http::uri::Scheme::HTTP) || !matches_service {
            return Err(egress_denied("AWS plaintext traffic is limited to the configured metadata service"));
        }
        let headers = request.headers();
        let service_auth = headers.get(http::header::AUTHORIZATION).is_some_and(|value| {
            service != MetadataService::Ecs || request.method() != http::Method::GET
                || value.as_bytes().starts_with(b"AWS4")
        });
        if service_auth || headers.contains_key(http::header::PROXY_AUTHORIZATION)
            || headers.contains_key("x-amz-security-token") || headers.contains_key("x-amz-date")
        {
            return Err(egress_denied("AWS metadata cannot carry service credentials"));
        }
        Ok(destination)
    }

    pub fn new(
        network: Arc<dyn Network>,
        endpoints: Vec<InfrastructureEndpoint>,
        metadata: Option<MetadataService>,
    ) -> Result<Self> {
        for (index, endpoint) in endpoints.iter().enumerate() {
            if endpoints[..index].iter().any(|other| endpoint.origin.same_origin(&other.origin)) {
                return Err(egress_denied("Infrastructure origin is configured more than once"));
            }
        }
        Ok(Self { network, endpoints: endpoints.into(), metadata })
    }

    pub(crate) fn network(&self) -> &dyn Network {
        self.network.as_ref()
    }

    pub(crate) fn admit_url(&self, url: &str) -> Result<(Destination, &TransportSecurity)> {
        let destination = Destination::parse_http(url)?;
        check_host(&destination)?;
        let endpoint = self.endpoints.iter().find(|endpoint| endpoint.origin.same_origin(&destination))
            .ok_or_else(|| egress_denied("HTTP origin is outside the configured infrastructure grant"))?;
        Ok((destination, &endpoint.security))
    }

    pub(crate) async fn connect(
        &self,
        destination: &Destination,
        security: &TransportSecurity,
        timeout: NonZeroTimeout,
    ) -> Result<NetStream> {
        let stream = dial_resolved(self.network.as_ref(), destination, timeout, |address| check_ip(address.ip())).await?;
        match security {
            TransportSecurity::Plaintext => Ok(stream),
            TransportSecurity::VerifiedTls { .. } => secure(stream, destination, security, timeout).await,
        }
    }

    pub fn metadata(&self, path: PathAndQuery) -> Result<MetadataDestination> {
        let service = self.metadata.ok_or_else(|| egress_denied("No instance metadata service is configured"))?;
        if !path.path().starts_with('/') || path.path().starts_with("//") {
            return Err(egress_denied("Metadata requires an origin-form request path"));
        }
        let host = match service {
            MetadataService::Google => "metadata.google.internal".into(),
            _ => service.address().ip().to_string(),
        };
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

fn check_host(destination: &Destination) -> Result<()> {
    if is_metadata_host(destination.host()) {
        return Err(egress_denied("Instance metadata requires a typed infrastructure grant"));
    }
    if let Ok(ip) = destination.host().parse() {
        check_ip(ip)?;
    }
    Ok(())
}

fn check_ip(ip: IpAddr) -> Result<()> {
    if is_reserved_ip(ip) {
        return Err(egress_denied("The configured origin resolved to a blocked address"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use http::{HeaderMap, Method};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_net::{MemoryNetwork, NetAddress};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{EgressPolicy, HostRule, HttpClient};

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
        let external = EgressPolicy { allowed_hosts: vec![HostRule::Any], allow_plaintext: true,
            allow_private: true, allow_loopback: true, ..EgressPolicy::default() };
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
        let (response, ()) = tokio::join!(client.send_metadata(&destination, Method::GET,
            HeaderMap::new(), timeout, NonZeroUsize::new(64).unwrap()), server);
        assert_eq!(response.unwrap().body, "ok");
    }
}
