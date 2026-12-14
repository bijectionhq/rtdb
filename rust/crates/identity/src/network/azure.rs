use std::{net::{IpAddr, SocketAddr}, num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use http::{Method, Request, Uri, header::{AUTHORIZATION, PROXY_AUTHORIZATION}, uri::Scheme};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_outbound::{
    HttpClient, HttpResponse, Infrastructure, InfrastructureEndpoint, MetadataService, NonZeroTimeout,
    TrustAnchors, errors::OUTBOUND_EGRESS, infrastructure::AzureAppAddress,
};
use rtdb_value::error::{Anomaly, Result};

use super::{Role, sealed};

const TOKEN_RESPONSE_LIMIT: NonZeroUsize = NonZeroUsize::new(65_536).unwrap();
const IMDS_TOKEN_URL: &str = "http://169.254.169.254/metadata/identity/oauth2/token";

pub enum AzureCredentialEndpoint {
    VirtualMachine,
    AppService { url: String, anchors: Option<TrustAnchors> },
    Workload { authority: String, tenant: String, anchors: TrustAnchors },
}

pub struct AzureStorage {
    pub object_origin: String,
    pub object_anchors: Option<TrustAnchors>,
    pub credential_endpoint: Option<AzureCredentialEndpoint>,
}

pub struct AzureStoragePorts {
    pub objects: HttpClient<Infrastructure>,
    pub credential: Option<AzureCredentialTransport>,
}

impl Role for AzureStorage {
    type Ports = AzureStoragePorts;
    type Context = Arc<MemoryBudget>;
}

impl sealed::Role for AzureStorage {
    fn issue(self, network: &Arc<dyn Network>, memory: &Arc<MemoryBudget>) -> Result<AzureStoragePorts> {
        let origin = InfrastructureEndpoint::new(&self.object_origin, self.object_anchors)?;
        let objects = Infrastructure::new(Arc::clone(network), vec![origin], None)?;
        let credential = self.credential_endpoint
            .map(|endpoint| AzureCredentialTransport::bind(endpoint, network, memory)).transpose()?;
        Ok(AzureStoragePorts { objects: HttpClient::new(objects, Arc::clone(memory)), credential })
    }
}

enum Exchange {
    Https(HttpClient<Infrastructure>),
    Metadata { grant: Infrastructure, client: HttpClient<Infrastructure> },
}

/// The Azure SDK's bounded exchange for one selected credential endpoint.
pub struct AzureCredentialTransport {
    endpoint: Uri,
    method: Method,
    exchange: Exchange,
    timeout: NonZeroTimeout,
}

impl AzureCredentialTransport {
    fn bind(
        settings: AzureCredentialEndpoint,
        network: &Arc<dyn Network>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let (endpoint, method, exchange) = match settings {
            AzureCredentialEndpoint::VirtualMachine => {
                let endpoint = Uri::from_static(IMDS_TOKEN_URL);
                let grant = Infrastructure::new(Arc::clone(network), vec![], Some(MetadataService::Azure))?;
                let client = HttpClient::new(grant.clone(), Arc::clone(memory));
                (endpoint, Method::GET, Exchange::Metadata { grant, client })
            }
            AzureCredentialEndpoint::AppService { url, anchors } => {
                let endpoint = parse_endpoint(&url)?;
                let exchange = match (endpoint.scheme(), anchors) {
                    (Some(scheme), Some(anchors)) if scheme == &Scheme::HTTPS => {
                        https(&url, anchors, network, memory)?
                    }
                    (Some(scheme), None) if scheme == &Scheme::HTTP => {
                        let host = endpoint.host().expect("validated endpoint authority").trim_matches(['[', ']']);
                        let ip: IpAddr = host.parse().map_err(|_| denied("Azure App Service metadata requires a literal IP"))?;
                        let socket = SocketAddr::new(ip, endpoint.port_u16().unwrap_or(80));
                        let service = MetadataService::AzureAppService(AzureAppAddress::new(socket)?);
                        let grant = Infrastructure::new(Arc::clone(network), vec![], Some(service))?;
                        let client = HttpClient::new(grant.clone(), Arc::clone(memory));
                        Exchange::Metadata { grant, client }
                    }
                    _ => return Err(denied("Azure App Service needs local HTTP or explicitly pinned HTTPS")),
                };
                (endpoint, Method::GET, exchange)
            }
            AzureCredentialEndpoint::Workload { authority, tenant, anchors } => {
                let base = parse_endpoint(&authority)?;
                if base.path() != "/" || tenant.is_empty() || matches!(tenant.as_str(), "." | "..")
                    || !tenant.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.'))
                {
                    return Err(denied("Azure workload credentials require an authority origin and an exact tenant"));
                }
                let url = format!("{}/{tenant}/oauth2/v2.0/token", authority.trim_end_matches('/'));
                let endpoint = parse_endpoint(&url)?;
                (endpoint, Method::POST, https(&url, anchors, network, memory)?)
            }
        };
        Ok(Self { endpoint, method, exchange, timeout: NonZeroTimeout::from_secs(10)? })
    }

    pub async fn send(&self, request: Request<Bytes>) -> Result<HttpResponse> {
        let uri = request.uri();
        if request.method() != &self.method || !same_origin(uri, &self.endpoint)
            || uri.path() != self.endpoint.path()
            || (self.method == Method::POST && uri.query().is_some())
        {
            return Err(denied("Azure credential request is outside its bound endpoint"));
        }
        match &self.exchange {
            Exchange::Https(client) => client.send(request, self.timeout, TOKEN_RESPONSE_LIMIT).await,
            Exchange::Metadata { grant, client } => {
                if !request.body().is_empty() || request.headers().contains_key(AUTHORIZATION)
                    || request.headers().contains_key(PROXY_AUTHORIZATION)
                {
                    return Err(denied("Azure metadata request carries an unrelated credential or body"));
                }
                let path = uri.path_and_query().cloned()
                    .ok_or_else(|| denied("Azure metadata request requires an origin-form target"))?;
                let target = grant.metadata(path)?;
                let (parts, _) = request.into_parts();
                client.send_metadata(&target, Method::GET, parts.headers, self.timeout, TOKEN_RESPONSE_LIMIT).await
            }
        }
    }
}

fn https(
    url: &str,
    anchors: TrustAnchors,
    network: &Arc<dyn Network>,
    memory: &Arc<MemoryBudget>,
) -> Result<Exchange> {
    let origin = InfrastructureEndpoint::new(url, Some(anchors))?;
    let grant = Infrastructure::new(Arc::clone(network), vec![origin], None)?;
    Ok(Exchange::Https(HttpClient::new(grant, Arc::clone(memory))))
}

fn parse_endpoint(url: &str) -> Result<Uri> {
    let endpoint: Uri = url.parse().map_err(|_| denied("Invalid Azure credential endpoint"))?;
    let has_authority = endpoint.authority().is_some_and(|authority| !authority.as_str().contains('@'));
    let has_scheme = endpoint.scheme() == Some(&Scheme::HTTPS) || endpoint.scheme() == Some(&Scheme::HTTP);
    if !has_authority || !has_scheme || endpoint.query().is_some() || url.contains('#') {
        return Err(denied("Azure credential endpoint requires an absolute URI without userinfo or query"));
    }
    Ok(endpoint)
}

fn same_origin(left: &Uri, right: &Uri) -> bool {
    let default_port = if right.scheme() == Some(&Scheme::HTTPS) { 443 } else { 80 };
    left.scheme() == right.scheme()
        && left.authority().is_some_and(|authority| !authority.as_str().contains('@'))
        && left.host().zip(right.host()).is_some_and(|(left, right)| left.eq_ignore_ascii_case(right))
        && left.port_u16().unwrap_or(default_port) == right.port_u16().unwrap_or(default_port)
}

fn denied(message: &'static str) -> Anomaly {
    Anomaly::from_code(OUTBOUND_EGRESS, message)
}
