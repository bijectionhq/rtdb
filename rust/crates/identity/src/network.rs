//! Network capabilities issued at process composition.

use std::{num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Uri, header::CONTENT_TYPE, uri::{PathAndQuery, Scheme}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_outbound::{
    HttpClient, HttpResponse, HttpStream, Infrastructure, InfrastructureEndpoint, MetadataDestination,
    MetadataService, NonZeroTimeout, TrustAnchors,
    errors::OUTBOUND_TLS,
};
use rtdb_value::error::{Anomaly, Result};

mod azure;
mod gossip;
mod members;
pub use azure::{AzureCredentialEndpoint, AzureCredentialTransport, AzureStorage, AzureStoragePorts};
pub use gossip::{GOSSIP_ALPN, GossipChannel, GossipDial, GossipDialer, GossipListener, GossipServing, GossipTarget};
pub use members::{
    Cache, CachePeer, CachePorts, Job, JobClient, JobServer, MemberChannel, MemberContext,
    MemberDialer, MemberListener, NamedMember,
};

pub const MAX_EXPORT_RESPONSE: NonZeroUsize = NonZeroUsize::new(65_536).unwrap();

/// Deployment settings for one exact exporter endpoint.
pub struct ExportEndpoint {
    pub url: String,
    pub anchors: Option<TrustAnchors>,
}

/// Telemetry uses selected by the server role from its deployment snapshot.
pub struct ServerTelemetry<T> {
    pub otlp: Option<ExportEndpoint>,
    pub azure_monitor: Vec<(ExportEndpoint, T)>,
}

/// Named telemetry projections. A trace binding failure disables that optional exporter.
pub struct TelemetryPorts<T> {
    pub otlp: Option<Result<Otlp>>,
    pub azure_monitor: Vec<(AzureMonitor, T)>,
}

/// A process role's closed description of the network uses it requires.
pub trait Role: sealed::Role {
    type Ports;
    type Context;
}

mod sealed {
    use super::*;

    pub trait Role {
        fn issue(
            self,
            network: &Arc<dyn Network>,
            context: &<Self as super::Role>::Context,
        ) -> Result<<Self as super::Role>::Ports>
        where
            Self: super::Role;
    }
}

pub fn bind<R: Role>(
    settings: R,
    network: &Arc<dyn Network>,
    context: &R::Context,
) -> Result<R::Ports> {
    sealed::Role::issue(settings, network, context)
}

impl<T> Role for ServerTelemetry<T> {
    type Ports = TelemetryPorts<T>;
    type Context = Arc<MemoryBudget>;
}

impl<T> sealed::Role for ServerTelemetry<T> {
    fn issue(self, network: &Arc<dyn Network>, memory: &<Self as Role>::Context) -> Result<<Self as Role>::Ports> {
        let azure_monitor = self.azure_monitor.into_iter().map(|(endpoint, settings)| {
            Export::bind(endpoint, network, memory).map(|export| (AzureMonitor(export), settings))
        }).collect::<Result<_>>()?;
        let otlp = self.otlp.map(|endpoint| Export::bind(endpoint, network, memory).map(Otlp));
        Ok(TelemetryPorts { otlp, azure_monitor })
    }
}

/// A storage role selects either its managed account or separately supplied material.
pub enum GoogleCredentials<Supplied, Managed = ()> {
    Managed(Managed),
    Supplied(Supplied),
}

pub struct GoogleStorage<T> {
    pub object_origin: String,
    pub anchors: Option<TrustAnchors>,
    pub credentials: GoogleCredentials<T>,
}

pub struct GoogleStoragePorts<T> {
    pub objects: HttpClient<Infrastructure>,
    pub credentials: GoogleCredentials<T, GoogleMetadata>,
}

impl<T> Role for GoogleStorage<T> {
    type Ports = GoogleStoragePorts<T>;
    type Context = Arc<MemoryBudget>;
}

impl<T> sealed::Role for GoogleStorage<T> {
    fn issue(self, network: &Arc<dyn Network>, memory: &<Self as Role>::Context) -> Result<<Self as Role>::Ports> {
        let origin = InfrastructureEndpoint::new(&self.object_origin, self.anchors)?;
        let objects = Infrastructure::new(Arc::clone(network), vec![origin], None)?;
        let credentials = match self.credentials {
            GoogleCredentials::Managed(()) => {
                let grant = Infrastructure::new(Arc::clone(network), vec![], Some(MetadataService::Google))?;
                let target = grant.metadata(PathAndQuery::from_static("/computeMetadata/v1/instance/service-accounts/default/token"))?;
                GoogleCredentials::Managed(GoogleMetadata {
                    target,
                    client: HttpClient::new(grant, Arc::clone(memory)),
                    timeout: NonZeroTimeout::from_secs(5)?,
                })
            }
            GoogleCredentials::Supplied(value) => GoogleCredentials::Supplied(value),
        };
        Ok(GoogleStoragePorts { objects: HttpClient::new(objects, Arc::clone(memory)), credentials })
    }
}

/// The Google metadata effect for the configured platform account.
pub struct GoogleMetadata {
    target: MetadataDestination,
    client: HttpClient<Infrastructure>,
    timeout: NonZeroTimeout,
}

impl GoogleMetadata {
    pub async fn token_response(&self) -> Result<HttpResponse> {
        let mut headers = HeaderMap::new();
        headers.insert("metadata-flavor", HeaderValue::from_static("Google"));
        self.client.send_metadata(
            &self.target, Method::GET, headers, self.timeout, NonZeroUsize::new(16_384).unwrap(),
        ).await
    }
}

struct Export {
    uri: Uri,
    client: HttpClient<Infrastructure>,
    timeout: NonZeroTimeout,
}

impl Export {
    fn bind(
        settings: ExportEndpoint,
        network: &Arc<dyn Network>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let uri: Uri = settings.url.parse().map_err(|_| {
            Anomaly::from_code(OUTBOUND_TLS, "Exporter endpoint requires an absolute HTTP or HTTPS URI")
        })?;
        if settings.url.contains('#') || uri.authority().is_none()
            || (uri.scheme() != Some(&Scheme::HTTP) && uri.scheme() != Some(&Scheme::HTTPS))
        {
            return Err(Anomaly::from_code(OUTBOUND_TLS, "Exporter endpoint requires an absolute HTTP or HTTPS URI"));
        }
        let endpoint = InfrastructureEndpoint::new(&settings.url, settings.anchors)?;
        let scope = Infrastructure::new(Arc::clone(network), vec![endpoint], None)?;
        Ok(Self {
            uri,
            client: HttpClient::new(scope, Arc::clone(memory)),
            timeout: NonZeroTimeout::from_secs(10)?,
        })
    }

    async fn post(&self, content_type: &'static str, payload: Bytes) -> Result<HttpStream> {
        let mut request = Request::new(payload);
        *request.method_mut() = http::Method::POST;
        *request.uri_mut() = self.uri.clone();
        request.headers_mut().insert(CONTENT_TYPE, http::HeaderValue::from_static(content_type));
        self.client.stream(request, self.timeout, MAX_EXPORT_RESPONSE).await
    }
}

/// Sends OTLP protobuf only to the bound collector.
pub struct Otlp(Export);

impl Otlp {
    pub async fn post(&self, payload: Bytes) -> Result<HttpStream> {
        self.0.post("application/x-protobuf", payload).await
    }
}

/// Sends Azure Monitor envelopes only to the bound ingestion endpoint.
pub struct AzureMonitor(Export);

impl AzureMonitor {
    pub async fn post(&self, payload: Bytes) -> Result<HttpStream> {
        self.0.post("application/x-json-stream", payload).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_net::MemoryNetwork;
    use rtdb_outbound::errors::OUTBOUND_EGRESS;

    #[test]
    fn telemetry_requires_anchors_and_refuses_metadata_urls() {
        let network: Arc<dyn Network> =
            Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(1 << 20);
        for (url, code) in [
            ("https://telemetry.example/v1/traces", OUTBOUND_TLS),
            ("http://169.254.169.254/v2/track", OUTBOUND_EGRESS),
        ] {
            let endpoint = || ExportEndpoint { url: url.into(), anchors: None };
            let trace = bind(
                ServerTelemetry::<()> { otlp: Some(endpoint()), azure_monitor: vec![] },
                &network,
                &memory,
            ).unwrap().otlp.unwrap();
            assert!(matches!(trace, Err(error) if error.code == code));
            let metrics = bind(
                ServerTelemetry { otlp: None, azure_monitor: vec![(endpoint(), ())] },
                &network,
                &memory,
            );
            assert!(matches!(metrics, Err(error) if error.code == code));
        }
    }
}
