//! Network capabilities issued at process composition.

use std::{num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use http::{Method, Request, Uri, header::CONTENT_TYPE, uri::Scheme};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_outbound::{
    HttpClient, HttpStream, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors,
    errors::OUTBOUND_TLS,
};
use rtdb_value::error::{Anomaly, Result};

mod gossip;
mod members;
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
pub struct ServerTelemetry {
    pub otlp: Option<ExportEndpoint>,
}

/// Named telemetry projections. A trace binding failure disables that optional exporter.
pub struct TelemetryPorts {
    pub otlp: Option<Result<Otlp>>,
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

impl Role for ServerTelemetry {
    type Ports = TelemetryPorts;
    type Context = Arc<MemoryBudget>;
}

impl sealed::Role for ServerTelemetry {
    fn issue(self, network: &Arc<dyn Network>, memory: &<Self as Role>::Context) -> Result<<Self as Role>::Ports> {
        let otlp = self.otlp.map(|endpoint| Otlp::bind(endpoint, network, memory));
        Ok(TelemetryPorts { otlp })
    }
}

/// Sends OTLP protobuf only to the bound collector.
pub struct Otlp {
    uri: Uri,
    client: HttpClient<Infrastructure>,
    timeout: NonZeroTimeout,
}

impl Otlp {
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

    pub async fn post(&self, payload: Bytes) -> Result<HttpStream> {
        let mut request = Request::new(payload);
        *request.method_mut() = Method::POST;
        *request.uri_mut() = self.uri.clone();
        request.headers_mut().insert(CONTENT_TYPE, http::HeaderValue::from_static("application/x-protobuf"));
        self.client.stream(request, self.timeout, MAX_EXPORT_RESPONSE).await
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
            let endpoint = ExportEndpoint { url: url.into(), anchors: None };
            let trace = bind(
                ServerTelemetry { otlp: Some(endpoint) },
                &network,
                &memory,
            ).unwrap().otlp.unwrap();
            assert!(matches!(trace, Err(error) if error.code == code));
        }
    }
}
