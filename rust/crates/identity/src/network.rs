//! Network capabilities issued at process composition.

use std::{num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use http::{Request, Uri, header::CONTENT_TYPE, uri::Scheme};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_outbound::{
    HttpClient, HttpStream, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors,
    errors::OUTBOUND_TLS,
};
use rtdb_value::error::{Anomaly, Result};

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

pub fn bind<T>(
    settings: ServerTelemetry<T>,
    network: &Arc<dyn Network>,
    memory: &Arc<MemoryBudget>,
) -> Result<TelemetryPorts<T>> {
    let azure_monitor = settings.azure_monitor.into_iter().map(|(endpoint, settings)| {
        Export::bind(endpoint, network, memory).map(|export| (AzureMonitor(export), settings))
    }).collect::<Result<_>>()?;
    let otlp = settings.otlp.map(|endpoint| Export::bind(endpoint, network, memory).map(Otlp));
    Ok(TelemetryPorts { otlp, azure_monitor })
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
