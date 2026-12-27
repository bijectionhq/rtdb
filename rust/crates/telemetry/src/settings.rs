//! What a process is told to export and where. The process root decodes these from its configuration.

use std::time::Duration;

use rtdb_outbound::{InfrastructureEndpoint, TrustAnchors, binding::ExportEndpoint};
use rtdb_value::error::{Anomaly, Result};

#[path = "settings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settings_step;

#[derive(Clone, Debug)]
pub struct TracingSettings { pub enabled: bool, pub endpoint: String, pub ca_anchors: Option<TrustAnchors>, pub service_name: String, pub query_tracing: bool, pub transaction_tracing: bool }

/// One destination of the metrics.
#[derive(Clone, Debug)]
pub enum ModuleSettings {
    CloudWatch { namespace: String },
    Otlp(OtlpSettings),
}

/// A validated, signal-specific collector endpoint and a positive publication interval.
#[derive(Clone, Debug)]
pub struct OtlpSettings { endpoint: ExportEndpoint, interval: Duration }

impl OtlpSettings {
    pub fn new(endpoint: ExportEndpoint, interval: Duration) -> Result<Self> {
        let uri = endpoint.url.parse::<http::Uri>().map_err(|_| invalid("Invalid OTLP metrics URI"))?;
        if !settings_step::otlp_uri_valid(uri.authority().is_some(), endpoint.url.contains('#'), uri.path().ends_with("/v1/metrics")) {
            return Err(invalid("OTLP metrics require an absolute HTTP or HTTPS endpoint ending in /v1/metrics"));
        }
        InfrastructureEndpoint::new(&endpoint.url, endpoint.anchors.clone())?;
        if !settings_step::otlp_interval_nanos_valid(interval.as_nanos()) {
            return Err(invalid("OTLP metrics interval must be at least one millisecond and fit signed nanoseconds"));
        }
        Ok(Self { endpoint, interval })
    }
    pub fn interval(&self) -> Duration { self.interval }
    pub fn endpoint(&self) -> ExportEndpoint { self.endpoint.clone() }
}

fn invalid(message: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::METRICS_EXPORT, message) }
