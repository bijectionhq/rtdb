use rtdb_database::AttachmentHealth;
use rtdb_session::node_runtime::Node;
use rtdb_value::names::DEFAULT_DATABASE;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: u16,
    pub body: &'static str,
}

/// Passive probes with fixed public responses.
#[derive(Clone)]
pub struct HealthChecks { node: Node }
impl HealthChecks {
    pub fn new(node: Node) -> Self { Self { node } }

    pub fn started(&self) -> HealthResponse {
        HealthResponse { status: 200, body: "Started." }
    }

    pub fn alive(&self) -> HealthResponse {
        let status = self.node.catalog().open_database_map().get(DEFAULT_DATABASE)
            .map(|database| database.serving().placed().health().status());
        liveness(status)
    }

    pub fn ready(&self) -> HealthResponse {
        HealthResponse { status: 200, body: "Ready." }
    }
}

fn liveness(status: Option<AttachmentHealth>) -> HealthResponse {
    if matches!(status, Some(AttachmentHealth::Failed(_))) {
        HealthResponse { status: 503, body: "Unhealthy." }
    } else {
        HealthResponse { status: 200, body: "Alive." }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::Anomaly;

    #[test]
    fn public_liveness_failure_omits_database_diagnostics() {
        let failure = Anomaly::from_code(crate::errors::HTTP, "ingestion failed on tenant-private");
        assert_eq!(liveness(Some(AttachmentHealth::Failed(failure))), HealthResponse { status: 503, body: "Unhealthy." });
    }
}
