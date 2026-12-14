use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: u16,
    pub body: &'static str,
}

/// Public health after a successful listener bind, driven by the listener's lifecycle.
#[derive(Clone)]
pub struct HealthChecks { shutdown: CancellationToken }
impl HealthChecks {
    pub(super) fn new(shutdown: CancellationToken) -> Self { Self { shutdown } }

    pub fn started(&self) -> HealthResponse {
        HealthResponse { status: 200, body: "Started." }
    }

    pub fn alive(&self) -> HealthResponse {
        HealthResponse { status: 200, body: "Alive." }
    }

    pub fn ready(&self) -> HealthResponse {
        if self.shutdown.is_cancelled() {
            HealthResponse { status: 503, body: "Draining." }
        } else {
            HealthResponse { status: 200, body: "Ready." }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_readiness_follows_the_listener_lifecycle() {
        let shutdown = CancellationToken::new();
        let checks = HealthChecks::new(shutdown.clone());
        assert_eq!(checks.ready(), HealthResponse { status: 200, body: "Ready." });
        shutdown.cancel();
        assert_eq!(checks.ready(), HealthResponse { status: 503, body: "Draining." });
        assert_eq!(checks.alive(), HealthResponse { status: 200, body: "Alive." });
    }
}
