#[path = "checks_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checks_step;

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
        let (status, body) = checks_step::response(checks_step::Probe::Started, false);
        HealthResponse { status, body }
    }

    pub fn alive(&self) -> HealthResponse {
        let (status, body) = checks_step::response(checks_step::Probe::Alive, false);
        HealthResponse { status, body }
    }

    pub fn ready(&self) -> HealthResponse {
        let (status, body) = checks_step::response(checks_step::Probe::Ready, self.shutdown.is_cancelled());
        HealthResponse { status, body }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_probes_follow_the_verified_responses() {
        let shutdown = CancellationToken::new();
        let checks = HealthChecks::new(shutdown.clone());
        for cancelled in [false, true] {
            if cancelled { shutdown.cancel(); }
            for (probe, reply) in [
                (checks_step::Probe::Started, checks.started()),
                (checks_step::Probe::Alive, checks.alive()),
                (checks_step::Probe::Ready, checks.ready()),
            ] {
                assert_eq!((reply.status, reply.body), checks_step::response(probe, cancelled));
            }
        }
    }

    #[test]
    fn public_readiness_follows_the_listener_lifecycle() {
        let shutdown = CancellationToken::new();
        let checks = HealthChecks::new(shutdown.clone());
        assert_eq!(checks.started(), HealthResponse { status: 200, body: "Started." });
        assert_eq!(checks.alive(), HealthResponse { status: 200, body: "Alive." });
        assert_eq!(checks.ready(), HealthResponse { status: 200, body: "Ready." });
        shutdown.cancel();
        assert_eq!(checks.started(), HealthResponse { status: 200, body: "Started." });
        assert_eq!(checks.ready(), HealthResponse { status: 503, body: "Draining." });
        assert_eq!(checks.alive(), HealthResponse { status: 200, body: "Alive." });
    }
}
