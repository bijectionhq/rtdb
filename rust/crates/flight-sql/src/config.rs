use std::{net::{IpAddr, Ipv4Addr, SocketAddr}, sync::Arc, time::Duration};
use rtdb_session::node_runtime::Database;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub const FORWARDED_PEER_HEADER: &str = "x-rtdb-flight-peer";
pub trait FlightPeerVerifier: std::fmt::Debug + Send + Sync {
    /// Checks the forwarded peer and reports whether the route is restricted to fresh reads.
    fn verify(&self, proof: &str, attachment: &Database) -> Result<(IpAddr, bool)>;

    /// Checks a forwarded peer proof bound to an exact-read warm replica.
    fn verify_exact_replica(&self, _proof: &str) -> Result<Option<(IpAddr, Uuid, Uuid)>> {
        Ok(None)
    }

    /// Checks a forwarded peer proof bound to an exact-read writer session.
    fn verify_exact_writer(&self, _proof: &str, _attachment: &Database) -> Result<Option<IpAddr>> {
        Ok(None)
    }
}

/// Pure transport and session-lease tunables for a Flight SQL listener (Pass N §3.3).
/// Collaborator ports are supplied separately via [`FlightPorts`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlightTransport {
    pub address: SocketAddr,
    pub transaction_idle_timeout: Duration,
    pub prepared_statement_idle_timeout: Duration,
    pub session_idle_timeout: Duration,
    pub session_unclaimed_timeout: Duration,
    pub page_token_ttl: Duration,
    pub sweep_interval: Duration,
    pub maximum_message_bytes: usize,
    pub maximum_concurrent_calls: usize,
}

impl Default for FlightTransport {
    fn default() -> Self {
        Self {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9839),
            transaction_idle_timeout: Duration::from_secs(1800),
            prepared_statement_idle_timeout: Duration::from_secs(1800),
            session_idle_timeout: Duration::from_secs(1800),
            session_unclaimed_timeout: Duration::from_secs(60),
            page_token_ttl: Duration::from_secs(900),
            sweep_interval: Duration::from_secs(10),
            maximum_message_bytes: 64 * 1024 * 1024,
            maximum_concurrent_calls: 256,
        }
    }
}

impl FlightTransport {
    pub(crate) fn validate(&self) -> Result<()> {
        if [
            self.transaction_idle_timeout,
            self.prepared_statement_idle_timeout,
            self.session_idle_timeout,
            self.session_unclaimed_timeout,
            self.page_token_ttl,
            self.sweep_interval,
        ]
        .iter()
        .any(Duration::is_zero)
            || self.maximum_message_bytes == 0
            || self.maximum_concurrent_calls == 0
        {
            return Err(Anomaly::incorrect(
                "rtdb.flight-sql/configuration",
                "Flight timeouts and transport limits must be positive",
            ));
        }
        Ok(())
    }
}

/// Optional collaborator ports wired directly into a Flight SQL listener by the host root.
#[derive(Clone, Default)]
pub struct FlightPorts {
    pub forwarded_peer: Option<Arc<dyn FlightPeerVerifier>>,
    /// Admits a capability chain opening a session; absent (no trust roots), a chain is refused.
    pub chains: Option<rtdb_session::admission::chain::ChainAdmission>,
}

impl std::fmt::Debug for FlightPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FlightPorts")
            .field("forwarded_peer", &self.forwarded_peer)
            .field("chains", &self.chains.is_some())
            .finish()
    }
}
