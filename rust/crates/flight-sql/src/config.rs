use std::{net::{IpAddr, Ipv4Addr}, sync::Arc, time::Duration};
use rtdb_net::NetAddress;
use rtdb_session::node_runtime::Database;
use rtdb_value::error::{Anomaly, Result};

pub const FORWARDED_PEER_HEADER: &str = "x-rtdb-flight-peer";
/// Verifies the original peer a gateway forwards a new Flight SQL session for.
pub trait FlightPeerVerifier: std::fmt::Debug + Send + Sync {
    /// The original peer address `proof` names for a session placed on `attachment`.
    fn verify(&self, proof: &str, attachment: &Database) -> Result<IpAddr>;
}

/// Pure transport and session-lease tunables for a Flight SQL listener (Pass N §3.3).
/// Collaborator ports are supplied separately via [`FlightPorts`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlightTransport {
    pub address: NetAddress,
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
            address: NetAddress::Tcp((Ipv4Addr::UNSPECIFIED, 9839).into()),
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
    /// Development TLS is confined to loopback.
    pub fn validate_development_tls_address(&self) -> Result<()> {
        if self.address.as_tcp().is_some_and(|address| address.ip().is_loopback()) {
            Ok(())
        } else {
            Err(Anomaly::from_code(crate::errors::DEVELOPMENT_TLS, "Development Flight TLS requires a loopback address"))
        }
    }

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
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Flight timeouts and transport limits must be positive"));
        }
        Ok(())
    }
}

/// Optional collaborator ports wired directly into a Flight SQL listener by the host root.
#[derive(Clone, Default)]
pub struct FlightPorts {
    pub forwarded_peer: Option<Arc<dyn FlightPeerVerifier>>,
    /// Admits a capability chain opening a session; absent (no trust roots), a chain is refused.
    pub chains: Option<rtdb_auth::chain::ChainAdmission>,
}

impl std::fmt::Debug for FlightPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FlightPorts")
            .field("forwarded_peer", &self.forwarded_peer)
            .field("chains", &self.chains.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn development_flight_tls_requires_a_loopback_address() {
        for address in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0"] {
            let transport = FlightTransport { address: address.parse().unwrap(), ..Default::default() };
            assert_eq!(transport.validate_development_tls_address().unwrap_err().code, crate::errors::DEVELOPMENT_TLS);
        }
        for address in ["127.0.0.1:0", "[::1]:0"] {
            let transport = FlightTransport { address: address.parse().unwrap(), ..Default::default() };
            assert!(transport.validate_development_tls_address().is_ok());
        }
    }
}
