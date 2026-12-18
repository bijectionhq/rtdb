use std::{net::IpAddr, sync::Arc, time::Duration};
use rtdb_session::node_runtime::Database;
use rtdb_value::error::{Anomaly, Result};

pub const FORWARDED_PEER_HEADER: &str = "x-rtdb-flight-peer";
/// Verifies the original peer a gateway forwards a new Flight SQL session for.
pub trait FlightPeerVerifier: std::fmt::Debug + Send + Sync {
    /// The original peer address `proof` names for a session placed on `attachment`.
    fn verify(&self, proof: &str, attachment: &Database) -> Result<IpAddr>;
}

/// Sealed execution mode of a Flight SQL service.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AnalyticalMode {
    /// Standard read-write Flight SQL service.
    #[default]
    ReadWrite,
    /// Disaggregated stateless read-only analytical reader node: holds no writer tenure,
    /// enforces an isolated analytical [`rtdb_budget::memory::MemoryBudget`], and refuses
    /// all write, DML, and ingest statements.
    StatelessReader {
        analytical_memory_bytes: usize,
    },
}

/// Pure transport and session-lease tunables for the Flight SQL service a gRPC listener mounts (Pass N §3.3).
/// Collaborator ports are supplied separately via [`FlightPorts`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlightTransport {
    pub transaction_idle_timeout: Duration,
    pub prepared_statement_idle_timeout: Duration,
    pub session_idle_timeout: Duration,
    pub session_unclaimed_timeout: Duration,
    pub page_token_ttl: Duration,
    pub sweep_interval: Duration,
    pub maximum_message_bytes: usize,
    pub maximum_concurrent_calls: usize,
    /// Execution mode of this Flight SQL service (`ReadWrite` or `StatelessReader`).
    pub analytical_mode: AnalyticalMode,
    /// Advertised stateless analytical reader endpoints returned in parallel `GetFlightInfo` responses.
    /// Empty means single-node local redemption.
    pub analytical_endpoints: Vec<String>,
    /// Number of disjoint `PartitionSlice` tickets emitted by `GetFlightInfo` for eligible read-only queries.
    pub parallel_slices: u32,
}

impl Default for FlightTransport {
    fn default() -> Self {
        Self {
            transaction_idle_timeout: Duration::from_secs(1800),
            prepared_statement_idle_timeout: Duration::from_secs(1800),
            session_idle_timeout: Duration::from_secs(1800),
            session_unclaimed_timeout: Duration::from_secs(60),
            page_token_ttl: Duration::from_secs(900),
            sweep_interval: Duration::from_secs(10),
            maximum_message_bytes: 64 * 1024 * 1024,
            maximum_concurrent_calls: 256,
            analytical_mode: AnalyticalMode::ReadWrite,
            analytical_endpoints: Vec::new(),
            parallel_slices: 1,
        }
    }
}

impl FlightTransport {
    pub fn is_stateless_analytical(&self) -> bool {
        matches!(self.analytical_mode, AnalyticalMode::StatelessReader { .. })
    }

    pub fn analytical_memory_bytes(&self) -> Option<usize> {
        match self.analytical_mode {
            AnalyticalMode::ReadWrite => None,
            AnalyticalMode::StatelessReader { analytical_memory_bytes } => Some(analytical_memory_bytes),
        }
    }

    /// Effective number of disjoint partition slices `GetFlightInfo` emits for eligible read-only queries.
    pub fn effective_parallel_slices(&self) -> u32 {
        let endpoints = u32::try_from(self.analytical_endpoints.len()).unwrap_or(u32::MAX);
        self.parallel_slices.max(endpoints).max(1)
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
            || self.parallel_slices == 0
            || matches!(self.analytical_mode, AnalyticalMode::StatelessReader { analytical_memory_bytes: 0 })
            || self.analytical_endpoints.iter().any(|uri| uri.trim().is_empty())
        {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "Flight timeouts, memory budgets, slice counts and endpoint URIs must be positive and non-empty"));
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
    fn analytical_transport_config_validates_modes_slice_counts_and_endpoints() {
        let default = FlightTransport::default();
        assert!(!default.is_stateless_analytical());
        assert_eq!(default.effective_parallel_slices(), 1);
        assert!(default.validate().is_ok());

        let reader = FlightTransport {
            analytical_mode: AnalyticalMode::StatelessReader { analytical_memory_bytes: 64 << 20 },
            analytical_endpoints: vec![
                "grpc+tls://r1:50051".into(),
                "grpc+tls://r2:50051".into(),
            ],
            parallel_slices: 1,
            ..Default::default()
        };
        assert!(reader.is_stateless_analytical());
        assert_eq!(reader.analytical_memory_bytes(), Some(64 << 20));
        assert_eq!(reader.effective_parallel_slices(), 2);
        assert!(reader.validate().is_ok());

        let zero_mem = FlightTransport {
            analytical_mode: AnalyticalMode::StatelessReader { analytical_memory_bytes: 0 },
            ..Default::default()
        };
        assert_eq!(zero_mem.validate().unwrap_err().code, crate::errors::CONFIGURATION);

        let zero_slices = FlightTransport {
            parallel_slices: 0,
            ..Default::default()
        };
        assert_eq!(zero_slices.validate().unwrap_err().code, crate::errors::CONFIGURATION);

        let blank_uri = FlightTransport {
            analytical_endpoints: vec!["   ".into()],
            ..Default::default()
        };
        assert_eq!(blank_uri.validate().unwrap_err().code, crate::errors::CONFIGURATION);
    }
}
