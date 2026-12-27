#[path = "node_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_step;

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use rtdb_auth::AuthConfig;
use rtdb_session::node_runtime::NodeOptions;
use rtdb_value::error::{Anomaly, Result};

use super::{AnalyticalReaderMode, FlightSettings, NodeConfiguration, invalid, setting_step::{self, ShareFault}, validate_analytical_endpoint_uri};

impl NodeConfiguration {
    pub(crate) fn validate_client_auth(&self) -> Result<()> {
        let (pgwire, grpc) = (self.pgwire.as_ref(), self.grpc.as_ref());
        if matches!(self.auth, AuthConfig::Disabled) && (pgwire.is_some() || grpc.is_some()) {
            return Err(invalid("Client services require RTDB_PASSWORD or explicit authn configuration"));
        }
        Ok(())
    }

    pub(crate) fn require_bound_local_root_loopback(&self, address: Option<SocketAddr>) -> Result<()> {
        self.require_local_root_loopback(address.map(|address| address.ip()))
    }

    fn require_local_root_loopback(&self, address: Option<IpAddr>) -> Result<()> {
        if matches!(self.auth, AuthConfig::InsecureLocalRoot)
            && !address.is_some_and(|address| address.to_canonical().is_loopback())
        {
            return Err(invalid("SingleRootUser insecureLocal requires literal loopback addresses on all client listeners"));
        }
        Ok(())
    }

    /// Returns the effective node time zone, including the in-process default.
    pub fn node_timezone(&self) -> &str {
        self.default_timezone.as_deref().unwrap_or(NodeOptions::DEFAULT_TIMEZONE)
    }

    /// The zone a Postgres wire session starts in when its client names none: the declared node time zone (default fixed UTC offset `Z`).
    pub fn pgwire_timezone(&self) -> &str { self.node_timezone() }

    /// Splits the allocation between cache and execution.
    pub fn node_options(&self, allocation_limit_bytes: usize) -> Result<NodeOptions> {
        let ratio_bytes = (allocation_limit_bytes as f64 * self.memory_cache.maximum_ratio) as usize;
        let cache_bytes = node_step::cache_limit(self.memory_cache.maximum_bytes, ratio_bytes);
        let execution_memory_bytes = setting_step::execution_share(allocation_limit_bytes, cache_bytes).map_err(|fault| invalid(match fault {
            ShareFault::NoCache => "Memory cache allocation budget must be positive",
            ShareFault::NoExecution => "Memory cache must leave a positive ordinary execution allocation budget",
        }))?;
        let mut options = NodeOptions::default();
        options.default_timezone = self.node_timezone().to_owned();
        options.statement_timeout = self.statement_timeout;
        options.query.spill_limit_bytes = node_step::spill_limit(self.query_spill_limit_bytes, options.query.spill_limit_bytes);
        options.execution_memory_bytes = execution_memory_bytes;
        Ok(options)
    }

    /// The process's execution memory budget under `allocation_limit_bytes`.
    pub fn execution_memory(&self, allocation_limit_bytes: usize) -> Result<std::sync::Arc<rtdb_budget::memory::MemoryBudget>> {
        let bytes = self.node_options(allocation_limit_bytes)?.execution_memory_bytes;
        require_page_schema(bytes)?;
        Ok(rtdb_budget::memory::MemoryBudget::new(bytes))
    }

    /// Validates analytical reader mode, memory budget, parallel slices, endpoint URIs, and Flight SQL compatibility.
    pub(crate) fn validate_analytical(&self) -> Result<()> {
        self.analytical.validate()?;
        let flight = self.grpc.as_ref().and_then(|grpc| grpc.flight_sql.as_ref()).is_some();
        if !node_step::flight_available(self.analytical.is_stateless_reader(), flight) {
            return Err(invalid("analytical.mode 'stateless_reader' requires Flight SQL to be enabled"));
        }
        Ok(())
    }

    pub(crate) fn is_stateless_analytical_reader(&self) -> bool {
        self.analytical.is_stateless_reader()
    }

    /// Sealed serving role (`ReadWrite` or `StatelessAnalytical`) selected by host configuration.
    pub(crate) fn serving_role(&self) -> rtdb_database::serving::ServingRole {
        match self.analytical.mode {
            AnalyticalReaderMode::ReadWrite => rtdb_database::serving::ServingRole::ReadWrite,
            AnalyticalReaderMode::StatelessReader => rtdb_database::serving::ServingRole::StatelessAnalytical,
        }
    }

    /// Effective isolated analytical memory budget for a `StatelessReader` node (`None` in `ReadWrite` mode).
    pub(crate) fn analytical_memory_bytes(&self, execution_memory_bytes: usize) -> Result<Option<usize>> {
        match self.analytical.mode {
            AnalyticalReaderMode::ReadWrite => Ok(None),
            AnalyticalReaderMode::StatelessReader => {
                let explicit = self.analytical.analytical_memory_bytes;
                if !node_step::valid_budget(explicit, execution_memory_bytes) {
                    return Err(invalid(if explicit.is_some() {
                        "analytical.analyticalMemoryBytes must be positive"
                    } else {
                        "Stateless analytical reader requires a positive memory budget"
                    }));
                }
                let bytes = node_step::addressable(node_step::reader_bytes(explicit, execution_memory_bytes))
                    .ok_or_else(|| invalid("analytical.analyticalMemoryBytes exceeds addressable memory"))?;
                Ok(Some(bytes))
            }
        }
    }

    #[cfg(feature = "servers")]
    fn reader_endpoints(&self, dynamic: &[String]) -> Result<Vec<String>> {
        let mut endpoints = Vec::new();
        for uri in dynamic {
            if uri.trim().is_empty() {
                return Err(invalid("Live analytical endpoint URI must be non-empty"));
            }
            if !endpoints.contains(uri) { endpoints.push(uri.clone()); }
        }
        for uri in &self.analytical.analytical_endpoints {
            validate_analytical_endpoint_uri(uri)?;
            if !endpoints.contains(uri) { endpoints.push(uri.clone()); }
        }
        Ok(endpoints)
    }

    /// Builds the validated `FlightTransport` carrying `AnalyticalMode`, live + static analytical endpoints, and slice count.
    #[cfg(feature = "flight-sql")]
    pub(crate) fn flight_transport(
        &self,
        flight_settings: &FlightSettings,
        page_token_ttl: Duration,
        execution_memory_bytes: usize,
        dynamic_endpoints: &[String],
    ) -> Result<rtdb_flight_sql::FlightTransport> {
        self.validate_analytical()?;
        let analytical_mode = match self.analytical_memory_bytes(execution_memory_bytes)? {
            Some(analytical_memory_bytes) => rtdb_flight_sql::AnalyticalMode::StatelessReader {
                analytical_memory_bytes,
            },
            None => rtdb_flight_sql::AnalyticalMode::ReadWrite,
        };
        let analytical_endpoints = match analytical_mode {
            rtdb_flight_sql::AnalyticalMode::StatelessReader { .. } => Vec::new(),
            rtdb_flight_sql::AnalyticalMode::ReadWrite => self.reader_endpoints(dynamic_endpoints)?,
        };
        let parallel_slices = node_step::slice_count(self.analytical.parallel_slices);
        Ok(rtdb_flight_sql::FlightTransport {
            transaction_idle_timeout: flight_settings.transaction_idle_timeout,
            prepared_statement_idle_timeout: flight_settings.prepared_statement_idle_timeout,
            session_idle_timeout: flight_settings.session_idle_timeout,
            session_unclaimed_timeout: flight_settings.session_unclaimed_timeout,
            page_token_ttl,
            analytical_mode,
            analytical_endpoints,
            parallel_slices,
            ..Default::default()
        })
    }
}

/// Refuses an execution budget below the largest page schema that a database admits. Every node may have to lay out a table
/// that another node admitted, so one with less memory would start and later fail to flush or read it.
pub(crate) fn require_page_schema(execution_memory_bytes: usize) -> Result<()> {
    use rtdb_format::batch::MAX_LAYOUT_BYTES;
    if !node_step::admits_page(execution_memory_bytes, MAX_LAYOUT_BYTES) {
        return Err(Anomaly::from_code(crate::errors::INVALID_MEMORY_BUDGET, format!(
            "The execution memory budget is {execution_memory_bytes} bytes, but one page schema may need {MAX_LAYOUT_BYTES} bytes. \
             Raise the memory limit or lower the memory cache"
        )));
    }
    Ok(())
}

/// The bytes that are missing to a node of `allocation_limit_bytes` for the largest reads of one erase. An erase is refused at the
/// same sizes on every node, so a smaller node starts, and it goes beyond its limit for such an erase.
pub(crate) fn erase_reserve_shortage(allocation_limit_bytes: usize) -> Option<usize> {
    use rtdb_budget::memory::{ERASE_PAGE_BYTES, ERASE_READ_BYTES};
    setting_step::missing_bytes(ERASE_READ_BYTES + ERASE_PAGE_BYTES, allocation_limit_bytes)
}

#[test]
fn a_node_with_less_memory_than_the_largest_erase_knows_what_is_missing() {
    let most = rtdb_budget::memory::ERASE_READ_BYTES + rtdb_budget::memory::ERASE_PAGE_BYTES;
    assert_eq!((erase_reserve_shortage(most), erase_reserve_shortage(usize::MAX)), (None, None));
    assert_eq!(erase_reserve_shortage(most - 1), Some(1));
}

#[test]
fn an_execution_budget_below_the_largest_page_schema_is_refused_with_both_numbers() {
    let bound = rtdb_format::batch::MAX_LAYOUT_BYTES;
    require_page_schema(bound).unwrap();
    let refused = require_page_schema(bound - 1).unwrap_err();
    assert_eq!(refused.code, crate::errors::INVALID_MEMORY_BUDGET);
    let message = refused.message.unwrap();
    assert!(message.contains(&(bound - 1).to_string()) && message.contains(&bound.to_string()), "{message}");
}
