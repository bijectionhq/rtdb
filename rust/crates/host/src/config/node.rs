use std::net::{IpAddr, SocketAddr};

use rtdb_auth::AuthConfig;
use rtdb_session::node_runtime::NodeOptions;
use rtdb_value::error::Result;

use super::{NodeConfiguration, invalid};

impl NodeConfiguration {
    pub(crate) fn validate_client_auth(&self) -> Result<()> {
        let pgwire = self.server.as_ref().filter(|server| server.port >= 0 || server.read_only_port >= 0);
        let flight = self.flight_sql.as_ref().filter(|flight| flight.port >= 0);
        if matches!(self.auth, AuthConfig::Disabled) && (pgwire.is_some() || flight.is_some()) {
            return Err(invalid("Client listeners require RTDB_PASSWORD or explicit authn configuration"));
        }
        for host in pgwire.map(|server| server.host.as_str()).into_iter().chain(flight.map(|flight| flight.host.as_str())) {
            self.require_local_root_loopback(host.parse::<IpAddr>().ok())?;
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
        let cache_bytes = self.memory_cache.maximum_bytes.unwrap_or_else(|| (allocation_limit_bytes as f64 * self.memory_cache.maximum_ratio) as usize);
        if cache_bytes == 0 { return Err(invalid("Memory cache allocation budget must be positive")); }
        if cache_bytes >= allocation_limit_bytes { return Err(invalid("Memory cache must leave a positive ordinary execution allocation budget")); }
        let execution_memory_bytes = allocation_limit_bytes - cache_bytes;
        let mut options = NodeOptions::default();
        options.default_timezone = self.node_timezone().to_owned();
        options.statement_timeout = self.statement_timeout;
        options.query.join_build_rows = self.join_build_rows;
        if let Some(limit) = self.query_spill_limit_bytes { options.query.spill_limit_bytes = limit; }
        options.query.generate_series_end_exclusive = self.generate_series_end_exclusive;
        options.execution_memory_bytes = execution_memory_bytes;
        Ok(options)
    }

    /// The process's execution memory budget under `allocation_limit_bytes`.
    pub fn execution_memory(&self, allocation_limit_bytes: usize) -> Result<std::sync::Arc<rtdb_budget::memory::MemoryBudget>> {
        Ok(rtdb_budget::memory::MemoryBudget::new(self.node_options(allocation_limit_bytes)?.execution_memory_bytes))
    }
}
