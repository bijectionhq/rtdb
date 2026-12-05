use rtdb_session::node_runtime::NodeOptions;
use rtdb_value::error::Result;

use super::{NodeConfiguration, invalid};

impl NodeConfiguration {
    /// Returns the effective node time zone, including the in-process default.
    pub fn node_timezone(&self) -> &str {
        self.default_timezone.as_deref().unwrap_or(NodeOptions::DEFAULT_TIMEZONE)
    }

    /// The zone a Postgres wire session starts in when its client names none: the host's zone, whatever `defaultTz` says,
    /// as XTDB's server seeds its `TimeZone` parameter from the JVM's default zone.
    pub fn pgwire_timezone(&self) -> &str { &self.host_timezone }

    /// Splits the allocation between cache and execution.
    pub fn node_options(&self, allocation_limit_bytes: usize) -> Result<NodeOptions> {
        let cache_bytes = self.memory_cache.maximum_bytes.unwrap_or_else(|| (allocation_limit_bytes as f64 * self.memory_cache.maximum_ratio) as usize);
        if cache_bytes == 0 { return Err(invalid("Memory cache allocation budget must be positive")); }
        if cache_bytes >= allocation_limit_bytes { return Err(invalid("Memory cache must leave a positive ordinary execution allocation budget")); }
        let execution_memory_bytes = allocation_limit_bytes - cache_bytes;
        let mut options = NodeOptions::default();
        options.default_timezone = self.node_timezone().to_owned();
        options.query.join_build_rows = self.join_build_rows;
        if let Some(limit) = self.query_spill_limit_bytes { options.query.spill_limit_bytes = limit; }
        options.query.generate_series_end_exclusive = self.generate_series_end_exclusive;
        options.query.object_sort = self.object_sort;
        options.execution_memory_bytes = execution_memory_bytes;
        options.footprint_grants.optimistic_conflict_limit = self.indexer.optimistic_conflict_limit;
        Ok(options)
    }
}
