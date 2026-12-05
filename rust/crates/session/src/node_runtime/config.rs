use rtdb_query::QueryOptions;


#[derive(Clone, Debug)]
pub struct NodeOptions {
    pub default_timezone: String,
    pub execution_memory_bytes: usize,
    pub command_capacity: usize,
    pub query: QueryOptions,
    /// The resolver's durable footprint grant settings, such as the default optimistic conflict limit.
    pub footprint_grants: rtdb_types::transaction_api::FootprintGrantOptions,
    /// Whether scans consult the node's accelerators; results are the same either way.
    pub scan_acceleration: bool,
}

impl NodeOptions {
    /// The fixed UTC offset used when no node time zone is configured.
    pub const DEFAULT_TIMEZONE: &str = "Z";
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { default_timezone: Self::DEFAULT_TIMEZONE.into(), execution_memory_bytes: rtdb_cell::DEFAULT_EXECUTION_MEMORY_BYTES,
            command_capacity: 64, query: QueryOptions::default(), footprint_grants: rtdb_types::transaction_api::FootprintGrantOptions::default(),
            scan_acceleration: true }
    }
}
