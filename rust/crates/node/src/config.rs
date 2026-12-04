use rtdb_query::QueryOptions;

pub use rtdb_auth::{Clock, DatabaseAccess, SessionIdentity, SystemClock, process_monotonic_micros};

#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// Enables native owned relations for installations running a compatible engine on every member.
    pub owned_relations: bool,
    pub default_timezone: String,
    pub execution_memory_bytes: usize,
    pub command_capacity: usize,
    pub query: QueryOptions,
    /// The resolver's durable footprint grant settings, such as the default optimistic conflict limit.
    pub footprint_grants: rtdb_tx::FootprintGrantOptions,
    /// Whether scans consult the node's accelerators; results are the same either way.
    pub scan_acceleration: bool,
}

impl NodeOptions {
    /// The fixed UTC offset used when no node time zone is configured.
    pub const DEFAULT_TIMEZONE: &str = "Z";
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { owned_relations: false, default_timezone: Self::DEFAULT_TIMEZONE.into(), execution_memory_bytes: 512 * 1024 * 1024,
            command_capacity: 64, query: QueryOptions::default(), footprint_grants: rtdb_tx::FootprintGrantOptions::default(),
            scan_acceleration: true }
    }
}
