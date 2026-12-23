use std::time::Duration;

use rtdb_query::QueryOptions;


#[derive(Clone, Debug)]
pub struct NodeOptions {
    pub default_timezone: String,
    pub execution_memory_bytes: usize,
    pub command_capacity: usize,
    pub query: QueryOptions,
    /// Whether scans consult the node's accelerators; results are the same either way.
    pub scan_acceleration: bool,
    /// The statement timeout every session opens with (`statement_timeout`); `None` disables it. It ends a statement of
    /// pgwire, Flight SQL and the native service, and bounds how long a commit is sent again.
    pub statement_timeout: Option<Duration>,
}

impl NodeOptions {
    /// The fixed UTC offset used when no node time zone is configured.
    pub const DEFAULT_TIMEZONE: &str = "Z";
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { default_timezone: Self::DEFAULT_TIMEZONE.into(), execution_memory_bytes: rtdb_budget::memory::DEFAULT_EXECUTION_MEMORY_BYTES,
            command_capacity: 64, query: QueryOptions::default(),
            scan_acceleration: true, statement_timeout: None }
    }
}
