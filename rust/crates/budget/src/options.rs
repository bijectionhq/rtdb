//! Execution settings shared by configuration, sessions and query execution.

use std::time::Duration;

#[derive(Clone, Debug)]
pub struct QueryOptions {
    pub batch_rows: usize,
    pub list_batch_rows: usize,
    /// Bytes a sort may hold, ordering scratch included, before it spills its block as a sorted run.
    pub sort_memory_bytes: usize,
    /// The largest limit a sort answers by keeping only its candidates; a larger one sorts blocks and spills them.
    pub top_k_rows: usize,
    /// Build-row threshold for join Bloom/IID filters; exceeding it disables the filters.
    pub join_build_rows: i64,
    /// Disk bytes one query's spill files may hold at once; zero refuses the first spilled byte.
    /// [`QueryOptions::UNLIMITED_SPILL`], the default, sets no limit, as XTDB sets none; a node may configure one.
    pub spill_limit_bytes: u64,
    pub materialized_spill_rows: usize,
    /// Bytes a materialized binding may buffer before it writes its pages to disk instead.
    pub materialized_memory_bytes: usize,
    pub bypass_temporal_pruning: bool,
    /// SQL GENERATE_SERIES excludes its endpoint when the process compatibility setting is enabled.
    pub generate_series_end_exclusive: bool,
}
impl QueryOptions {
    /// The spill limit that refuses no bytes: every node's default, embedded or server.
    pub const UNLIMITED_SPILL: u64 = u64::MAX;
}
impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            batch_rows: 1024, list_batch_rows: 1024, sort_memory_bytes: 64 << 20, top_k_rows: 12_800,
            join_build_rows: 100_000, spill_limit_bytes: Self::UNLIMITED_SPILL, materialized_spill_rows: 100_000,
            materialized_memory_bytes: 64 << 20, bypass_temporal_pruning: false, generate_series_end_exclusive: false,
        }
    }
}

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
        Self { default_timezone: Self::DEFAULT_TIMEZONE.into(), execution_memory_bytes: crate::memory::DEFAULT_EXECUTION_MEMORY_BYTES,
            command_capacity: 64, query: QueryOptions::default(),
            scan_acceleration: true, statement_timeout: None }
    }
}
