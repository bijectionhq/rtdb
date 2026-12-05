use rtdb_budget::runtime::HostClock;

/// The process clock supplied to hosted and embedded nodes.
pub fn process_clock() -> &'static dyn HostClock { &rtdb_metrics::ProcessClock }

/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;
