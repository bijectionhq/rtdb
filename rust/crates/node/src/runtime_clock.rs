use rtdb_types::HostClock;

/// The process clock supplied by node hosts.
pub fn process_clock() -> &'static dyn HostClock { &rtdb_metrics::ProcessClock }
