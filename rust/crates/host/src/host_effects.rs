//! Root-boundary process effects: the runtime, the environment read and the process-wide `tracing` subscriber.
//! The production effects are [`rtdb_effects::system::effects`], over Logkeeper's host port.

use rtdb_value::error::{Anomaly, Result};

#[path = "host_effects_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod host_effects_step;

pub use rtdb_engine::process_runtime::remove_abandoned_files;

/// Builds the runtime that a process runs on. Its workers have the stack that the engine's nesting needs.
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_engine::process_runtime::WORKER_STACK_BYTES).enable_all().build()
}

/// Reads the process environment at the root boundary, skipping non-UTF-8 entries.
pub fn process_environment() -> impl Iterator<Item = (String, String)> {
    std::env::vars_os().filter_map(|(name, value)| host_effects_step::entry(name.into_string(), value.into_string()))
}

/// Installs the process-wide `tracing` subscriber at the root boundary.
pub fn install_logging(
    config: crate::logging::LogConfig,
    output: crate::logging::LogOutput,
) -> Result<()> {
    tracing::subscriber::set_global_default(crate::logging::build_subscriber(config, output))
        .map_err(|error| Anomaly::from_code(crate::errors::INSTALLED, format!("A log subscriber is already installed: {error}")))
}
