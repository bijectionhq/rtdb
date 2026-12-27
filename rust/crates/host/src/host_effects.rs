//! Root-boundary process effects: the runtime, the environment read and the process-wide `tracing` subscriber.
//! The production effects are [`rtdb_effects::system::effects`], over Logkeeper's host port.

use rtdb_telemetry::logging::{LogConfig, LogOutput, build_subscriber};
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
fn process_environment() -> impl Iterator<Item = (String, String)> {
    std::env::vars_os().filter_map(|(name, value)| host_effects_step::entry(name.into_string(), value.into_string()))
}

/// Writes the process's log lines to stdout, at the levels and in the form that its environment asks for.
pub fn log_to_stdout() -> Result<()> { install_logging(LogOutput::Stdout) }

/// As [`log_to_stdout`], to stderr, for a process that reserves stdout for its own output.
pub fn log_to_stderr() -> Result<()> { install_logging(LogOutput::Stderr) }

fn install_logging(output: LogOutput) -> Result<()> {
    let config = LogConfig::from_environment(process_environment())?;
    tracing::subscriber::set_global_default(build_subscriber(config, output, rtdb_effects::system::wall()))
        .map_err(|error| Anomaly::from_code(crate::errors::INSTALLED, format!("A log subscriber is already installed: {error}")))
}
