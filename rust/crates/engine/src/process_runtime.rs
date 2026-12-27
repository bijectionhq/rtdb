#[path = "process_runtime_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod process_runtime_step;

use process_runtime_step::Cleanup;

/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;

/// Local filesystem root selected by the embedded and hosted Unix assemblies.
pub const SCRATCH_PARENT: &str = "/tmp";

/// Removes the temporary directories that dead RTDB processes of this machine left. Their files are sealed under keys
/// that died with them, so a failure costs only space and does not stop the start.
pub fn remove_abandoned_files() {
    match process_runtime_step::cleanup(rtdb_scratch::LocalDirectory::sweep(std::path::Path::new(SCRATCH_PARENT))) {
        Cleanup::Quiet => {}
        Cleanup::Removed(directories) => tracing::info!(directories, "Removed temporary directories that an earlier process left"),
        Cleanup::Failed(error) => tracing::warn!(kind = ?error.kind(), "Could not remove a temporary directory that an earlier process left"),
    }
}
