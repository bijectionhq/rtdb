/// A worker reserves enough stack for the configurable SQL and Arrow operator nesting.
pub const WORKER_STACK_BYTES: usize = 16 << 20;

/// Removes the temporary directories that dead RTDB processes of this machine left. Their files are sealed under keys
/// that died with them, so a failure costs only space and does not stop the start.
pub fn remove_abandoned_files() {
    match rtdb_scratch::LocalDirectory::sweep(&std::env::temp_dir()) {
        Ok(0) => {}
        Ok(directories) => tracing::info!(directories, "Removed temporary directories that an earlier process left"),
        Err(error) => tracing::warn!(kind = ?error.kind(), "Could not remove a temporary directory that an earlier process left"),
    }
}
