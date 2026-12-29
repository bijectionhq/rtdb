use std::path::{Path, PathBuf};

/// What the inspection of a closed log found wrong in one of its files.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogDamage {
    /// Under the directory that was inspected.
    pub file: PathBuf,
    pub offset: u64,
    pub message: String,
}

/// Inspects the closed log at `dir` without a key and writes nothing. It takes the locks of the log and never waits for one,
/// so a log that is open gives a finding.
pub fn scrub_log(dir: &Path) -> Vec<LogDamage> {
    logkeeper_local::scrub_local_log(dir).findings.into_iter()
        .map(|found| LogDamage { file: found.file, offset: found.offset, message: found.message })
        .collect()
}
