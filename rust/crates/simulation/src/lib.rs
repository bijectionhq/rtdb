//! Seeded simulations of an RTDB Multi cell's storage lifecycles and gateway sessions.
//!
//! `storage` checks deployment objects through forks, reaping, deletion and cell moves.
//! `sessions` checks gateway sessions over backends that die or refuse requests.

mod rng;
pub mod sessions;
pub mod storage;

/// A safety property failed: the seed replays it, and the trace shows the steps leading up to it.
#[derive(Clone, Debug)]
pub struct Violation {
    pub seed: u64,
    pub step: usize,
    pub message: String,
    pub trace: Vec<String>,
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "seed {} violated at step {}: {}", self.seed, self.step, self.message)?;
        writeln!(f, "the last {} events:", self.trace.len())?;
        for event in &self.trace { writeln!(f, "  {event}")?; }
        Ok(())
    }
}

impl std::error::Error for Violation {}

/// Runs the storage-lifecycle simulation (`storage`), printing the seed and the last events if it finds a violation.
pub fn run_storage(seed: u64, steps: usize) -> Result<storage::Summary, Violation> {
    storage::run_with(storage::Config::new(seed, steps)).inspect_err(|violation| eprintln!("{violation}"))
}

/// Runs the gateway-session simulation (`sessions`), printing the seed and the last events if it finds a violation.
pub fn run_sessions(seed: u64, steps: usize) -> Result<sessions::Summary, Violation> {
    sessions::run_with(sessions::Config::new(seed, steps)).inspect_err(|violation| eprintln!("{violation}"))
}
