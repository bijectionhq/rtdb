use std::time::Duration;

use rtdb_storage_encoding::coord::{TimedCut as Cut, Version};

/// Where an applied head stands: its positions and whether it holds its whole history. It carries no
/// row and no catalog, so a caller that needs one takes a head a fresh read admission masks.
#[derive(Clone, Debug)]
pub struct AppliedFrontier {
    pub cut: Cut,
    /// The applied version, including control records beyond the row cut.
    pub version: Version,
    /// The newest version that anything but RTDB's own expiry sweeps can have decided.
    pub decided_through: Option<Version>,
    pub inherited_birth_version: Option<Version>,
    /// Whether the database was born on the root of a parent.
    pub forked: bool,
    pub holds_full_history: bool,
    /// How many owner counters the head still owes to their receivers.
    pub owed_owner_counters: usize,
}

/// The history window of a database whose log sets none (O7).
pub const DEFAULT_HISTORY_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);
