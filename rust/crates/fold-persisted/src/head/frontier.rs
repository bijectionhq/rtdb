use rtdb_typed_model::fence::FenceRegister;
use rtdb_storage_encoding::coord::{TimedCut as Cut, Version};

use super::HeadState;

/// Where an applied head stands: its positions, its fence floors and whether it holds its whole history. It carries no
/// row and no catalog, so a caller that needs one takes a head a fresh read admission masks.
#[derive(Clone, Debug)]
pub struct AppliedFrontier {
    pub cut: Cut,
    /// The applied version, including control records beyond the row cut.
    pub version: Version,
    /// The newest version that anything but RTDB's own expiry sweeps can have decided ([`crate::history::DecidedThrough`]).
    pub decided_through: Option<Version>,
    pub inherited_birth_version: Option<Version>,
    /// Whether the database was born on the root of a parent.
    pub forked: bool,
    pub fence_floors: FenceRegister,
    pub holds_full_history: bool,
    /// How many owner counters the head still owes to their receivers ([`crate::history::DbHead::owed_owner_counters`]).
    pub owed_owner_counters: usize,
}

impl HeadState {
    pub fn frontier(&self) -> AppliedFrontier {
        AppliedFrontier {
            cut: self.cut(),
            version: self.applied_version(),
            decided_through: self.meta.decided_through(),
            inherited_birth_version: self.meta.inherited_birth_version(),
            forked: self.meta.is_forked(),
            fence_floors: self.meta.fence_floors().clone(),
            holds_full_history: self.holds_full_history(),
            owed_owner_counters: self.meta.owed_owner_counters(),
        }
    }
}
