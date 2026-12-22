use rtdb_typed::fence::FenceRegister;
use rtdb_value::coord::{Lsn, TimedCut as Cut, Version};

use super::HeadState;

/// Where an applied head stands: its positions, its fence floors and whether it holds its whole history. It carries no
/// row and no catalog, so a caller that needs one takes a head a fresh read admission masks.
#[derive(Clone, Debug)]
pub struct AppliedFrontier {
    pub cut: Cut,
    /// The applied version, including control records beyond the row cut.
    pub version: Version,
    pub inherited_birth_version: Option<Version>,
    pub birth_root_lsn: Option<Lsn>,
    pub fence_floors: FenceRegister,
    pub holds_full_history: bool,
}

impl HeadState {
    pub fn frontier(&self) -> AppliedFrontier {
        AppliedFrontier {
            cut: self.cut(),
            version: self.applied_version(),
            inherited_birth_version: self.meta.inherited_birth_version(),
            birth_root_lsn: self.meta.birth_root_lsn(),
            fence_floors: self.meta.fence_floors().clone(),
            holds_full_history: self.holds_full_history(),
        }
    }
}
