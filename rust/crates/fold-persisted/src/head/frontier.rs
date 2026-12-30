use rtdb_fold_contract::head::AppliedFrontier;

use super::HeadState;

impl HeadState {
    pub fn frontier(&self) -> AppliedFrontier {
        AppliedFrontier {
            cut: self.cut(),
            version: self.applied_version(),
            decided_through: self.meta.decided_through(),
            inherited_birth_version: self.meta.inherited_birth_version(),
            forked: self.meta.is_forked(),
            holds_full_history: self.holds_full_history(),
            owed_owner_counters: self.meta.owed_owner_counters(),
        }
    }
}
