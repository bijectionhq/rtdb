use rtdb_types::{EntityId, OwnedRelation, Result};

use super::{purge_path_uncovered, replay_rank::ReplayRankErases};

/// The erasures a transaction proved through its own control writes, so that the resolver admits them without
/// searching the owner's catalog: a search family's root erase, and an archived replay's rank-row erases.
#[derive(Default)]
pub(super) struct ErasureAdmission {
    search_family: bool,
    replay_rank: Option<ReplayRankErases>,
}

impl ErasureAdmission {
    pub(super) fn admit_search_family(&mut self) {
        self.search_family = true;
    }

    pub(super) fn expect_replay_rank(&mut self, erases: ReplayRankErases) {
        self.replay_rank = Some(erases);
    }

    /// Whether this erase of `id` in `relation` is admitted already; an archived rank erase the replay did not
    /// name refuses, since its catalog search would not find the archive's rows.
    pub(super) fn admits(&mut self, archived_rank_erase: bool, relation: &OwnedRelation, id: &EntityId) -> Result<bool> {
        if !archived_rank_erase {
            return Ok(self.search_family && crate::hosted_control::family_root_erase(relation));
        }
        let EntityId::Binary(address) = id else { return Err(purge_path_uncovered()); };
        if !self.replay_rank.as_mut().is_some_and(|erases| erases.take(relation.name(), address)) {
            return Err(purge_path_uncovered());
        }
        Ok(true)
    }

    /// Refuses a replay whose named rank erases were not all written.
    pub(super) fn require_replay_rank_spent(&self) -> Result<()> {
        if self.replay_rank.as_ref().is_some_and(|erases| !erases.is_empty()) { return Err(purge_path_uncovered()); }
        Ok(())
    }
}
