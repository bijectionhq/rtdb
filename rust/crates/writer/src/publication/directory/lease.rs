//! Lapsed stage leases (SHARD-v2 R37, R57 §7; R71 at N > 1).
//!
//! A leased part is live at an instant strictly before its deadline (`StagingPartRef::lease_until`), which a renewal moves later
//! at the part's custodian and a handoff carries with the leaf, by reference. A part is *lapsed* once the keepers' witnessed
//! lower bound has reached its deadline: from then on every grant lies at or past it, so no Publish can decide the part again,
//! and the owner releases it. The instant is always a keeper witness read through the effects port, never a wall clock.

use rtdb_fold_persisted::{cow_tree, history::{StagingPartRef, StagingRoot, StagingRootEdit}};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Directory, invalid, parse_entry};

impl Directory<'_> {
    /// The edit of `root`, one owner's staging root, that discards every part whose lease lapsed at the keepers' witnessed lower
    /// bound `witnessed_lo`, with its stock and unit custody, and the parts it discards; `None` where none lapsed, so a repeat, or
    /// a replay over the edit's result, edits nothing. A part without a lease never lapses. The keys of the discarded payloads are
    /// retired by the caller once no owner's root names them.
    pub async fn discard_lapsed(
        &self, root: &StagingRoot, witnessed_lo: Timestamp,
    ) -> Result<Option<(StagingRootEdit, Vec<StagingPartRef>)>> {
        let Some(directory) = root.directory() else { return Ok(None); };
        let mut rows = Vec::new();
        cow_tree::visit_all(self.pages, directory, self.memory, |row| {
            rows.push(row);
            Ok(true)
        }).await?;
        let mut lapsed = Vec::new();
        for row in rows {
            let part = StagingPartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            if part.lease_until.is_some_and(|until| until <= witnessed_lo) {
                lapsed.push((row.key.clone(), parse_entry(&row.key)?, part));
            }
        }
        if lapsed.is_empty() {
            return Ok(None);
        }
        let (_, edit) = self.remove_leaves(root, lapsed.iter().map(|(key, address, part)| (key.clone(), address, part))).await?;
        Ok(Some((edit, lapsed.into_iter().map(|(_, _, part)| part).collect())))
    }
}
