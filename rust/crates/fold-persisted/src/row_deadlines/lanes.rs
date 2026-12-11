use std::collections::BTreeMap;

use rtdb_history::row_deadline::{REACTION_PURPOSE, Slots};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_typed::{
    changes::{WriterChangeCursor, lanes::{Lane, LaneCommit, LanePartition, LanePublication}},
    submit::reaction::ReactionAddress,
};
use rtdb_value::{cell::KeyHashRange, coord::Version, error::Result, hash::Digest};
use uuid::Uuid;

use super::{DueTarget, RowDeadlineIndex, RowDeadlineTimer, cow_tree, invalid, prefix_keys, strictly_after};

const REACTION_LANES: u8 = 11;
const FORMAT: u32 = 1;

/// One settlement value for the append that publishes a guarded lane edit.
pub struct StagedReactionLanes {
    pub roots: RowDeadlineRoots,
    pub armed: Vec<RowDeadlineTimer>,
    pub ended: Vec<RowDeadlineTimer>,
}

impl RowDeadlineIndex<'_> {
    pub async fn reaction_lanes(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, range: KeyHashRange, at: Version,
    ) -> Result<Option<LanePartition<WriterChangeCursor>>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let key = partition_key(address);
        let rows = cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        let Some(row) = rows.first() else { return Ok(None); };
        let partition: LanePartition<WriterChangeCursor> = decode_envelope(FORMAT, &row.value)?;
        if !partition.validates(range, at) {
            return Err(invalid("The stored reaction lanes differ from their enrollment range or version"));
        }
        Ok(Some(partition))
    }

    /// Stage the guarded cursor replacements and all successor wakes from the same deadline root.
    /// The caller reserves the returned root with its ordered append and reports timers under that reservation.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, range: KeyHashRange,
        baseline: WriterChangeCursor, commit: LaneCommit<WriterChangeCursor>, at: Version,
        target: DueTarget, newest: impl FnMut(&Lane<WriterChangeCursor>) -> Result<Option<(u32, WriterChangeCursor)>>,
    ) -> Result<StagedReactionLanes> {
        let (place, id) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let enrollment = self.reaction_enrollment(roots, id).await?.ok_or_else(|| invalid("The reaction is not enrolled"))?;
        enrollment.require_principal(principal)?;
        if enrollment.interest.table.table_ref() != address.row().table
            || enrollment.interest.members.as_ref().is_some_and(|members| !members.admits(place))
        {
            return Err(invalid("The lane is outside its reaction enrollment"));
        }
        let enrolled_at = enrollment.enrolled_at;
        if baseline.version() > enrolled_at || enrolled_at >= at {
            return Err(invalid("The lane baseline is outside its enrollment"));
        }
        let prior = self.reaction_lanes(roots, address, range, at).await?
            .unwrap_or_else(|| LanePartition::new(range, baseline, enrolled_at));
        let starts = match commit {
            LaneCommit::Advance { lane, .. } => [Some(lane.start), None],
            LaneCommit::Split { lane, at_hash } => [Some(lane.start), Some(at_hash)],
            LaneCommit::Merge { left, right } => [Some(left.start), Some(right.start)],
        };
        let mut previous = BTreeMap::new();
        for start in starts.into_iter().flatten() {
            let slots = self.slots(roots, address.lane(start).row()).await?;
            previous.insert(start, slots.get(REACTION_PURPOSE));
        }
        let decision = LanePublication::stage(&prior, commit, at, |start| previous[&start], newest)?;
        let timer = |row: &rtdb_history::row_deadline::RowAddress, slot: rtdb_history::row_deadline::Slot| {
            let armed = slot.schedule();
            RowDeadlineTimer { target, table: row.table.clone(), row_key: row.row_key.clone(),
                role: REACTION_PURPOSE.to_owned(), at_micros: armed.at_micros, event_id: armed.event_id }
        };
        let mut rows = BTreeMap::<_, Slots>::new();
        let mut armed = Vec::new();
        let mut ended = Vec::new();
        for (start, replacement) in decision.slots {
            let lane = address.lane(start);
            let row = lane.row();
            ended.extend(replacement.ended.map(|slot| timer(row, slot)));
            armed.extend(replacement.successor.get(REACTION_PURPOSE).map(|slot| timer(row, slot)));
            rows.insert(row.clone(), replacement.successor);
        }
        let roots = self.stage_rows(roots, rows).await?;
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply(roots.slots, root.as_ref(), BTreeMap::from([
            (partition_key(address), Some(encode_envelope(FORMAT, &decision.partition)?)),
        ])).await?;
        let roots = self.record_reaction_cut(RowDeadlineRoots { slots, ..roots }, at).await?;
        Ok(StagedReactionLanes { roots, armed, ended })
    }

    pub(super) async fn withdraw_reaction_lanes(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<RowDeadlineRoots> {
        let prefix = partition_prefix(id);
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots); };
        let (start, end) = rtdb_value::index_key::prefix_range(prefix);
        let rows = cow_tree::scan(&self.pages, &root, start..end, self.memory).await?;
        let slots = self.apply(roots.slots, Some(&root), rows.into_iter().map(|row| (row.key, None)).collect()).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn restore_reaction_lanes(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots,
    ) -> Result<RowDeadlineRoots> {
        let range = prefix_keys(vec![REACTION_LANES]);
        let current = self.pages.root(roots.slots).await?;
        let mut edits = BTreeMap::new();
        if let Some(root) = &current {
            for row in cow_tree::scan(&self.pages, root, range.clone(), self.memory).await? {
                edits.insert(row.key, None);
            }
        }
        if let Some(root) = self.pages.root(historical.slots).await? {
            for row in cow_tree::scan(&self.pages, &root, range, self.memory).await? {
                edits.insert(row.key, Some(row.value));
            }
        }
        let slots = self.apply(roots.slots, current.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }
}

fn partition_prefix(id: Uuid) -> Vec<u8> {
    let mut key = vec![REACTION_LANES];
    key.extend_from_slice(id.as_bytes());
    key
}

fn partition_key(address: &ReactionAddress) -> Vec<u8> {
    let (place, id) = ReactionAddress::parts(&address.row().row_key).expect("the reaction address has a place and an id");
    let mut key = partition_prefix(id);
    key.extend_from_slice(place);
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::Slot;
    use rtdb_store::register::{Db, Pool, RegisterStore};
    use rtdb_typed::{changes::lanes::LaneGuard, model::TableName, submit::reaction::ReactionInterest};

    #[tokio::test]
    async fn a_reaction_lane_checkpoint_publishes_guards_and_due_replacements_together() {
        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let owner = [3; 32];
        let at = Version(1);
        let initial = LaneGuard { start: 0, revised_at: at };
        let range = KeyHashRange::new(0, 100).unwrap();
        let baseline = WriterChangeCursor::commit(Version(0));
        let address = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let interest = ReactionInterest::new(id, table, None, None).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), owner, interest, at).await.unwrap();
        let split = index.stage_reaction_lane(roots, &address, owner, range, baseline,
            LaneCommit::Split { lane: initial, at_hash: 40 }, Version(3), DueTarget::Unsharded,
            |lane| Ok(Some((lane.range().start(), WriterChangeCursor::event(Version(2), [4; 32])))),
        ).await.unwrap();
        assert!(index.reaction_lanes(roots, &address, range, Version(3)).await.unwrap().is_none());
        assert_eq!(split.armed.len(), 2);
        assert!(split.ended.is_empty());
        let (_, checkpoint) = index.reaction_cut(split.roots, Version(3)).await.unwrap().unwrap();
        let partition = index.reaction_lanes(checkpoint, &address, range, Version(3)).await.unwrap().unwrap();
        let left = partition.lane(0).unwrap().guard();
        let right = partition.lane(40).unwrap().guard();
        for start in [0, 40] {
            assert!(matches!(index.slots(checkpoint, address.lane(start).row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
        }
        let left_row = address.lane(0).row().clone();
        let fired = split.armed.iter().find(|timer| timer.row_key == left_row.row_key).unwrap().event_id;
        let (fired_roots, _) = index.stage_fire(split.roots, left_row.clone(), REACTION_PURPOSE, fired, 100).await.unwrap().unwrap();
        let rejected = index.stage_reaction_lane(fired_roots, &address, owner, range, baseline,
            LaneCommit::Merge { left: initial, right }, Version(4), DueTarget::Unsharded, |_| Ok(None),
        ).await;
        assert!(rejected.is_err());
        let merged = index.stage_reaction_lane(fired_roots, &address, owner, range, baseline,
            LaneCommit::Merge { left, right }, Version(4), DueTarget::Unsharded, |_| Ok(None),
        ).await.unwrap();
        assert!(matches!(index.slots(fired_roots, &left_row).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(_))));
        assert_eq!(merged.ended.len(), 2);
        assert!(merged.ended.iter().any(|timer| timer.event_id == fired));
        assert!(merged.armed.is_empty());
        let (_, checkpoint) = index.reaction_cut(merged.roots, Version(4)).await.unwrap().unwrap();
        let partition = index.reaction_lanes(checkpoint, &address, range, Version(4)).await.unwrap().unwrap();
        assert!(partition.lane(40).is_none());
        assert!(index.slots(checkpoint, &left_row).await.unwrap().is_empty());
        assert!(index.slots(merged.roots, address.lane(40).row()).await.unwrap().is_empty());
    }
}
