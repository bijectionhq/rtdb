use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::{RowAddress, Slots};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{RowDeadlineIndex, cow_tree, invalid, prefix_keys};

const REACTION_CUT: u8 = 9;
const FORMAT: u32 = 8;

impl RowDeadlineIndex<'_> {
    /// Retains the exact pre-index-write slot root in the slot tree under this reaction decision's version.
    /// The pointer and the state it authenticates settle with the same keeper append.
    pub async fn record_reaction_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply(roots.slots, root.as_ref(), BTreeMap::from([
            (cut_key(at), Some(encode_envelope(FORMAT, &roots.slots)?)),
        ])).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The newest reaction decision at or below the selected exact version.
    pub async fn reaction_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<Option<(Version, RowDeadlineRoots)>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let mut selected = None;
        cow_tree::visit(&self.pages, &root, cut_key(at)..vec![REACTION_CUT + 1], &|_| true, self.memory, |row| {
            let at = cut_version(&row.key)?;
            let slots = decode_envelope(FORMAT, &row.value)?;
            selected = Some((at, RowDeadlineRoots { slots, fired: None }));
            Ok(false)
        }).await?;
        Ok(selected)
    }

    pub(super) async fn reaction_cut_roots(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<[u8; 32]>> {
        let mut checkpoints = BTreeSet::new();
        if let Some(root) = self.pages.root(roots.slots).await? {
            cow_tree::visit(&self.pages, &root, prefix_keys(vec![REACTION_CUT]), &|_| true, self.memory, |row| {
                let _ = cut_version(&row.key)?;
                let slots: Option<[u8; 32]> = decode_envelope(FORMAT, &row.value)?;
                checkpoints.extend(slots);
                Ok(true)
            }).await?;
        }
        Ok(checkpoints)
    }

    /// True if the selected restore has durable reaction history and its marker has yet to reclaim it.
    pub async fn owes_reaction_rewind(&self, roots: RowDeadlineRoots, marker: Version) -> Result<bool> {
        Ok(self.reaction_cut(roots, Version(u64::MAX)).await?.is_some_and(|(latest, _)| latest < marker))
    }

    pub async fn stage_reaction_rewind(
        &self, roots: RowDeadlineRoots, at: Version, cap: Timestamp, marker: Version,
    ) -> Result<(RowDeadlineRoots, BTreeMap<RowAddress, Slots>)> {
        if !self.owes_reaction_rewind(roots, marker).await? { return Ok((roots, BTreeMap::new())); }
        let historical = self.reaction_cut(roots, at).await?.map(|(_, roots)| roots).unwrap_or_default();
        let mut changes = BTreeMap::<RowAddress, Slots>::new();
        for entry in self.reaction_enrollments(roots).await? {
            changes.extend(self.reaction_slots(roots, &entry).await?.into_keys().map(|row| (row, Slots::default())));
        }
        let mut rearmed = BTreeMap::new();
        for entry in self.reaction_enrollments(historical).await? {
            for (row, archived) in self.reaction_slots(historical, &entry).await? {
                let current = self.slots(roots, &row).await?;
                let state = archived.rewind_reaction(Some(&current), cap, marker.0, at.0);
                if current != state {
                    rearmed.insert(row.clone(), state.clone());
                }
                changes.insert(row, state);
            }
        }
        let restored = self.stage_reaction_registry(roots, historical).await?;
        let restored = self.stage_rows(restored, changes).await?;
        Ok((self.record_reaction_cut(restored, marker).await?, rearmed))
    }
}

fn cut_key(at: Version) -> Vec<u8> {
    let mut key = vec![REACTION_CUT];
    key.extend_from_slice(&(!at.0).to_be_bytes());
    key
}

fn cut_version(key: &[u8]) -> Result<Version> {
    let Some((&REACTION_CUT, bytes)) = key.split_first() else { return Err(invalid("Invalid reaction checkpoint key")); };
    let bytes = bytes.try_into().map_err(|_| invalid("Invalid reaction checkpoint version"))?;
    Ok(Version(!u64::from_be_bytes(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, restored_deadline_event_id};
    use rtdb_store::register::{Db, Pool, RegisterStore};
    use rtdb_typed::{model::TableName, submit::reaction::{ReactionAddress, ReactionInterest}};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_moved_reaction_index_rewinds_enrollment_and_slot_to_the_exact_version() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let source_pool = Pool::new("source");
        let target_pool = Pool::new("target");
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, &source_pool, db);
        let target = RowDeadlineIndex::new(&objects, &memory, &target_pool, db);
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let row = ReactionAddress::new(table.table_ref(), b"place", id).unwrap().row().clone();
        let roots = source.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let roots = source.record_reaction_cut(roots, Version(2)).await.unwrap();
        let mut slots = Slots::default();
        slots.observe_reaction(3, || event).unwrap();
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let roots = source.record_reaction_cut(roots, Version(3)).await.unwrap();
        let (roots, _) = source.stage_fire(roots, row.clone(), REACTION_PURPOSE, event, 20).await.unwrap().unwrap();
        let mut slots = source.slots(roots, &row).await.unwrap();
        slots.observe_reaction(4, || unreachable!()).unwrap();
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let roots = source.record_reaction_cut(roots, Version(4)).await.unwrap();
        let (roots, withdrawn) = source.stage_reaction_withdraw(roots, [1; 32], id).await.unwrap();
        assert!(withdrawn.is_some());
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), Slots::default())])).await.unwrap();
        let roots = source.record_reaction_cut(roots, Version(5)).await.unwrap();

        target.copy_from(&source, roots).await.unwrap();
        let (roots, _) = target.stage_reaction_rewind(roots, Version(3), Timestamp(10), Version(6)).await.unwrap();
        assert_eq!(target.reaction_enrollment(roots, id).await.unwrap().unwrap().enrolled_at, Version(2));
        let actual = target.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE).unwrap();
        let Slot::Armed(armed) = actual else { panic!("expected a rearmed reaction"); };
        let rekey = restored_deadline_event_id(event, 6, 3);
        assert_eq!(armed.event_id, rekey);
        let (fired, _) = target.stage_fire(roots, row.clone(), REACTION_PURPOSE, rekey, 30).await.unwrap().unwrap();
        let mut slots = target.slots(fired, &row).await.unwrap();
        assert!(slots.consume_reaction(rekey, 3, || unreachable!()).unwrap().is_none());
        assert_eq!(target.stage_reaction_rewind(fired, Version(3), Timestamp(10), Version(6)).await.unwrap().0, fired);
    }
}
