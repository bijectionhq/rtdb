use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::{fork_filter::ForkFilter, row_deadline::{REACTION_PURPOSE, RowAddress, Slots}};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{KeyNamespace, RowDeadlineIndex, invalid, prefix_keys};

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
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..KeyNamespace::ReactionCut.end(), self.memory, |row| {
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
            rtdb_cow_tree::visit(&self.pages, &root, prefix_keys(KeyNamespace::ReactionCut.key()), self.memory, |row| {
                let _ = cut_version(&row.key)?;
                let slots: Option<[u8; 32]> = decode_envelope(FORMAT, &row.value)?;
                checkpoints.extend(slots);
                Ok(true)
            }).await?;
        }
        Ok(checkpoints)
    }

    /// Projects the registered fork's exact inherited checkpoint into the child's fresh deadline root.
    /// A filtered fork inherits an owed wake only for a place admitted by its materialization.
    pub async fn stage_fork_reactions(
        &self, parent: &Self, roots: RowDeadlineRoots, position: Version, birth: [u8; 32], filter: Option<&ForkFilter>,
    ) -> Result<RowDeadlineRoots> {
        let mut child = RowDeadlineRoots::default();
        let Some((_, source)) = parent.reaction_cut(roots, position).await? else { return Ok(child); };
        let mut slots = BTreeMap::new();
        for mut entry in parent.reaction_enrollments(source).await? {
            let table = entry.interest.table.table_ref();
            if filter.is_some_and(|filter| !entry.interest.intersects(filter)) { continue; }
            let keyed = entry.layout().is_some();
            entry.reopen(position);
            child = self.stage_admitted_reaction(child, entry.clone()).await?;
            // No parent receipt can be delivered on the child's keyed receipt line.
            if keyed { continue; }
            for (row, archived) in parent.reaction_slots(source, &entry).await? {
                let (place, _) = ReactionAddress::parts(&row.row_key).ok_or_else(|| invalid("Invalid fork reaction address"))?;
                if filter.is_some_and(|filter| !ReactionAddress::place_selected(filter, &table, place)) { continue; }
                let forked = archived.fork_reaction(birth);
                if forked.arming_events().count() != usize::from(forked.get(REACTION_PURPOSE).is_some()) {
                    return Err(invalid("The fork reaction projection contains another deadline purpose"));
                }
                if !self.slots(child, &row).await?.is_empty() || slots.insert(row, forked).is_some() {
                    return Err(invalid("The fork reaction address is already present in the child"));
                }
            }
        }
        if child.slots.is_none() { return Ok(child); }
        let child = self.stage_rows(child, slots).await?;
        let child = self.fork_reaction_origin(child, position).await?;
        self.record_reaction_cut(child, position).await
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
                let reopened = ReactionAddress::reopened_lane(&row, entry.layout(), marker).unwrap_or_else(|| row.clone());
                if current != state || reopened != row {
                    rearmed.insert(reopened.clone(), state.clone());
                }
                changes.insert(reopened, state);
            }
        }
        let restored = self.stage_reaction_registry(roots, historical).await?;
        let restored = self.restore_reaction_lanes(restored, historical, marker).await?;
        let restored = self.stage_rows(restored, changes).await?;
        let restored = self.stage_reaction_debt_upgrade(restored).await?;
        Ok((self.record_reaction_cut(restored, marker).await?, rearmed))
    }
}

fn cut_key(at: Version) -> Vec<u8> {
    let mut key = KeyNamespace::ReactionCut.key();
    key.extend_from_slice(&(!at.0).to_be_bytes());
    key
}

fn cut_version(key: &[u8]) -> Result<Version> {
    let Some(bytes) = key.strip_prefix(&[KeyNamespace::ReactionCut.byte()]) else { return Err(invalid("Invalid reaction checkpoint key")); };
    let bytes = bytes.try_into().map_err(|_| invalid("Invalid reaction checkpoint version"))?;
    Ok(Version(!u64::from_be_bytes(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::{Slot, restored_deadline_event_id};
    use rtdb_store::register::{Db, Pool, RegisterStore};
    use rtdb_typed::{model::TableName, submit::reaction::ReactionInterest};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_filtered_fork_preserves_the_single_parent_checkpoint_bytes() {
        use rtdb_history::fork_filter::ForkFilterEntry;
        use rtdb_value::place::Selector;

        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let parent = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let child = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let roots = parent.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest.clone(), Version(2)).await.unwrap();
        let row = |place| ReactionAddress::new(table.table_ref(), place, id).unwrap().row().clone();
        let selected = row(b"a");
        let mut slots = Slots::default();
        slots.observe_reaction(3, || event).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), slots.clone()), (row(b"b"), slots)])).await.unwrap();
        let roots = parent.record_reaction_cut(roots, Version(3)).await.unwrap();
        let (roots, _) = parent.stage_fire(roots, selected.clone(), REACTION_PURPOSE, event, 20).await.unwrap().unwrap();
        let roots = parent.record_reaction_cut(roots, Version(4)).await.unwrap();
        let capped_slot = parent.slots(roots, &selected).await.unwrap();
        let mut later = capped_slot.clone();
        later.observe_reaction(5, || unreachable!()).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), later)])).await.unwrap();
        let roots = parent.record_reaction_cut(roots, Version(5)).await.unwrap();
        let filter = ForkFilter::new(vec![ForkFilterEntry::new(table.table_ref(),
            Selector::Places([b"a".to_vec()].into()), None).unwrap()]).unwrap();
        let birth = [2; 32];
        let inherited = child.stage_fork_reactions(&parent, roots, Version(4), birth, Some(&filter)).await.unwrap();
        assert_eq!(child.stage_fork_reactions(&parent, roots, Version(2), birth, Some(&filter)).await.unwrap(),
            RowDeadlineRoots::default());

        let staged = child.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        assert!(child.slots(staged, &selected).await.unwrap().is_empty());
        let expected = capped_slot.fork_reaction(birth);
        assert_eq!(expected.arming_events().count(), 1);
        let staged = child.stage_rows(staged, BTreeMap::from([(selected.clone(), expected.clone())])).await.unwrap();
        let staged = child.fork_reaction_origin(staged, Version(4)).await.unwrap();
        let checkpoint = child.record_reaction_cut(staged, Version(4)).await.unwrap();
        assert_eq!(inherited, checkpoint);
        assert_eq!(child.reaction_cut(inherited, Version(u64::MAX)).await.unwrap(), Some((Version(4), staged)));
        assert!(child.reaction_cut(inherited, Version(3)).await.unwrap().is_none());
        let child_slots = child.all_slots(inherited).await.unwrap();
        assert_eq!(child_slots, BTreeMap::from([(selected.clone(), expected)]));
        let Some(Slot::Armed(armed)) = child_slots[&selected].get(REACTION_PURPOSE) else { panic!("expected an inherited wake"); };
        assert_ne!(armed.event_id, event);
        assert!(inherited.fired.is_none());
        assert_eq!(child.reaction_enrollment(inherited, id).await.unwrap().unwrap().principal, [1; 32]);
    }

    #[tokio::test]
    async fn a_moved_reaction_index_rewinds_enrollment_and_slot_to_the_exact_version() {
        use rtdb_typed::submit::reaction::{ReactionDebt, ReactionDebtSelection};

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
        let place = ReactionDebtSelection::new(table.table_ref(), b"place", id).unwrap();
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
        assert_eq!(target.reaction_debt(roots, &place).await.unwrap(), ReactionDebt::default());
        let (roots, _) = target.stage_reaction_rewind(roots, Version(3), Timestamp(10), Version(6)).await.unwrap();
        assert_eq!(target.reaction_enrollment(roots, id).await.unwrap().unwrap().enrolled_at, Version(2));
        let actual = target.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE).unwrap();
        let Slot::Armed(armed) = actual else { panic!("expected a rearmed reaction"); };
        let rekey = restored_deadline_event_id(event, 6, 3);
        assert_eq!(armed.event_id, rekey);
        let debt = target.reaction_debt(roots, &place).await.unwrap();
        assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (1, 0, Some(0)));
        let (fired, _) = target.stage_fire(roots, row.clone(), REACTION_PURPOSE, rekey, 30).await.unwrap().unwrap();
        let debt = target.reaction_debt(fired, &place).await.unwrap();
        assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (0, 1, None));
        let mut slots = target.slots(fired, &row).await.unwrap();
        assert!(slots.consume_reaction(rekey, 3, || unreachable!()).unwrap().is_none());
        assert_eq!(target.stage_reaction_rewind(fired, Version(3), Timestamp(10), Version(6)).await.unwrap().0, fired);
    }

    #[tokio::test]
    async fn a_pool_move_preserves_the_pending_reaction_and_unconsumed_position() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let source_pool = Pool::new("source");
        let target_pool = Pool::new("target");
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, &source_pool, db);
        let target = RowDeadlineIndex::new(&objects, &memory, &target_pool, db);
        let row = ReactionAddress::new(TableName::new("app", "jobs").unwrap().table_ref(), b"place", Uuid::from_u128(2))
            .unwrap().row().clone();
        let first = Uuid::from_u128(3);
        let successor = Uuid::from_u128(4);
        let mut slots = Slots::default();
        slots.observe_reaction(10, || first).unwrap();
        let roots = source.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (roots, firing) = source.stage_fire(roots, row.clone(), REACTION_PURPOSE, first, 20).await.unwrap().unwrap();
        let mut slots = source.slots(roots, &row).await.unwrap();
        slots.observe_reaction(15, || unreachable!()).unwrap();
        let updated = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        assert_eq!(updated.fired, roots.fired);

        target.copy_from(&source, updated).await.unwrap();
        assert_eq!(target.slots(updated, &row).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(firing.slot)));
        let range = rtdb_history::row_deadline::RowRange { table: None, start: b"", end: None };
        let mut pending = Vec::new();
        target.visit_fired(updated.fired, range, None, |fired| { pending.push(fired); Ok(true) }).await.unwrap();
        assert_eq!(pending, [firing]);
        let mut slots = target.slots(updated, &row).await.unwrap();
        assert_eq!(slots.consume_reaction(first, 10, || successor).unwrap().unwrap().event_id, successor);
    }
}
