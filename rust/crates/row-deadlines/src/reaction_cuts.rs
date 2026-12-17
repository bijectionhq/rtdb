use std::{collections::{BTreeMap, BTreeSet}, ops::Range};

use rtdb_history::{fork_filter::ForkFilter, row_deadline::{REACTION_PURPOSE, RowAddress, Slots}};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{DeadlineEdits, DeadlineTransition, KeyNamespace, RootRef, RowDeadlineIndex, TreeEdits, invalid, prefix_keys, strictly_after};

const FORMAT: u32 = 8;

pub(super) struct ReactionRewind {
    pub(super) historical: RowDeadlineRoots,
    pub(super) rows: BTreeMap<RowAddress, Slots>,
    rearmed: BTreeMap<RowAddress, Slots>,
}

impl RowDeadlineIndex<'_> {
    /// Retains the exact pre-index-write slot root in the slot tree under this reaction decision's version.
    /// The pointer and the state it authenticates settle with the same keeper append.
    pub async fn record_reaction_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply_slots(roots.slots, root.as_ref(), BTreeMap::from([
            (cut_key(at), Some(encode_cut(roots.slots)?)),
        ]), None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The newest reaction decision at or below the selected exact version.
    pub async fn reaction_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<Option<(Version, RowDeadlineRoots)>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let inline = inline_cut(&root)?.filter(|version| *version <= at);
        let mut selected = inline.map(|version| (version, RowDeadlineRoots { slots: roots.slots, fired: None }));
        let end = inline.map_or_else(|| KeyNamespace::ReactionCut.end(), cut_key);
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..end, self.memory, |row| {
            let at = cut_version(&row.key)?;
            let slots = decode_envelope(FORMAT, &row.value)?;
            selected = Some((at, RowDeadlineRoots { slots, fired: None }));
            Ok(false)
        }).await?;
        Ok(selected)
    }

    /// Keep the newest checkpoint at or below the inclusive floor, and every newer checkpoint.
    pub async fn trim_reaction_cuts_below(&self, roots: RowDeadlineRoots, floor: Version) -> Result<RowDeadlineRoots> {
        const BATCH: usize = 256;
        let Some((anchor, _)) = self.reaction_cut(roots, floor).await? else { return Ok(roots); };
        let expired = strictly_after(cut_key(anchor))..KeyNamespace::ReactionCut.end();
        let mut slots = roots.slots;
        while let Some(root) = self.pages.root(slots).await? {
            let mut edits = TreeEdits::new();
            rtdb_cow_tree::visit(&self.pages, &root, expired.clone(), self.memory, |row| {
                cut_version(&row.key)?;
                edits.insert(row.key, None);
                Ok(edits.len() < BATCH)
            }).await?;
            if edits.is_empty() { break; }
            let complete = edits.len() < BATCH;
            // Only the checkpoint directory changes. The inline checkpoint still names the same state.
            slots = self.apply(slots, Some(&root), edits, inline_cut(&root)?).await?;
            if complete { break; }
        }
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn reaction_cut_roots(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<[u8; 32]>> {
        let mut checkpoints = BTreeSet::new();
        if let Some(root) = self.pages.root(roots.slots).await? {
            if inline_cut(&root)?.is_some() { checkpoints.extend(roots.slots); }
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
        let Some(plan) = self.reaction_rewind(roots, at, cap, marker).await? else { return Ok((roots, BTreeMap::new())); };
        let base = self.pages.root(roots.slots).await?;
        let mut edits = DeadlineEdits::default();
        self.edit_reaction_rewind(roots, plan.historical, marker, &mut edits.slots).await?;
        self.edit_rows(base.as_ref(), plan.rows, DeadlineTransition::Transaction, true, &mut edits).await?;
        let next = self.commit_deadline_edits(roots, base.as_ref(), edits.slots, edits.fired, Some(marker)).await?;
        Ok((next, plan.rearmed))
    }

    pub(super) async fn reaction_rewind(
        &self, roots: RowDeadlineRoots, at: Version, cap: Timestamp, marker: Version,
    ) -> Result<Option<ReactionRewind>> {
        if !self.owes_reaction_rewind(roots, marker).await? { return Ok(None); }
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
        Ok(Some(ReactionRewind { historical, rows: changes, rearmed }))
    }

    pub(super) async fn edit_reaction_rewind(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, marker: Version, edits: &mut TreeEdits,
    ) -> Result<()> {
        self.edit_reaction_registry(roots, historical, edits).await?;
        self.edit_member_progress_rewind(roots, historical, edits).await?;
        self.edit_reaction_lanes(roots, historical, marker, edits).await
    }

    /// Stages the edits that return `range` of the slot tree to its content at the `historical` checkpoint.
    /// Only keys whose rows differ are edited, found by a structural diff that skips every page the checkpoint still shares
    /// with the current root, so a rewind costs the change since the checkpoint rather than the size of either range.
    /// `admit` checks each checkpointed value the rewind restores.
    pub(super) async fn rewind_range(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, range: Range<Vec<u8>>, edits: &mut TreeEdits,
        mut admit: impl FnMut(&[u8]) -> Result<()> + Send,
    ) -> Result<()> {
        let current = self.pages.root(roots.slots).await?;
        let checkpoint = self.pages.root(historical.slots).await?;
        rtdb_cow_tree::diff(&self.pages, current.as_ref(), checkpoint.as_ref(), range, self.memory, |difference| {
            let (key, value) = difference.into_head();
            if let Some(value) = &value { admit(value)?; }
            edits.insert(key, value);
            Ok(true)
        }).await
    }
}

pub(super) fn cut_key(at: Version) -> Vec<u8> {
    let mut key = KeyNamespace::ReactionCut.key();
    key.extend_from_slice(&(!at.0).to_be_bytes());
    key
}

pub(super) fn encode_cut(root: Option<[u8; 32]>) -> Result<Vec<u8>> {
    encode_envelope(FORMAT, &root)
}

/// A rewind binds its checkpoint to the new slot root in the authenticated root descriptor.
/// The next slot mutation freezes that checkpoint as a regular cut entry.
pub(super) fn inline_cut(root: &RootRef) -> Result<Option<Version>> {
    if root.summary.is_empty() { return Ok(None); }
    let bytes = root.summary.as_slice().try_into().map_err(|_| invalid("Invalid inline reaction checkpoint version"))?;
    Ok(Some(Version(u64::from_be_bytes(bytes))))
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
    async fn a_rewind_edits_only_the_keys_changed_since_its_checkpoint() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("source"), Db(Uuid::from_u128(1)));
        let key = |i: u32| [KeyNamespace::ReactionMemberProgress.key(), i.to_be_bytes().to_vec()].concat();
        let range = prefix_keys(KeyNamespace::ReactionMemberProgress.key());
        let seeded: TreeEdits = (0..5000).map(|i| (key(i), Some(vec![1]))).collect();
        let checkpoint = RowDeadlineRoots { slots: index.apply(None, None, seeded, None).await.unwrap(), fired: None };
        let base = index.pages.root(checkpoint.slots).await.unwrap();
        let changed = TreeEdits::from([(key(7), Some(vec![2])), (key(4000), None), (key(9000), Some(vec![3]))]);
        let current = RowDeadlineRoots { slots: index.apply(checkpoint.slots, base.as_ref(), changed, None).await.unwrap(), fired: None };

        let mut edits = TreeEdits::new();
        let mut admitted = Vec::new();
        index.rewind_range(current, checkpoint, range.clone(), &mut edits, |value| {
            admitted.push(value.to_vec());
            Ok(())
        }).await.unwrap();
        assert_eq!(edits, TreeEdits::from([(key(7), Some(vec![1])), (key(4000), Some(vec![1])), (key(9000), None)]));
        assert_eq!(admitted, [vec![1], vec![1]]);

        let mut unchanged = TreeEdits::new();
        index.rewind_range(checkpoint, checkpoint, range.clone(), &mut unchanged, |_| Err(invalid("no value is restored"))).await.unwrap();
        assert!(unchanged.is_empty());
        let refused = index.rewind_range(current, checkpoint, range, &mut TreeEdits::new(), |_| Err(invalid("refused"))).await;
        assert_eq!(refused.unwrap_err().message.as_deref(), Some("refused"));
    }

    #[tokio::test]
    async fn trimming_retires_more_than_one_batch_of_checkpoints() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("source"), Db(Uuid::from_u128(1)));
        let mut roots = RowDeadlineRoots::default();
        for at in 1..=300 {
            roots = index.record_reaction_cut(roots, Version(at)).await.unwrap();
        }
        let floor = Version(299);
        let anchor = index.reaction_cut(roots, floor).await.unwrap();
        let last = index.reaction_cut(roots, Version(300)).await.unwrap();
        let trimmed = index.trim_reaction_cuts_below(roots, floor).await.unwrap();
        assert_eq!(index.reaction_cut_roots(trimmed).await.unwrap().len(), 2);
        assert!(index.reaction_cut(trimmed, Version(298)).await.unwrap().is_none());
        assert_eq!(index.reaction_cut(trimmed, floor).await.unwrap(), anchor);
        assert_eq!(index.reaction_cut(trimmed, Version(300)).await.unwrap(), last);
    }

    #[tokio::test]
    async fn trimming_can_keep_a_rewind_checkpoint_of_empty_reaction_state() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("source"), Db(Uuid::from_u128(1)));
        let legacy = index.record_reaction_cut(RowDeadlineRoots::default(), Version(2)).await.unwrap();
        let marker = Version(3);
        let (rewound, _) = index.stage_reaction_rewind(legacy, Version(1), Timestamp(10), marker).await.unwrap();
        let trimmed = index.trim_reaction_cuts_below(rewound, marker).await.unwrap();
        assert_eq!(index.reaction_cut_roots(trimmed).await.unwrap(), BTreeSet::from([trimmed.slots.unwrap()]));
        assert_eq!(index.reaction_cut(trimmed, marker).await.unwrap(), Some((marker, trimmed)));
        assert!(index.reaction_enrollments(trimmed).await.unwrap().is_empty());
        assert!(index.all_slots(trimmed).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn trimming_keeps_the_floor_anchor_and_copies_only_retained_checkpoint_roots() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, &Pool::new("source"), db);
        let full = RowDeadlineIndex::new(&objects, &memory, &Pool::new("full"), db);
        let trimmed_copy = RowDeadlineIndex::new(&objects, &memory, &Pool::new("trimmed"), db);
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let interest = ReactionInterest::new(id, table, None, None).unwrap();
        let initial = source.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let mut roots = initial;
        let mut checkpoints = Vec::new();
        for at in [Version(2), Version(4), Version(6), Version(8)] {
            checkpoints.push(roots);
            roots = source.record_reaction_cut(roots, at).await.unwrap();
        }

        assert_eq!(source.trim_reaction_cuts_below(roots, Version(1)).await.unwrap(), roots);
        let trimmed = source.trim_reaction_cuts_below(roots, Version(5)).await.unwrap();
        assert_eq!(source.trim_reaction_cuts_below(trimmed, Version(5)).await.unwrap(), trimmed);
        assert!(source.reaction_cut(trimmed, Version(3)).await.unwrap().is_none());
        assert_eq!(source.reaction_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        assert_eq!(source.reaction_cut(trimmed, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
        assert_eq!(source.reaction_cut_roots(roots).await.unwrap().len(), 4);
        let retained = [1, 2, 3].map(|i| checkpoints[i].slots.unwrap());
        assert_eq!(source.reaction_cut_roots(trimmed).await.unwrap(), BTreeSet::from(retained));

        full.copy_from(&source, roots).await.unwrap();
        trimmed_copy.copy_from(&source, trimmed).await.unwrap();
        let full_objects = objects.list(&full.pages.prefix, None, 100).await.unwrap();
        let trimmed_objects = objects.list(&trimmed_copy.pages.prefix, None, 100).await.unwrap();
        assert!(trimmed_objects.len() < full_objects.len());
        assert!(trimmed_copy.pages.root(initial.slots).await.is_err());
        assert_eq!(trimmed_copy.reaction_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        let at_floor = trimmed_copy.stage_fork_reactions(&source, trimmed, Version(5), [2; 32], None).await.unwrap();
        assert!(trimmed_copy.reaction_enrollment(at_floor, id).await.unwrap().is_some());

        let latest = source.trim_reaction_cuts_below(roots, Version(8)).await.unwrap();
        assert_eq!(source.reaction_cut_roots(latest).await.unwrap(), BTreeSet::from([retained[2]]));
        assert_eq!(source.reaction_cut(latest, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
    }

    #[tokio::test]
    async fn a_filtered_fork_projects_a_single_exact_parent_checkpoint() {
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
        let roots = parent.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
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

        let expected = capped_slot.fork_reaction(birth);
        assert_eq!(expected.arming_events().count(), 1);
        let (version, checkpoint) = child.reaction_cut(inherited, Version(u64::MAX)).await.unwrap().unwrap();
        assert_eq!(version, Version(4));
        assert_eq!(child.reaction_cut_roots(inherited).await.unwrap(), BTreeSet::from([checkpoint.slots.unwrap()]));
        assert_eq!(child.slots(checkpoint, &selected).await.unwrap(), expected);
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
