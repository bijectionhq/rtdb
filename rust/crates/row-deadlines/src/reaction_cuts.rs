#[path = "reaction_cuts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reaction_cuts_step;
#[path = "reaction_cuts_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reaction_cuts_w35_step;

use std::{collections::{BTreeMap, BTreeSet}, ops::Range};

use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress, Slots};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{enrollments::ReactionEnrollment, InheritedDeadlines, InheritedReaction, KeyNamespace, RootRef, RowDeadlineIndex, TreeEdits, invalid, strictly_after};

const FORMAT: u32 = 8;

pub(super) struct ReactionRewind {
    pub(super) historical: RowDeadlineRoots,
    pub(super) rows: BTreeMap<RowAddress, Slots>,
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
        let inline = inline_cut(&root)?.filter(|version| reaction_cuts_step::inline_visible(version.0, at.0));
        let mut selected = inline.map(|version| (version, RowDeadlineRoots { slots: roots.slots, fired: None }));
        let end = inline.map_or_else(|| KeyNamespace::ReactionCut.end(), cut_key);
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..end, self.memory, |row| {
            let at = cut_version(&row.key)?;
            let slots = decode_value(FORMAT, &row.value)?;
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
                Ok(reaction_cuts_step::more_edits(edits.len(), BATCH))
            }).await?;
            let Some(complete) = reaction_cuts_step::trim_batch(edits.len(), BATCH) else { break; };
            // Only the checkpoint directory changes. The inline checkpoint still names the same state.
            slots = self.apply(slots, Some(&root), edits, inline_cut(&root)?).await?;
            if complete { break; }
        }
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn reaction_cut_roots(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<[u8; 32]>> {
        let mut checkpoints = BTreeSet::new();
        if let Some(root) = self.pages.root(roots.slots).await? {
            checkpoints.extend(reaction_cuts_step::inline_root(inline_cut(&root)?.map(|at| at.0), roots.slots));
            rtdb_cow_tree::visit_prefix(&self.pages, &root, KeyNamespace::ReactionCut.key(), self.memory, |row| {
                cut_version(&row.key)?;
                let slots: Option<[u8; 32]> = decode_value(FORMAT, &row.value)?;
                checkpoints.extend(slots);
                Ok(true)
            }).await?;
        }
        Ok(checkpoints)
    }

    /// Every reaction at the last checkpoint of `roots` through `position`.
    pub(super) async fn inherited_reactions(&self, roots: RowDeadlineRoots, position: Version) -> Result<Vec<InheritedReaction>> {
        let Some((_, source)) = self.reaction_cut(roots, position).await? else { return Ok(Vec::new()); };
        let mut reactions = Vec::new();
        for enrollment in self.reaction_enrollments(source).await? {
            let slots = self.reaction_slots(source, &enrollment).await?;
            let places = self.inherited_places(source, &enrollment, &slots, position).await?;
            reactions.push(InheritedReaction { enrollment, slots: slots.into_iter().collect(), places });
        }
        Ok(reactions)
    }

    /// Projects the parent's exact inherited checkpoint into the child's fresh deadline root.
    /// Only a child that continues its parent inherits any, and it takes them all: a filtered fork is a branch.
    pub async fn stage_fork_reactions(&self, parent: &InheritedDeadlines, birth: [u8; 32]) -> Result<RowDeadlineRoots> {
        let position = parent.at;
        let mut child = RowDeadlineRoots::default();
        let mut slots = BTreeMap::new();
        for reaction in &parent.reactions {
            let InheritedReaction { enrollment, places, .. } = reaction;
            let mut entry = enrollment.clone();
            entry.reopen(position);
            child = self.stage_admitted_reaction(child, entry).await?;
            child = self.stage_inherited_places(child, places, position).await?;
            self.project_inherited_slots(child, reaction, (birth, position), &mut slots).await?;
        }
        if child.slots.is_none() { return Ok(child); }
        let child = self.stage_rows(child, slots).await?;
        let child = self.fork_reaction_origin(child, position).await?;
        self.record_reaction_cut(child, position).await
    }

    /// Adds the slots of one inherited reaction to those that the child `birth` opens at `position`.
    async fn project_inherited_slots(
        &self, child: RowDeadlineRoots, reaction: &InheritedReaction, (birth, position): ([u8; 32], Version),
        slots: &mut BTreeMap<RowAddress, Slots>,
    ) -> Result<()> {
        let InheritedReaction { enrollment, slots: inherited, places } = reaction;
        let started: BTreeSet<_> = places.iter().map(|(place, _)| place).collect();
        for (row, archived) in inherited {
            let lane = enrollment.layout().and_then(|layout| ReactionAddress::waiting_lane(row, layout));
            if reaction_cuts_w35_step::lacks_progress(lane.map(|(place, _)| started.contains(&place)), archived.get(REACTION_PURPOSE).is_some()) {
                return Err(invalid("An inherited keyed wake has no place progress"));
            }
            // The lane keeps its wake under the layout that the birth opens. One of an older layout is converted there.
            let row = &ReactionAddress::reopened_lane(row, enrollment.layout(), position).unwrap_or_else(|| row.clone());
            let forked = archived.fork_reaction(birth);
            if forked.arming_events().count() != usize::from(forked.get(REACTION_PURPOSE).is_some()) {
                return Err(invalid("The fork reaction projection contains another deadline purpose"));
            }
            if !self.slots(child, row).await?.is_empty() || slots.insert(row.clone(), forked).is_some() {
                return Err(invalid("The fork reaction address is already present in the child"));
            }
        }
        Ok(())
    }

    /// True if the selected restore has durable reaction history and its marker has yet to reclaim it.
    pub async fn owes_reaction_rewind(&self, roots: RowDeadlineRoots, marker: Version) -> Result<bool> {
        let latest = self.reaction_cut(roots, Version(u64::MAX)).await?.map(|(at, _)| at.0);
        Ok(reaction_cuts_step::rewind_due(latest, marker.0))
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
        for entry in self.reaction_enrollments(historical).await? {
            changes.extend(self.rewound_slots((roots, historical), entry, (at, cap, marker)).await?);
        }
        Ok(Some(ReactionRewind { historical, rows: changes }))
    }

    /// The slots of `entry` at the `historical` checkpoint as the rewind `marker` leaves them, each at its reopened address.
    async fn rewound_slots(
        &self, (roots, historical): (RowDeadlineRoots, RowDeadlineRoots), entry: ReactionEnrollment,
        (at, cap, marker): (Version, Timestamp, Version),
    ) -> Result<BTreeMap<RowAddress, Slots>> {
        let mut changes = BTreeMap::new();
        for (row, archived) in self.reaction_slots(historical, &entry).await? {
            let current = self.slots(roots, &row).await?;
            let state = archived.rewind_reaction(Some(&current), cap, marker.0, at.0);
            let reopened = ReactionAddress::reopened_lane(&row, entry.layout(), marker).unwrap_or_else(|| row.clone());
            changes.insert(reopened, state);
        }
        Ok(changes)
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
    key.extend_from_slice(&reaction_cuts_step::directory_word(at.0).to_be_bytes());
    key
}

pub(super) fn encode_cut(root: Option<[u8; 32]>) -> Result<Vec<u8>> {
    encode_value(FORMAT, &root)
}

/// The slot root one checkpoint entry names, `None` where the slots were empty.
pub(super) fn stored_cut(value: &[u8]) -> Result<Option<[u8; 32]>> { decode_value(FORMAT, value) }

/// A rewind binds its checkpoint to the new slot root in the authenticated root descriptor.
/// The next slot mutation freezes that checkpoint as a regular cut entry.
pub(super) fn inline_cut(root: &RootRef) -> Result<Option<Version>> {
    if !reaction_cuts_step::inline_present(root.summary.len()) { return Ok(None); }
    let bytes = reaction_cuts_step::version_bytes(root.summary.as_slice()).ok_or_else(|| invalid("Invalid inline reaction checkpoint version"))?;
    Ok(Some(Version(u64::from_be_bytes(bytes))))
}

fn cut_version(key: &[u8]) -> Result<Version> {
    if !reaction_cuts_step::cut_namespace(key.first().copied(), KeyNamespace::ReactionCut.byte()) {
        return Err(invalid("Invalid reaction checkpoint key"));
    }
    let bytes = key.get(1..).and_then(reaction_cuts_step::version_bytes)
        .ok_or_else(|| invalid("Invalid reaction checkpoint version"))?;
    Ok(Version(reaction_cuts_step::directory_version(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RestoredDeadlines;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::{Slot, restored_deadline_event_id};
    use crate::DeadlineStore;
    use rtdb_store::register::Db;
    use rtdb_typed::{model::TableName, submit::reaction::ReactionInterest};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_rewind_edits_only_the_keys_changed_since_its_checkpoint() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let key = |i: u32| [KeyNamespace::ReactionMemberProgress.key(), i.to_be_bytes().to_vec()].concat();
        let range = KeyNamespace::ReactionMemberProgress.key()..KeyNamespace::ReactionMemberProgress.end();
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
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
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let legacy = index.record_reaction_cut(RowDeadlineRoots::default(), Version(2)).await.unwrap();
        let marker = Version(3);
        let (rewound, _) = index.stage_rewind(legacy, RestoredDeadlines::reactions(Version(1), Timestamp(10), marker)).await.unwrap();
        let trimmed = index.trim_reaction_cuts_below(rewound, marker).await.unwrap();
        assert_eq!(index.reaction_cut_roots(trimmed).await.unwrap(), BTreeSet::from([trimmed.slots.unwrap()]));
        assert_eq!(index.reaction_cut(trimmed, marker).await.unwrap(), Some((marker, trimmed)));
        assert!(index.reaction_enrollments(trimmed).await.unwrap().is_empty());
        assert!(index.all_slots(trimmed).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn trimming_keeps_the_floor_anchor_and_the_retained_checkpoint_roots() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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

        // A sweep removes what only the trimmed checkpoint reached.
        let stored = source.list_unreached(trimmed, None, None).await.unwrap();
        source.delete_unreached(stored, trimmed, None).await.unwrap();
        assert!(source.pages.root(initial.slots).await.is_err());
        assert_eq!(source.reaction_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(3)));
        let at_floor = child.stage_fork_reactions(&source.inherited(trimmed, Version(5), Version(5)).await.unwrap(), [2; 32]).await.unwrap();
        assert!(child.reaction_enrollment(at_floor, id).await.unwrap().is_some());
        assert_eq!(source.inherited(trimmed, Version(3), Version(5)).await.unwrap_err().code, crate::errors::CUT_RETIRED,
            "a trimmed checkpoint never reads as a database without reactions");

        let latest = source.trim_reaction_cuts_below(trimmed, Version(8)).await.unwrap();
        assert_eq!(source.reaction_cut_roots(latest).await.unwrap(), BTreeSet::from([retained[2]]));
        assert_eq!(source.reaction_cut(latest, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
    }

    #[tokio::test]
    async fn a_fork_projects_a_single_exact_parent_checkpoint() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let parent = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(2)));
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let roots = parent.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let row = |place| ReactionAddress::new(table.table_ref(), place, id).unwrap().row().clone();
        let selected = row(b"a");
        let mut slots = Slots::default();
        slots.observe_reaction(3, || event).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), slots)])).await.unwrap();
        let roots = parent.record_reaction_cut(roots, Version(3)).await.unwrap();
        let (roots, _) = parent.stage_fire(roots, selected.clone(), REACTION_PURPOSE, event, 20).await.unwrap().unwrap();
        let roots = parent.record_reaction_cut(roots, Version(4)).await.unwrap();
        let capped_slot = parent.slots(roots, &selected).await.unwrap();
        let mut later = capped_slot.clone();
        later.observe_reaction(5, || unreachable!()).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), later)])).await.unwrap();
        let roots = parent.record_reaction_cut(roots, Version(5)).await.unwrap();
        let birth = [2; 32];
        let inherited = child.stage_fork_reactions(&parent.inherited(roots, Version(4), Version(0)).await.unwrap(), birth).await.unwrap();
        assert_eq!(child.stage_fork_reactions(&parent.inherited(roots, Version(2), Version(0)).await.unwrap(), birth).await.unwrap(),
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

        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let target = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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

        assert_eq!(target.reaction_debt(roots, &place).await.unwrap(), ReactionDebt::default());
        let (roots, _) = target.stage_rewind(roots, RestoredDeadlines::reactions(Version(3), Timestamp(10), Version(6))).await.unwrap();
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
        assert_eq!(target.stage_rewind(fired, RestoredDeadlines::reactions(Version(3), Timestamp(10), Version(6))).await.unwrap().0, fired);
    }

    #[tokio::test]
    async fn a_pool_move_preserves_the_pending_reaction_and_unconsumed_position() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let target = RowDeadlineIndex::new(&objects, &memory, "cell", db);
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

        assert_eq!(target.slots(updated, &row).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(firing.slot)));
        let range = rtdb_history::row_deadline::RowRange { table: None, start: b"", end: None };
        let mut pending = Vec::new();
        target.visit_fired(updated.fired, range, None, |fired| { pending.push(fired); Ok(true) }).await.unwrap();
        assert_eq!(pending, [firing]);
        let mut slots = target.slots(updated, &row).await.unwrap();
        assert_eq!(slots.consume_reaction(first, 10, || successor).unwrap().unwrap().event_id, successor);
    }
}
