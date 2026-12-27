#[path = "wakeup_cuts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wakeup_cuts_step;
#[path = "wakeup_cuts_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wakeup_cuts_w35_step;

use std::{collections::{BTreeMap, BTreeSet}, ops::Range};

use rtdb_history::row_deadline::{WAKEUP_PURPOSE, RowAddress, Slots};
use rtdb_typed::submit::wakeup_lane::WakeupLaneAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{enrollments::WakeupEnrollment, InheritedDeadlines, InheritedWakeup, KeyNamespace, RootRef, RowDeadlineIndex, TreeEdits, invalid, strictly_after};

const FORMAT: u32 = 8;

pub(super) struct WakeupRewind {
    pub(super) historical: RowDeadlineRoots,
    pub(super) rows: BTreeMap<RowAddress, Slots>,
}

impl RowDeadlineIndex<'_> {
    /// Retains the exact pre-index-write slot root in the slot tree under this wakeup decision's version.
    /// The pointer and the state it authenticates settle with the same keeper append.
    pub async fn record_wakeup_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply_slots(roots.slots, root.as_ref(), BTreeMap::from([
            (cut_key(at), Some(encode_cut(roots.slots)?)),
        ]), None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The newest wakeup decision at or below the selected exact version.
    pub async fn wakeup_cut(&self, roots: RowDeadlineRoots, at: Version) -> Result<Option<(Version, RowDeadlineRoots)>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let inline = inline_cut(&root)?.filter(|version| wakeup_cuts_step::inline_visible(version.0, at.0));
        let mut selected = inline.map(|version| (version, RowDeadlineRoots { slots: roots.slots, fired: None }));
        let end = inline.map_or_else(|| KeyNamespace::WakeupCut.end(), cut_key);
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..end, self.memory, |row| {
            let at = cut_version(&row.key)?;
            let slots = decode_value(FORMAT, &row.value)?;
            selected = Some((at, RowDeadlineRoots { slots, fired: None }));
            Ok(false)
        }).await?;
        Ok(selected)
    }

    /// Keep the newest checkpoint at or below the inclusive floor, and every newer checkpoint.
    pub async fn trim_wakeup_cuts_below(&self, roots: RowDeadlineRoots, floor: Version) -> Result<RowDeadlineRoots> {
        const BATCH: usize = 256;
        let Some((anchor, _)) = self.wakeup_cut(roots, floor).await? else { return Ok(roots); };
        let expired = strictly_after(cut_key(anchor))..KeyNamespace::WakeupCut.end();
        let mut slots = roots.slots;
        while let Some(root) = self.pages.root(slots).await? {
            let mut edits = TreeEdits::new();
            rtdb_cow_tree::visit(&self.pages, &root, expired.clone(), self.memory, |row| {
                cut_version(&row.key)?;
                edits.insert(row.key, None);
                Ok(wakeup_cuts_step::more_edits(edits.len(), BATCH))
            }).await?;
            let Some(complete) = wakeup_cuts_step::trim_batch(edits.len(), BATCH) else { break; };
            // Only the checkpoint directory changes. The inline checkpoint still names the same state.
            slots = self.apply(slots, Some(&root), edits, inline_cut(&root)?).await?;
            if complete { break; }
        }
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn wakeup_cut_roots(&self, roots: RowDeadlineRoots) -> Result<BTreeSet<[u8; 32]>> {
        let mut checkpoints = BTreeSet::new();
        if let Some(root) = self.pages.root(roots.slots).await? {
            checkpoints.extend(wakeup_cuts_step::inline_root(inline_cut(&root)?.map(|at| at.0), roots.slots));
            rtdb_cow_tree::visit_prefix(&self.pages, &root, KeyNamespace::WakeupCut.key(), self.memory, |row| {
                cut_version(&row.key)?;
                let slots: Option<[u8; 32]> = decode_value(FORMAT, &row.value)?;
                checkpoints.extend(slots);
                Ok(true)
            }).await?;
        }
        Ok(checkpoints)
    }

    /// Every wakeup at the last checkpoint of `roots` through `position`.
    pub(super) async fn inherited_wakeups(&self, roots: RowDeadlineRoots, position: Version) -> Result<Vec<InheritedWakeup>> {
        let Some((_, source)) = self.wakeup_cut(roots, position).await? else { return Ok(Vec::new()); };
        let mut wakeups = Vec::new();
        for enrollment in self.wakeup_enrollments(source).await? {
            let slots = self.wakeup_slots(source, &enrollment).await?;
            let places = self.inherited_places(source, &enrollment, &slots, position).await?;
            wakeups.push(InheritedWakeup { enrollment, slots: slots.into_iter().collect(), places });
        }
        Ok(wakeups)
    }

    /// Projects the parent's exact inherited checkpoint into the child's fresh deadline root.
    /// Only a child that continues its parent inherits any, and it takes them all: a filtered fork is a branch.
    pub async fn stage_fork_wakeups(&self, parent: &InheritedDeadlines, birth: [u8; 32]) -> Result<RowDeadlineRoots> {
        let position = parent.at;
        let mut child = RowDeadlineRoots::default();
        let mut slots = BTreeMap::new();
        for wakeup in &parent.wakeups {
            let InheritedWakeup { enrollment, places, .. } = wakeup;
            let mut entry = enrollment.clone();
            entry.reopen(position);
            child = self.stage_admitted_wakeup(child, entry).await?;
            child = self.stage_inherited_places(child, places, position).await?;
            self.project_inherited_slots(child, wakeup, (birth, position), &mut slots).await?;
        }
        if child.slots.is_none() { return Ok(child); }
        let child = self.stage_rows(child, slots).await?;
        let child = self.fork_wakeup_origin(child, position).await?;
        self.record_wakeup_cut(child, position).await
    }

    /// Adds the slots of one inherited wakeup to those that the child `birth` opens at `position`.
    async fn project_inherited_slots(
        &self, child: RowDeadlineRoots, wakeup: &InheritedWakeup, (birth, position): ([u8; 32], Version),
        slots: &mut BTreeMap<RowAddress, Slots>,
    ) -> Result<()> {
        let InheritedWakeup { enrollment, slots: inherited, places } = wakeup;
        let started: BTreeSet<_> = places.iter().map(|(place, _)| place).collect();
        for (row, archived) in inherited {
            let lane = enrollment.layout().and_then(|layout| WakeupLaneAddress::waiting_lane(row, layout));
            if wakeup_cuts_w35_step::lacks_progress(lane.map(|(place, _)| started.contains(&place)), archived.get(WAKEUP_PURPOSE).is_some()) {
                return Err(invalid("An inherited keyed wake has no place progress"));
            }
            // The lane keeps its wake under the layout that the birth opens. One of an older layout is converted there.
            let row = &WakeupLaneAddress::reopened_lane(row, enrollment.layout(), position).unwrap_or_else(|| row.clone());
            let forked = archived.fork_wakeup(birth);
            if forked.arming_events().count() != usize::from(forked.get(WAKEUP_PURPOSE).is_some()) {
                return Err(invalid("The fork wakeup projection contains another deadline purpose"));
            }
            if !self.slots(child, row).await?.is_empty() || slots.insert(row.clone(), forked).is_some() {
                return Err(invalid("The fork wakeup address is already present in the child"));
            }
        }
        Ok(())
    }

    /// True if the selected restore has durable wakeup history and its marker has yet to reclaim it.
    pub async fn owes_wakeup_rewind(&self, roots: RowDeadlineRoots, marker: Version) -> Result<bool> {
        let latest = self.wakeup_cut(roots, Version(u64::MAX)).await?.map(|(at, _)| at.0);
        Ok(wakeup_cuts_step::rewind_due(latest, marker.0))
    }

    pub(super) async fn wakeup_rewind(
        &self, roots: RowDeadlineRoots, at: Version, cap: Timestamp, marker: Version,
    ) -> Result<Option<WakeupRewind>> {
        if !self.owes_wakeup_rewind(roots, marker).await? { return Ok(None); }
        let historical = self.wakeup_cut(roots, at).await?.map(|(_, roots)| roots).unwrap_or_default();
        let mut changes = BTreeMap::<RowAddress, Slots>::new();
        for entry in self.wakeup_enrollments(roots).await? {
            changes.extend(self.wakeup_slots(roots, &entry).await?.into_keys().map(|row| (row, Slots::default())));
        }
        for entry in self.wakeup_enrollments(historical).await? {
            changes.extend(self.rewound_slots((roots, historical), entry, (at, cap, marker)).await?);
        }
        Ok(Some(WakeupRewind { historical, rows: changes }))
    }

    /// The slots of `entry` at the `historical` checkpoint as the rewind `marker` leaves them, each at its reopened address.
    async fn rewound_slots(
        &self, (roots, historical): (RowDeadlineRoots, RowDeadlineRoots), entry: WakeupEnrollment,
        (at, cap, marker): (Version, Timestamp, Version),
    ) -> Result<BTreeMap<RowAddress, Slots>> {
        let mut changes = BTreeMap::new();
        for (row, archived) in self.wakeup_slots(historical, &entry).await? {
            let current = self.slots(roots, &row).await?;
            let state = archived.rewind_wakeup(Some(&current), cap, marker.0, at.0);
            let reopened = WakeupLaneAddress::reopened_lane(&row, entry.layout(), marker).unwrap_or_else(|| row.clone());
            changes.insert(reopened, state);
        }
        Ok(changes)
    }

    pub(super) async fn edit_wakeup_rewind(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, marker: Version, edits: &mut TreeEdits,
    ) -> Result<()> {
        self.edit_wakeup_registry(roots, historical, edits).await?;
        self.edit_member_progress_rewind(roots, historical, edits).await?;
        self.edit_wakeup_lanes(roots, historical, marker, edits).await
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
    let mut key = KeyNamespace::WakeupCut.key();
    key.extend_from_slice(&wakeup_cuts_step::directory_word(at.0).to_be_bytes());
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
    if !wakeup_cuts_step::inline_present(root.summary.len()) { return Ok(None); }
    let bytes = wakeup_cuts_step::version_bytes(root.summary.as_slice()).ok_or_else(|| invalid("Invalid inline wakeup checkpoint version"))?;
    Ok(Some(Version(u64::from_be_bytes(bytes))))
}

fn cut_version(key: &[u8]) -> Result<Version> {
    if !wakeup_cuts_step::cut_namespace(key.first().copied(), KeyNamespace::WakeupCut.byte()) {
        return Err(invalid("Invalid wakeup checkpoint key"));
    }
    let bytes = key.get(1..).and_then(wakeup_cuts_step::version_bytes)
        .ok_or_else(|| invalid("Invalid wakeup checkpoint version"))?;
    Ok(Version(wakeup_cuts_step::directory_version(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RestoredDeadlines;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::{Slot, restored_deadline_event_id};
    use crate::DeadlineStore;
    use rtdb_store::register::Db;
    use rtdb_typed::{model::TableName, submit::wakeup_lane::WakeupInterest};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_rewind_edits_only_the_keys_changed_since_its_checkpoint() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let key = |i: u32| [KeyNamespace::WakeupMemberProgress.key(), i.to_be_bytes().to_vec()].concat();
        let range = KeyNamespace::WakeupMemberProgress.key()..KeyNamespace::WakeupMemberProgress.end();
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
            roots = index.record_wakeup_cut(roots, Version(at)).await.unwrap();
        }
        let floor = Version(299);
        let anchor = index.wakeup_cut(roots, floor).await.unwrap();
        let last = index.wakeup_cut(roots, Version(300)).await.unwrap();
        let trimmed = index.trim_wakeup_cuts_below(roots, floor).await.unwrap();
        assert_eq!(index.wakeup_cut_roots(trimmed).await.unwrap().len(), 2);
        assert!(index.wakeup_cut(trimmed, Version(298)).await.unwrap().is_none());
        assert_eq!(index.wakeup_cut(trimmed, floor).await.unwrap(), anchor);
        assert_eq!(index.wakeup_cut(trimmed, Version(300)).await.unwrap(), last);
    }

    #[tokio::test]
    async fn trimming_can_keep_a_rewind_checkpoint_of_empty_wakeup_state() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let legacy = index.record_wakeup_cut(RowDeadlineRoots::default(), Version(2)).await.unwrap();
        let marker = Version(3);
        let (rewound, _) = index.stage_rewind(legacy, RestoredDeadlines::wakeups(Version(1), Timestamp(10), marker)).await.unwrap();
        let trimmed = index.trim_wakeup_cuts_below(rewound, marker).await.unwrap();
        assert_eq!(index.wakeup_cut_roots(trimmed).await.unwrap(), BTreeSet::from([trimmed.slots.unwrap()]));
        assert_eq!(index.wakeup_cut(trimmed, marker).await.unwrap(), Some((marker, trimmed)));
        assert!(index.wakeup_enrollments(trimmed).await.unwrap().is_empty());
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
        let interest = WakeupInterest::new(id, table, None, None).unwrap();
        let initial = source.stage_wakeup_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let mut roots = initial;
        let mut checkpoints = Vec::new();
        for at in [Version(2), Version(4), Version(6), Version(8)] {
            checkpoints.push(roots);
            roots = source.record_wakeup_cut(roots, at).await.unwrap();
        }

        assert_eq!(source.trim_wakeup_cuts_below(roots, Version(1)).await.unwrap(), roots);
        let trimmed = source.trim_wakeup_cuts_below(roots, Version(5)).await.unwrap();
        assert_eq!(source.trim_wakeup_cuts_below(trimmed, Version(5)).await.unwrap(), trimmed);
        assert!(source.wakeup_cut(trimmed, Version(3)).await.unwrap().is_none());
        assert_eq!(source.wakeup_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        assert_eq!(source.wakeup_cut(trimmed, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
        assert_eq!(source.wakeup_cut_roots(roots).await.unwrap().len(), 4);
        let retained = [1, 2, 3].map(|i| checkpoints[i].slots.unwrap());
        assert_eq!(source.wakeup_cut_roots(trimmed).await.unwrap(), BTreeSet::from(retained));

        // A sweep removes what only the trimmed checkpoint reached.
        let stored = source.list_unreached(trimmed, None, None).await.unwrap();
        source.delete_unreached(stored, trimmed, None).await.unwrap();
        assert!(source.pages.root(initial.slots).await.is_err());
        assert_eq!(source.wakeup_cut(trimmed, Version(5)).await.unwrap(), Some((Version(4), checkpoints[1])));
        let child = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(3)));
        let at_floor = child.stage_fork_wakeups(&source.inherited(trimmed, Version(5), Version(5)).await.unwrap(), [2; 32]).await.unwrap();
        assert!(child.wakeup_enrollment(at_floor, id).await.unwrap().is_some());
        assert_eq!(source.inherited(trimmed, Version(3), Version(5)).await.unwrap_err().code, crate::errors::CUT_RETIRED,
            "a trimmed checkpoint never reads as a database without wakeups");

        let latest = source.trim_wakeup_cuts_below(trimmed, Version(8)).await.unwrap();
        assert_eq!(source.wakeup_cut_roots(latest).await.unwrap(), BTreeSet::from([retained[2]]));
        assert_eq!(source.wakeup_cut(latest, Version(8)).await.unwrap(), Some((Version(8), checkpoints[3])));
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
        let interest = WakeupInterest::new(id, table.clone(), None, None).unwrap();
        let roots = parent.stage_wakeup_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let row = |place| WakeupLaneAddress::new(table.table_ref(), place, id).unwrap().row().clone();
        let selected = row(b"a");
        let mut slots = Slots::default();
        slots.observe_wakeup(3, || event).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), slots)])).await.unwrap();
        let roots = parent.record_wakeup_cut(roots, Version(3)).await.unwrap();
        let (roots, _) = parent.stage_fire(roots, selected.clone(), WAKEUP_PURPOSE, event, 20).await.unwrap().unwrap();
        let roots = parent.record_wakeup_cut(roots, Version(4)).await.unwrap();
        let capped_slot = parent.slots(roots, &selected).await.unwrap();
        let mut later = capped_slot.clone();
        later.observe_wakeup(5, || unreachable!()).unwrap();
        let roots = parent.stage_rows(roots, BTreeMap::from([(selected.clone(), later)])).await.unwrap();
        let roots = parent.record_wakeup_cut(roots, Version(5)).await.unwrap();
        let birth = [2; 32];
        let inherited = child.stage_fork_wakeups(&parent.inherited(roots, Version(4), Version(0)).await.unwrap(), birth).await.unwrap();
        assert_eq!(child.stage_fork_wakeups(&parent.inherited(roots, Version(2), Version(0)).await.unwrap(), birth).await.unwrap(),
            RowDeadlineRoots::default());

        let expected = capped_slot.fork_wakeup(birth);
        assert_eq!(expected.arming_events().count(), 1);
        let (version, checkpoint) = child.wakeup_cut(inherited, Version(u64::MAX)).await.unwrap().unwrap();
        assert_eq!(version, Version(4));
        assert_eq!(child.wakeup_cut_roots(inherited).await.unwrap(), BTreeSet::from([checkpoint.slots.unwrap()]));
        assert_eq!(child.slots(checkpoint, &selected).await.unwrap(), expected);
        assert!(child.wakeup_cut(inherited, Version(3)).await.unwrap().is_none());
        let child_slots = child.all_slots(inherited).await.unwrap();
        assert_eq!(child_slots, BTreeMap::from([(selected.clone(), expected)]));
        let Some(Slot::Armed(armed)) = child_slots[&selected].get(WAKEUP_PURPOSE) else { panic!("expected an inherited wake"); };
        assert_ne!(armed.event_id, event);
        assert!(inherited.fired.is_none());
        assert_eq!(child.wakeup_enrollment(inherited, id).await.unwrap().unwrap().principal, [1; 32]);
    }

    #[tokio::test]
    async fn a_moved_wakeup_index_rewinds_enrollment_and_slot_to_the_exact_version() {
        use rtdb_typed::submit::wakeup_lane::{WakeupDebt, WakeupDebtSelection};

        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let target = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = WakeupInterest::new(id, table.clone(), None, None).unwrap();
        let place = WakeupDebtSelection::new(table.table_ref(), b"place", id).unwrap();
        let row = WakeupLaneAddress::new(table.table_ref(), b"place", id).unwrap().row().clone();
        let roots = source.stage_wakeup_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let roots = source.record_wakeup_cut(roots, Version(2)).await.unwrap();
        let mut slots = Slots::default();
        slots.observe_wakeup(3, || event).unwrap();
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let roots = source.record_wakeup_cut(roots, Version(3)).await.unwrap();
        let (roots, _) = source.stage_fire(roots, row.clone(), WAKEUP_PURPOSE, event, 20).await.unwrap().unwrap();
        let mut slots = source.slots(roots, &row).await.unwrap();
        slots.observe_wakeup(4, || unreachable!()).unwrap();
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let roots = source.record_wakeup_cut(roots, Version(4)).await.unwrap();
        let (roots, withdrawn) = source.stage_wakeup_withdraw(roots, [1; 32], id).await.unwrap();
        assert!(withdrawn.is_some());
        let roots = source.stage_rows(roots, BTreeMap::from([(row.clone(), Slots::default())])).await.unwrap();
        let roots = source.record_wakeup_cut(roots, Version(5)).await.unwrap();

        assert_eq!(target.wakeup_debt(roots, &place).await.unwrap(), WakeupDebt::default());
        let (roots, _) = target.stage_rewind(roots, RestoredDeadlines::wakeups(Version(3), Timestamp(10), Version(6))).await.unwrap();
        assert_eq!(target.wakeup_enrollment(roots, id).await.unwrap().unwrap().enrolled_at, Version(2));
        let actual = target.slots(roots, &row).await.unwrap().get(WAKEUP_PURPOSE).unwrap();
        let Slot::Armed(armed) = actual else { panic!("expected a rearmed wakeup"); };
        let rekey = restored_deadline_event_id(event, 6, 3);
        assert_eq!(armed.event_id, rekey);
        let debt = target.wakeup_debt(roots, &place).await.unwrap();
        assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (1, 0, Some(0)));
        let (fired, _) = target.stage_fire(roots, row.clone(), WAKEUP_PURPOSE, rekey, 30).await.unwrap().unwrap();
        let debt = target.wakeup_debt(fired, &place).await.unwrap();
        assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (0, 1, None));
        let mut slots = target.slots(fired, &row).await.unwrap();
        assert!(slots.consume_wakeup(rekey, 3, || unreachable!()).unwrap().is_none());
        assert_eq!(target.stage_rewind(fired, RestoredDeadlines::wakeups(Version(3), Timestamp(10), Version(6))).await.unwrap().0, fired);
    }

    #[tokio::test]
    async fn a_pool_move_preserves_the_pending_wakeup_and_unconsumed_position() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let db = Db(Uuid::from_u128(1));
        let source = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let target = RowDeadlineIndex::new(&objects, &memory, "cell", db);
        let row = WakeupLaneAddress::new(TableName::new("app", "jobs").unwrap().table_ref(), b"place", Uuid::from_u128(2))
            .unwrap().row().clone();
        let first = Uuid::from_u128(3);
        let successor = Uuid::from_u128(4);
        let mut slots = Slots::default();
        slots.observe_wakeup(10, || first).unwrap();
        let roots = source.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (roots, firing) = source.stage_fire(roots, row.clone(), WAKEUP_PURPOSE, first, 20).await.unwrap().unwrap();
        let mut slots = source.slots(roots, &row).await.unwrap();
        slots.observe_wakeup(15, || unreachable!()).unwrap();
        let updated = source.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        assert_eq!(updated.fired, roots.fired);

        assert_eq!(target.slots(updated, &row).await.unwrap().get(WAKEUP_PURPOSE), Some(Slot::FiredPending(firing.slot)));
        let range = rtdb_history::row_deadline::RowRange { table: None, start: b"", end: None };
        let mut pending = Vec::new();
        target.visit_fired(updated.fired, range, None, |fired| { pending.push(fired); Ok(true) }).await.unwrap();
        assert_eq!(pending, [firing]);
        let mut slots = target.slots(updated, &row).await.unwrap();
        assert_eq!(slots.consume_wakeup(first, 10, || successor).unwrap().unwrap().event_id, successor);
    }
}
