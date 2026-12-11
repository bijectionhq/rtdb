use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::{fork_filter::ForkFilter, row_deadline::{RowAddress, Slots}};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{RowDeadlineIndex, cow_tree, invalid, prefix_keys};

const REACTION_CUT: u8 = 9;
const FORMAT: u32 = 8;

/// What one custody root's reaction history says of an exact restore to a cut (SHARD-v2 R73 at N > 1, R60 §4): the version of
/// the checkpoint at or below the cut the restore adopts, `None` where the root's first reaction decision lies above it (it held
/// nothing then), and whether the root holds an enrollment applied at or below the cut that the selected checkpoint does not
/// record, which a custody handoff joined without a checkpoint of its own: the cut's custody is then not exactly known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReactionBasis {
    pub checkpoint: Option<Version>,
    pub unrecorded: bool,
}

impl ReactionBasis {
    /// The basis of a custody root whose state at `cut` records the enrollment ids `held`, selected at `checkpoint`, where
    /// `later` is every enrollment the root held after the cut, current and checkpointed.
    pub fn judge<'a>(
        checkpoint: Option<Version>, held: &BTreeSet<uuid::Uuid>,
        later: impl IntoIterator<Item = &'a super::enrollments::ReactionEnrollment>, cut: Version,
    ) -> Self {
        let unrecorded = later.into_iter().any(|entry| entry.enrolled_at <= cut && !held.contains(&entry.interest.id));
        Self { checkpoint, unrecorded }
    }
}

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

    /// Projects the active reaction state through a parent's exact cap into the child's slot index.
    /// A filtered fork inherits an owed wake only for a place admitted by its materialization.
    pub async fn stage_fork_reactions(
        &self, parent: &Self, roots: RowDeadlineRoots, position: Version, birth: [u8; 32], filter: Option<&ForkFilter>,
    ) -> Result<RowDeadlineRoots> {
        let Some((_, source)) = parent.reaction_cut(roots, position).await? else { return Ok(RowDeadlineRoots::default()); };
        let mut child = RowDeadlineRoots::default();
        let mut slots = BTreeMap::new();
        for entry in parent.reaction_enrollments(source).await? {
            let table = entry.interest.table.table_ref();
            let intersects = filter.is_none_or(|filter| entry.interest.intersects(filter));
            if !intersects { continue; }
            for (row, archived) in parent.reaction_slots(source, &entry).await? {
                let (place, _) = ReactionAddress::parts(&row.row_key).ok_or_else(|| invalid("Invalid fork reaction address"))?;
                if filter.is_none_or(|filter| ReactionAddress::place_selected(filter, &table, place)) {
                    slots.insert(row, archived.fork_reaction(birth));
                }
            }
            child = self.stage_reaction_enroll(child, entry.principal, entry.interest, entry.enrolled_at).await?;
        }
        if child.slots.is_none() { return Ok(child); }
        let child = self.stage_rows(child, slots).await?;
        self.record_reaction_cut(child, position).await
    }

    /// What an exact restore of this custody root to `cut` adopts ([`ReactionBasis`]): `None` where the root holds no reaction
    /// custody at all, no enrollment and no checkpoint, so a restore has nothing of it to rewind.
    pub async fn reaction_restore_basis(&self, roots: RowDeadlineRoots, cut: Version) -> Result<Option<ReactionBasis>> {
        let mut later = self.reaction_enrollments(roots).await?;
        let latest = self.reaction_cut(roots, Version(u64::MAX)).await?;
        if latest.is_none() && later.is_empty() { return Ok(None); }
        if let Some((_, newest)) = latest {
            later.extend(self.reaction_enrollments(newest).await?);
        }
        let selected = self.reaction_cut(roots, cut).await?;
        let held: BTreeSet<uuid::Uuid> = match selected {
            Some((_, at_cut)) => self.reaction_enrollments(at_cut).await?.into_iter().map(|entry| entry.interest.id).collect(),
            None => BTreeSet::new(),
        };
        Ok(Some(ReactionBasis::judge(selected.map(|(at, _)| at), &held, &later, cut)))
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
    use rtdb_typed::{model::TableName, submit::reaction::ReactionInterest};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_filtered_fork_inherits_only_its_selected_reaction_wakes() {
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
        let filter = ForkFilter::new(vec![ForkFilterEntry::new(table.table_ref(),
            Selector::Places([b"a".to_vec()].into()), None).unwrap()]).unwrap();
        let inherited = child.stage_fork_reactions(&parent, roots, Version(4), [2; 32], Some(&filter)).await.unwrap();
        let child_slots = child.all_slots(inherited).await.unwrap();
        assert_eq!(child_slots.len(), 1);
        let Some(Slot::Armed(armed)) = child_slots[&selected].get(REACTION_PURPOSE) else { panic!("expected an inherited wake"); };
        assert_ne!(armed.event_id, event);
        assert!(inherited.fired.is_none());
        assert_eq!(child.reaction_enrollment(inherited, id).await.unwrap().unwrap().principal, [1; 32]);
        assert_eq!(child.reaction_cut(inherited, Version(4)).await.unwrap().unwrap().0, Version(4));
    }

    /// SHARD-v2 R73 at N > 1, R60 §4: a custody root's basis for an exact restore names the checkpoint at or below the cut, holds
    /// nothing where the root never reacted, and marks an enrollment applied at or below the cut that no checkpoint there records
    /// (a handoff's adoption) as unrecorded.
    #[tokio::test]
    async fn a_custody_root_s_restore_basis_is_its_checkpoint_at_the_cut_and_flags_an_unrecorded_adoption() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let interest = |id| ReactionInterest::new(Uuid::from_u128(id), table.clone(), None, None).unwrap();
        assert_eq!(index.reaction_restore_basis(RowDeadlineRoots::default(), Version(9)).await.unwrap(), None);

        let decided = index.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest(73), Version(2)).await.unwrap();
        let decided = index.record_reaction_cut(decided, Version(2)).await.unwrap();
        assert_eq!(index.reaction_restore_basis(decided, Version(1)).await.unwrap(),
            Some(ReactionBasis { checkpoint: None, unrecorded: false }), "nothing was enrolled at the cut");
        assert_eq!(index.reaction_restore_basis(decided, Version(3)).await.unwrap(),
            Some(ReactionBasis { checkpoint: Some(Version(2)), unrecorded: false }));

        let adopted = index.stage_reaction_enroll(decided, [2; 32], interest(74), Version(1)).await.unwrap();
        assert_eq!(index.reaction_restore_basis(adopted, Version(3)).await.unwrap(),
            Some(ReactionBasis { checkpoint: Some(Version(2)), unrecorded: true }), "the adopted enrollment is in no checkpoint at the cut");
    }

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
