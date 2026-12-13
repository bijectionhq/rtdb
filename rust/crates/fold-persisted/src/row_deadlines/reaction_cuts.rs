use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::{fork_filter::ForkFilter, row_deadline::{RowAddress, Slots}};
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{RowDeadlineIndex, invalid, prefix_keys};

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
        rtdb_cow_tree::visit(&self.pages, &root, cut_key(at)..vec![REACTION_CUT + 1], &|_| true, self.memory, |row| {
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
            rtdb_cow_tree::visit(&self.pages, &root, prefix_keys(vec![REACTION_CUT]), &|_| true, self.memory, |row| {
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
    /// A birth from one root: [`Self::stage_fork_reactions_into`] over an empty child root taking every row, then the one
    /// reaction cut ([`Self::finish_fork_reactions`]).
    pub async fn stage_fork_reactions(
        &self, parent: &Self, roots: RowDeadlineRoots, position: Version, birth: [u8; 32], filter: Option<&ForkFilter>,
    ) -> Result<RowDeadlineRoots> {
        let child = self.stage_fork_reactions_into(
            RowDeadlineRoots::default(), parent, roots, position, birth, filter, &super::RowSelector::All,
        ).await?;
        self.finish_fork_reactions(child, position).await
    }

    /// Folds one listing's reaction state at `position` into `acc`, the child's root a birth accumulates (SHARD-v2 R60 P1 §4,
    /// seam D), recording no reaction cut: [`Self::finish_fork_reactions`] records the one cut once every listing is folded.
    /// The listing's state is its newest reaction checkpoint at or below `position`, so each listing is rewound to exactly the
    /// cut. Enrollments are joined by id (an identical enrollment a former listing joined is kept as it stands). A custody slot
    /// is taken where `filter` and `selector` select it: `selector` names the rows this listing holds at the birth's `u`, each
    /// holder of a member place ([`super::RowSelector::Rows`] over `reaction_holders_in_at`). A slot another listing already
    /// gave the child, a place several custodians held at `u`, is joined with this one by the rule a handoff joins them
    /// ([`Slots::reconcile_reaction`]: a pending firing where one side has one, else the slot folded later, and the maximum
    /// observed position). Every inherited generation is the child's own ([`Slots::fork_reaction`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_fork_reactions_into(
        &self, acc: RowDeadlineRoots, parent: &Self, roots: RowDeadlineRoots, position: Version, birth: [u8; 32],
        filter: Option<&ForkFilter>, selector: &super::RowSelector<'_>,
    ) -> Result<RowDeadlineRoots> {
        let Some((_, source)) = parent.reaction_cut(roots, position).await? else { return Ok(acc); };
        let mut child = acc;
        let mut slots = BTreeMap::new();
        for mut entry in parent.reaction_enrollments(source).await? {
            let table = entry.interest.table.table_ref();
            let intersects = filter.is_none_or(|filter| entry.interest.intersects(filter));
            if !intersects { continue; }
            let keyed = entry.layout().is_some();
            entry.reopen(position);
            child = self.stage_admitted_reaction(child, entry.clone()).await?;
            // No parent receipt can be delivered on the child's keyed receipt line.
            if keyed { continue; }
            for (row, archived) in parent.reaction_slots(source, &entry).await? {
                let (place, _) = ReactionAddress::parts(&row.row_key).ok_or_else(|| invalid("Invalid fork reaction address"))?;
                if filter.is_none_or(|filter| ReactionAddress::place_selected(filter, &table, place)) && selector.selects(&row) {
                    let forked = archived.fork_reaction(birth);
                    let joined = match child.slots {
                        Some(_) => forked.reconcile_reaction(&self.slots(child, &row).await?).0,
                        None => forked,
                    };
                    slots.insert(row, joined);
                }
            }
        }
        if child.slots.is_none() { return Ok(child); }
        self.stage_rows(child, slots).await
    }

    /// The one reaction cut of a child every listing of a birth folded into (SHARD-v2 R60 P1 §4), at the birth's `position`: the
    /// checkpoint a later exact restore of the child selects. Nothing where no listing gave the child any reaction state.
    pub async fn finish_fork_reactions(&self, child: RowDeadlineRoots, position: Version) -> Result<RowDeadlineRoots> {
        if child.slots.is_none() { return Ok(child); }
        let child = self.fork_reaction_origin(child, position).await?;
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

    /// One owner's custody root holding `interest` enrolled at 2 and a slot of `row` that observed a change at `observed`,
    /// checkpointed at 4.
    async fn custody_root(
        index: &RowDeadlineIndex<'_>, interest: ReactionInterest, row: RowAddress, observed: u64, event: u128,
    ) -> (RowDeadlineRoots, Slots) {
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let mut slots = Slots::default();
        slots.observe_reaction(observed, || Uuid::from_u128(event)).unwrap();
        let roots = index.stage_rows(roots, BTreeMap::from([(row, slots.clone())])).await.unwrap();
        (index.record_reaction_cut(roots, Version(4)).await.unwrap(), slots)
    }

    /// SHARD-v2 R60 P1 §4, seam D: a birth folds every listing's reaction state into one child root and records one reaction cut
    /// at the end. A member place several custodians held at `u` gives the child one slot of the cursor, joined by the handoff's
    /// rule; enrollments join by id; a listing's slot its selector does not name is not taken. GUESSED fixture: two custody
    /// roots of one database pool stand in for two owners' databases.
    #[tokio::test]
    async fn a_birth_joins_the_custody_slots_of_every_holder_into_one_root_with_one_cut() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let home = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
        let shard = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(2)));
        let child = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(3)));
        let id = Uuid::from_u128(73);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let row = ReactionAddress::new(table.table_ref(), b"split", id).unwrap().row().clone();
        let (home_roots, home_slot) = custody_root(&home, interest.clone(), row.clone(), 3, 10).await;
        let (shard_roots, shard_slot) = custody_root(&shard, interest, row.clone(), 6, 11).await;
        let birth = [9; 32];
        let all = |_: &RowAddress| true;
        let acc = child.stage_fork_reactions_into(
            RowDeadlineRoots::default(), &home, home_roots, Version(4), birth, None, &crate::row_deadlines::RowSelector::Rows(&all),
        ).await.unwrap();
        assert!(child.reaction_cut(acc, Version(u64::MAX)).await.unwrap().is_none(), "no cut until every listing is folded");
        let acc = child.stage_fork_reactions_into(
            acc, &shard, shard_roots, Version(4), birth, None, &crate::row_deadlines::RowSelector::Rows(&all),
        ).await.unwrap();
        let born = child.finish_fork_reactions(acc, Version(4)).await.unwrap();
        let joined = shard_slot.fork_reaction(birth).reconcile_reaction(&home_slot.fork_reaction(birth)).0;
        assert_eq!(child.slots(born, &row).await.unwrap(), joined, "the custodians' slots are joined by the handoff's rule");
        assert_ne!(joined, home_slot.fork_reaction(birth), "the later custodian's observed position is kept");
        assert_eq!(child.reaction_enrollments(born).await.unwrap().len(), 1, "an enrollment every listing holds is joined by id");
        assert_eq!(child.reaction_cut(born, Version(u64::MAX)).await.unwrap().map(|(at, _)| at), Some(Version(4)), "one cut, at the birth");

        let none = |_: &RowAddress| false;
        let acc = child.stage_fork_reactions_into(
            RowDeadlineRoots::default(), &home, home_roots, Version(4), birth, None, &crate::row_deadlines::RowSelector::Rows(&all),
        ).await.unwrap();
        let acc = child.stage_fork_reactions_into(
            acc, &shard, shard_roots, Version(4), birth, None, &crate::row_deadlines::RowSelector::Rows(&none),
        ).await.unwrap();
        let born = child.finish_fork_reactions(acc, Version(4)).await.unwrap();
        assert_eq!(child.slots(born, &row).await.unwrap(), home_slot.fork_reaction(birth), "a listing that held no cell of the place gives nothing");
    }
}
