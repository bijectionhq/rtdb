//! The firing gate's read-only structural view of a gated reaction edit, and a non-keyed reaction's member progress.

use std::collections::BTreeMap;

use rtdb_history::row_deadline::{KeyNamespace, REACTION_PURPOSE};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_typed::{
    changes::{KeySelector, LostHistory, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneProgress, LanePublication, MemberProgress}},
    submit::reaction::{AdmittedInterest, EnrollmentFiring, ReactionAddress},
};
use rtdb_value::{coord::Version, error::{Anomaly, ConflictKind, Kind, Result}, hash::Digest, id::Iid};
use uuid::Uuid;

use super::{RowDeadlineIndex, TreeEdits, invalid, strictly_after};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_step;

use member_step::GatedStart;

const MEMBER_FORMAT: u32 = 1;

/// A gated keyed edit's guarded, pending lane at the ordered predecessor.
pub struct GatedLane {
    pub address: ReactionAddress,
    pub key: KeySelector,
    pub lane: Lane<WriterChangeCursor>,
}

impl RowDeadlineIndex<'_> {
    /// The structural lane check of a gated keyed edit, read-only against the ordered predecessor `at` (G1 step 3): the
    /// enrollment and its enroller, the layout generation, the lane guard, the exact pending firing, and a cursor that
    /// consumes new history committed at or before `at`. It is the check the staging of the same edit asserts again.
    pub async fn gated_reaction_lane(
        &self, roots: RowDeadlineRoots, reaction: Uuid, place: &[u8], principal: Digest, at: Version,
        commit: LaneCommit<WriterChangeCursor>,
    ) -> Result<GatedLane> {
        let entry = self.reaction_enrollment(roots, reaction).await?.ok_or_else(|| invalid("The reaction is not enrolled"))?;
        let address = ReactionAddress::new(entry.interest.table.table_ref(), place, reaction)
            .ok_or_else(|| invalid("The lane edit names an invalid custody address"))?;
        let (entry, key, layout) = self.keyed_at(roots, &address, Some(principal), at).await?;
        let (guard, firing) = commit.firing();
        if !member_step::guards_layout(guard.layout_generation.0, layout.generation.0) { return Err(rtdb_typed::changes::lanes::stale_layout()); }
        let slot = self.slots(roots, address.lane(layout.generation, guard.start).row()).await?.get(REACTION_PURPOSE);
        let stored = self.stored_reaction_progress(roots, &address, at).await?;
        let prior = match member_step::gated_start(stored, slot.is_some()) {
            GatedStart::Stored(progress) => progress,
            GatedStart::Enrollment => self.initial_progress(roots, &entry).await?,
            GatedStart::Lost => return Err(invalid("A keyed reaction wake has no place progress")),
        };
        let lane = LanePublication::pending_lane(layout, &prior, guard, firing, slot)?;
        LaneProgress::require_unconsumed(&lane, commit.through(), at)?;
        Ok(GatedLane { address, key, lane })
    }

    /// The structural check of a gated non-keyed consume, read-only against the predecessor: its enrollment and enroller,
    /// its member place, its exact pending event, and its member progress (the conservative default before any).
    pub async fn gated_member(
        &self, roots: RowDeadlineRoots, interest: Uuid, place: &[u8], principal: Digest, event: Uuid,
    ) -> Result<(ReactionAddress, AdmittedInterest, MemberProgress)> {
        let entry = self.reaction_enrollment(roots, interest).await?.ok_or_else(|| stale("The reaction enrollment is absent"))?;
        entry.require_principal(principal)?;
        let admitted = entry.interest.members.as_ref().map(|members| members.admits(place));
        if !member_step::takes_member(entry.interest.keyed().is_some(), admitted) {
            return Err(invalid("The cursor is outside its reaction enrollment"));
        }
        let address = ReactionAddress::new(entry.interest.table.table_ref(), place, interest)
            .ok_or_else(|| invalid("The cursor names an invalid custody address"))?;
        let slot = self.slots(roots, address.row()).await?.get(REACTION_PURPOSE);
        if !member_step::wakes(slot.map(|slot| slot.is_pending_event(event))) {
            return Err(stale("The pending reaction wake could not be consumed: StaleEvent"));
        }
        let progress = self.member_progress(roots, &address).await?
            .unwrap_or_else(|| MemberProgress::existing(entry.enrolled_at, Version(0)));
        Ok((address, entry, progress))
    }

    /// The same authenticated loss read used by the embedded engine. A lookup
    /// includes the table, whereas an ordered edit names its enrollment by id.
    pub async fn enrollment_loss(&self, roots: RowDeadlineRoots, firing: &EnrollmentFiring, principal: Digest) -> Result<LostHistory> {
        let entry = self.reaction_enrollment(roots, firing.interest()).await?;
        firing.admit(entry.as_ref(), principal)?;
        let slots = self.slots(roots, firing.address().row()).await?;
        firing.pending_loss(Some(&slots))
    }

    /// The loss that the pending `event` of a whole enrollment tells its host, for its enroller, keyed or not.
    pub async fn gated_loss(&self, roots: RowDeadlineRoots, interest: Uuid, principal: Digest, event: Uuid) -> Result<LostHistory> {
        let entry = self.reaction_enrollment(roots, interest).await?.ok_or_else(|| stale("The reaction enrollment is absent"))?;
        entry.require_principal(principal)?;
        let firing = EnrollmentFiring::new(entry.interest.table.table_ref(), interest, event)
            .ok_or_else(|| invalid("The cursor names an invalid custody address"))?;
        let slots = self.slots(roots, firing.address().row()).await?;
        firing.pending_loss(Some(&slots)).map_err(|_| stale("The pending reaction wake could not be consumed: StaleEvent"))
    }

    /// The stored member progress of a non-keyed reaction place, absent before its first consume or fresh slot.
    pub async fn member_progress(&self, roots: RowDeadlineRoots, address: &ReactionAddress) -> Result<Option<MemberProgress>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let key = member_key(self.progress_place(address)?);
        let rows = rtdb_cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        rows.first().map(|row| decode_value(MEMBER_FORMAT, &row.value)).transpose()
    }

    /// Records a non-keyed reaction's member progress in the reaction-cut state of the same reservation.
    pub async fn write_member_progress(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, progress: MemberProgress,
    ) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply_slots(roots.slots, root.as_ref(), BTreeMap::from([
            (member_key(self.progress_place(address)?), Some(encode_value(MEMBER_FORMAT, &progress)?)),
        ]), None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn withdraw_member_progress(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<RowDeadlineRoots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots); };
        let mut edits = TreeEdits::new();
        rtdb_cow_tree::visit_prefix(&self.pages, &root, member_prefix(id), self.memory, |row| {
            edits.insert(row.key, None);
            Ok(true)
        }).await?;
        let slots = self.apply_slots(roots.slots, Some(&root), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// A restore takes every member progress from the selected reaction cut, never above its cap: the current rows go and
    /// the checkpointed rows return.
    pub(super) async fn edit_member_progress_rewind(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, edits: &mut TreeEdits,
    ) -> Result<()> {
        let range = KeyNamespace::ReactionMemberProgress.key()..KeyNamespace::ReactionMemberProgress.end();
        self.rewind_range(roots, historical, range, edits, |value| {
            let _: MemberProgress = decode_value(MEMBER_FORMAT, value)?;
            Ok(())
        }).await
    }
}

fn member_prefix(id: Uuid) -> Vec<u8> {
    let mut key = KeyNamespace::ReactionMemberProgress.key();
    member_step::append_part(&mut key, id.as_bytes());
    key
}

fn member_key((id, place): (Uuid, Iid)) -> Vec<u8> {
    let mut key = member_prefix(id);
    member_step::append_part(&mut key, &place.0);
    key
}

fn stale(message: &str) -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use crate::DeadlineStore;
    use rtdb_store::register::Db;
    use rtdb_typed::{model::TableName, submit::reaction::ReactionInterest};

    #[tokio::test]
    async fn member_progress_is_reaction_cut_state_rewound_at_restore_and_removed_on_withdraw() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let id = Uuid::from_u128(2);
        let table = TableName::new("app", "jobs").unwrap();
        let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), [3; 32], interest, Version(1)).await.unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        assert_eq!(index.member_progress(roots, &address).await.unwrap(), None);
        let consumed = index.write_member_progress(roots, &address, MemberProgress::fresh(Version(5)).consume(Version(6))).await.unwrap();
        let checkpoint = index.record_reaction_cut(consumed, Version(6)).await.unwrap();
        let later = index.write_member_progress(checkpoint, &address, MemberProgress::fresh(Version(5)).consume(Version(9))).await.unwrap();
        assert_eq!(index.member_progress(later, &address).await.unwrap().map(MemberProgress::after), Some(Version(9)));
        let (_, historical) = index.reaction_cut(later, Version(6)).await.unwrap().expect("the consume recorded its cut");
        let mut edits = TreeEdits::new();
        index.edit_member_progress_rewind(later, historical, &mut edits).await.unwrap();
        let root = index.pages.root(later.slots).await.unwrap();
        let rewound = RowDeadlineRoots { slots: index.apply_slots(later.slots, root.as_ref(), edits, None).await.unwrap(), ..later };
        assert_eq!(index.member_progress(rewound, &address).await.unwrap().map(MemberProgress::after), Some(Version(6)),
            "a restore takes the progress of the selected cut, never above it");
        let withdrawn = index.withdraw_member_progress(rewound, id).await.unwrap();
        assert_eq!(index.member_progress(withdrawn, &address).await.unwrap(), None);
    }

    /// An id that ends in 0xff bytes selects its own progress, and none of the next id.
    #[tokio::test]
    async fn a_withdrawal_removes_the_progress_of_its_own_reaction_for_every_id() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let table = TableName::new("app", "jobs").unwrap();
        for (db, id) in [0xff, 0xffff, u128::MAX].into_iter().enumerate() {
            let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(db as u128 + 1)))
                .with_lineage(&rtdb_keys::memory::lineage_keys());
            let progress = MemberProgress::fresh(Version(5));
            let mut roots = RowDeadlineRoots::default();
            let [own, below, above] = [id, id - 1, id.checked_add(1).unwrap_or(1)].map(Uuid::from_u128);
            let address = |id| ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
            for id in [own, below, above] {
                let interest = ReactionInterest::new(id, table.clone(), None, None).unwrap();
                roots = index.stage_reaction_enroll(roots, [3; 32], interest, Version(1)).await.unwrap();
                roots = index.write_member_progress(roots, &address(id), progress).await.unwrap();
            }
            let (roots, withdrawn) = index.stage_reaction_withdraw(roots, [3; 32], own).await.unwrap();
            assert_eq!(withdrawn.unwrap().interest.id, own);
            assert_eq!(index.member_progress(roots, &address(own)).await.unwrap(), None);
            for other in [below, above] { assert_eq!(index.member_progress(roots, &address(other)).await.unwrap(), Some(progress)); }
        }
    }

    /// Progress stays after the last row of its place is erased, so its key holds a digest and no byte of the place.
    #[tokio::test]
    async fn progress_names_its_place_by_a_keyed_digest_only() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let plain = || RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let index = plain().with_lineage(&rtdb_keys::memory::lineage_keys());
        let id = Uuid::from_u128(2);
        let table = TableName::new("app", "jobs").unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"person@example.org", id).unwrap();
        let roots = index.write_member_progress(RowDeadlineRoots::default(), &address, MemberProgress::through(Version(5))).await.unwrap();
        for name in objects.objects().list_all("rtdb/").await.unwrap() {
            let (bytes, _) = objects.objects().get_tagged(&name).await.unwrap().unwrap();
            assert!(!bytes.windows(18).any(|part| part == b"person@example.org"), "{name} holds the place");
        }
        assert_eq!(index.member_progress(roots, &address).await.unwrap().map(MemberProgress::after), Some(Version(5)));
        assert!(plain().member_progress(roots, &address).await.is_err(), "an index without the lineage keys reads no progress");
    }
}
