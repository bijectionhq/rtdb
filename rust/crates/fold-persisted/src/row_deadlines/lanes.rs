use std::collections::BTreeMap;

use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot, Slots};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, LaneOrigin, LanePartition, LanePublication}},
    submit::reaction::{ReactionAddress, ReactionFiring, ReactionLaneLookup},
};
use rtdb_value::{cell::KeyHashRange, coord::Version, error::{Anomaly, ConflictKind, Kind, Result}, hash::Digest};
use uuid::Uuid;

use super::{DueTarget, RowDeadlineIndex, RowDeadlineTimer, cow_tree, invalid, prefix_keys, strictly_after};

const REACTION_LANES: u8 = 11;
const REACTION_LANE_ORIGIN: u8 = 13;
const FORMAT: u32 = 1;

/// One settlement value for the append that publishes a guarded lane edit.
pub struct StagedReactionLanes {
    pub roots: RowDeadlineRoots,
    pub armed: Vec<RowDeadlineTimer>,
    pub ended: Vec<RowDeadlineTimer>,
}

/// The explicit partitions and shared lane origin a handoff carries to a new custodian.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HandedReactionLanes {
    origin: Option<LaneOrigin>,
    partitions: BTreeMap<ReactionAddress, LanePartition<WriterChangeCursor>>,
}

impl HandedReactionLanes {
    pub fn is_empty(&self) -> bool { self.origin.is_none() }
}

impl RowDeadlineIndex<'_> {
    async fn stored_reaction_lanes(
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

    /// Resolve the lane state from one authenticated enrollment and one captured deadline root.
    pub async fn reaction_lanes(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, at: Version,
    ) -> Result<(KeySelector, LanePartition<WriterChangeCursor>)> {
        let (place, id) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let enrollment = self.reaction_enrollment(roots, id).await?.ok_or_else(|| invalid("The reaction is not enrolled"))?;
        enrollment.require_principal(principal)?;
        if enrollment.interest.table.table_ref() != address.row().table
            || enrollment.interest.members.as_ref().is_some_and(|members| !members.admits(place))
            || enrollment.enrolled_at > at
        {
            return Err(invalid("The lane is outside its reaction enrollment"));
        }
        let keyed = enrollment.interest.keyed().ok_or_else(|| invalid("The reaction is not enrolled for keyed Changes"))?;
        let first = enrollment.enrolled_at.0.checked_sub(1).ok_or_else(|| invalid("Invalid reaction enrollment version"))?;
        let range = keyed.range();
        let partition = match self.stored_reaction_lanes(roots, address, range, at).await? {
            Some(partition) => partition,
            None => {
                let origin = self.lane_origin(roots).await?;
                LanePartition::new(range, WriterChangeCursor::commit(origin.initial_after(Version(first))),
                    origin.initial_revision(enrollment.enrolled_at))
            }
        };
        Ok((keyed.key().clone(), partition))
    }

    /// Open one current lane for its enroller, at the same deadline root as its durable cursor.
    pub async fn open_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, at: Version, guard: LaneGuard,
    ) -> Result<(KeySelector, Lane<WriterChangeCursor>)> {
        let (key, partition) = self.reaction_lanes(roots, address, principal, at).await?;
        let lane = partition.lane(guard.start).filter(|lane| lane.guard() == guard).ok_or_else(|| {
            Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The reaction lane guard is stale")
        })?;
        Ok((key, lane.clone()))
    }

    /// Resolve a firing and its enroller's current lane neighborhood at one committed deadline root.
    pub async fn reaction_lane_for_firing(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, principal: Digest, at: Version,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        firing.require_pending(self.reaction_firing_slot(roots, firing).await?)?;
        self.reaction_lane_neighborhood(roots, firing, principal, at).await
    }

    /// The addressed owner's slot, which may hold a distinct firing of the same lane.
    pub async fn reaction_firing_slot(&self, roots: RowDeadlineRoots, firing: &ReactionFiring) -> Result<Option<Slot>> {
        Ok(self.slots(roots, firing.lane_address().row()).await?.get(REACTION_PURPOSE))
    }

    /// Opens the authenticated logical lane and the adjacent slots on one custodian.
    pub async fn reaction_lane_neighborhood(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, principal: Digest, at: Version,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        let address = firing.address();
        let (key, partition) = self.reaction_lanes(roots, address, principal, at).await?;
        let neighborhood = firing.neighborhood(&partition)?;
        let mut slots = [None; 2];
        for (slot, start) in slots.iter_mut().zip(neighborhood.neighbor_starts()) {
            if let Some(start) = start {
                *slot = self.slots(roots, address.lane(start).row()).await?.get(REACTION_PURPOSE);
            }
        }
        Ok(neighborhood.with_slots(key, slots))
    }

    /// Stage the guarded cursor replacements and all successor wakes from the same deadline root.
    /// The caller reserves the returned root with its ordered append and reports timers under that reservation.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest,
        commit: LaneCommit<WriterChangeCursor>, at: Version, target: DueTarget,
        mut newest: impl FnMut(&KeySelector, &Lane<WriterChangeCursor>) -> Result<Option<(u32, WriterChangeCursor)>>,
    ) -> Result<StagedReactionLanes> {
        let predecessor = at.0.checked_sub(1).ok_or_else(|| invalid("Invalid reaction lane version"))?;
        let (key, prior) = self.reaction_lanes(roots, address, principal, Version(predecessor)).await?;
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
        let decision = LanePublication::stage(&prior, commit, at, |start| previous[&start], |lane| newest(&key, lane))?;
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

    /// A receiver of any cell of a member needs the complete logical partition, even if the giver keeps its slot.
    pub async fn handed_reaction_lanes(
        &self, roots: RowDeadlineRoots, touches: &(dyn for<'address> Fn(&'address ReactionAddress) -> bool + Sync),
    ) -> Result<HandedReactionLanes> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(HandedReactionLanes::default()); };
        let mut handed = HandedReactionLanes::default();
        for entry in self.reaction_enrollments(roots).await? {
            let Some(keyed) = entry.interest.keyed() else { continue };
            let origin = match handed.origin {
                Some(origin) => origin,
                None => self.lane_origin(roots).await?,
            };
            handed.origin = Some(origin);
            let prefix = partition_prefix(entry.interest.id);
            let rows = cow_tree::scan(&self.pages, &root, prefix_keys(prefix.clone()), self.memory).await?;
            for row in rows {
                let place = row.key.strip_prefix(prefix.as_slice()).ok_or_else(|| invalid("Invalid reaction partition key"))?;
                let address = ReactionAddress::new(entry.interest.table.table_ref(), place, entry.interest.id)
                    .ok_or_else(|| invalid("The handed reaction partition has an invalid member place"))?;
                if !touches(&address) { continue; }
                let partition: LanePartition<WriterChangeCursor> = decode_envelope(FORMAT, &row.value)?;
                if !partition.validates(keyed.range(), Version(u64::MAX)) {
                    return Err(invalid("The handed reaction partition does not match its enrollment range"));
                }
                handed.partitions.insert(address, partition);
            }
        }
        Ok(handed)
    }

    /// Carries the logical partition without splitting its guarded ranges or taking a newer constituent cursor.
    pub async fn adopt_reaction_lanes(
        &self, roots: RowDeadlineRoots, handed: &HandedReactionLanes, at: Version,
    ) -> Result<RowDeadlineRoots> {
        let Some(origin) = handed.origin else { return Ok(roots) };
        let root = self.pages.root(roots.slots).await?;
        let mut edits = BTreeMap::new();
        let held_origin = self.lane_origin(roots).await?;
        if origin.initial_revision(Version(0)) < held_origin.initial_revision(Version(0)) {
            return Err(invalid("The handed reaction origin is older than its receiver"));
        }
        if held_origin != origin {
            edits.insert(vec![REACTION_LANE_ORIGIN], Some(encode_envelope(FORMAT, &origin)?));
        }
        for (address, given) in &handed.partitions {
            let (place, id) = ReactionAddress::parts(&address.row().row_key)
                .ok_or_else(|| invalid("The handed reaction partition has an invalid address"))?;
            let entry = self.reaction_enrollment(roots, id).await?
                .ok_or_else(|| invalid("The receiver has no enrollment for the handed reaction partition"))?;
            let keyed = entry.interest.keyed().ok_or_else(|| invalid("The handed partition requires a keyed enrollment"))?;
            if entry.interest.table.table_ref() != address.row().table || entry.enrolled_at > at
                || entry.interest.members.as_ref().is_some_and(|members| !members.admits(place))
                || !given.validates(keyed.range(), at)
            {
                return Err(invalid("The handed reaction partition differs from the receiver's enrollment or handoff version"));
            }
            let key = partition_key(address);
            if let Some(root) = &root {
                let rows = cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key.clone()), self.memory).await?;
                if let Some(row) = rows.first() {
                    let held: LanePartition<WriterChangeCursor> = decode_envelope(FORMAT, &row.value)?;
                    if held != *given {
                        return Err(invalid("The receiver and giver hold different reaction lane partitions"));
                    }
                    continue;
                }
            }
            edits.insert(key, Some(encode_envelope(FORMAT, given)?));
        }
        if edits.is_empty() { return Ok(roots); }
        let slots = self.apply(roots.slots, root.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn withdraw_reaction_lanes(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<RowDeadlineRoots> {
        let prefix = partition_prefix(id);
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots); };
        let (start, end) = rtdb_value::index_key::prefix_range(prefix);
        let rows = cow_tree::scan(&self.pages, &root, start..end, self.memory).await?;
        let slots = self.apply(roots.slots, Some(&root), rows.into_iter().map(|row| (row.key, None)).collect()).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// The durable R62 hold at this committed root, including implicit lanes of active enrollments.
    pub async fn reaction_history_after(&self, roots: RowDeadlineRoots, at: Version) -> Result<Option<Version>> {
        use rtdb_value::place::Selector;

        let mut held = None;
        let origin = self.lane_origin(roots).await?;
        for enrollment in self.reaction_enrollments(roots).await? {
            let Some(keyed) = enrollment.interest.keyed() else { continue; };
            let initial = origin.initial_after(Version(enrollment.enrolled_at.0.saturating_sub(1)));
            let after = match &enrollment.interest.members {
                Some(Selector::Places(places)) => {
                    let mut oldest = at;
                    for place in places {
                        let address = ReactionAddress::new(enrollment.interest.table.table_ref(), place, enrollment.interest.id)
                            .ok_or_else(|| invalid("The keyed enrollment names an invalid member place"))?;
                        let partition = self.stored_reaction_lanes(roots, &address, keyed.range(), at).await?;
                        let after = partition.map_or(initial, |partition| partition.retained_after().version());
                        oldest = oldest.min(after);
                    }
                    oldest
                }
                Some(Selector::Family(_)) | None => initial,
            };
            held = Some(held.map_or(after, |prior: Version| prior.min(after)));
        }
        Ok(held)
    }

    async fn lane_origin(&self, roots: RowDeadlineRoots) -> Result<LaneOrigin> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(LaneOrigin::default()); };
        let rows = cow_tree::scan(&self.pages, &root, prefix_keys(vec![REACTION_LANE_ORIGIN]), self.memory).await?;
        rows.first().map(|row| decode_envelope(FORMAT, &row.value)).transpose()
            .map(Option::unwrap_or_default)
    }

    pub(super) async fn fork_reaction_lanes(
        &self, child: RowDeadlineRoots, parent: &Self, historical: RowDeadlineRoots, at: Version,
        filter: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<RowDeadlineRoots> {
        let Some(source) = parent.pages.root(historical.slots).await? else { return Ok(child); };
        let enrollments = self.reaction_enrollments(child).await?.into_iter()
            .filter(|entry| entry.interest.keyed().is_some()).collect::<Vec<_>>();
        if enrollments.is_empty() { return Ok(child); }

        let mut edits = BTreeMap::from([(vec![REACTION_LANE_ORIGIN], Some(encode_envelope(FORMAT, &LaneOrigin::at_birth(at))?))]);
        for entry in enrollments {
            let table = entry.interest.table.table_ref();
            let prefix = partition_prefix(entry.interest.id);
            let ranges = cow_tree::scan(&parent.pages, &source, prefix_keys(prefix.clone()), self.memory).await?;
            for row in ranges {
                let place = row.key.strip_prefix(prefix.as_slice()).ok_or_else(|| invalid("Invalid reaction partition key"))?;
                if !filter.is_none_or(|filter| ReactionAddress::place_selected(filter, &table, place)) { continue; }
                let partition: LanePartition<WriterChangeCursor> = decode_envelope(FORMAT, &row.value)?;
                let born = partition.at_birth(WriterChangeCursor::commit(at), at);
                edits.insert(row.key, Some(encode_envelope(FORMAT, &born)?));
            }
        }
        let base = self.pages.root(child.slots).await?;
        let slots = self.apply(child.slots, base.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..child })
    }

    pub(super) async fn restore_reaction_lanes(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, marker: Version,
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
                let mut partition: LanePartition<WriterChangeCursor> = decode_envelope(FORMAT, &row.value)?;
                partition.reopen(marker);
                edits.insert(row.key, Some(encode_envelope(FORMAT, &partition)?));
            }
        }
        if self.reaction_enrollments(historical).await?.iter().any(|entry| entry.interest.keyed().is_some()) {
            let origin = self.lane_origin(roots).await?.restored(marker);
            edits.insert(vec![REACTION_LANE_ORIGIN], Some(encode_envelope(FORMAT, &origin)?));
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
    use rtdb_value::timestamp::Timestamp;
    use rtdb_typed::{changes::lanes::LaneGuard, model::TableName, submit::reaction::ReactionInterest};

    #[tokio::test]
    async fn declared_key_coverage_starts_at_enrollment_and_ends_on_withdrawal() {
        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let name = table.table_ref();
        let key = KeySelector::DeclaredColumn("tenant".into());
        let id = Uuid::from_u128(2);
        let owner = [3; 32];
        let enrollment = ReactionInterest::new_keyed(id, table, None, key.clone(), KeyHashRange::new(0, 100).unwrap()).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), owner, enrollment, Version(5)).await.unwrap();
        assert!(!index.covers_declared_key(roots, &name, &key, Version(3)).await.unwrap());
        assert!(index.covers_declared_key(roots, &name, &key, Version(4)).await.unwrap());
        assert!(!index.covers_declared_key(roots, &name, &KeySelector::DeclaredColumn("other".into()), Version(4)).await.unwrap());
        let (withdrawn, _) = index.stage_reaction_withdraw(roots, owner, id).await.unwrap();
        assert!(!index.covers_declared_key(withdrawn, &name, &key, Version(5)).await.unwrap());
    }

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
        let address = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let ordinary = ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let ordered = index.stage_reaction_enroll(RowDeadlineRoots::default(), owner, ordinary, at).await.unwrap();
        assert!(index.reaction_lanes(ordered, &address, owner, at).await.is_err());

        let key = KeySelector::DeclaredColumn("tenant".into());
        let interest = ReactionInterest::new_keyed(id, table, None, key.clone(), range).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), owner, interest, at).await.unwrap();
        let (bound_key, partition) = index.reaction_lanes(roots, &address, owner, at).await.unwrap();
        assert_eq!(bound_key, key);
        assert_eq!(partition.lane(0).unwrap().guard(), initial);
        assert_eq!(partition.lane(0).unwrap().retained_after(), WriterChangeCursor::commit(Version(0)));
        assert!(index.reaction_lanes(roots, &address, [0; 32], at).await.is_err());
        let (_, opened) = index.open_reaction_lane(roots, &address, owner, at, initial).await.unwrap();
        assert_eq!(&opened, partition.lane(0).unwrap());
        assert!(index.open_reaction_lane(roots, &address, [0; 32], at, initial).await.is_err());
        let split = index.stage_reaction_lane(roots, &address, owner,
            LaneCommit::Split { lane: initial, at_hash: 40 }, Version(3), DueTarget::Unsharded,
            |selector, lane| {
                assert_eq!(*selector, key);
                Ok(Some((lane.range().start(), WriterChangeCursor::event(Version(2), [4; 32]))))
            },
        ).await.unwrap();
        assert!(index.stored_reaction_lanes(roots, &address, range, Version(3)).await.unwrap().is_none());
        assert_eq!(split.armed.len(), 2);
        assert!(split.ended.is_empty());
        let (_, checkpoint) = index.reaction_cut(split.roots, Version(3)).await.unwrap().unwrap();
        let (_, partition) = index.reaction_lanes(checkpoint, &address, owner, Version(3)).await.unwrap();
        let left = partition.lane(0).unwrap().guard();
        let right = partition.lane(40).unwrap().guard();
        assert!(index.open_reaction_lane(split.roots, &address, owner, Version(3), initial).await.is_err());
        let (_, opened) = index.open_reaction_lane(split.roots, &address, owner, Version(3), right).await.unwrap();
        assert_eq!(&opened, partition.lane(40).unwrap());
        for start in [0, 40] {
            assert!(matches!(index.slots(checkpoint, address.lane(start).row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
        }
        let left_row = address.lane(0).row().clone();
        let fired = split.armed.iter().find(|timer| timer.row_key == left_row.row_key).unwrap().event_id;
        let (fired_roots, _) = index.stage_fire(split.roots, left_row.clone(), REACTION_PURPOSE, fired, 100).await.unwrap().unwrap();
        let firing = ReactionFiring::new(left_row.table.clone(), &left_row.row_key, fired).unwrap();
        let stale = Kind::Conflict(ConflictKind::ReactionFiringNotPending);
        assert_eq!(index.reaction_lane_for_firing(split.roots, &firing, owner, Version(3)).await.unwrap_err().kind, stale);
        let lookup = index.reaction_lane_for_firing(fired_roots, &firing, owner, Version(3)).await.unwrap();
        assert_eq!(lookup.key, key);
        assert_eq!(lookup.lane.guard(), left);
        assert!(lookup.previous.is_none());
        let neighbor = lookup.next.unwrap();
        assert_eq!(&neighbor.lane, partition.lane(40).unwrap());
        assert!(neighbor.owes_work);
        assert_eq!(
            index.reaction_lane_for_firing(fired_roots, &firing, [0; 32], Version(3)).await.unwrap_err().kind,
            Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied),
        );
        let other_lane = address.lane(40);
        let wrong_slot = ReactionFiring::new(left_row.table.clone(), &other_lane.row().row_key, fired).unwrap();
        assert_eq!(index.reaction_lane_for_firing(fired_roots, &wrong_slot, owner, Version(3)).await.unwrap_err().kind, stale);
        let rejected = index.stage_reaction_lane(fired_roots, &address, owner,
            LaneCommit::Merge { left: initial, right }, Version(4), DueTarget::Unsharded, |_, _| Ok(None),
        ).await;
        assert!(rejected.is_err());
        let merged = index.stage_reaction_lane(fired_roots, &address, owner,
            LaneCommit::Merge { left, right }, Version(4), DueTarget::Unsharded, |_, _| Ok(None),
        ).await.unwrap();
        assert!(matches!(index.slots(fired_roots, &left_row).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(_))));
        assert_eq!(index.reaction_lane_for_firing(merged.roots, &firing, owner, Version(4)).await.unwrap_err().kind, stale);
        assert_eq!(merged.ended.len(), 2);
        assert!(merged.ended.iter().any(|timer| timer.event_id == fired));
        assert!(merged.armed.is_empty());
        let (_, checkpoint) = index.reaction_cut(merged.roots, Version(4)).await.unwrap().unwrap();
        let (_, partition) = index.reaction_lanes(checkpoint, &address, owner, Version(4)).await.unwrap();
        assert!(partition.lane(40).is_none());
        assert!(index.slots(checkpoint, &left_row).await.unwrap().is_empty());
        assert!(index.slots(merged.roots, address.lane(40).row()).await.unwrap().is_empty());

        let (restored, _) = index.stage_reaction_rewind(merged.roots, Version(3), Timestamp(50), Version(6)).await.unwrap();
        assert!(index.open_reaction_lane(restored, &address, owner, Version(6), right).await.is_err());
        let revived = LaneGuard { start: 40, revised_at: Version(6) };
        let (_, lane) = index.open_reaction_lane(restored, &address, owner, Version(6), revived).await.unwrap();
        assert_eq!(lane.retained_after(), WriterChangeCursor::commit(Version(0)));

        let child = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(3)));
        let born = child.stage_fork_reactions(&index, merged.roots, Version(3), [5; 32], None).await.unwrap();
        for guard in [left, right] {
            let (_, lane) = child.open_reaction_lane(born, &address, owner, Version(3), guard).await.unwrap();
            assert_eq!(lane.retained_after(), WriterChangeCursor::commit(Version(3)));
        }
        let unseen = ReactionAddress::new(address.row().table.clone(), b"other", id).unwrap();
        let (_, lane) = child.open_reaction_lane(born, &unseen, owner, Version(3), left).await.unwrap();
        assert_eq!(lane.retained_after(), WriterChangeCursor::commit(Version(3)));
    }

    #[tokio::test]
    async fn a_pending_firing_lookup_recovers_uneven_frontiers_and_can_split() {
        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let owner = [3; 32];
        let range = |start, end| KeyHashRange::new(start, end).unwrap();
        let guard = |start, version| LaneGuard { start, revised_at: Version(version) };
        let before = WriterChangeCursor::commit(Version(0));
        let consumed = WriterChangeCursor::event(Version(2), [4; 32]);
        let address = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let enrollment = ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, range(10, 110)).unwrap();
        let target = DueTarget::Unsharded;
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), owner, enrollment, Version(1)).await.unwrap();
        let split = index.stage_reaction_lane(roots, &address, owner,
            LaneCommit::Split { lane: guard(10, 1), at_hash: 40 }, Version(3), target,
            |_, lane| Ok((lane.range().start() == 10).then_some((10, consumed))),
        ).await.unwrap();
        let left = address.lane(10).row().clone();
        let event = split.armed[0].event_id;
        let (fired, _) = index.stage_fire(split.roots, left.clone(), REACTION_PURPOSE, event, 100).await.unwrap().unwrap();
        let advance = index.stage_reaction_lane(fired, &address, owner,
            LaneCommit::Advance { lane: guard(10, 3), firing: event, through: consumed }, Version(4), target,
            |_, _| Ok(None),
        ).await.unwrap();
        let merge = index.stage_reaction_lane(advance.roots, &address, owner,
            LaneCommit::Merge { left: guard(10, 4), right: guard(40, 3) }, Version(5), target,
            |_, _| Ok(Some((60, consumed))),
        ).await.unwrap();
        let event = merge.armed[0].event_id;
        let (fired, _) = index.stage_fire(merge.roots, left.clone(), REACTION_PURPOSE, event, 100).await.unwrap().unwrap();

        let firing = ReactionFiring::new(left.table, &left.row_key, event).unwrap();
        let lookup = index.reaction_lane_for_firing(fired, &firing, owner, Version(5)).await.unwrap();
        assert_eq!(lookup.lane.range(), range(10, 110));
        assert_eq!(lookup.lane.guard(), guard(10, 5));
        assert_eq!(lookup.lane.windows().collect::<Vec<_>>(), [(range(10, 40), consumed), (range(40, 110), before)]);
        assert!(lookup.previous.is_none() && lookup.next.is_none());
        let start = u64::from(lookup.lane.range().start());
        let at_hash = u32::try_from(start + (lookup.lane.range().end() - start) / 2).unwrap();
        let split = index.stage_reaction_lane(fired, firing.address(), owner,
            LaneCommit::Split { lane: lookup.lane.guard(), at_hash }, Version(6), target, |_, _| Ok(None),
        ).await.unwrap();

        let (_, partition) = index.reaction_lanes(split.roots, firing.address(), owner, Version(6)).await.unwrap();
        assert_eq!(partition.lane(10).unwrap().windows().collect::<Vec<_>>(), [(range(10, 40), consumed), (range(40, 60), before)]);
        assert_eq!(partition.lane(60).unwrap().windows().collect::<Vec<_>>(), [(range(60, 110), before)]);
        assert_eq!(index.reaction_lane_for_firing(split.roots, &firing, owner, Version(6)).await.unwrap_err().kind,
            Kind::Conflict(ConflictKind::ReactionFiringNotPending));
    }
}
