use std::collections::BTreeMap;

use rtdb_history::row_deadline::{FiredKey, REACTION_PURPOSE, RowRange, Slot, Slots};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, LaneOrigin, LaneProgress, LanePublication, Layout, stale_layout}},
    submit::reaction::{AdmittedInterest, ReactionAddress, ReactionDebt, ReactionDebtSelection, ReactionFiring, ReactionLaneLookup},
};
use rtdb_value::{coord::Version, error::Result, hash::Digest};
use uuid::Uuid;

use super::{DueTarget, RowDeadlineIndex, RowDeadlineTimer, cow_tree, invalid, prefix_keys, strictly_after};

const REACTION_LANES: u8 = 11;
const REACTION_LANE_ORIGIN: u8 = 13;
const ORIGIN_FORMAT: u32 = 1;
const PROGRESS_FORMAT: u32 = 2;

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
    layouts: BTreeMap<Uuid, Layout>,
    progress: BTreeMap<ReactionAddress, LaneProgress<WriterChangeCursor>>,
}

impl HandedReactionLanes {
    pub fn is_empty(&self) -> bool { self.origin.is_none() }
}

impl RowDeadlineIndex<'_> {
    async fn stored_reaction_progress(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, at: Version,
    ) -> Result<Option<LaneProgress<WriterChangeCursor>>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let key = progress_key(address);
        let rows = cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        let Some(row) = rows.first() else { return Ok(None); };
        let progress: LaneProgress<WriterChangeCursor> = decode_envelope(PROGRESS_FORMAT, &row.value)?;
        if !progress.validates(at) {
            return Err(invalid("The stored reaction progress has an invalid frontier or revision"));
        }
        Ok(Some(progress))
    }

    async fn write_reaction_progress(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, progress: &LaneProgress<WriterChangeCursor>,
    ) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply(roots.slots, root.as_ref(), BTreeMap::from([
            (progress_key(address), Some(encode_envelope(PROGRESS_FORMAT, progress)?)),
        ])).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    async fn initial_progress(&self, roots: RowDeadlineRoots, enrollment: &AdmittedInterest) -> Result<LaneProgress<WriterChangeCursor>> {
        let first = enrollment.enrolled_at.0.checked_sub(1).ok_or_else(|| invalid("Invalid reaction enrollment version"))?;
        let origin = self.lane_origin(roots).await?;
        Ok(LaneProgress::new(WriterChangeCursor::commit(origin.initial_after(Version(first)))))
    }

    async fn keyed_at(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Option<Digest>, at: Version,
    ) -> Result<(AdmittedInterest, Layout)> {
        let (place, id) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let entry = self.reaction_enrollment(roots, id).await?.ok_or_else(|| invalid("The reaction is not enrolled"))?;
        if let Some(principal) = principal { entry.require_principal(principal)?; }
        let layout = entry.layout().ok_or_else(|| invalid("The reaction is not enrolled for keyed Changes"))?;
        if entry.interest.table.table_ref() != address.row().table
            || entry.interest.members.as_ref().is_some_and(|members| !members.admits(place))
            || layout.generation > at
        {
            return Err(invalid("The lane is outside its reaction enrollment"));
        }
        Ok((entry, layout))
    }

    /// The first posting materializes progress in the same reservation that arms its lane.
    pub async fn stage_reaction_observation(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, at: Version,
    ) -> Result<(RowDeadlineRoots, Layout)> {
        let (entry, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
        let roots = match self.stored_reaction_progress(roots, address, at).await? {
            Some(_) => roots,
            None => self.write_reaction_progress(roots, address, &self.initial_progress(roots, &entry).await?).await?,
        };
        Ok((roots, layout))
    }

    /// Open one current lane for its enroller, at the same deadline root as its durable cursor.
    pub async fn open_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, at: Version, guard: LaneGuard,
    ) -> Result<(KeySelector, Lane<WriterChangeCursor>)> {
        let (entry, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
        let progress = match self.stored_reaction_progress(roots, address, at).await? {
            Some(progress) => progress,
            None => self.initial_progress(roots, &entry).await?,
        };
        let lane = progress.guarded(layout, guard)?;
        Ok((entry.interest.keyed().expect("authenticated keyed enrollment").key().clone(), lane))
    }

    pub async fn reaction_lane_for_firing(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, principal: Digest, at: Version,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        firing.require_pending(self.reaction_firing_slot(roots, firing).await?)?;
        self.reaction_firing_lane(roots, firing, principal, at).await
    }

    /// The addressed custodian's slot, which may hold a distinct firing of the same lane.
    pub async fn reaction_firing_slot(&self, roots: RowDeadlineRoots, firing: &ReactionFiring) -> Result<Option<Slot>> {
        Ok(self.slots(roots, firing.lane_address().row()).await?.get(REACTION_PURPOSE))
    }

    /// Resolves the firing's logical lane on a custodian. The caller authenticates the exact pending event.
    pub async fn reaction_firing_lane(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, principal: Digest, at: Version,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        let address = firing.address();
        let (entry, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
        let progress = match self.stored_reaction_progress(roots, address, at).await? {
            Some(progress) => progress,
            None => {
                if self.reaction_firing_slot(roots, firing).await?.is_some() {
                    return Err(invalid("A keyed reaction wake has no place progress"));
                }
                self.initial_progress(roots, &entry).await?
            }
        };
        let lane = firing.current_lane(layout, &progress)?;
        let key = entry.interest.keyed().expect("authenticated keyed enrollment").key().clone();
        Ok(ReactionLaneLookup { key, lane })
    }

    /// Stage an exact firing check or advance with the caller's effects under the common append reservation.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest,
        commit: LaneCommit<WriterChangeCursor>, at: Version, target: DueTarget,
        validate_cursor: impl FnOnce(&KeySelector, &Lane<WriterChangeCursor>, WriterChangeCursor) -> Result<()>,
        newest: impl FnOnce(&KeySelector, &Lane<WriterChangeCursor>) -> Result<Option<(u32, WriterChangeCursor)>>,
    ) -> Result<StagedReactionLanes> {
        let predecessor = Version(at.0.checked_sub(1).ok_or_else(|| invalid("Invalid reaction lane version"))?);
        let (entry, layout) = self.keyed_at(roots, address, Some(principal), predecessor).await?;
        let (guard, _) = commit.firing();
        if guard.layout_generation != layout.generation { return Err(stale_layout()); }
        let key = entry.interest.keyed().expect("authenticated keyed enrollment").key();
        let lane_address = address.lane(layout.generation, guard.start);
        let slot = self.slots(roots, lane_address.row()).await?.get(REACTION_PURPOSE);
        let prior = match self.stored_reaction_progress(roots, address, predecessor).await? {
            Some(progress) => progress,
            None if slot.is_none() => self.initial_progress(roots, &entry).await?,
            None => return Err(invalid("A keyed reaction wake has no place progress")),
        };
        let Some(decision) = LanePublication::stage(layout, &prior, commit, at, slot,
            |lane, through| validate_cursor(key, lane, through), |lane| newest(key, lane))? else {
            return Ok(StagedReactionLanes { roots, armed: Vec::new(), ended: Vec::new() });
        };
        let armed = decision.successor.get(REACTION_PURPOSE)
            .map(|slot| timer(target, lane_address.row(), slot)).into_iter().collect();
        let ended = slot.map(|slot| timer(target, lane_address.row(), slot)).into_iter().collect();
        let roots = self.stage_rows(roots, BTreeMap::from([(lane_address.row().clone(), decision.successor)])).await?;
        let roots = self.write_reaction_progress(roots, address, &decision.progress).await?;
        let roots = self.record_reaction_cut(roots, at).await?;
        Ok(StagedReactionLanes { roots, armed, ended })
    }

    /// Reconcile one superseded armed or fired event against the exact captured head.
    /// The caller publishes this root by CAS and retries from the winning head on displacement.
    pub async fn stage_reaction_conversion(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, at: Version, target: DueTarget,
        mut newest: impl FnMut(&KeySelector, &Lane<WriterChangeCursor>) -> Result<Option<(u32, WriterChangeCursor)>>,
    ) -> Result<Option<StagedReactionLanes>> {
        let old_address = firing.lane_address();
        let Some(old) = firing.exact_slot(self.reaction_firing_slot(roots, firing).await?) else { return Ok(None); };
        let address = firing.address();
        let (entry, layout) = self.keyed_at(roots, address, None, at).await?;
        if !firing.is_superseded_by(layout) { return Ok(None); }
        let key = entry.interest.keyed().expect("authenticated keyed enrollment").key();
        let progress = self.stored_reaction_progress(roots, address, at).await?
            .ok_or_else(|| invalid("A superseded reaction wake has no place progress"))?;
        let mut rows = BTreeMap::from([(old_address.row().clone(), Slots::default())]);
        let mut armed = Vec::new();
        for wake in firing.conversion_wakes(layout, &progress, at, |lane| newest(key, lane)) {
            let wake = wake?;
            let mut slots = self.slots(roots, &wake.row).await?;
            if let Some(next) = wake.observe(&mut slots)? {
                armed.push(timer(target, &wake.row, Slot::Armed(next)));
            }
            rows.insert(wake.row, slots);
        }
        let roots = self.stage_rows(roots, rows).await?;
        Ok(Some(StagedReactionLanes { roots, armed, ended: vec![timer(target, old_address.row(), old)] }))
    }

    /// Reads both states of the ordinary and keyed reaction slots from the same slot tree.
    pub async fn reaction_debt(&self, roots: RowDeadlineRoots, place: &ReactionDebtSelection) -> Result<ReactionDebt> {
        let mut debt = ReactionDebt::default();
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(debt); };
        let ordinary = self.read_slots(&root, &super::slot_key(place.ordinary())).await?;
        debt.observe(place, place.ordinary(), &ordinary);
        let lanes = place.lanes();
        let keys = RowRange {
            table: Some(&lanes.start.table), start: &lanes.start.row_key, end: Some(&lanes.end.row_key),
        }.fired_keys();
        cow_tree::visit(&self.pages, &root, keys, &|_| true, self.memory, |row| {
            let (address, slots): (rtdb_history::row_deadline::RowAddress, Slots) =
                decode_envelope(super::ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            if row.key != super::slot_key(&address) {
                return Err(invalid("The reaction slot differs from its address"));
            }
            debt.observe(place, &address, &slots);
            Ok(true)
        }).await?;
        Ok(debt)
    }

    /// Bounded scan of durable superseded firings. The continuation is independent of report delivery.
    pub async fn superseded_reaction_firings(
        &self, roots: RowDeadlineRoots, entry: &AdmittedInterest, after: Option<&FiredKey>, limit: std::num::NonZeroUsize,
    ) -> Result<Vec<(FiredKey, RowDeadlineTimer)>> {
        let Some(layout) = entry.layout() else { return Ok(Vec::new()); };
        let table = entry.interest.table.table_ref();
        let start = ReactionAddress::lane_prefix(entry.interest.id);
        let end = ReactionAddress::layout_prefix(entry.interest.id, layout.generation);
        let mut found = Vec::new();
        self.visit_fired(roots.fired, RowRange { table: Some(&table), start: &start, end: Some(&end) }, after, |fired| {
            if fired.role != REACTION_PURPOSE || ReactionAddress::lane_parts(&fired.row.row_key).is_none() {
                return Err(invalid("The superseded reaction index has an invalid keyed slot"));
            }
            found.push((fired.key(), timer(DueTarget::Unsharded, &fired.row, Slot::FiredPending(fired.slot))));
            Ok(found.len() < limit.get())
        }).await?;
        Ok(found)
    }

    /// Rebuilds the sweep invitations from the committed layout and fired index after restoring or recovering a head.
    pub async fn reaction_conversions_due(&self, roots: RowDeadlineRoots) -> Result<Vec<(Uuid, Version)>> {
        let mut due = Vec::new();
        for entry in self.reaction_enrollments(roots).await? {
            let Some(layout) = entry.layout() else { continue; };
            let pending = self.superseded_reaction_firings(roots, &entry, None, std::num::NonZeroUsize::MIN).await?;
            if !pending.is_empty() {
                due.push((entry.interest.id, layout.generation));
            }
        }
        Ok(due)
    }

    /// Old keyed wake slots that must be converted before the single writer transfers deadline custody.
    pub async fn superseded_reaction_slots(
        &self, roots: RowDeadlineRoots, entry: &AdmittedInterest, limit: std::num::NonZeroUsize,
    ) -> Result<Vec<ReactionFiring>> {
        let Some(layout) = entry.layout() else { return Ok(Vec::new()); };
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let table = entry.interest.table.table_ref();
        let start = ReactionAddress::lane_prefix(entry.interest.id);
        let end = ReactionAddress::layout_prefix(entry.interest.id, layout.generation);
        let keys = RowRange { table: Some(&table), start: &start, end: Some(&end) }.fired_keys();
        let mut firings = Vec::new();
        cow_tree::visit(&self.pages, &root, keys, &|_| true, self.memory, |row| {
            let (address, slots): (rtdb_history::row_deadline::RowAddress, Slots) =
                decode_envelope(super::ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            let event = slots.get(REACTION_PURPOSE).ok_or_else(|| invalid("A keyed wake is missing its reaction slot"))?.schedule().event_id;
            let firing = ReactionFiring::new(address.table, &address.row_key, event)
                .ok_or_else(|| invalid("The keyed wake has an invalid reaction address"))?;
            firings.push(firing);
            Ok(firings.len() < limit.get())
        }).await?;
        Ok(firings)
    }

    /// A receiver of any cell of a member needs the complete logical partition, even if the giver keeps its slot.
    pub async fn handed_reaction_lanes(
        &self, roots: RowDeadlineRoots, touches: &(dyn for<'address> Fn(&'address ReactionAddress) -> bool + Sync),
    ) -> Result<HandedReactionLanes> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(HandedReactionLanes::default()); };
        let mut handed = HandedReactionLanes::default();
        for entry in self.reaction_enrollments(roots).await? {
            let Some(layout) = entry.layout() else { continue };
            handed.layouts.insert(entry.interest.id, layout);
            let origin = match handed.origin {
                Some(origin) => origin,
                None => self.lane_origin(roots).await?,
            };
            handed.origin = Some(origin);
            let prefix = progress_prefix(entry.interest.id);
            let rows = cow_tree::scan(&self.pages, &root, prefix_keys(prefix.clone()), self.memory).await?;
            for row in rows {
                let place = row.key.strip_prefix(prefix.as_slice()).ok_or_else(|| invalid("Invalid reaction partition key"))?;
                let address = ReactionAddress::new(entry.interest.table.table_ref(), place, entry.interest.id)
                    .ok_or_else(|| invalid("The handed reaction partition has an invalid member place"))?;
                if !touches(&address) { continue; }
                let progress: LaneProgress<WriterChangeCursor> = decode_envelope(PROGRESS_FORMAT, &row.value)?;
                if !progress.validates(Version(u64::MAX)) {
                    return Err(invalid("The handed reaction partition does not match its enrollment range"));
                }
                handed.progress.insert(address, progress);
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
        if held_origin != origin {
            edits.insert(vec![REACTION_LANE_ORIGIN], Some(encode_envelope(ORIGIN_FORMAT, &origin)?));
        }
        let mut layouts = Vec::new();
        for (&id, &layout) in &handed.layouts {
            let mut entry = self.reaction_enrollment(roots, id).await?
                .ok_or_else(|| invalid("The receiver has no enrollment for the handed reaction layout"))?;
            let held = entry.layout().ok_or_else(|| invalid("The handed layout requires a keyed enrollment"))?;
            if held.count != layout.count || held.generation > layout.generation || layout.generation > at {
                return Err(invalid("The handed reaction layout differs from the receiver's enrollment"));
            }
            if held != layout {
                entry.reopen(layout.generation);
                layouts.push(entry);
            }
        }
        for (address, given) in &handed.progress {
            self.keyed_at(roots, address, None, at).await?;
            if !given.validates(at) {
                return Err(invalid("The handed reaction progress is invalid at its handoff"));
            }
            let key = progress_key(address);
            if let Some(root) = &root {
                let rows = cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key.clone()), self.memory).await?;
                if let Some(row) = rows.first() {
                    let held: LaneProgress<WriterChangeCursor> = decode_envelope(PROGRESS_FORMAT, &row.value)?;
                    if held != *given {
                        return Err(invalid("The receiver and giver hold different reaction lane partitions"));
                    }
                    continue;
                }
            }
            edits.insert(key, Some(encode_envelope(PROGRESS_FORMAT, given)?));
        }
        let slots = self.apply(roots.slots, root.as_ref(), edits).await?;
        self.write_reaction_layouts(RowDeadlineRoots { slots, ..roots }, layouts).await
    }

    pub(super) async fn withdraw_reaction_lanes(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<RowDeadlineRoots> {
        let prefix = progress_prefix(id);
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
            if enrollment.layout().is_none() { continue; }
            let initial = origin.initial_after(Version(enrollment.enrolled_at.0.saturating_sub(1)));
            let after = match &enrollment.interest.members {
                Some(Selector::Places(places)) => {
                    let mut oldest = at;
                    for place in places {
                        let address = ReactionAddress::new(enrollment.interest.table.table_ref(), place, enrollment.interest.id)
                            .ok_or_else(|| invalid("The keyed enrollment names an invalid member place"))?;
                        let partition = self.stored_reaction_progress(roots, &address, at).await?;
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
        rows.first().map(|row| decode_envelope(ORIGIN_FORMAT, &row.value)).transpose()
            .map(Option::unwrap_or_default)
    }

    pub(super) async fn fork_reaction_origin(&self, child: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        if self.reaction_enrollments(child).await?.iter().all(|entry| entry.layout().is_none()) { return Ok(child); }
        let base = self.pages.root(child.slots).await?;
        let edits = BTreeMap::from([
            (vec![REACTION_LANE_ORIGIN], Some(encode_envelope(ORIGIN_FORMAT, &LaneOrigin::at_birth(at))?)),
        ]);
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
                let progress: LaneProgress<WriterChangeCursor> = decode_envelope(PROGRESS_FORMAT, &row.value)?;
                if !progress.validates(marker) { return Err(invalid("Invalid checkpointed reaction progress")); }
                edits.insert(row.key, Some(row.value));
            }
        }
        let slots = self.apply(roots.slots, current.as_ref(), edits).await?;
        let entries = self.reaction_enrollments(historical).await?.into_iter().filter_map(|mut entry| {
            entry.layout()?;
            entry.reopen(marker);
            Some(entry)
        });
        self.write_reaction_layouts(RowDeadlineRoots { slots, ..roots }, entries).await
    }
}

fn progress_prefix(id: Uuid) -> Vec<u8> {
    let mut key = vec![REACTION_LANES];
    key.extend_from_slice(id.as_bytes());
    key
}

fn progress_key(address: &ReactionAddress) -> Vec<u8> {
    let (place, id) = ReactionAddress::parts(&address.row().row_key).expect("the reaction address has a place and an id");
    let mut key = progress_prefix(id);
    key.extend_from_slice(place);
    key
}


fn timer(target: DueTarget, row: &rtdb_history::row_deadline::RowAddress, slot: Slot) -> RowDeadlineTimer {
    let armed = slot.schedule();
    RowDeadlineTimer { target, table: row.table.clone(), row_key: row.row_key.clone(),
        role: REACTION_PURPOSE.to_owned(), at_micros: armed.at_micros, event_id: armed.event_id }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::{Db, Pool, RegisterStore};
    use rtdb_typed::{changes::lanes::LaneCount, model::TableName, submit::reaction::ReactionInterest};
    use rtdb_value::{error::{ConflictKind, Kind, UnsupportedKind}, timestamp::Timestamp};

    struct Fixture {
        store: RegisterStore,
        memory: MemoryBudget,
        pool: Pool,
        address: ReactionAddress,
        interest: ReactionInterest,
    }

    const OWNER: Digest = [3; 32];
    const RIGHT: u32 = 1 << 31;

    impl Fixture {
        fn new() -> Self {
            let table = TableName::new("app", "jobs").unwrap();
            let id = Uuid::from_u128(2);
            Self {
                store: RegisterStore::in_memory(),
                memory: MemoryBudget::new(1 << 22),
                pool: Pool::new("pool"),
                address: ReactionAddress::new(table.table_ref(), b"queue", id).unwrap(),
                interest: ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, LaneCount::try_from(2).unwrap()).unwrap(),
            }
        }

        fn index(&self, db: u128) -> RowDeadlineIndex<'_> {
            RowDeadlineIndex::new(&self.store, &self.memory, &self.pool, Db(Uuid::from_u128(db)))
        }

        async fn enroll(&self, index: &RowDeadlineIndex<'_>) -> RowDeadlineRoots {
            let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), OWNER, self.interest.clone(), Version(2)).await.unwrap();
            index.record_reaction_cut(roots, Version(2)).await.unwrap()
        }

        async fn arm(
            &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, generation: Version, start: u32, at: Version, event: Uuid,
        ) -> (RowDeadlineRoots, ReactionFiring) {
            let (roots, _) = index.stage_reaction_observation(roots, &self.address, OWNER, at).await.unwrap();
            let row = self.address.lane(generation, start).row().clone();
            let mut slots = Slots::default();
            slots.observe_reaction(at.0, || event).unwrap();
            let roots = index.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            (roots, ReactionFiring::new(row.table, &row.row_key, event).unwrap())
        }
    }

    #[tokio::test]
    async fn idle_fired_generations_convert_from_their_own_windows_and_keep_the_boundary_event() {
        let f = Fixture::new();
        let index = f.index(1);
        let roots = f.enroll(&index).await;
        let old_right = Uuid::from_u128(9);
        let (roots, right) = f.arm(&index, roots, Version(2), RIGHT, Version(92), old_right).await;
        let (roots, _) = index.stage_fire(roots, right.lane_address().row().clone(), REACTION_PURPOSE, old_right, 100).await.unwrap().unwrap();
        let (roots, left) = f.arm(&index, roots, Version(2), 0, Version(95), Uuid::from_u128(7)).await;
        let (roots, _) = index.stage_fire(roots, left.lane_address().row().clone(), REACTION_PURPOSE, left.event(), 100).await.unwrap().unwrap();
        let through = WriterChangeCursor::commit(Version(95));
        let progress = index.stage_reaction_lane(roots, &f.address, OWNER, LaneCommit::Advance {
            lane: LaneGuard { start: 0, layout_generation: Version(2), revised_at: Version(2) }, firing: left.event(), through,
        }, Version(96), DueTarget::Unsharded, |_, _, _| Ok(()), |_, _| Ok(None)).await.unwrap();
        let old_left = Uuid::from_u128(8);
        let (roots, left) = f.arm(&index, progress.roots, Version(2), 0, Version(97), old_left).await;
        let before = roots;
        let one = index.stage_repartition(roots, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(98)).await.unwrap();
        assert_eq!(before.fired, one.fired);
        let four_count = LaneCount::try_from(4).unwrap();
        let four = index.stage_repartition(one, OWNER, f.interest.id, Version(98), four_count, Version(99)).await.unwrap();
        let entry = index.reaction_enrollment(four, f.interest.id).await.unwrap().unwrap();
        let page = index.superseded_reaction_firings(four, &entry, None, std::num::NonZeroUsize::MIN).await.unwrap();
        assert_eq!(page.iter().map(|(_, timer)| timer.event_id).collect::<Vec<_>>(), [old_right]);
        assert_eq!(index.reaction_conversions_due(four).await.unwrap(), [(entry.interest.id, Version(99))]);
        let held = index.superseded_reaction_slots(four, &entry, std::num::NonZeroUsize::new(2).unwrap()).await.unwrap();
        assert_eq!(held.iter().map(ReactionFiring::event).collect::<Vec<_>>(), [old_left, old_right]);
        let boundary = Uuid::from_u128(10);
        let (four, current) = f.arm(&index, four, Version(99), RIGHT, Version(99), boundary).await;
        let newest = |_: &KeySelector, lane: &Lane<WriterChangeCursor>| {
            let receipt = WriterChangeCursor::event(Version(92), [3; 32]);
            Ok(lane.owes_receipt(RIGHT, receipt).then_some((RIGHT, receipt)))
        };
        let converted = index.stage_reaction_conversion(four, &right, Version(99), DueTarget::Unsharded, newest).await.unwrap().unwrap();
        assert!(converted.armed.is_empty());
        assert_eq!(converted.ended[0].event_id, old_right);
        assert!(index.reaction_firing_slot(converted.roots, &right).await.unwrap().is_none());
        assert_eq!(index.reaction_firing_slot(converted.roots, &current).await.unwrap().unwrap().schedule().event_id, boundary);
        let second = index.stage_reaction_conversion(converted.roots, &left, Version(99), DueTarget::Unsharded, newest)
            .await.unwrap().unwrap();
        assert!(second.armed.is_empty());
        assert!(index.stage_reaction_conversion(second.roots, &right, Version(99), DueTarget::Unsharded, newest).await.unwrap().is_none());
        assert!(index.reaction_conversions_due(second.roots).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn placed_fork_admits_only_selected_count_one_layouts_at_its_birth_cut() {
        use rtdb_history::fork_filter::ForkFilter;

        let f = Fixture::new();
        let index = f.index(1);
        let two = f.enroll(&index).await;
        let one = index.stage_repartition(two, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(4)).await.unwrap();
        let one = index.record_reaction_cut(one, Version(4)).await.unwrap();
        let (_, inherited) = index.reaction_cut(one, Version(3)).await.unwrap().unwrap();
        let kind = Kind::Unsupported(UnsupportedKind::Unsupported);
        assert!(index.require_placed_reaction_layouts(inherited, None).await.unwrap_err().is(&kind));

        let table = f.interest.table.table_ref();
        let selected = ForkFilter::family(table, b"other").unwrap();
        assert!(index.require_placed_reaction_layouts(inherited, Some(&selected)).await.unwrap_err().is(&kind));
        let unrelated = ForkFilter::family(TableName::new("app", "other_table").unwrap().table_ref(), b"other").unwrap();
        index.require_placed_reaction_layouts(inherited, Some(&unrelated)).await.unwrap();

        let (_, inherited) = index.reaction_cut(one, Version(4)).await.unwrap().unwrap();
        index.require_placed_reaction_layouts(inherited, None).await.unwrap();
        assert_eq!(index.reaction_layout(one, f.interest.id, OWNER).await.unwrap(), Layout { generation: Version(4), count: LaneCount::ONE });
    }

    #[tokio::test]
    async fn repartitioned_forks_and_restores_use_the_selected_count_and_fresh_generation() {
        let f = Fixture::new();
        let index = f.index(1);
        let parent = f.enroll(&index).await;
        let unsupported = Kind::Unsupported(UnsupportedKind::Unsupported);
        assert!(index.require_placed_reaction_layouts(parent, None).await.unwrap_err().is(&unsupported));
        let same_id = ReactionInterest::new_keyed(f.interest.id, f.interest.table.clone(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
        let error = index.stage_reaction_enroll(parent, OWNER, same_id.clone(), Version(3)).await.unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::Conflict)));
        let parent = index.stage_repartition(parent, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(4)).await.unwrap();
        let parent = index.record_reaction_cut(parent, Version(4)).await.unwrap();
        index.require_placed_reaction_layouts(parent, None).await.unwrap();
        assert_eq!(index.stage_reaction_enroll(parent, OWNER, same_id, Version(5)).await.unwrap(), parent);

        let child = f.index(4);
        for (cut, count) in [(Version(3), LaneCount::try_from(2).unwrap()), (Version(4), LaneCount::ONE)] {
            let born = child.stage_fork_reactions(&index, parent, cut, [4; 32], None).await.unwrap();
            let layout = child.reaction_layout(born, f.interest.id, OWNER).await.unwrap();
            assert_eq!(layout, Layout { generation: cut, count });
            let guard = LaneGuard { start: 0, revised_at: cut, layout_generation: cut };
            assert_eq!(child.open_reaction_lane(born, &f.address, OWNER, cut, guard).await.unwrap().1.retained_after(),
                WriterChangeCursor::commit(cut));
            let changed = child.stage_repartition(born, OWNER, f.interest.id, cut, LaneCount::try_from(4).unwrap(), Version(cut.0 + 1)).await.unwrap();
            let after = child.reaction_layout(changed, f.interest.id, OWNER).await.unwrap();
            assert_eq!(after.generation, Version(cut.0 + 1));

            let marker = Version(9);
            let restored = index.stage_reaction_rewind(parent, cut, Timestamp(90), marker).await.unwrap().0;
            assert_eq!(index.reaction_layout(restored, f.interest.id, OWNER).await.unwrap(), Layout { generation: marker, count });
            let stale = index.open_reaction_lane(restored, &f.address, OWNER, marker, guard).await.unwrap_err();
            assert!(stale.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
        }
    }
}
