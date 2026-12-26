use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::cow_page::RootRef;
use rtdb_history::row_deadline::{FiredKey, REACTION_PURPOSE, RowAddress, RowRange, Slot, Slots};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, LaneOrigin, LaneProgress, LanePublication, LaneRetirement, LaneWork, Layout, observed_through, stale_layout}},
    submit::reaction::{AdmittedInterest, ReactionAddress, ReactionFiring, ReactionLaneLookup},
};
use rtdb_value::{coord::Version, error::Result, hash::Digest, id::Iid};
use uuid::Uuid;

use super::{KeyNamespace, DueTarget, RowDeadlineIndex, RowDeadlineTimer, TreeEdits, enrollments::edit_reaction_layout, invalid, strictly_after};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod lanes_step;
use lanes_step::LaneStart;

const ORIGIN_FORMAT: u32 = 1;
const PROGRESS_FORMAT: u32 = 2;
/// The charge of one pending lane while the hold is searched: its progress key, its start and their nodes.
const WAITING_LANE_BYTES: usize = 512;
/// Bound the pending set independent of the number of places that woke. One place can span pages.
const WAKE_PAGE: usize = 32;
/// Scan the enrollment once only if all wakes fit one page and there are more than this many places.
const READ_ALONE: usize = 16;

/// One settlement value for the append that publishes a guarded lane edit.
pub struct StagedReactionLanes {
    pub roots: RowDeadlineRoots,
    pub armed: Vec<RowDeadlineTimer>,
    pub ended: Vec<RowDeadlineTimer>,
}

/// The signed history that says what a lane owes.
#[async_trait::async_trait]
pub trait LaneHistory: Send + Sync {
    /// The newest work after the frontier of `lane`, whose wake has observed the commit `observed`.
    async fn newest_work(
        &self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, observed: Version,
    ) -> Result<Option<LaneWork<WriterChangeCursor>>>;
}

/// The history that a lane edit is checked against.
#[async_trait::async_trait]
pub trait LaneCursors: LaneHistory {
    /// Refuses a cursor that names no owed prefix of `lane`.
    async fn require_cursor(&self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, through: WriterChangeCursor) -> Result<()>;
}

/// The pending lanes of one enrollment by the key of their place's progress. A wake of an older layout has no lane in this one
/// and is `None`.
type WaitingLanes = BTreeMap<Vec<u8>, BTreeSet<Option<u32>>>;

struct WaitingPage {
    waiting: WaitingLanes,
    resume: Option<Vec<u8>>,
    _charge: Arc<rtdb_budget::memory::MemoryReservation>,
}

/// The lowest version that the pending lanes read so far stand at.
struct LaneHold {
    origin: LaneOrigin,
    floor: Version,
    held: Option<Version>,
}

impl LaneHold {
    /// Whether the search goes on, since no lane at or below the floor can hold more.
    fn above(&self) -> bool { lanes_step::above_floor(self.held.map(|held| held.0), self.floor.0) }

    fn take(&mut self, layout: Layout, lanes: &BTreeSet<Option<u32>>, progress: &LaneProgress<WriterChangeCursor>) -> Result<()> {
        for start in lanes {
            let after = match start {
                Some(start) => progress.lane(layout, *start)
                    .ok_or_else(|| invalid("A keyed reaction wake names no lane of its layout"))?.retained_after(),
                None => progress.retained_after(),
            };
            let after = self.origin.holds_after(after).version();
            self.held = Some(Version(lanes_step::lower_hold(self.held.map(|held| held.0), after.0)));
        }
        Ok(())
    }

    /// Takes the lanes of `waiting`, whose places all stand at `progress`, while the search goes on.
    fn take_each(&mut self, layout: Layout, waiting: &WaitingLanes, progress: &LaneProgress<WriterChangeCursor>) -> Result<()> {
        for lanes in waiting.values() {
            if !self.above() { break; }
            self.take(layout, lanes, progress)?;
        }
        Ok(())
    }
}

impl RowDeadlineIndex<'_> {
    pub(super) async fn stored_reaction_progress(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, at: Version,
    ) -> Result<Option<LaneProgress<WriterChangeCursor>>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let key = progress_key(self.progress_place(address)?);
        let rows = rtdb_cow_tree::scan(&self.pages, &root, key.clone()..strictly_after(key), self.memory).await?;
        let Some(row) = rows.first() else { return Ok(None); };
        decoded_progress(&row.value, at).map(Some)
    }

    async fn write_reaction_progress(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, progress: &LaneProgress<WriterChangeCursor>,
    ) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let slots = self.apply_slots(roots.slots, root.as_ref(), BTreeMap::from([
            (progress_key(self.progress_place(address)?), Some(encode_value(PROGRESS_FORMAT, progress)?)),
        ]), None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// Where the lanes of each place with a wake among `slots` start in a child that is born at `birth`. The wake of the whole
    /// enrollment has no lane and stays as it is.
    pub(super) async fn inherited_places(
        &self, source: RowDeadlineRoots, enrollment: &AdmittedInterest, slots: &BTreeMap<RowAddress, Slots>, birth: Version,
    ) -> Result<Vec<(ReactionAddress, LaneProgress<WriterChangeCursor>)>> {
        let Some(layout) = enrollment.layout() else { return Ok(Vec::new()); };
        let mut waiting = BTreeMap::<_, BTreeSet<_>>::new();
        let of_place = |row: &RowAddress| !ReactionAddress::is_of_enrollment(&row.row_key);
        for (row, _) in slots.iter().filter(|(row, slots)| of_place(row) && slots.get(REACTION_PURPOSE).is_some()) {
            let (place, lane) = ReactionAddress::waiting_lane(row, layout).ok_or_else(|| invalid("A keyed reaction has a wake without a lane"))?;
            waiting.entry(place).or_default().insert(lane);
        }
        let mut places = Vec::with_capacity(waiting.len());
        for (place, lanes) in waiting {
            let progress = match self.stored_reaction_progress(source, &place, birth).await? {
                Some(progress) => progress,
                None => self.initial_progress(source, enrollment).await?,
            };
            places.push((place, progress.taken_over(layout, &lanes, birth)));
        }
        Ok(places)
    }

    /// Writes where the lanes of `places` start in this child, which is born at `birth`.
    pub(super) async fn stage_inherited_places(
        &self, child: RowDeadlineRoots, places: &[(ReactionAddress, LaneProgress<WriterChangeCursor>)], birth: Version,
    ) -> Result<RowDeadlineRoots> {
        if places.is_empty() { return Ok(child); }
        let mut edits = BTreeMap::new();
        for (place, progress) in places {
            if !progress.validates(birth) { return Err(invalid("An inherited lane starts at an invalid frontier")); }
            edits.insert(progress_key(self.progress_place(place)?), Some(encode_value(PROGRESS_FORMAT, progress)?));
        }
        let root = self.pages.root(child.slots).await?;
        let slots = self.apply_slots(child.slots, root.as_ref(), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..child })
    }

    pub(super) async fn initial_progress(&self, roots: RowDeadlineRoots, enrollment: &AdmittedInterest) -> Result<LaneProgress<WriterChangeCursor>> {
        let first = enrollment.enrolled_at.0.checked_sub(1).ok_or_else(|| invalid("Invalid reaction enrollment version"))?;
        let origin = self.lane_origin(roots).await?;
        Ok(LaneProgress::new(WriterChangeCursor::commit(origin.initial_after(Version(first)))))
    }

    pub(super) async fn keyed_at(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Option<Digest>, at: Version,
    ) -> Result<(AdmittedInterest, KeySelector, Layout)> {
        let (place, id) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let entry = self.reaction_enrollment(roots, id).await?.ok_or_else(|| invalid("The reaction is not enrolled"))?;
        if let Some(principal) = principal { entry.require_principal(principal)?; }
        let (Some(keyed), Some(layout)) = (entry.interest.keyed(), entry.layout()) else {
            return Err(invalid("The reaction is not enrolled for keyed Changes"));
        };
        let key = keyed.key().clone();
        let same_table = entry.interest.table.table_ref() == address.row().table;
        let admitted = entry.interest.members.as_ref().map(|members| members.admits(place));
        if !lanes_step::enrolled(same_table, admitted, layout.generation.0, at.0) {
            return Err(invalid("The lane is outside its reaction enrollment"));
        }
        Ok((entry, key, layout))
    }

    /// The progress that a lane of `entry` starts from.
    async fn started_progress(
        &self, roots: RowDeadlineRoots, entry: &AdmittedInterest, start: LaneStart<LaneProgress<WriterChangeCursor>>,
    ) -> Result<LaneProgress<WriterChangeCursor>> {
        match start {
            LaneStart::Stored(progress) => Ok(progress),
            LaneStart::Enrollment => self.initial_progress(roots, entry).await,
            LaneStart::Lost => Err(invalid("A keyed reaction wake has no place progress")),
        }
    }

    /// The first posting materializes progress in the same reservation that arms its lane.
    pub async fn stage_reaction_observation(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest, at: Version,
    ) -> Result<(RowDeadlineRoots, Layout)> {
        let (entry, _, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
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
        let (entry, key, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
        let progress = match self.stored_reaction_progress(roots, address, at).await? {
            Some(progress) => progress,
            None => self.initial_progress(roots, &entry).await?,
        };
        let lane = progress.guarded(layout, guard)?;
        Ok((key, lane))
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
        let (entry, key, layout) = self.keyed_at(roots, address, Some(principal), at).await?;
        let stored = self.stored_reaction_progress(roots, address, at).await?;
        let pending = stored.is_none() && self.reaction_firing_slot(roots, firing).await?.is_some();
        let progress = self.started_progress(roots, &entry, lanes_step::lane_start(stored, pending)).await?;
        let lane = firing.current_lane(layout, &progress)?;
        Ok(ReactionLaneLookup { key, lane })
    }

    /// Stage an exact firing check or advance with the caller's effects under the common append reservation.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_reaction_lane(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, principal: Digest,
        commit: LaneCommit<WriterChangeCursor>, at: Version, target: DueTarget,
        history: &dyn LaneCursors,
    ) -> Result<StagedReactionLanes> {
        let predecessor = at.previous().ok_or_else(|| invalid("Invalid reaction lane version"))?;
        let (entry, key, layout) = self.keyed_at(roots, address, Some(principal), predecessor).await?;
        let (guard, _) = commit.firing();
        if !lanes_step::current_layout(guard.layout_generation.0, layout.generation.0) { return Err(stale_layout()); }
        let lane_address = address.lane(layout.generation, guard.start);
        let pending = self.slots(roots, lane_address.row()).await?;
        let slot = pending.get(REACTION_PURPOSE);
        let stored = self.stored_reaction_progress(roots, address, predecessor).await?;
        let prior = self.started_progress(roots, &entry, lanes_step::lane_start(stored, slot.is_some())).await?;
        let (lane, moved) = LanePublication::judge(layout, &prior, commit, at, &pending)?;
        history.require_cursor(&key, &lane, commit.through()).await?;
        let Some(moved) = moved else {
            return Ok(StagedReactionLanes { roots, armed: Vec::new(), ended: Vec::new() });
        };
        let newest = history.newest_work(&key, moved.lane(), moved.observed()).await?;
        let decision = moved.publish(newest)?;
        let armed = decision.successor.get(REACTION_PURPOSE)
            .map(|slot| timer(target, lane_address.row(), slot)).into_iter().collect();
        let ended = slot.map(|slot| timer(target, lane_address.row(), slot)).into_iter().collect();
        let roots = self.stage_rows(roots, BTreeMap::from([(lane_address.row().clone(), decision.successor)])).await?;
        let roots = self.write_reaction_progress(roots, address, &decision.progress).await?;
        let roots = self.record_reaction_cut(roots, at).await?;
        Ok(StagedReactionLanes { roots, armed, ended })
    }

    /// Stage the firing gate's retirement of one keyed lane edit's refused sources in its frameless refused entry.
    /// The lane guard moves to `at`, the slot stays pending and no frontier or timer changes. Replay folds the same
    /// recorded retirement and never re-observes the authority that justified it.
    pub async fn stage_reaction_retirement(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, retirement: &LaneRetirement<WriterChangeCursor>, at: Version,
    ) -> Result<RowDeadlineRoots> {
        let predecessor = at.previous().ok_or_else(|| invalid("Invalid reaction lane version"))?;
        let (_, _, layout) = self.keyed_at(roots, address, None, predecessor).await?;
        if !lanes_step::current_layout(retirement.lane.layout_generation.0, layout.generation.0) { return Err(stale_layout()); }
        let lane_address = address.lane(layout.generation, retirement.lane.start);
        let slot = self.slots(roots, lane_address.row()).await?.get(REACTION_PURPOSE);
        let prior = self.stored_reaction_progress(roots, address, predecessor).await?
            .ok_or_else(|| invalid("A retired keyed reaction wake has no place progress"))?;
        let progress = LanePublication::retire(layout, &prior, retirement, at, slot)?;
        let roots = self.write_reaction_progress(roots, address, &progress).await?;
        self.record_reaction_cut(roots, at).await
    }

    /// Reconcile one superseded armed or fired event against the exact captured head.
    /// The caller publishes this root by CAS and retries from the winning head on displacement.
    pub async fn stage_reaction_conversion(
        &self, roots: RowDeadlineRoots, firing: &ReactionFiring, at: Version, target: DueTarget,
        history: &dyn LaneHistory,
    ) -> Result<Option<StagedReactionLanes>> {
        let old_address = firing.lane_address();
        let pending = self.slots(roots, old_address.row()).await?;
        let Some(old) = firing.exact_slot(pending.get(REACTION_PURPOSE)) else { return Ok(None); };
        let address = firing.address();
        let (_, key, layout) = self.keyed_at(roots, address, None, at).await?;
        if !firing.is_superseded_by(layout) { return Ok(None); }
        let progress = self.stored_reaction_progress(roots, address, at).await?
            .ok_or_else(|| invalid("A superseded reaction wake has no place progress"))?;
        let mut rows = BTreeMap::from([(old_address.row().clone(), Slots::default())]);
        let mut armed = Vec::new();
        for lane in ReactionFiring::conversion_lanes(layout, &progress) {
            let Some(work) = history.newest_work(&key, &lane, observed_through(&pending)).await? else { continue; };
            let wake = firing.conversion_wake(layout, &lane, work, at)?;
            let mut slots = self.slots(roots, &wake.row).await?;
            if let Some(next) = wake.observe(&mut slots)? {
                armed.push(timer(target, &wake.row, Slot::Armed(next)));
            }
            rows.insert(wake.row, slots);
        }
        let roots = self.stage_rows(roots, rows).await?;
        Ok(Some(StagedReactionLanes { roots, armed, ended: vec![timer(target, old_address.row(), old)] }))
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
            if !lanes_step::keyed_wake(fired.role == REACTION_PURPOSE, ReactionAddress::lane_parts(&fired.row.row_key).is_some()) {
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

    pub(super) async fn withdraw_reaction_lanes(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<RowDeadlineRoots> {
        let roots = self.withdraw_member_progress(roots, id).await?;
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots); };
        let mut edits = TreeEdits::new();
        rtdb_cow_tree::visit_prefix(&self.pages, &root, progress_prefix(id), self.memory, |row| {
            edits.insert(row.key, None);
            Ok(true)
        }).await?;
        let slots = self.apply_slots(roots.slots, Some(&root), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// Moves each lane of `starts` at one place up to the commit `at` that wakes it, where the lane owed nothing before. The caller
    /// found no wake in their slots. A lane whose place still has a wake of an older layout can owe what that one stands for, so
    /// it stays. `goes_on_from` says from which version a lane at the given one goes on, or `None` where it has to stay.
    pub async fn stage_idle_lanes(
        &self, roots: RowDeadlineRoots, address: &ReactionAddress, starts: &BTreeSet<u32>, at: Version,
        goes_on_from: impl Fn(Version) -> Option<Version>,
    ) -> Result<RowDeadlineRoots> {
        let (entry, _, layout) = self.keyed_at(roots, address, None, at).await?;
        let Some(stored) = self.stored_reaction_progress(roots, address, at).await? else {
            return Err(invalid("A keyed reaction wake has no place progress"));
        };
        let mut progress = stored.clone();
        for &start in starts {
            let lane = progress.lane(layout, start).ok_or_else(|| invalid("A keyed reaction wake names no lane of its layout"))?;
            if lanes_step::moved_by(lane.guard().revised_at.0, at.0) { continue; }
            let known = lanes_step::known_from(lane.retained_after().version().0, entry.enrolled_at.0);
            let Some(through) = goes_on_from(Version(known)) else { continue; };
            progress = progress.passed(&lane, WriterChangeCursor::commit(through));
        }
        if progress == stored || self.superseded_wake(roots, &entry, layout, address).await? { return Ok(roots); }
        self.write_reaction_progress(roots, address, &progress).await
    }

    /// Whether a wake of an older layout is still pending at the place of `address`.
    async fn superseded_wake(
        &self, roots: RowDeadlineRoots, entry: &AdmittedInterest, layout: Layout, address: &ReactionAddress,
    ) -> Result<bool> {
        if !lanes_step::divided_again(layout.generation.0, entry.enrolled_at.0) { return Ok(false); }
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(false); };
        let id = entry.interest.id;
        let (start, end) = (ReactionAddress::lane_prefix(id), ReactionAddress::layout_prefix(id, layout.generation));
        let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
        let older = RowRange { table: Some(&address.row().table), start: &start, end: Some(&end) }.fired_keys();
        let mut found = false;
        rtdb_cow_tree::visit(&self.pages, &root, older, self.memory, |row| {
            let (row, slots): (RowAddress, Slots) = decode_value(super::ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            let same_place = ReactionAddress::parts(&row.row_key).map(|(pending, _)| pending == place);
            found = lanes_step::waits_here(slots.get(REACTION_PURPOSE).is_some(), same_place);
            Ok(!found)
        }).await?;
        Ok(found)
    }

    /// The durable R62 hold at this committed root: the lowest version that a keyed lane with a pending wake stands at.
    ///
    /// A lane without one owes nothing, so it holds nothing, however far it lies behind. The commit that wakes it next moves it
    /// up ([`Self::stage_idle_lanes`]). A wake of an older layout stands for its whole place until it is converted.
    /// A lane that a birth left below it holds from the birth.
    /// The search ends at the first lane that does not stand above `floor`, since no lower one can hold more.
    pub async fn reaction_history_after(&self, roots: RowDeadlineRoots, at: Version, floor: Version) -> Result<Option<Version>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(None); };
        let mut hold = LaneHold { origin: self.lane_origin(roots).await?, floor, held: None };
        for enrollment in self.reaction_enrollments(roots).await? {
            let Some(layout) = enrollment.layout() else { continue; };
            let mut after = None;
            while hold.above() {
                let single = after.is_none();
                let mut page = self.waiting_lanes(&root, &enrollment, layout, after.take()).await?;
                if page.waiting.is_empty() { break; }
                // Never scan the whole enrollment per page. When paging, read only the named places.
                let scan = (single && page.resume.is_none() && !lanes_step::reads_alone(page.waiting.len(), READ_ALONE))
                    .then_some(enrollment.interest.id);
                self.hold_stored(&root, scan, layout, at, &mut page.waiting, &mut hold).await?;
                // Without stored progress the lane holds from the start of the enrollment.
                if lanes_step::search_on(hold.above(), page.waiting.len()) {
                    let initial = self.initial_progress(roots, &enrollment).await?;
                    hold.take_each(layout, &page.waiting, &initial)?;
                }
                let Some(next) = page.resume else { break; };
                after = Some(next);
            }
            if !hold.above() { break; }
        }
        Ok(hold.held)
    }

    /// Holds the lanes of `waiting` whose place has stored progress, and leaves the others there.
    async fn hold_stored(
        &self, root: &RootRef, scan: Option<Uuid>, layout: Layout, at: Version, waiting: &mut WaitingLanes, hold: &mut LaneHold,
    ) -> Result<()> {
        let Some(id) = scan else {
            for (key, lanes) in std::mem::take(waiting) {
                let row = rtdb_cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key.clone()), self.memory).await?;
                match row.first() {
                    Some(row) if hold.above() => hold.take(layout, &lanes, &decoded_progress(&row.value, at)?)?,
                    Some(_) => {}
                    None => { waiting.insert(key, lanes); }
                }
            }
            return Ok(());
        };
        rtdb_cow_tree::visit_prefix(&self.pages, root, progress_prefix(id), self.memory, |row| {
            if let Some(lanes) = waiting.remove(&row.key) { hold.take(layout, &lanes, &decoded_progress(&row.value, at)?)?; }
            Ok(lanes_step::search_on(hold.above(), waiting.len()))
        }).await?;
        Ok(())
    }

    /// The pending wakes of one keyed enrollment.
    async fn waiting_lanes(
        &self, root: &RootRef, enrollment: &AdmittedInterest, layout: Layout, after: Option<Vec<u8>>,
    ) -> Result<WaitingPage> {
        let table = enrollment.interest.table.table_ref();
        let (start, end) = rtdb_value::index_key::prefix_range(ReactionAddress::lane_prefix(enrollment.interest.id));
        let range = RowRange { table: Some(&table), start: &start, end: (!end.is_empty()).then_some(end.as_slice()) };
        let mut waiting = WaitingLanes::new();
        let mut charge = self.memory.reserve(0)?;
        let mut keys = range.fired_keys();
        if let Some(after) = after { keys.start = after; }
        let mut count = 0;
        let mut resume = None;
        rtdb_cow_tree::visit(&self.pages, root, keys, self.memory, |entry| {
            let (row, slots): (RowAddress, Slots) = decode_value(super::ROW_DEADLINE_SLOT_FORMAT, &entry.value)?;
            if slots.get(REACTION_PURPOSE).is_none() { return Ok(true); }
            let (_, _, generation, start) = ReactionAddress::lane_parts(&row.row_key)
                .filter(|(_, id, ..)| *id == enrollment.interest.id)
                .ok_or_else(|| invalid("The reaction slot differs from its enrollment key"))?;
            let charged = Arc::get_mut(&mut charge).ok_or_else(|| invalid("Another holder shares the reservation of the pending lanes"))?;
            charged.extend(WAITING_LANE_BYTES)?;
            let address = ReactionAddress::try_from(row).map_err(invalid)?;
            waiting.entry(progress_key(self.progress_place(&address)?)).or_default()
                .insert(lanes_step::lane_in_layout(generation.0, layout.generation.0, start));
            count += 1;
            if count == WAKE_PAGE {
                resume = Some(strictly_after(entry.key));
                return Ok(false);
            }
            Ok(true)
        }).await?;
        Ok(WaitingPage { waiting, resume, _charge: charge })
    }

    async fn lane_origin(&self, roots: RowDeadlineRoots) -> Result<LaneOrigin> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(LaneOrigin::default()); };
        let rows = rtdb_cow_tree::scan_prefix(&self.pages, &root, KeyNamespace::ReactionLaneOrigin.key(), self.memory).await?;
        rows.first().map(|row| decode_value(ORIGIN_FORMAT, &row.value)).transpose()
            .map(Option::unwrap_or_default)
    }

    pub(super) async fn fork_reaction_origin(&self, child: RowDeadlineRoots, at: Version) -> Result<RowDeadlineRoots> {
        if self.reaction_enrollments(child).await?.iter().all(|entry| entry.layout().is_none()) { return Ok(child); }
        let base = self.pages.root(child.slots).await?;
        let edits = BTreeMap::from([
            (KeyNamespace::ReactionLaneOrigin.key(), Some(encode_value(ORIGIN_FORMAT, &LaneOrigin::at_birth(at))?)),
        ]);
        let slots = self.apply_slots(child.slots, base.as_ref(), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..child })
    }

    pub(super) async fn edit_reaction_lanes(
        &self, roots: RowDeadlineRoots, historical: RowDeadlineRoots, marker: Version, edits: &mut TreeEdits,
    ) -> Result<()> {
        let range = KeyNamespace::ReactionLaneProgress.key()..KeyNamespace::ReactionLaneProgress.end();
        self.rewind_range(roots, historical, range, edits, |value| {
            let progress: LaneProgress<WriterChangeCursor> = decode_value(PROGRESS_FORMAT, value)?;
            if !progress.validates(marker) { return Err(invalid("Invalid checkpointed reaction progress")); }
            Ok(())
        }).await?;
        for mut entry in self.reaction_enrollments(historical).await? {
            if entry.layout().is_some() {
                entry.reopen(marker);
                edit_reaction_layout(entry, edits)?;
            }
        }
        Ok(())
    }
}

fn decoded_progress(value: &[u8], at: Version) -> Result<LaneProgress<WriterChangeCursor>> {
    let progress: LaneProgress<WriterChangeCursor> = decode_value(PROGRESS_FORMAT, value)?;
    if !progress.validates(at) {
        return Err(invalid("The stored reaction progress has an invalid frontier or revision"));
    }
    Ok(progress)
}

fn progress_prefix(id: Uuid) -> Vec<u8> {
    let mut key = KeyNamespace::ReactionLaneProgress.key();
    lanes_step::extend_key(&mut key, id.as_bytes());
    key
}

fn progress_key((id, place): (Uuid, Iid)) -> Vec<u8> {
    let mut key = progress_prefix(id);
    lanes_step::extend_key(&mut key, &place.0);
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
    use crate::RestoredDeadlines;
    use rtdb_budget::memory::MemoryBudget;
    use crate::DeadlineStore;
    use rtdb_store::register::Db;
    use rtdb_typed::{changes::lanes::LaneCount, model::TableName, submit::reaction::ReactionInterest};
    use rtdb_value::{error::{ConflictKind, Kind}, timestamp::Timestamp};

    struct Fixture {
        store: DeadlineStore,
        memory: Arc<MemoryBudget>,
        address: ReactionAddress,
        interest: ReactionInterest,
    }

    /// A history that owes this one change.
    struct Owes(Option<(u32, WriterChangeCursor)>);

    #[async_trait::async_trait]
    impl LaneHistory for Owes {
        async fn newest_work(
            &self, _: &KeySelector, lane: &Lane<WriterChangeCursor>, _: Version,
        ) -> Result<Option<LaneWork<WriterChangeCursor>>> {
            Ok(self.0.filter(|(hash, receipt)| lane.owes_receipt(*hash, *receipt)).map(|(hash, receipt)| LaneWork::Change(hash, receipt)))
        }
    }

    #[async_trait::async_trait]
    impl LaneCursors for Owes {
        async fn require_cursor(&self, _: &KeySelector, _: &Lane<WriterChangeCursor>, _: WriterChangeCursor) -> Result<()> { Ok(()) }
    }

    const OWNER: Digest = [3; 32];
    const RIGHT: u32 = 1 << 31;

    impl Fixture {
        fn new() -> Self {
            let table = TableName::new("app", "jobs").unwrap();
            let id = Uuid::from_u128(2);
            Self {
                store: DeadlineStore::in_memory(),
                memory: MemoryBudget::new(1 << 22),
                address: ReactionAddress::new(table.table_ref(), b"queue", id).unwrap(),
                interest: ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, LaneCount::try_from(2).unwrap()).unwrap(),
            }
        }

        fn index(&self, db: u128) -> RowDeadlineIndex<'_> {
            RowDeadlineIndex::new(&self.store, &self.memory, "cell", Db(Uuid::from_u128(db)))
                .with_lineage(&rtdb_keys::memory::lineage_keys())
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
    async fn a_full_rewind_commits_each_tree_once_and_keeps_the_exact_reaction_cut() {
        use rtdb_history::row_deadline::{Armed, Edit, RowAddress, restored_deadline_event_id};
        use rtdb_typed::submit::reaction::ReactionDebtSelection;
        use rtdb_value::coord::{Cut, TimedCut};

        let f = Fixture::new();
        let index = f.index(1);
        let roots = f.enroll(&index).await;
        let wake = Uuid::from_u128(10);
        let (roots, firing) = f.arm(&index, roots, Version(2), RIGHT, Version(3), wake).await;
        let historical = index.record_reaction_cut(roots, Version(3)).await.unwrap();
        let old_lane = firing.lane_address().row().clone();
        let row = RowAddress { table: old_lane.table.clone(), row_key: b"ordinary".to_vec() };
        let row_arming = |id| Armed { event_id: Uuid::from_u128(id), at_micros: 5 };
        let mut slots = Slots::default();
        for (role, armed) in [("early", row_arming(11)), ("late", row_arming(12))] {
            slots.edit(role, Edit::Set { at_micros: armed.at_micros }, || armed.event_id).unwrap();
        }
        let roots = index.stage_rows(historical, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (roots, retained) = index.stage_fire(roots, row.clone(), "early", row_arming(11).event_id, 7).await.unwrap().unwrap();
        let (roots, _) = index.stage_fire(roots, row.clone(), "late", row_arming(12).event_id, 40).await.unwrap().unwrap();
        let (roots, _) = index.stage_fire(roots, old_lane.clone(), REACTION_PURPOSE, wake, 40).await.unwrap().unwrap();
        let newer = LaneProgress::new(WriterChangeCursor::commit(Version(5)));
        let roots = index.write_reaction_progress(roots, &f.address, &newer).await.unwrap();
        let roots = index.stage_repartition(roots, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(6)).await.unwrap();
        let roots = index.record_reaction_cut(roots, Version(6)).await.unwrap();
        let root_count = || async {
            f.store.objects().list(&index.pages.prefix, None, 1000).await.unwrap().into_items().into_iter()
                .filter(|key| key.contains("/roots/")).count()
        };
        let before = root_count().await;
        let folded = BTreeMap::from([(row.clone(), BTreeMap::from([
            ("early".to_owned(), row_arming(11)), ("late".to_owned(), row_arming(12)),
        ]))]);
        let cut = TimedCut { basis: Cut::new(Uuid::from_u128(1).into_bytes(), 3), system_time: Timestamp(10) };
        let marker = Version(9);
        let rewind = RestoredDeadlines { folded: folded.into(), cut, marker, witnessed_upper: Timestamp(45) };
        let (rewound, restored) = index.stage_rewind(roots, rewind.clone()).await.unwrap();

        assert_eq!(root_count().await, before + 2);
        assert_eq!(index.all_slots(rewound).await.unwrap(), restored);
        assert_eq!(restored.len(), 2);
        let new_lane = f.address.lane(marker, RIGHT).row().clone();
        assert!(!restored.contains_key(&old_lane));
        assert_eq!(restored[&new_lane].get(REACTION_PURPOSE).unwrap().schedule().event_id,
            restored_deadline_event_id(wake, marker.0, 3));
        assert_eq!(restored[&row].get("early"), Some(Slot::FiredPending(retained.slot)));
        assert_eq!(restored[&row].get("late").unwrap().schedule().event_id,
            restored_deadline_event_id(row_arming(12).event_id, marker.0, 3));
        let mut fired = Vec::new();
        index.visit_fired(rewound.fired, RowRange { table: None, start: b"", end: None }, None, |row| {
            fired.push(row);
            Ok(true)
        }).await.unwrap();
        assert_eq!(fired, [retained]);

        assert_eq!(index.reaction_layout(rewound, f.interest.id, OWNER).await.unwrap(),
            Layout { generation: marker, count: LaneCount::try_from(2).unwrap() });
        let guard = LaneGuard { start: RIGHT, revised_at: marker, layout_generation: marker };
        let (_, lane) = index.open_reaction_lane(rewound, &f.address, OWNER, marker, guard).await.unwrap();
        assert_eq!(lane.retained_after(), WriterChangeCursor::commit(Version(1)));
        let debt = ReactionDebtSelection::new(row.table.clone(), b"queue", f.interest.id).unwrap();
        let debt = index.reaction_debt(rewound, &debt).await.unwrap();
        assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (1, 0, Some(0)));

        let (version, checkpoint) = index.reaction_cut(rewound, marker).await.unwrap().unwrap();
        assert_eq!(version, marker);
        assert_eq!(checkpoint.slots, rewound.slots);
        assert_eq!(index.reaction_cut(rewound, Version(3)).await.unwrap(),
            index.reaction_cut(historical, Version(3)).await.unwrap());
        assert_eq!(index.stage_rewind(rewound, rewind).await.unwrap(), (rewound, restored));
        assert_eq!(root_count().await, before + 2);

        let trimmed = index.trim_reaction_cuts_below(rewound, marker).await.unwrap();
        assert!(index.reaction_cut(trimmed, Version(8)).await.unwrap().is_none());
        let next = index.stage_rows(trimmed, BTreeMap::from([(new_lane.clone(), Slots::default())])).await.unwrap();
        let moved = RowDeadlineIndex::new(&f.store, &f.memory, "cell", Db(Uuid::from_u128(1)));
        let (_, checkpoint) = moved.reaction_cut(next, marker).await.unwrap().unwrap();
        assert_eq!(checkpoint.slots, trimmed.slots);
        assert!(moved.slots(next, &new_lane).await.unwrap().is_empty());
        assert!(moved.slots(checkpoint, &new_lane).await.unwrap().get(REACTION_PURPOSE).is_some());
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
            lane: LaneGuard { start: 0, layout_generation: Version(2), revised_at: Version(2) }, firing: left.event(), through, lost: None,
        }, Version(96), DueTarget::Unsharded, &Owes(None)).await.unwrap();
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
        let boundary = Uuid::from_u128(10);
        let (four, current) = f.arm(&index, four, Version(99), RIGHT, Version(99), boundary).await;
        let newest = &Owes(Some((RIGHT, WriterChangeCursor::event(Version(92), [3; 32]))));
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
    async fn only_a_lane_with_a_pending_wake_holds_history_and_the_wake_moves_an_idle_lane_up() {
        let f = Fixture::new();
        let index = f.index(1);
        let held = |roots, floor| index.reaction_history_after(roots, Version(100), Version(floor));
        let enrolled = f.enroll(&index).await;
        assert_eq!(held(enrolled, 0).await.unwrap(), None, "an enrollment without a wake holds nothing");

        let at = Version(92);
        let right = BTreeSet::from([RIGHT]);
        let (roots, _) = index.stage_reaction_observation(enrolled, &f.address, OWNER, at).await.unwrap();
        assert_eq!(index.stage_idle_lanes(roots, &f.address, &right, at, |_| None).await.unwrap(), roots);
        let (stayed, _) = f.arm(&index, roots, Version(2), RIGHT, at, Uuid::from_u128(9)).await;
        assert_eq!(held(stayed, 0).await.unwrap(), Some(Version(1)), "a lane that could not go on holds from where it stood");

        let moved = index.stage_idle_lanes(roots, &f.address, &right, at, |after| {
            assert_eq!(after, Version(2), "the enrollment knew its own commit");
            Some(Version(91))
        }).await.unwrap();
        assert_eq!(held(moved, 0).await.unwrap(), None);
        let (moved, firing) = f.arm(&index, moved, Version(2), RIGHT, at, Uuid::from_u128(9)).await;
        assert_eq!(held(moved, 0).await.unwrap(), Some(Version(91)), "the idle lane beside it holds nothing");
        let woken = index.reaction_firing_lane(moved, &firing, OWNER, at).await.unwrap().lane;
        assert_eq!((woken.retained_after(), woken.guard().revised_at), (WriterChangeCursor::commit(Version(91)), Version(2)),
            "no host edited the lane");

        // The wake of the older layout is of a lane that the new one merges, so it holds for its place and nothing passes it.
        let merged = index.stage_repartition(moved, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(93)).await.unwrap();
        assert_eq!(held(merged, 0).await.unwrap(), Some(Version(1)));
        let kept = index.stage_idle_lanes(merged, &f.address, &BTreeSet::from([0]), Version(95), |_| Some(Version(94))).await.unwrap();
        assert_eq!(kept, merged);

        let recorded = index.record_reaction_cut(moved, at).await.unwrap();
        let child = f.index(4);
        let born = child.stage_fork_reactions(&index.inherited(recorded, at, Version(0)).await.unwrap(), [4; 32]).await.unwrap();
        assert!(child.reaction_enrollment(born, f.interest.id).await.unwrap().is_some());
        assert_eq!(child.reaction_history_after(born, at, Version(0)).await.unwrap(), Some(at), "an inherited wake holds nothing of the parent");
        let idle = child.stage_fork_reactions(&index.inherited(recorded, Version(2), Version(0)).await.unwrap(), [4; 32]).await.unwrap();
        assert_eq!(child.reaction_history_after(idle, at, Version(0)).await.unwrap(), None, "an inherited enrollment holds nothing");
    }

    #[tokio::test]
    async fn a_birth_keeps_the_wake_and_the_cursor_of_each_lane_that_owes_a_change() {
        /// A history that can name nothing of what the wake has seen.
        struct Loses;

        #[async_trait::async_trait]
        impl LaneHistory for Loses {
            async fn newest_work(
                &self, _: &KeySelector, _: &Lane<WriterChangeCursor>, observed: Version,
            ) -> Result<Option<LaneWork<WriterChangeCursor>>> { Ok(Some(LaneWork::Lost(observed))) }
        }

        let f = Fixture::new();
        let index = f.index(1);
        let enrolled = f.enroll(&index).await;
        let event = Uuid::from_u128(9);
        let (parent, owed) = f.arm(&index, enrolled, Version(2), RIGHT, Version(3), event).await;
        let parent = index.record_reaction_cut(parent, Version(3)).await.unwrap();
        let (birth, child) = (Version(5), f.index(4));
        let born = async |parent| {
            let inherited = index.inherited(parent, birth, Version(0)).await.unwrap();
            let stored = crate::InheritedDeadlines::decode(&inherited.encode().unwrap()).unwrap();
            assert_eq!(stored, inherited);
            child.stage_fork_reactions(&stored, [4; 32]).await.unwrap()
        };

        let roots = born(parent).await;
        let row = f.address.lane(birth, RIGHT).row().clone();
        let wake = child.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE).expect("the wake is inherited").schedule().event_id;
        assert_ne!(wake, event);
        let firing = ReactionFiring::new(row.table.clone(), &row.row_key, wake).unwrap();
        let waiting = child.reaction_firing_lane(roots, &firing, OWNER, birth).await.unwrap().lane;
        assert_eq!((waiting.retained_after(), waiting.guard().revised_at), (WriterChangeCursor::commit(Version(1)), birth));
        let idle = LaneGuard { start: 0, revised_at: birth, layout_generation: birth };
        let (_, idle) = child.open_reaction_lane(roots, &f.address, OWNER, birth, idle).await.unwrap();
        assert_eq!(idle.retained_after(), WriterChangeCursor::commit(birth), "a lane without a wake owes nothing");

        // The parent took a new layout, and the wake of the old one was not converted yet.
        let merged = index.stage_repartition(parent, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(4)).await.unwrap();
        let roots = born(index.record_reaction_cut(merged, Version(4)).await.unwrap()).await;
        let row = owed.lane_address().row().clone();
        let wake = child.slots(roots, &row).await.unwrap().get(REACTION_PURPOSE).expect("the older wake is inherited").schedule().event_id;
        let firing = ReactionFiring::new(row.table, &row.row_key, wake).unwrap();
        let converted = child.stage_reaction_conversion(roots, &firing, Version(6), DueTarget::Unsharded, &Loses).await.unwrap().unwrap();
        assert_eq!(converted.armed.len(), 1);
        assert_eq!(converted.armed[0].row_key, f.address.lane(birth, 0).row().row_key);
    }

    #[tokio::test]
    async fn the_hold_is_the_lowest_of_all_pending_lanes_however_many_places_wait() {
        let mut f = Fixture::new();
        let table = f.interest.table.clone();
        let cases = [(READ_ALONE, 2), (READ_ALONE + 5, 2), (READ_ALONE + 5, 0xff), (READ_ALONE + 5, 0xffff), (READ_ALONE + 5, u128::MAX),
            (WAKE_PAGE, 3), (WAKE_PAGE + 1, 4)];
        for (db, (places, id)) in cases.into_iter().enumerate() {
            f.interest = ReactionInterest::new_keyed(
                Uuid::from_u128(id), table.clone(), None, KeySelector::RowId, LaneCount::try_from(2).unwrap(),
            ).unwrap();
            let store = f.store.clone();
            let index = RowDeadlineIndex::new(&store, &f.memory, "cell", Db(Uuid::from_u128(db as u128 + 1)))
                .with_lineage(&rtdb_keys::memory::lineage_keys());
            let mut roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), OWNER, f.interest.clone(), Version(2)).await.unwrap();
            for place in 0..places as u64 {
                f.address = ReactionAddress::new(table.table_ref(), format!("place-{place:03}").as_bytes(), f.interest.id).unwrap();
                let progress = LaneProgress::new(WriterChangeCursor::commit(Version(50 - place)));
                roots = index.write_reaction_progress(roots, &f.address, &progress).await.unwrap();
                let row = f.address.lane(Version(2), 0).row().clone();
                let mut slots = Slots::default();
                slots.observe_reaction(60, || Uuid::from_u128(u128::from(place) + 1)).unwrap();
                roots = index.stage_rows(roots, BTreeMap::from([(row, slots)])).await.unwrap();
            }
            let lowest = Version(51 - places as u64);
            assert_eq!(index.reaction_history_after(roots, Version(60), Version(0)).await.unwrap(), Some(lowest));
            let stopped = index.reaction_history_after(roots, Version(60), Version(45)).await.unwrap();
            assert!(stopped.is_some_and(|held| held <= Version(45)), "a lane at the floor in force ends the search: {stopped:?}");
        }
    }

    #[tokio::test]
    async fn a_keyed_feed_guard_requires_resampling_after_a_repartition_split_or_merge() {
        let f = Fixture::new();
        let index = f.index(1);
        let mut roots = f.enroll(&index).await;
        for (before, after, count) in [
            (Version(2), Version(3), LaneCount::try_from(4).unwrap()),
            (Version(3), Version(4), LaneCount::ONE),
        ] {
            let guard = LaneGuard { start: 0, revised_at: before, layout_generation: before };
            let (_, old_lane) = index.open_reaction_lane(roots, &f.address, OWNER, before, guard).await.unwrap();
            roots = index.stage_repartition(roots, OWNER, f.interest.id, before, count, after).await.unwrap();
            let stale = index.open_reaction_lane(roots, &f.address, OWNER, after, guard).await.unwrap_err();
            assert!(stale.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));

            let fresh = LaneGuard { start: 0, revised_at: after, layout_generation: after };
            let (_, new_lane) = index.open_reaction_lane(roots, &f.address, OWNER, after, fresh).await.unwrap();
            assert_eq!(new_lane.retained_after(), old_lane.retained_after());
            assert_eq!(new_lane.guard(), fresh);
        }
    }

    #[tokio::test]
    async fn repartitioned_forks_and_restores_use_the_selected_count_and_fresh_generation() {
        let f = Fixture::new();
        let index = f.index(1);
        let parent = f.enroll(&index).await;
        let same_id = ReactionInterest::new_keyed(f.interest.id, f.interest.table.clone(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
        let error = index.stage_reaction_enroll(parent, OWNER, same_id.clone(), Version(3)).await.unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::Conflict)));
        let parent = index.stage_repartition(parent, OWNER, f.interest.id, Version(2), LaneCount::ONE, Version(4)).await.unwrap();
        let parent = index.record_reaction_cut(parent, Version(4)).await.unwrap();
        assert_eq!(index.stage_reaction_enroll(parent, OWNER, same_id, Version(5)).await.unwrap(), parent);

        let child = f.index(4);
        for (cut, count) in [(Version(3), LaneCount::try_from(2).unwrap()), (Version(4), LaneCount::ONE)] {
            let born = child.stage_fork_reactions(&index.inherited(parent, cut, Version(0)).await.unwrap(), [4; 32]).await.unwrap();
            let layout = child.reaction_layout(born, f.interest.id, OWNER).await.unwrap();
            assert_eq!(layout, Layout { generation: cut, count });
            let guard = LaneGuard { start: 0, revised_at: cut, layout_generation: cut };
            assert_eq!(child.open_reaction_lane(born, &f.address, OWNER, cut, guard).await.unwrap().1.retained_after(),
                WriterChangeCursor::commit(cut));
            let changed = child.stage_repartition(born, OWNER, f.interest.id, cut, LaneCount::try_from(4).unwrap(), Version(cut.0 + 1)).await.unwrap();
            let after = child.reaction_layout(changed, f.interest.id, OWNER).await.unwrap();
            assert_eq!(after.generation, Version(cut.0 + 1));

            let marker = Version(9);
            let restored = index.stage_rewind(parent, RestoredDeadlines::reactions(cut, Timestamp(90), marker)).await.unwrap().0;
            assert_eq!(index.reaction_layout(restored, f.interest.id, OWNER).await.unwrap(), Layout { generation: marker, count });
            let stale = index.open_reaction_lane(restored, &f.address, OWNER, marker, guard).await.unwrap_err();
            assert!(stale.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
        }
    }
}
