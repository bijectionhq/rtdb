//! Passive row-deadline slots on an embedded database's head.

use std::{collections::{BTreeMap, BTreeSet}, ops::Deref, sync::Arc};

use rtdb_format::event::{ChangeEventOrder, change_event_key, is_writer_change_key};
use rtdb_index::read_token::TokenSealer;
use rtdb_history::row_deadline::{DEFAULT_FIRED_PAGE_SIZE, FiredKey, FiredRow, MAX_FIRED_PAGE_SIZE, REACTION_PURPOSE, RowAddress, RowRange, Slot, Slots, armings::snapshot_armings, continued_slots, ended_slot::{Slice, has_ended}, reconcile_restored_slots, restored_wake::may_have_consumed};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, IncorrectKind, Kind},
    hash::Digest,
    id::TableRef,
    place::split_key,
    time::EventOp,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use uuid::Uuid;

use rtdb_typed::{
    changes::{ChangeAction, ChangeCursor, KeySelector, KeyedSelection, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, LaneOrigin, LaneProgress, LanePublication, LaneWork, Layout, observed_through}},
    model::TableName,
    submit::{Mutation, Write, reaction::{AdmittedInterest, EnrollmentEdit, EnrollmentFiring, LayoutRead, LayoutToken, LayoutWitness, ReactionAddress, ReactionDebt, ReactionDebtAddress, ReactionDebtChange, ReactionDebtCounts, ReactionDebtSelection, ReactionDecision, ReactionFiring, ReactionLaneLookup, ReactionMutation, ReactionRegistry}},
};

use super::{ErasedAddresses, KeyedHistory, MemoryDatabase, Result, State, StoredChange, Taken, deadlines_step, sort_feed};

/// The passive deadline state of one embedded snapshot.
#[derive(Clone, Default)]
pub(super) struct DeadlineSlots {
    rows: imbl::OrdMap<RowAddress, Slots>,
    counts: imbl::OrdMap<ReactionDebtSelection, ReactionDebtCounts>,
    armed: imbl::OrdSet<(ReactionDebtSelection, i64, ReactionDebtAddress)>,
}

impl Deref for DeadlineSlots {
    type Target = imbl::OrdMap<RowAddress, Slots>;

    fn deref(&self) -> &Self::Target { &self.rows }
}

impl DeadlineSlots {
    fn reaction_debt(&self, place: &ReactionDebtSelection) -> ReactionDebt {
        let counts = self.counts.get(place).copied().unwrap_or_default();
        let earliest = if counts.has_armed() {
            let found = self.armed.range((place.clone(), i64::MIN, ReactionDebtAddress::Ordinary)..)
                .next().filter(|(selected, _, _)| selected == place).map(|(_, at, _)| *at);
            if rtdb_effects::buggify!("typed_memory.deadlines.reverify_debt_index", 150_000) {
                let scanned = self.armed.iter()
                    .filter(|(selected, _, _)| selected == place)
                    .map(|(_, at, _)| *at)
                    .min();
                debug_assert_eq!(found, scanned);
            }
            found
        } else {
            None
        };
        counts.observation(earliest).expect("the deadline state maintains its armed due index")
    }

    pub(super) fn replace(&mut self, row: RowAddress, next: Slots) {
        let empty = Slots::default();
        let before = self.rows.get(&row).unwrap_or(&empty);
        if let Some(change) = ReactionDebtChange::between(&row, before, &next) {
            Self::maintain_debt(&mut self.counts, &mut self.armed, change);
        }
        match deadlines_step::slot_map_action(next.is_empty()) {
            deadlines_step::SlotMapAction::Remove => { self.rows.remove(&row); }
            deadlines_step::SlotMapAction::Insert => { self.rows.insert(row, next); }
        }
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&RowAddress, &mut Slots) -> bool) {
        let mut kept_rows = imbl::OrdMap::new();
        for (row, slots) in self.rows.iter() {
            let before = slots.clone();
            let mut updated = slots.clone();
            let kept = keep(row, &mut updated);
            let empty = Slots::default();
            let next = if kept { &updated } else { &empty };
            if let Some(change) = ReactionDebtChange::between(row, &before, next) {
                Self::maintain_debt(&mut self.counts, &mut self.armed, change);
            }
            if kept {
                kept_rows.insert(row.clone(), updated);
            }
        }
        self.rows = kept_rows;
    }

    fn from_rows(rows: BTreeMap<RowAddress, Slots>) -> Self {
        let mut state = Self { rows: rows.into_iter().collect(), ..Self::default() };
        for (row, slots) in &state.rows {
            if let Some(change) = ReactionDebtChange::between(row, &Slots::default(), slots) {
                Self::maintain_debt(&mut state.counts, &mut state.armed, change);
            }
        }
        state
    }

    fn maintain_debt(
        counts: &mut imbl::OrdMap<ReactionDebtSelection, ReactionDebtCounts>,
        armed: &mut imbl::OrdSet<(ReactionDebtSelection, i64, ReactionDebtAddress)>,
        change: ReactionDebtChange,
    ) {
        let next = counts.get(&change.place).copied().unwrap_or_default()
            .apply(&change).expect("a reaction slot contributes to its deadline counts");
        if let Some(at) = change.before_due() {
            armed.remove(&(change.place.clone(), at, change.address));
        }
        if let Some(at) = change.after_due() {
            armed.insert((change.place.clone(), at, change.address));
        }
        match deadlines_step::slot_map_action(next.is_empty()) {
            deadlines_step::SlotMapAction::Remove => { counts.remove(&change.place); }
            deadlines_step::SlotMapAction::Insert => { counts.insert(change.place, next); }
        }
    }
}

impl MemoryDatabase {
    /// The armed and fired reaction debt of one place at the current embedded snapshot.
    pub fn reaction_debt(
        &self, place: &ReactionDebtSelection, scope: &rtdb_value::labels::ReaderScope,
    ) -> Result<ReactionDebt> {
        rtdb_typed::submit::reaction::require_read_scope(Some(scope))?;
        self.require_live()?;
        Ok(self.state.deadlines.reaction_debt(place))
    }

    /// Read and seal the current keyed enrollment for an unrestricted reader that enrolled it.
    pub fn lookup_reaction_layout(
        &self, id: Uuid, principal: Digest, scope: &rtdb_value::labels::ReaderScope,
    ) -> Result<LayoutRead> {
        rtdb_typed::submit::reaction::require_read_scope(Some(scope))?;
        self.require_live()?;
        let entry = self.state.reactions.enrollments().find(|entry| entry.interest.id == id)
            .ok_or_else(stale_lane)?;
        entry.require_principal(principal)?;
        let layout = entry.layout().ok_or_else(stale_lane)?;
        let cut = self.cut();
        let witness = LayoutWitness {
            incarnation: self.state.incarnation, observed: cut.basis.version(), principal, id, layout,
        };
        let witness = TokenSealer::new(self.id).seal::<LayoutToken>(0, &self.key, &witness.encode())?.into_bytes();
        Ok(LayoutRead { cut, layout, witness })
    }

    pub(super) fn reaction_layout(&self, id: Uuid) -> Option<(Digest, Layout)> {
        let entry = self.state.reactions.enrollments().find(|entry| entry.interest.id == id)?;
        Some((entry.principal, entry.layout()?))
    }

    /// Open a current lane by its enroller, exact place, selector and revision.
    pub fn open_reaction_lane(
        &self, principal: Digest, reaction: Uuid, selection: &KeyedSelection, guard: LaneGuard,
    ) -> Result<Lane<ChangeCursor>> {
        self.require_live()?;
        let enrollment = self.state.reactions.enrollments().find(|entry| entry.interest.id == reaction)
            .ok_or_else(stale_lane)?;
        enrollment.require_principal(principal)?;
        let table_matches = enrollment.interest.table == selection.rows().table;
        let members_admit = enrollment.interest.members.as_ref().is_none_or(|members| members.admits(selection.place()));
        if !deadlines_step::open_lane_table_and_members_admitted(table_matches, members_admit)
            || enrollment.interest.keyed().is_none_or(|keyed| keyed.key() != selection.key())
        {
            return Err(stale_lane());
        }
        let address = ReactionAddress::new(selection.rows().table.table_ref(), selection.place(), reaction).ok_or_else(stale_lane)?;
        let layout = enrollment.layout().ok_or_else(stale_lane)?;
        let lane = self.state.reaction_progress(&address, enrollment).guarded(layout, guard)?;
        if lane.range() != selection.range() { return Err(stale_lane()); }
        self.retained(lane.retained_after().version().0)?;
        Ok(lane)
    }

    /// The exact merged loss owed by this pending enrollment firing in one live snapshot.
    pub fn enrollment_loss(
        &self, firing: &EnrollmentFiring, principal: Digest, scope: &rtdb_value::labels::ReaderScope,
    ) -> Result<Version> {
        self.require_live()?;
        rtdb_typed::submit::reaction::require_read_scope(Some(scope))?;
        let entry = self.state.reactions.enrollment(firing.interest());
        firing.admit(entry, principal)?;
        Ok(firing.pending_loss(self.state.deadlines.get(firing.address().row()))?.through)
    }

    /// Reads the current lane of a pending firing from this database's current snapshot.
    pub fn reaction_lane_for_firing(
        &self, firing: &ReactionFiring, principal: Digest, scope: &rtdb_value::labels::ReaderScope,
    ) -> Result<ReactionLaneLookup<ChangeCursor>> {
        self.require_live()?;
        rtdb_typed::submit::reaction::require_read_scope(Some(scope))?;
        let slot_at = |address: &ReactionAddress| {
            self.state.deadlines.get(address.row()).and_then(|slots| slots.get(REACTION_PURPOSE))
        };
        firing.require_pending(slot_at(&firing.lane_address()))?;
        let address = firing.address();
        let (_, reaction) = ReactionAddress::parts(&address.row().row_key).ok_or_else(stale_lane)?;
        let enrollment = self.state.reactions.enrollments().find(|entry| entry.interest.id == reaction)
            .ok_or_else(stale_lane)?;
        enrollment.require_principal(principal)?;
        let key = enrollment.interest.keyed().ok_or_else(stale_lane)?.key().clone();
        let layout = enrollment.layout().ok_or_else(stale_lane)?;
        let progress = self.state.reaction_progress.get(address).ok_or_else(stale_lane)?;
        // A lane below the floor is answered too: its page says that it has expired, and its host gives the loss up by this guard.
        let lane = firing.current_lane(layout, progress)?;
        Ok(ReactionLaneLookup { key, lane })
    }

    /// The ordered Submit encoding of a cursor delivered by embedded Changes.
    pub fn writer_change_cursor(&self, cursor: ChangeCursor) -> Result<WriterChangeCursor> {
        let version = cursor.version();
        self.retained(version.0)?;
        let Some(ordinal) = cursor.ordinal() else { return Ok(WriterChangeCursor::commit(version)); };
        let index = deadlines_step::ordinal_to_feed_index(ordinal.get()).ok_or_else(stale_lane)?;
        let event = self.history[&version.0].feed.get(index).ok_or_else(stale_lane)?;
        let table = event.change.table.table_ref();
        // An erase can take the place and the series from an edit, and its receipt has to stay.
        let (place, id) = if matches!(event.change.action, ChangeAction::InstantSeries(_)) { (&[][..], &[][..]) } else {
            (event.change.place.as_slice(), event.change.id.as_slice())
        };
        let key = rtdb_value::place::row_key(place, id);
        let iid = self.row_iids.row_digest(&table, &key);
        let receipt = change_event_key(&table, ChangeEventOrder::Writer(ordinal.get()), &[&iid[..16]]);
        Ok(WriterChangeCursor::event(version, receipt))
    }

    fn embedded_cursor(&self, cursor: WriterChangeCursor) -> Result<ChangeCursor> {
        let Some(receipt) = cursor.receipt() else { return Ok(ChangeCursor::Commit(cursor.version())); };
        if !is_writer_change_key(&receipt) { return Err(stale_lane()); }
        let ordinal = std::num::NonZeroU64::new(u64::from_be_bytes(receipt[1..9].try_into().expect("writer ordinal width")))
            .ok_or_else(stale_lane)?;
        let position = ChangeCursor::Event { version: cursor.version(), ordinal };
        // The event is one of the lane's own after its frontier, and each engine that installs the record retains those.
        if self.writer_change_cursor(position)? != cursor { return Err(stale_lane()); }
        Ok(position)
    }

    fn require_lane_cursor(
        &self, address: &ReactionAddress, key: &KeySelector, lane: &Lane<ChangeCursor>, through: ChangeCursor,
    ) -> Result<()> {
        let Some(ordinal) = through.ordinal() else { return Ok(()); };
        let index = deadlines_step::ordinal_to_feed_index(ordinal.get()).ok_or_else(stale_lane)?;
        let event = self.history.get(&through.version().0).and_then(|entry| entry.feed.get(index)).ok_or_else(stale_lane)?;
        let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(stale_lane)?;
        let table_matches = event.change.table.table_ref() == address.row().table;
        let place_matches = event.change.place == place;
        let coord_in_range = event.coordinates(&self.row_iids).any(|(selector, hash)| selector == *key && lane.range().contains(hash));
        if !deadlines_step::lane_event_matches(table_matches, place_matches, coord_in_range) {
            return Err(stale_lane());
        }
        Ok(())
    }

    fn require_firing_cursor(
        &self, address: &ReactionAddress, key: &KeySelector, lane: &Lane<ChangeCursor>, through: ChangeCursor,
    ) -> Result<()> {
        use std::{num::NonZeroU64, ops::Bound};

        let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(stale_lane)?;
        let table = TableName::new(&address.row().table.schema, &address.row().table.table).ok_or_else(stale_lane)?;
        let postings = self.keyed_history.postings.get(&(table, place.to_vec(), key.clone())).ok_or_else(stale_lane)?;
        let position = |cursor: ChangeCursor| (cursor.version().0, cursor.ordinal().map_or(u64::MAX, NonZeroU64::get));
        let last = position(through);
        let windows = lane.windows().filter(|(_, after)| *after < through).map(|(range, after)| {
            let first = if through.ordinal().is_some() { Bound::Included(last) } else { Bound::Excluded(position(after)) };
            (range, first)
        });
        if !postings.read_windows(windows, last).any(|(version, _)| self.retained(version).is_ok()) {
            return Err(stale_lane());
        }
        Ok(())
    }

    /// The version that a lane of `table` goes on from when the commit `at` wakes it, where it stood at `after` and owed nothing.
    /// `None` leaves it at `after`.
    ///
    /// Each change and each erase of a row wakes its lanes in its own commit, so none lies between. A restore wakes for
    /// none of the changes that it undoes, and a definition wakes nobody, so the lane stops at both. This reads the state at the
    /// head and never the retained history: an engine that replays the journal can hold another floor, and it has to move each
    /// lane as the first one did.
    fn idle_lane_goes_on_from(&self, table: &TableName, after: Version, at: Version) -> Option<Version> {
        let restored = self.restores.last().is_some_and(|&(_, marker)| marker > after.0);
        let defined = self.state.tables.get(table)?.defined_at > after;
        deadlines_step::idle_lane_advance_target(after.0, at.0, self.head, restored, defined).map(Version)
    }

    /// Refuses a lane edit that reads or names what lies below the floor, except one that gives it up by name. Only a decision
    /// asks this. Its record holds on an engine with any floor. An edit that does not fit its lane is refused where it is applied.
    pub(super) fn require_retained_lanes(&self, edits: &[ReactionMutation]) -> Result<()> {
        for edit in edits {
            self.require_retained_one_lane(edit)?;
        }
        Ok(())
    }

    fn require_retained_one_lane(&self, edit: &ReactionMutation) -> Result<()> {
        let ReactionMutation::Lane(edit) = edit else { return Ok(()); };
        let Some(enrollment) = self.state.reactions.enrollment(edit.reaction) else { return Ok(()); };
        let (Some(address), Some(layout)) = (
            ReactionAddress::new(enrollment.interest.table.table_ref(), &edit.place, edit.reaction),
            enrollment.layout(),
        ) else { return Ok(()); };
        let (guard, firing) = edit.commit.firing();
        let slot = self.state.deadlines.get(address.lane(layout.generation, guard.start).row())
            .and_then(|slots| slots.get(REACTION_PURPOSE));
        let progress = self.state.reaction_progress(&address, enrollment);
        let Ok(lane) = LanePublication::pending_lane(layout, &progress, guard, firing, slot) else { return Ok(()); };
        if matches!(deadlines_step::lane_retention_plan(edit.commit.lost().is_some()), deadlines_step::LaneRetentionPlan::CheckAfterAndThrough) {
            self.retained(lane.retained_after().version().0)?;
        }
        self.retained(edit.commit.through().version().0)?;
        Ok(())
    }

    /// What a lane whose wake has observed `observed` has to do after its frontier: the newest change it owes, or else an erase
    /// that names no lane. `feed` holds the changes of the commit `at` that is being staged.
    fn newest_lane_work(
        &self, address: &ReactionAddress, key: &KeySelector, lane: &Lane<ChangeCursor>, observed: Version, at: Version,
        feed: &[StoredChange],
    ) -> Result<Option<LaneWork<ChangeCursor>>> {
        if let Some((hash, cursor)) = self.newest_lane_receipt(address, key, lane, at, feed)? {
            return Ok(Some(LaneWork::Change(hash, cursor)));
        }
        let KeySelector::DeclaredColumn(column) = key else { return Ok(None); };
        let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(stale_lane)?;
        let table = TableName::new(&address.row().table.schema, &address.row().table.table).ok_or_else(stale_lane)?;
        let after = lane.retained_after().version().0;
        let has_staged = staged_unnamed_erase(feed, &table, place, column);
        if deadlines_step::staged_erase_wakes_lane(has_staged, after, at.0) {
            return Ok(Some(LaneWork::Erase(at)));
        }
        Ok(self.newest_historical_erase_or_loss(&table, place, key, after, observed))
    }

    fn newest_historical_erase_or_loss(
        &self, table: &TableName, place: &[u8], key: &KeySelector, after: u64, observed: Version,
    ) -> Option<LaneWork<ChangeCursor>> {
        let through = deadlines_step::unnamed_erase_through_bound(observed.0, self.head);
        let erased = self.unnamed_erases(table, place, key, after, through).rev()
            .find(|(version, _)| !self.version_is_undone(*version))
            .map(|(version, _)| LaneWork::Erase(Version(version)));
        // What a birth cut off is lost. The floor does not decide here, since it can differ between engines.
        erased.or_else(|| deadlines_step::birth_loss_version(observed.0, self.birth, after).map(|v| LaneWork::Lost(Version(v))))
    }

    fn version_is_undone(&self, version: u64) -> bool {
        rtdb_history::basis::UndoneSpan::newest(
            self.restores.as_slice(), version, |&(cap, marker)| rtdb_history::basis::UndoneSpan { cap, marker },
        ).is_some()
    }

    fn newest_lane_receipt(
        &self, address: &ReactionAddress, key: &KeySelector, lane: &Lane<ChangeCursor>, at: Version, feed: &[StoredChange],
    ) -> Result<Option<(u32, ChangeCursor)>> {
        use std::num::NonZeroU64;
        let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(stale_lane)?;
        let table = TableName::new(&address.row().table.schema, &address.row().table.table).ok_or_else(stale_lane)?;
        for (index, event) in feed.iter().enumerate().rev() {
            let Some(hash) = self.staged_event_key_hash(event, &table, place, key) else { continue; };
            let raw_ordinal = deadlines_step::feed_index_to_ordinal(index).ok_or_else(stale_lane)?;
            let ordinal = NonZeroU64::new(raw_ordinal).ok_or_else(stale_lane)?;
            let cursor = ChangeCursor::Event { version: at, ordinal };
            if lane.owes_receipt(hash, cursor) {
                return Ok(Some((hash, cursor)));
            }
        }
        self.newest_posted_lane_receipt(table, place, key, lane)
    }

    fn staged_event_key_hash(
        &self, event: &StoredChange, table: &TableName, place: &[u8], key: &KeySelector,
    ) -> Option<u32> {
        if !matches_keyed_location(event, table, place) { return None; }
        event.coordinates(&self.row_iids).find_map(|(selector, hash)| (selector == *key).then_some(hash))
    }

    fn newest_posted_lane_receipt(
        &self, table: TableName, place: &[u8], key: &KeySelector, lane: &Lane<ChangeCursor>,
    ) -> Result<Option<(u32, ChangeCursor)>> {
        use std::{num::NonZeroU64, ops::Bound::Excluded};
        let Some(postings) = self.keyed_history.postings.get(&(table, place.to_vec(), key.clone())) else { return Ok(None); };
        let mut through = self.head;
        loop {
            let windows = lane.windows().map(|(range, after)| {
                (range, Excluded((after.version().0, after.ordinal().map_or(u64::MAX, NonZeroU64::get))))
            });
            let Some((version, ordinal)) = postings.newest_in_windows(windows, (through, u64::MAX), |_| true) else { return Ok(None); };
            if let Some((cap, _)) = rtdb_history::basis::UndoneSpan::newest(
                self.restores.as_slice(), version,
                |&(cap, marker)| rtdb_history::basis::UndoneSpan { cap, marker },
            ) {
                through = *cap;
                continue;
            }
            return self.resolve_posted_receipt(version, ordinal, key);
        }
    }

    fn resolve_posted_receipt(&self, version: u64, ordinal: u64, key: &KeySelector) -> Result<Option<(u32, ChangeCursor)>> {
        let index = deadlines_step::ordinal_to_feed_index(ordinal).ok_or_else(stale_lane)?;
        let event = self.history.get(&version).and_then(|entry| entry.feed.get(index)).ok_or_else(stale_lane)?;
        let hash = event.coordinates(&self.row_iids).find_map(|(selector, hash)| (selector == *key).then_some(hash)).ok_or_else(stale_lane)?;
        let ordinal = std::num::NonZeroU64::new(ordinal).ok_or_else(stale_lane)?;
        Ok(Some((hash, ChangeCursor::Event { version: Version(version), ordinal })))
    }

    /// Fire due slots and convert superseded due or pending keyed wakes at the current head.
    /// The slot changes take effect together without writing a transaction.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> Result<()> {
        self.require_live()?;
        self.witness_time(witnessed);
        let changes = self.due_changes()?;
        self.install_fired(changes);
        Ok(())
    }

    pub(super) fn due_changes(&self) -> Result<BTreeMap<RowAddress, Slots>> {
        let now = self.retention.witnessed_time().0;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let mut changes = BTreeMap::new();
        let current = &self.state.deadlines;
        for (row, slots) in current.iter() {
            if self.state.row_has_ended(row, &erased, now) { continue; }
            if self.stage_due_reaction_conversion(row, slots, now, &mut changes)? { continue; }
            for (role, armed) in slots.armed() {
                stage_due_armed_slot(row, slots, role, armed, now, &mut changes);
            }
        }
        Ok(changes)
    }

    pub(super) fn install_fired(&mut self, changes: BTreeMap<RowAddress, Slots>) {
        if changes.is_empty() { return; }
        apply_fired_slot_changes(Arc::make_mut(&mut self.state), changes);
        self.publish_head_state();
    }

    fn publish_head_state(&mut self) {
        let entry = self.history.get_mut(&self.head).expect("the head snapshot is retained");
        let entry = Arc::make_mut(entry);
        // The family may inspect this cut between submissions. Keep its old state
        // live until the replacement weak reference is installed.
        let previous = std::mem::replace(&mut entry.state, Arc::clone(&self.state));
        if let Some(member) = &self.member {
            member.remember(self.head, entry);
        }
        drop(previous);
    }

    fn stage_due_reaction_conversion(
        &self, row: &RowAddress, slots: &Slots, now: i64, changes: &mut BTreeMap<RowAddress, Slots>,
    ) -> Result<bool> {
        let Some(slot) = slots.get(REACTION_PURPOSE) else { return Ok(false); };
        if matches!(slot, Slot::Armed(armed) if armed.at_micros > now) { return Ok(false); }
        let Some((firing, key, layout)) = self.due_conversion_target(row, &slot)? else { return Ok(false); };
        if !firing.is_superseded_by(layout) { return Ok(false); }

        let progress = self.state.reaction_progress.get(firing.address()).ok_or_else(stale_lane)?;
        let at = Version(self.head);
        changes.insert(row.clone(), Slots::default());
        for wake in firing.conversion_wakes(layout, progress, at,
            |lane| self.newest_lane_work(firing.address(), key, lane, observed_through(slots), at, &[]))
        {
            self.apply_conversion_wake(wake?, now, changes)?;
        }
        Ok(true)
    }

    fn due_conversion_target<'a>(
        &'a self, row: &RowAddress, slot: &Slot,
    ) -> Result<Option<(ReactionFiring, &'a KeySelector, Layout)>> {
        let Some((_, id, _, _)) = ReactionAddress::lane_parts(&row.row_key) else { return Ok(None); };
        let firing = ReactionFiring::new(row.table.clone(), &row.row_key, slot.schedule().event_id).ok_or_else(stale_lane)?;
        let enrollment = self.state.reactions.enrollment(id).ok_or_else(stale_lane)?;
        let layout = enrollment.layout().ok_or_else(stale_lane)?;
        let key = enrollment.interest.keyed().expect("a keyed layout has a selector").key();
        Ok(Some((firing, key, layout)))
    }

    fn apply_conversion_wake(
        &self, wake: rtdb_typed::submit::reaction::ReactionWake, now: i64, changes: &mut BTreeMap<RowAddress, Slots>,
    ) -> Result<()> {
        let slots = changes.entry(wake.row.clone()).or_insert_with(|| self.state.deadlines.get(&wake.row).cloned().unwrap_or_default());
        if let Some(armed) = wake.observe(slots)? && deadlines_step::armed_slot_is_due(armed.at_micros, now) {
            slots.fire(REACTION_PURPOSE, armed.event_id, now).expect("an eligible successor fires");
        }
        Ok(())
    }

    /// The earliest instant at which an armed deadline falls due at the head, or none if none is armed. A deadline of an erased
    /// row does not count, and neither does one that has fired. The caller wakes then and calls [`Self::fire_due_deadlines`].
    pub fn next_deadline(&self) -> Result<Option<Timestamp>> {
        self.require_live()?;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let now = self.retention.witnessed_time();
        Ok(self.state.deadlines.iter().filter(|(row, _)| !self.state.deadline_row_ended(row, &erased, now))
            .flat_map(|(_, slots)| slots.armed().map(|(_, armed)| Timestamp(armed.at_micros))).min())
    }

    /// The fired, unclaimed slots at the head in hosted fired-key order, after the exclusive continuation.
    /// A zero limit selects the hosted default; past the hosted bound the page is refused
    /// ([`rtdb_typed::request_limit::admitted_limit`], the same rule the adapter decodes the page by).
    pub fn fired_deadlines(&self, rows: RowRange<'_>, after: Option<&FiredKey>, limit: u32) -> Result<Vec<FiredRow>> {
        self.require_live()?;
        let limit = rtdb_typed::request_limit::admitted_limit(limit, DEFAULT_FIRED_PAGE_SIZE, MAX_FIRED_PAGE_SIZE as usize)
            .ok_or_else(|| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid fired deadline page size"))?;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let now = self.retention.witnessed_time();
        let fired = self.state.deadlines.iter()
            .filter(|(row, _)| rows.contains(row) && !self.state.deadline_row_ended(row, &erased, now))
            .flat_map(|(row, slots)| {
                let mut pending = slots.pending().map(|(role, slot)| FiredRow { row: row.clone(), role: role.to_owned(), slot })
                    .collect::<Vec<_>>();
                pending.sort_by_cached_key(FiredRow::key);
                pending
            })
            .filter(|fired| after.is_none_or(|after| fired.key().as_bytes() > after.as_bytes()))
            .take(limit)
            .collect();
        Ok(fired)
    }

    pub(super) fn restore_deadlines(
        &mut self, state: &mut State, cap: u64, marker: u64, erased: &BTreeSet<UnitDigest>,
    ) -> Result<()> {
        self.masked_armings.extend(self.state.erased_armings(erased));
        let (cap_time, revision) = (self.timed_cut(cap, state).system_time, Version(marker));
        let mut reactions = BTreeMap::new();
        for (row, slots) in state.deadlines.iter() {
            let Some((_, id)) = ReactionAddress::parts(&row.row_key) else { continue; };
            let reconciled = slots.rewind_reaction(self.state.deadlines.get(row), cap_time, marker, cap);
            let layout = state.reactions.enrollment(id).and_then(AdmittedInterest::layout);
            let restored = ReactionAddress::reopened_lane(row, layout, revision).unwrap_or_else(|| row.clone());
            reactions.insert(restored, reconciled);
        }
        let reopened = state.reactions.enrollments().cloned().map(|mut entry| { entry.reopen(revision); entry });
        state.reactions = Arc::new(ReactionRegistry::from_enrollments(reopened)?);
        let restored = self.reconcile_non_reaction_restore(state, cap_time, marker, cap, erased, reactions);
        state.deadlines = DeadlineSlots::from_rows(restored);
        state.wake_consumed(self, revision, erased, &self.unnamed_erased_series_after(cap))
    }

    fn reconcile_non_reaction_restore(
        &self, state: &State, cap_time: Timestamp, marker: u64, cap: u64, erased: &BTreeSet<UnitDigest>,
        reactions: BTreeMap<RowAddress, Slots>,
    ) -> BTreeMap<RowAddress, Slots> {
        let rows = state.deadlines.iter().filter(|(row, _)| {
            ReactionAddress::parts(&row.row_key).is_none() && !state.deadline_row_ended(row, erased, cap_time)
        });
        let folded = snapshot_armings(rows, |armed| !self.masked_armings.contains(&armed.event_id));
        let pre_restore: BTreeMap<_, _> = self.state.deadlines.iter()
            .map(|(row, slots)| (row.clone(), slots.clone()))
            .collect();
        let mut restored = reconcile_restored_slots(
            folded, &pre_restore, cap_time, marker, cap, self.retention.witnessed_time(),
        );
        restored.extend(reactions);
        restored
    }

    fn unnamed_erased_series_after(&self, cap: u64) -> BTreeSet<TableRef> {
        let start = deadlines_step::restore_unnamed_scan_start(cap);
        self.history.range(start..)
            .flat_map(|(_, entry)| entry.erased.series.iter().map(TableName::table_ref)).collect()
    }
}

impl State {
    pub(super) fn reaction_history_after(&self) -> Option<Version> { self.reaction_frontier().map(ChangeCursor::version) }

    /// The oldest cursor that a keyed reaction still has to read from: that of a lane with a pending wake. A lane without one is
    /// owed nothing, and the commit that wakes it moves it up. A wake of an older layout stands for its whole place. A lane that
    /// a birth left below it reads from the birth.
    pub(super) fn reaction_frontier(&self) -> Option<ChangeCursor> {
        self.deadlines.iter().filter_map(|(row, slots)| {
            slots.get(REACTION_PURPOSE)?;
            let (place, id, generation, start) = ReactionAddress::lane_parts(&row.row_key)?;
            let enrollment = self.reactions.enrollment(id)?;
            let layout = enrollment.layout()?;
            let progress = self.reaction_progress(&ReactionAddress::new(row.table.clone(), place, id)?, enrollment);
            let lane = (generation == layout.generation).then(|| progress.lane(layout, start)).flatten();
            let after = lane.map_or_else(|| progress.retained_after(), |lane| lane.retained_after());
            Some(self.reaction_lane_origin.holds_after(after))
        }).min()
    }

    /// Moves each lane that `woken` finds without a wake up to the commit before `at`, as far as `db` lets it.
    fn pass_idle_lanes(&mut self, registry: &ReactionRegistry, woken: &ReactionDecision, db: &MemoryDatabase, at: Version) -> Result<()> {
        for address in woken.slots().keys() {
            self.pass_one_idle_lane(address, registry, db, at)?;
        }
        Ok(())
    }

    fn pass_one_idle_lane(&mut self, address: &ReactionAddress, registry: &ReactionRegistry, db: &MemoryDatabase, at: Version) -> Result<()> {
        let row = address.row();
        if self.deadlines.get(row).is_some_and(|slots| slots.get(REACTION_PURPOSE).is_some()) { return Ok(()); }
        let (place, id, _, start) = ReactionAddress::lane_parts(&row.row_key).ok_or_else(stale_lane)?;
        let enrollment = registry.enrollment(id).ok_or_else(stale_lane)?;
        let layout = enrollment.layout().ok_or_else(stale_lane)?;
        let place = ReactionAddress::new(row.table.clone(), place, id).ok_or_else(stale_lane)?;
        let progress = self.reaction_progress(&place, enrollment);
        let lane = progress.lane(layout, start).ok_or_else(stale_lane)?;
        // The enrollment knew the definition of its own commit.
        let after = Version(deadlines_step::idle_lane_effective_after(lane.retained_after().version().0, enrollment.enrolled_at.0));
        let Some(through) = db.idle_lane_goes_on_from(&enrollment.interest.table, after, at) else { return Ok(()); };
        if self.superseded_wake(&place, layout) { return Ok(()); }
        self.reaction_progress.insert(place, progress.passed(&lane, ChangeCursor::Commit(through)));
        Ok(())
    }

    /// Whether a wake of an older layout is still pending at `place`.
    fn superseded_wake(&self, place: &ReactionAddress, layout: Layout) -> bool {
        let Some((name, id)) = ReactionAddress::parts(&place.row().row_key) else { return false; };
        let row = |row_key| RowAddress { table: place.row().table.clone(), row_key };
        self.deadlines.range(row(ReactionAddress::lane_prefix(id))..row(ReactionAddress::layout_prefix(id, layout.generation)))
            .any(|(row, slots)| slots.get(REACTION_PURPOSE).is_some()
                && ReactionAddress::parts(&row.row_key).is_some_and(|(pending, _)| pending == name))
    }

    fn reaction_progress(&self, address: &ReactionAddress, enrollment: &AdmittedInterest) -> LaneProgress<ChangeCursor> {
        self.reaction_progress.get(address).cloned().unwrap_or_else(|| {
            let first = self.reaction_lane_origin.initial_after(enrollment.enrolled_at.previous_or_first());
            LaneProgress::new(ChangeCursor::Commit(first))
        })
    }

    /// Wakes the reactions of this state, which a restore at `at` returned to its cut, at each place where an erase takes what
    /// they may have consumed there. An erase above the cut woke them, and the restore undoes that wake with the rest. No state
    /// says when an erase came or which place its samples had, so an erase at or below the cut wakes them once more, and each
    /// place that still has a series is woken as soon as a unit of `erased`, the closed units, is closed.
    ///
    /// Each enrollment on a table of `unnamed`, which lost samples above the cut, is told of a loss as well, since a place
    /// without a series left is named by nothing. A row keeps its key as long as a cut before its erase is retained.
    ///
    /// A lane stays at its frontier: what lies between it and the restore was undone.
    fn wake_consumed(
        &mut self, db: &MemoryDatabase, at: Version, erased: &BTreeSet<UnitDigest>, unnamed: &BTreeSet<TableRef>,
    ) -> Result<()> {
        let registry = Arc::clone(&self.reactions);
        if registry.is_empty() || erased.is_empty() { return Ok(()); }
        let followed: BTreeSet<_> = registry.enrollments().map(|entry| entry.interest.table.clone()).collect();
        let rows = self.consumed_erased_rows(&followed, erased);
        let places: BTreeSet<_> = self.instant_series.keys().filter(|(table, _, _)| followed.contains(table))
            .map(|(table, place, _)| (table.table_ref(), place.as_slice())).collect();
        let mut decision = registry.decide(at, None, |interests, decision| {
            interests.observe(decision, rows.iter().map(|(table, key)| (table, key.as_slice())), |table, key| db.row_iids.row_coordinate(table, key))?;
            interests.observe_places(decision, places.iter().map(|(table, place)| (table, *place)))
        })?;
        for lost in registry.unnamed_losses(unnamed, at) { registry.tell(&lost, &mut decision)?; }
        let keyed = self.observe_consumed_keyed(&registry, &rows, at)?;
        self.settle_wakes(&decision)?;
        self.settle_wakes(&keyed)
    }

    fn consumed_erased_rows(&self, followed: &BTreeSet<TableName>, erased: &BTreeSet<UnitDigest>) -> Vec<(TableRef, Vec<u8>)> {
        let mut rows = Vec::new();
        for name in followed {
            let Some(table) = self.tables.get(name) else { continue; };
            collect_consumed_table_rows(name, table, erased, &mut rows);
        }
        rows
    }

    fn observe_consumed_keyed(
        &mut self, registry: &ReactionRegistry, rows: &[(TableRef, Vec<u8>)], at: Version,
    ) -> Result<ReactionDecision> {
        let mut keyed = ReactionDecision::new(at);
        for entry in registry.enrollments() {
            if entry.interest.keyed().is_none() { continue; }
            self.observe_consumed_entry_rows(entry, rows, &mut keyed)?;
        }
        Ok(keyed)
    }

    fn observe_consumed_entry_rows(
        &mut self, entry: &AdmittedInterest, rows: &[(TableRef, Vec<u8>)], keyed: &mut ReactionDecision,
    ) -> Result<()> {
        let table = entry.interest.table.table_ref();
        for (place, _) in rows.iter().filter(|(held, _)| *held == table).filter_map(|(_, key)| split_key(key)) {
            if entry.interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }
            self.observe_lanes(entry, place, None, keyed)?;
        }
        Ok(())
    }

    /// Arms the wakes of `observed`.
    fn settle_wakes(&mut self, observed: &ReactionDecision) -> Result<()> {
        for (address, edit) in observed.slots() {
            let row = address.row();
            let mut slots = self.deadlines.get(row).cloned().unwrap_or_default();
            edit.apply(observed.version(), &mut slots)?;
            self.deadlines.replace(row.clone(), slots);
        }
        Ok(())
    }

    pub(super) fn apply_reactions(
        &mut self, at: Version, selected: Option<(Digest, &[Mutation])>, writes: &[Write], db: &MemoryDatabase,
        feed: &mut [StoredChange], erased: &BTreeSet<UnitDigest>, taken: Taken<'_>, unnamed: &ErasedAddresses,
        lost: &BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        let keys = &db.row_iids;
        let decision = self.reactions.decide(at, selected, |interests, decision| {
            if interests.is_empty() { return Ok(()); }
            let masked = unnamed.by_table.iter().flat_map(|(table, rows)| rows.iter().map(move |(key, _)| (table.table_ref(), key.clone())));
            let rows: Vec<_> = writes.iter().filter_map(Write::changed_address).map(|(table, key)| (table.table_ref(), key))
                .chain(masked).collect();
            interests.observe(decision, rows.iter().map(|(table, key)| (table, key.as_slice())),
                |table, key| keys.row_coordinate(table, key))?;
            let places: Vec<_> = lost.iter().map(|(table, place)| (table.table_ref(), place)).collect();
            interests.observe_places(decision, places.iter().map(|(table, place)| (table, place.as_slice())))
        })?;
        let registry = decision.registry().cloned().map(Arc::new).unwrap_or_else(|| Arc::clone(&self.reactions));
        KeyedHistory::capture(feed, &db.state, self, &registry, keys, erased, taken)?;
        let keyed = self.prepare_keyed_wakes(&registry, &decision, db, at, feed)?;
        self.apply_withdrawals(&decision)?;
        self.settle_wakes(&decision)?;
        self.settle_wakes(&keyed)?;
        self.apply_all_lane_edits(&registry, &decision, db, at, feed)?;
        self.install_decided_registry(decision);
        Ok(())
    }

    fn prepare_keyed_wakes(
        &mut self, registry: &ReactionRegistry, decision: &ReactionDecision, db: &MemoryDatabase, at: Version,
        feed: &mut [StoredChange],
    ) -> Result<ReactionDecision> {
        if !decision.lane_edits().is_empty() { sort_feed(feed); }
        let mut keyed = ReactionDecision::new(at);
        self.observe_keyed(registry, feed, db, &mut keyed)?;
        self.pass_idle_lanes(registry, &keyed, db, at)?;
        Ok(keyed)
    }

    fn apply_withdrawals(&mut self, decision: &ReactionDecision) -> Result<()> {
        let withdrawn: BTreeMap<_, _> = decision.enrollments().iter().filter_map(|edit| match edit {
            EnrollmentEdit::Withdraw { id, owed, .. } => Some((*id, *owed)),
            EnrollmentEdit::Enroll { .. } | EnrollmentEdit::Repartition { .. } => None,
        }).collect();
        if withdrawn.is_empty() { return Ok(()); }
        self.admit_withdrawn_slots(&withdrawn)?;
        self.deadlines.retain(|row, _| ReactionAddress::parts(&row.row_key).is_none_or(|(_, id)| !withdrawn.contains_key(&id)));
        self.reaction_progress = self.reaction_progress.iter()
            .filter(|(address, _)| ReactionAddress::parts(&address.row().row_key).is_none_or(|(_, id)| !withdrawn.contains_key(&id)))
            .map(|(address, progress)| (address.clone(), progress.clone()))
            .collect();
        Ok(())
    }

    fn admit_withdrawn_slots(&self, withdrawn: &BTreeMap<Uuid, rtdb_typed::submit::reaction::OwedWork>) -> Result<()> {
        let rows = &self.deadlines;
        for row in rows.keys() {
            if let Some(owed) = ReactionAddress::parts(&row.row_key).and_then(|(_, id)| withdrawn.get(&id)) { owed.admit(true)?; }
        }
        Ok(())
    }

    fn apply_all_lane_edits(
        &mut self, registry: &ReactionRegistry, decision: &ReactionDecision, db: &MemoryDatabase, at: Version,
        feed: &[StoredChange],
    ) -> Result<()> {
        for (address, _, edit) in decision.lane_edits() {
            self.apply_one_lane_edit(registry, address, edit, db, at, feed)?;
        }
        Ok(())
    }

    fn apply_one_lane_edit(
        &mut self, registry: &ReactionRegistry, address: &ReactionAddress,
        edit: &rtdb_typed::submit::reaction::ReactionLaneMutation, db: &MemoryDatabase, at: Version, feed: &[StoredChange],
    ) -> Result<()> {
        let enrollment = registry.enrollments().find(|entry| entry.interest.id == edit.reaction).ok_or_else(stale_lane)?;
        let key = enrollment.interest.keyed().ok_or_else(stale_lane)?.key();
        let layout = enrollment.layout().ok_or_else(stale_lane)?;
        let progress = self.reaction_progress(address, enrollment);
        let (guard, firing) = edit.commit.firing();
        let lane_address = address.lane(layout.generation, guard.start);
        let pending = self.deadlines.get(lane_address.row()).cloned().unwrap_or_default();
        LanePublication::pending_lane(layout, &progress, guard, firing, pending.get(REACTION_PURPOSE))?;
        let commit = decode_embedded_lane_commit(db, edit.commit, guard, firing)?;
        let staged = LanePublication::stage(layout, &progress, commit, at, &pending,
            |lane, through| match commit {
                LaneCommit::CheckFiring { .. } => db.require_firing_cursor(address, key, lane, through),
                LaneCommit::Advance { .. } => db.require_lane_cursor(address, key, lane, through),
            },
            |lane, observed| db.newest_lane_work(address, key, lane, observed, at, feed))?;
        if let Some(staged) = staged {
            self.deadlines.replace(lane_address.row().clone(), staged.successor);
            self.reaction_progress.insert(address.clone(), staged.progress);
        }
        Ok(())
    }

    fn install_decided_registry(&mut self, decision: ReactionDecision) {
        if let Some(registry) = decision.into_registry() {
            self.reactions = Arc::new(registry);
        }
    }

    fn observe_keyed(
        &mut self, registry: &ReactionRegistry, feed: &[StoredChange], db: &MemoryDatabase, decision: &mut ReactionDecision,
    ) -> Result<()> {
        for entry in registry.enrollments() {
            let Some(keyed) = entry.interest.keyed() else { continue; };
            self.observe_keyed_entry(entry, keyed.key(), feed, db, decision)?;
        }
        Ok(())
    }

    fn observe_keyed_entry(
        &mut self, entry: &AdmittedInterest, key: &KeySelector, feed: &[StoredChange], db: &MemoryDatabase,
        decision: &mut ReactionDecision,
    ) -> Result<()> {
        for event in feed {
            let Some(place) = admitted_keyed_place(entry, event) else { continue; };
            let hash = event.coordinates(&db.row_iids).find_map(|(selector, hash)| (selector == *key).then_some(hash));
            // An erase whose images had more than one value names no lane. The feed of each lane ends there.
            if hash.is_none() && !matches!(event.change.action, ChangeAction::Erased) { continue; }
            self.observe_lanes(entry, place, hash, decision)?;
        }
        Ok(())
    }

    /// Observes the lane of `place` that covers `hash`, or each of its lanes without one.
    fn observe_lanes(&mut self, entry: &AdmittedInterest, place: &[u8], hash: Option<u32>, decision: &mut ReactionDecision) -> Result<()> {
        let layout = entry.layout().expect("authenticated keyed enrollment");
        let address = ReactionAddress::new(entry.interest.table.table_ref(), place, entry.interest.id).ok_or_else(stale_lane)?;
        if !self.reaction_progress.contains_key(&address) {
            let progress = self.reaction_progress(&address, entry);
            self.reaction_progress.insert(address.clone(), progress);
        }
        match hash {
            Some(hash) => decision.observe(address.lane(layout.generation, layout.count.covering(hash).start())),
            None => for range in layout.count.ranges() { decision.observe(address.lane(layout.generation, range.start())); },
        }
        Ok(())
    }

    /// A branch has no deadline and no reaction until it writes one.
    pub(super) fn end_deadlines(&mut self) {
        self.reactions = Arc::default();
        self.reaction_lane_origin = LaneOrigin::default();
        self.reaction_progress.clear();
        self.deadlines = DeadlineSlots::default();
    }

    /// Makes every deadline and reaction live in this state the own one of `child`, under events of the child.
    pub(super) fn continue_deadlines(
        &mut self, child: DatabaseId, birth: [u8; 32], at: Version, masked: &BTreeSet<Uuid>,
    ) -> Result<()> {
        let (waiting, woken) = self.forked_reaction_wakes(birth, at);
        // A lane that waits stays where it stood, so that its page says what it lost.
        let mut started = BTreeMap::new();
        for (place, lanes) in waiting {
            let (_, id) = ReactionAddress::parts(&place.row().row_key).ok_or_else(stale_lane)?;
            let enrollment = self.reactions.enrollment(id).ok_or_else(stale_lane)?;
            let layout = enrollment.layout().ok_or_else(stale_lane)?;
            let progress = self.reaction_progress(&place, enrollment).taken_over(layout, &lanes, at);
            started.insert(place, progress);
        }
        let enrollments = self.reactions.enrollments().cloned().map(|mut entry| {
            entry.reopen(at);
            entry
        });
        self.reactions = Arc::new(ReactionRegistry::from_enrollments(enrollments)?);
        self.reaction_lane_origin = LaneOrigin::at_birth(at);
        self.reaction_progress = started.into_iter().collect();
        self.install_continued_slots(child, birth, at, masked, woken);
        Ok(())
    }

    fn forked_reaction_wakes(&self, birth: [u8; 32], at: Version) -> (BTreeMap<ReactionAddress, BTreeSet<Option<u32>>>, BTreeMap<RowAddress, Slots>) {
        let mut waiting = BTreeMap::<_, BTreeSet<_>>::new();
        let mut woken = BTreeMap::new();
        let rows = &self.deadlines;
        for (row, held) in rows.iter() {
            self.fork_one_reaction_row(row, held, birth, at, &mut waiting, &mut woken);
        }
        (waiting, woken)
    }

    fn fork_one_reaction_row(
        &self, row: &RowAddress, held: &Slots, birth: [u8; 32], at: Version,
        waiting: &mut BTreeMap<ReactionAddress, BTreeSet<Option<u32>>>, woken: &mut BTreeMap<RowAddress, Slots>,
    ) {
        let Some((_, id)) = ReactionAddress::parts(&row.row_key) else { return; };
        let held = held.fork_reaction(birth);
        if held.is_empty() { return; }
        let layout = self.reactions.enrollment(id).and_then(AdmittedInterest::layout);
        if let Some((place, lane)) = layout.and_then(|layout| ReactionAddress::waiting_lane(row, layout)) {
            waiting.entry(place).or_default().insert(lane);
        }
        woken.insert(ReactionAddress::reopened_lane(row, layout, at).unwrap_or_else(|| row.clone()), held);
    }

    fn install_continued_slots(
        &mut self, child: DatabaseId, birth: [u8; 32], at: Version, masked: &BTreeSet<Uuid>,
        woken: BTreeMap<RowAddress, Slots>,
    ) {
        let is_reaction = |row: &RowAddress| ReactionAddress::parts(&row.row_key).is_some();
        let rows = self.deadlines.iter().filter(|(row, _)| !is_reaction(row));
        let live = snapshot_armings(rows, |armed| !masked.contains(&armed.event_id));
        let mut slots = continued_slots(live, Uuid::from_bytes(child.0), birth, at.0);
        slots.extend(woken);
        self.deadlines = DeadlineSlots::from_rows(slots);
    }

    fn row_has_ended(&self, row: &RowAddress, erased: &BTreeSet<UnitDigest>, now: i64) -> bool {
        self.deadline_row_ended(row, erased, Timestamp(now))
    }

    /// Whether the deadlines of `row` have ended at `now`, because the row showed an erased version since this state's own time
    /// ([`has_ended`]). Each commit ends those that ended before it ([`Self::end_shown_erased`]), so every arm here is no later
    /// than that time, and so is every erase but one that a restore went back below, which holds from the cut on.
    pub(super) fn deadline_row_ended(&self, row: &RowAddress, erased: &BTreeSet<UnitDigest>, now: Timestamp) -> bool {
        if erased.is_empty() { return false; }
        let (Some(table), Some(since)) = (
            TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.tables.get(&name)), self.time,
        ) else { return false };
        let Some(events) = table.rows.get(&row.row_key) else { return false };
        let slices: Vec<_> = events.iter().map(|event| event_to_slice(event, erased)).collect();
        let (from, through) = deadlines_step::deadline_row_check_window(since.0, now.0);
        has_ended(from, through, &slices)
    }

    /// Ends the deadlines that ended by the clock alone since this state's time, before a commit at `now` moves it. Afterwards
    /// no reader can tell. Only a table with valid time can come to show an erased version without a commit.
    pub(super) fn end_shown_erased(&mut self, now: Timestamp, erased: &BTreeSet<UnitDigest>) {
        if erased.is_empty() { return; }
        let ended: Vec<_> = self.deadlines.iter().map(|(row, _)| row)
            .filter(|row| self.should_end_shown_row(row, now, erased)).cloned().collect();
        clear_ended_rows(&mut self.deadlines, ended);
    }

    fn should_end_shown_row(&self, row: &RowAddress, now: Timestamp, erased: &BTreeSet<UnitDigest>) -> bool {
        ReactionAddress::parts(&row.row_key).is_none()
            && TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.tables.get(&name))
                .is_some_and(|table| table.def.def.valid_time())
            && self.deadline_row_ended(row, erased, now)
    }

    pub(super) fn erased_armings<'a>(&'a self, erased: &'a BTreeSet<UnitDigest>) -> impl Iterator<Item = Uuid> + 'a {
        self.deadlines.iter().filter(|(row, _)| self.deadline_row_ended(row, erased, Timestamp::MIN))
            .flat_map(|(_, slots)| slots.arming_events())
    }
}

fn event_to_slice(event: &super::Event, erased: &BTreeSet<UnitDigest>) -> Slice {
    Slice {
        from: event.valid.from, until: event.valid.to.unwrap_or(i64::MAX), written: event.version.system_from,
        taken: match event.stored() {
            EventOp::Put => event.erased(erased).then_some(i64::MIN),
            EventOp::Redacted => Some(i64::MIN),
            EventOp::Delete | EventOp::Erase => None,
        },
    }
}

fn clear_ended_rows(slots: &mut DeadlineSlots, ended: Vec<RowAddress>) {
    for row in ended {
        slots.replace(row, Slots::default());
    }
}

fn stage_due_armed_slot(
    row: &RowAddress, slots: &Slots, role: &str, armed: rtdb_history::row_deadline::Armed,
    now: i64, changes: &mut BTreeMap<RowAddress, Slots>,
) {
    if deadlines_step::armed_slot_is_due(armed.at_micros, now) {
        changes.entry(row.clone()).or_insert_with(|| slots.clone())
            .fire(role, armed.event_id, now).expect("an eligible slot fires");
    }
}

fn apply_fired_slot_changes(state: &mut State, changes: BTreeMap<RowAddress, Slots>) {
    let slots = &mut state.deadlines;
    for (row, next) in changes {
        slots.replace(row, next);
    }
}

fn staged_unnamed_erase(feed: &[StoredChange], table: &TableName, place: &[u8], column: &str) -> bool {
    feed.iter().any(|event| matches_keyed_location(event, table, place)
        && matches!(event.change.action, ChangeAction::Erased) && !event.column_coordinates.contains_key(column))
}

fn collect_consumed_table_rows(
    name: &TableName, table: &super::Table, erased: &BTreeSet<UnitDigest>,
    rows: &mut Vec<(TableRef, Vec<u8>)>,
) {
    for (key, events) in &table.rows {
        let named = events.iter().any(|event| matches!(event.stored(), EventOp::Redacted) || event.erased(erased));
        if named && events.iter().any(|event| may_have_consumed(event.stored())) {
            rows.push((name.table_ref(), key.clone()));
        }
    }
}

fn decode_embedded_lane_commit(
    db: &MemoryDatabase, commit: LaneCommit<WriterChangeCursor>,
    guard: LaneGuard, firing: Uuid,
) -> Result<LaneCommit<ChangeCursor>> {
    match commit {
        LaneCommit::Advance { through, lost, .. } =>
            Ok(LaneCommit::Advance { lane: guard, firing, through: db.embedded_cursor(through)?, lost }),
        LaneCommit::CheckFiring { through, .. } =>
            Ok(LaneCommit::CheckFiring { lane: guard, firing, through: db.embedded_cursor(through)? }),
    }
}

fn admitted_keyed_place<'a>(entry: &AdmittedInterest, event: &'a StoredChange) -> Option<&'a [u8]> {
    if event.change.table != entry.interest.table || matches!(event.change.action, ChangeAction::Schema) {
        return None;
    }
    let place = event.change.place.as_slice();
    if entry.interest.members.as_ref().is_some_and(|members| !members.admits(place)) {
        return None;
    }
    Some(place)
}

fn stale_lane() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code(),
        "The embedded reaction lane or its receipt is stale")
}

fn matches_keyed_location(event: &StoredChange, table: &TableName, place: &[u8]) -> bool {
    deadlines_step::matches_keyed_event_location(
        event.change.table == *table,
        event.change.place.as_slice() == place,
        matches!(event.change.action, ChangeAction::Schema),
    )
}
