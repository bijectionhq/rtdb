//! Passive row-deadline slots on an embedded database's head, and the change interests that keep some of them.

use std::{collections::{BTreeMap, BTreeSet}, ops::Deref, sync::Arc};

use rtdb_history::row_deadline::{RowAddress, Slots, armings::snapshot_armings, continued_slots, ended_slot::{Slice, has_ended}, removal::names_row, reconcile_restored_slots};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::Anomaly,
    hash::Digest,
    id::TableRef,
    time::EventOp,
    timestamp::Timestamp,
    key_id::KeyId,
};
use uuid::Uuid;

use rtdb_typed_model::{
    model::TableName,
    submit::{interest::{DeclaredInterest, InterestDecision, InterestRegistry, Rearm}, Mutation, VersionAt, Write},
};

use super::{ErasedAddresses, MemoryDatabase, Result, State, deadlines_step, version_at};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_w40_step;

/// The passive deadline state of one embedded snapshot.
#[derive(Clone, Default)]
pub(super) struct DeadlineSlots(imbl::OrdMap<RowAddress, Slots>);

impl Deref for DeadlineSlots {
    type Target = imbl::OrdMap<RowAddress, Slots>;

    fn deref(&self) -> &Self::Target { &self.0 }
}

impl DeadlineSlots {
    pub(super) fn replace(&mut self, row: RowAddress, next: Slots) {
        match deadlines_step::slot_map_action(next.is_empty()) {
            deadlines_step::SlotMapAction::Remove => { self.0.remove(&row); }
            deadlines_step::SlotMapAction::Insert => { self.0.insert(row, next); }
        }
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&RowAddress, &mut Slots) -> bool) {
        self.0 = self.0.iter().filter_map(|(row, slots)| {
            let mut slots = slots.clone();
            keep(row, &mut slots).then(|| (row.clone(), slots))
        }).collect();
    }

    fn from_rows(rows: BTreeMap<RowAddress, Slots>) -> Self { Self(rows.into_iter().collect()) }
}

impl MemoryDatabase {
    /// This stationary change consumes no family epoch. Require the current
    /// register before folding the witness or modifying slots.
    pub fn fire_registered(
        &mut self, permit: super::family::register::FiringPermit, witnessed: Timestamp,
    ) -> Result<()> {
        let _grant = permit.activate(self)?;
        self.fire_due_deadlines(witnessed)
    }

    /// Fire the due slots at the current head.
    /// The slot changes take effect together without writing a transaction.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> Result<()> {
        self.publication.require_control()?;
        self.require_live()?;
        if self.is_terminal() { return Err(Anomaly::gone("Sealed deadlines are frozen")); }
        self.witness_time(witnessed);
        let changes = self.due_changes();
        self.install_fired(changes);
        Ok(())
    }

    pub(super) fn due_changes(&self) -> BTreeMap<RowAddress, Slots> {
        let now = self.retention.witnessed_time().0;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let mut changes = BTreeMap::new();
        let current = &self.state.deadlines;
        for (row, slots) in current.iter() {
            if self.state.row_has_ended(row, &erased, now) { continue; }
            for (role, armed) in slots.armed() {
                stage_due_armed_slot(row, slots, role, armed, now, &mut changes);
            }
        }
        changes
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

    /// Settles the deadlines of `state`, which a restore at `marker` returned to its cut `cap`. Each interest of the cut comes
    /// back armed, except one whose row an erase has ended since.
    pub(super) fn restore_deadlines(&mut self, state: &mut State, cap: u64, marker: u64, erased: &BTreeSet<KeyId>) {
        self.masked_armings.extend(self.state.erased_armings(erased));
        let cap_time = self.timed_cut(cap, state).system_time;
        state.end_rows(|state, row| state.deadline_row_ended(row, erased, cap_time));
        let folded = snapshot_armings(state.deadlines.iter(), |armed| !self.masked_armings.contains(&armed.event_id));
        let pre_restore: BTreeMap<_, _> = self.state.deadlines.iter()
            .map(|(row, slots)| (row.clone(), slots.clone()))
            .collect();
        let mut restored = reconcile_restored_slots(
            folded, &pre_restore, cap_time, marker, cap, self.retention.witnessed_time(),
        );
        state.interests.rearm(Rearm::Restore(Version(marker)), &mut restored);
        state.deadlines = DeadlineSlots::from_rows(restored);
    }
}

impl State {
    /// Decides the interests of one commit at `at`: its own edits, then what its writes and the erased addresses changed.
    /// `lost` are the places that lost samples which no write names.
    ///
    /// The interests on the rows that the commit removes have ended already ([`Self::end_removed`]).
    pub(super) fn decide_interests(
        &self, at: Version, selected: Option<(Digest, &[Mutation])>, writes: &[Write], erased: &ErasedAddresses,
        lost: &BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<InterestDecision> {
        self.interests.decide(at, |_| false, selected, |interests, decision| {
            if interests.is_empty() { return Ok(()); }
            let masked = erased.by_table.iter().flat_map(|(table, rows)| rows.iter().map(move |(key, _)| (table.table_ref(), key.clone())));
            let rows: Vec<_> = writes.iter().filter_map(Write::changed_address).map(|(table, key)| (table.table_ref(), key))
                .chain(masked).collect();
            interests.observe_rows(decision, rows.iter().map(|(table, key)| (table, key.as_slice())));
            let places: Vec<_> = lost.iter().map(|(table, place)| (table.table_ref(), place)).collect();
            interests.observe_places(decision, places.iter().map(|(table, place)| (table, place.as_slice())));
            // A drop names none of the rows that it takes.
            interests.observe_tables(decision, &dropped_tables(writes));
            Ok(())
        })
    }

    /// Installs the interests that `decision` leaves, and their slots with them.
    pub(super) fn apply_interests(&mut self, decision: InterestDecision) -> Result<()> {
        for (deadline, edit) in decision.slots() {
            let row = deadline.row();
            let mut slots = self.deadlines.get(&row).cloned().unwrap_or_default();
            edit.apply(decision.at(), deadline, &mut slots)?;
            self.deadlines.replace(row, slots);
        }
        if let Some(interests) = decision.into_registry() { self.interests = Arc::new(interests); }
        Ok(())
    }

    /// Whether the erase of `versions` leaves the row at `key` without a version that stands under the closed units `erased`.
    pub(super) fn erase_leaves_nothing(&self, table: &TableName, key: &[u8], versions: &[VersionAt], erased: &BTreeSet<KeyId>) -> bool {
        !versions.is_empty() && self.tables.get(table).is_some_and(|table| table.rows.get(key).is_some_and(|events| {
            let taken: Vec<_> = table.visible(events, |event| event.erased(erased))
                .map(|(_, event)| versions.contains(&version_at(event.version))).collect();
            !names_row(&taken)
        }))
    }

    /// Ends each deadline and each interest of the rows that `writes` removes at `time`, before the commit's own edits. A row
    /// that the same commit puts again starts without any, and so does one that an erase leaves without a version.
    pub(super) fn end_removed(&mut self, writes: &[Write], time: i64, erased: &BTreeSet<KeyId>) {
        if self.deadlines.is_empty() { return; }
        let rows: BTreeSet<_> = writes.iter().filter_map(|write| self.removed_row(write, time, erased)).collect();
        let tables = dropped_tables(writes);
        if deadlines_w40_step::ends_none(rows.len(), tables.len()) { return; }
        self.end_rows(|_, row| deadlines_w40_step::is_removed(
            tables.contains(&row.table), rows.contains(&(row.table.clone(), row.row_key.as_slice())),
        ));
    }

    /// The row that `write` leaves without a version at `time`. A drop names none of its rows ([`dropped_tables`]).
    fn removed_row<'a>(&self, write: &'a Write, time: i64, erased: &BTreeSet<KeyId>) -> Option<(TableRef, &'a [u8])> {
        let (table, key, removed) = match write {
            Write::Delete { table, key, valid, .. } => (table, key, valid.at(time).contains(time)),
            Write::Erase { table, key, versions, ends_visible, .. } => {
                (table, key, *ends_visible || self.erase_leaves_nothing(table, key, versions, erased))
            }
            Write::Drop(_) | Write::Put { .. } | Write::Define { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. }
            | Write::SetGlobal { .. } | Write::InstantSeries(_) => return None,
        };
        removed.then(|| (table.table_ref(), key.as_slice()))
    }

    /// Ends each deadline and each interest of the rows that `ended` names.
    fn end_rows(&mut self, ended: impl Fn(&Self, &RowAddress) -> bool) {
        let rows: Vec<_> = self.deadlines.keys().filter(|row| ended(self, row)).cloned().collect();
        if rows.is_empty() { return; }
        for row in rows { self.deadlines.replace(row, Slots::default()); }
        self.settle_interests();
    }

    /// Ends each interest whose row keeps no slot for it any more.
    pub(super) fn settle_interests(&mut self) {
        if self.interests.declared().all(|entry| self.keeps_slot(entry)) { return; }
        let declared: Vec<_> = self.interests.declared().filter(|entry| self.keeps_slot(entry)).cloned().collect();
        self.interests = Arc::new(InterestRegistry::new(declared).expect("a part of a registry names each deadline once"));
    }

    fn keeps_slot(&self, entry: &DeclaredInterest) -> bool {
        let deadline = &entry.interest.deadline;
        self.deadlines.get(&deadline.row()).is_some_and(|slots| slots.keeps_interest(&deadline.role))
    }

    /// Whether each interest has its slot, and each slot of an interest is declared.
    pub(super) fn pairs_interests(&self) -> bool {
        let slots: usize = self.deadlines.values().map(|slots| slots.interests().count()).sum();
        let kept = self.interests.declared().all(|entry| self.keeps_slot(entry));
        deadlines_w40_step::is_paired(slots, self.interests.declared().count(), kept)
    }

    /// A branch has no deadline and no interest until it writes one.
    pub(super) fn end_deadlines(&mut self) {
        self.interests = Arc::default();
        self.deadlines = DeadlineSlots::default();
    }

    /// Makes every deadline and interest live in this state the own one of `child`, under events of the child.
    pub(super) fn continue_deadlines(&mut self, child: DatabaseId, birth: [u8; 32], at: Version, masked: &BTreeSet<Uuid>) {
        let live = snapshot_armings(self.deadlines.iter(), |armed| !masked.contains(&armed.event_id));
        let mut slots = continued_slots(live, Uuid::from_bytes(child.0), birth, at.0);
        self.interests.rearm(Rearm::Birth(birth), &mut slots);
        self.deadlines = DeadlineSlots::from_rows(slots);
    }

    fn row_has_ended(&self, row: &RowAddress, erased: &BTreeSet<KeyId>, now: i64) -> bool {
        self.deadline_row_ended(row, erased, Timestamp(now))
    }

    /// Whether the deadlines of `row` have ended at `now`, because the row showed an erased version since this state's own time
    /// ([`has_ended`]). Each commit ends those that ended before it ([`Self::end_shown_erased`]), so every arm here is no later
    /// than that time, and so is every erase but one that a restore went back below, which holds from the cut on.
    pub(super) fn deadline_row_ended(&self, row: &RowAddress, erased: &BTreeSet<KeyId>, now: Timestamp) -> bool {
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
    pub(super) fn end_shown_erased(&mut self, now: Timestamp, erased: &BTreeSet<KeyId>) {
        if erased.is_empty() { return; }
        self.end_rows(|state, row| state.should_end_shown_row(row, now, erased));
    }

    fn should_end_shown_row(&self, row: &RowAddress, now: Timestamp, erased: &BTreeSet<KeyId>) -> bool {
        TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.tables.get(&name))
            .is_some_and(|table| table.def.def.valid_time())
            && self.deadline_row_ended(row, erased, now)
    }

    /// Whether an erase of `units` took the version that the row of an interest shows at this state's own time.
    pub(super) fn has_erased_interests(&self, units: &BTreeSet<KeyId>) -> bool {
        self.interests.declared().any(|entry| self.deadline_row_ended(&entry.interest.deadline.row(), units, Timestamp::MIN))
    }

    /// Ends the interests on the rows that [`Self::has_erased_interests`] finds. The other deadlines of such a row end by the
    /// events that a purge masks.
    pub(super) fn end_erased_interests(&mut self, units: &BTreeSet<KeyId>) {
        let ended: Vec<_> = self.interests.declared().map(|entry| &entry.interest.deadline)
            .filter(|deadline| self.deadline_row_ended(&deadline.row(), units, Timestamp::MIN)).cloned().collect();
        for deadline in ended {
            let row = deadline.row();
            let Some(mut slots) = self.deadlines.get(&row).cloned() else { continue; };
            slots.withdraw_interest(&deadline.role);
            self.deadlines.replace(row, slots);
        }
        self.settle_interests();
    }

    pub(super) fn erased_armings<'a>(&'a self, erased: &'a BTreeSet<KeyId>) -> impl Iterator<Item = Uuid> + 'a {
        self.deadlines.iter().filter(|(row, _)| self.deadline_row_ended(row, erased, Timestamp::MIN))
            .flat_map(|(_, slots)| slots.arming_events())
    }
}

/// The tables that `writes` drops.
fn dropped_tables(writes: &[Write]) -> BTreeSet<TableRef> {
    writes.iter().filter_map(|write| match write { Write::Drop(table) => Some(table.table_ref()), _ => None }).collect()
}

fn event_to_slice(event: &super::Event, erased: &BTreeSet<KeyId>) -> Slice {
    Slice {
        from: event.valid.from, until: event.valid.to.unwrap_or(i64::MAX), written: event.version.system_from,
        taken: match event.stored() {
            EventOp::Put => event.erased(erased).then_some(i64::MIN),
            EventOp::Redacted => Some(i64::MIN),
            EventOp::Delete | EventOp::Erase => None,
        },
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
