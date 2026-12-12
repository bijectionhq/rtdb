//! Passive row-deadline slots on an embedded database's head.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_crypto::row_iid::RowIidKey;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_history::row_deadline::{DEFAULT_FIRED_PAGE_SIZE, FiredKey, FiredRow, MAX_FIRED_PAGE_SIZE, RowAddress, RowRange, reconcile_restored_slots};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, IncorrectKind, Kind},
    hash::Digest,
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use uuid::Uuid;

use rtdb_typed::{model::TableName, submit::{Mutation, Write, reaction::{EnrollmentEdit, ReactionAddress, ReactionRegistry}}};

use super::{MemoryDatabase, Result, State};

impl MemoryDatabase {
    /// Fire every armed slot whose deadline has been reached by the supplied keeper-time lower bound.
    /// Firing changes the slot state at the head without writing a transaction.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> Result<()> {
        self.require_live()?;
        self.witness_time(witnessed);
        let now = self.retention.witnessed_time().0;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let due: Vec<_> = self.state.deadlines.iter().filter(|(row, _)| !self.state.deadline_row_erased(row, &erased))
            .flat_map(|(row, slots)| slots.armed().filter(|(_, armed)| armed.at_micros <= now)
                .map(move |(role, armed)| (row.clone(), role.to_owned(), armed.event_id)))
            .collect();
        if due.is_empty() { return Ok(()); }

        let state = Arc::make_mut(&mut self.state);
        for (row, role, event_id) in due {
            state.deadlines.get_mut(&row).expect("the due row was selected at this head")
                .fire(&role, event_id, now).expect("an eligible slot fires");
        }
        let entry = self.history.get_mut(&self.head).expect("the head snapshot is retained");
        entry.state = Arc::clone(&self.state);
        Ok(())
    }

    /// The fired, unclaimed slots at the head in hosted fired-key order, after the exclusive continuation.
    /// A zero limit selects the hosted default.
    pub fn fired_deadlines(&self, rows: RowRange<'_>, after: Option<&FiredKey>, limit: u32) -> Result<Vec<FiredRow>> {
        self.require_live()?;
        if limit > MAX_FIRED_PAGE_SIZE {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid fired deadline page size"));
        }
        let limit = if limit == 0 { DEFAULT_FIRED_PAGE_SIZE } else { limit as usize };
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        let fired = self.state.deadlines.iter()
            .filter(|(row, _)| rows.contains(row) && !self.state.deadline_row_erased(row, &erased))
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

    pub(super) fn restore_deadlines(&mut self, state: &mut State, cap: u64, marker: u64, erased: &BTreeSet<UnitDigest>) {
        self.masked_armings.extend(self.state.erased_armings(erased));
        let cap_time = self.timed_cut(cap, state).system_time;
        let reactions: BTreeMap<_, _> = state.deadlines.iter().filter(|(row, _)| ReactionAddress::parts(&row.row_key).is_some())
            .map(|(row, slots)| (row.clone(), slots.rewind_reaction(self.state.deadlines.get(row), cap_time, marker, cap)))
            .collect();
        let folded = state.deadlines.iter().filter(|(row, _)| ReactionAddress::parts(&row.row_key).is_none() && !state.deadline_row_erased(row, erased))
            .map(|(row, slots)| {
                let armings = slots.folded_armings().filter(|(_, armed)| !self.masked_armings.contains(&armed.event_id))
                    .map(|(role, armed)| (role.to_owned(), armed)).collect();
                (row.clone(), armings)
            }).collect();
        state.deadlines = reconcile_restored_slots(
            folded, &self.state.deadlines, cap_time, marker, cap, self.retention.witnessed_time(),
        );
        state.deadlines.extend(reactions);
    }
}

impl State {
    pub(super) fn apply_reactions(&mut self, at: Version, selected: Option<(Digest, &[Mutation])>, writes: &[Write], keys: &RowIidKey) -> Result<()> {
        let decision = self.reactions.decide(at, selected, |interests, decision| {
            if interests.is_empty() { return Ok(()); }
            let rows: Vec<_> = writes.iter().filter_map(Write::row_key).map(|(table, key)| (table.table_ref(), key)).collect();
            interests.observe(decision, rows.iter().map(|(table, key)| (table, key.as_slice())),
                |table, key| keys.row_coordinate(table, key))
        })?;
        for edit in decision.enrollments() {
            if let EnrollmentEdit::Enroll { interest, .. } = edit { interest.require_ordinary_custody()?; }
        }
        if !decision.lane_edits().is_empty() {
            return Err(rtdb_value::error::Anomaly::from_code(
                rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
                "The embedded deadline state does not hold signed lane cursors",
            ));
        }
        let withdrawn: BTreeSet<_> = decision.enrollments().iter().filter_map(|edit| match edit {
            EnrollmentEdit::Withdraw { id, .. } => Some(*id),
            EnrollmentEdit::Enroll { .. } => None,
        }).collect();
        if !withdrawn.is_empty() {
            self.deadlines.retain(|row, _| ReactionAddress::parts(&row.row_key).is_none_or(|(_, id)| !withdrawn.contains(&id)));
        }
        for (address, edit) in decision.slots() {
            let row = address.row();
            let slots = self.deadlines.entry(row.clone()).or_default();
            edit.apply(decision.version(), slots)?;
            if slots.is_empty() { self.deadlines.remove(row); }
        }
        if let Some(registry) = decision.into_registry() {
            self.reactions = Arc::new(registry);
        }
        Ok(())
    }

    pub(super) fn inherit_reactions(&mut self, filter: Option<&ForkFilter>, birth: [u8; 32]) -> Result<()> {
        if let Some(filter) = filter {
            let selected = self.reactions.enrollments().filter(|entry| entry.interest.intersects(filter)).cloned();
            self.reactions = Arc::new(ReactionRegistry::from_enrollments(selected)?);
        }
        self.deadlines.retain(|row, slots| {
            let Some((place, _)) = ReactionAddress::parts(&row.row_key) else { return true; };
            if !filter.is_none_or(|filter| ReactionAddress::place_selected(filter, &row.table, place)) { return false; }
            *slots = slots.fork_reaction(birth);
            !slots.is_empty()
        });
        Ok(())
    }

    fn deadline_row_erased(&self, row: &RowAddress, erased: &BTreeSet<UnitDigest>) -> bool {
        if erased.is_empty() { return false; }
        let Some(table) = TableName::new(&row.table.schema, &row.table.table).and_then(|name| self.tables.get(&name)) else {
            return false;
        };
        let now = self.time.unwrap_or(Timestamp::MIN).0;
        table.rows.get(&row.row_key).and_then(|events| events.iter().rev().find(|event| event.valid.contains(now)))
            .is_some_and(|event| event.erased(erased))
    }

    pub(super) fn erased_armings<'a>(&'a self, erased: &'a BTreeSet<UnitDigest>) -> impl Iterator<Item = Uuid> + 'a {
        self.deadlines.iter().filter(|(row, _)| self.deadline_row_erased(row, erased))
            .flat_map(|(_, slots)| slots.arming_events())
    }
}
