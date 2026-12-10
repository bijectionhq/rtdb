//! Passive row-deadline slots on an embedded database's head.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_history::row_deadline::{DEFAULT_FIRED_PAGE_SIZE, FiredKey, FiredRow, MAX_FIRED_PAGE_SIZE, RowAddress, RowRange, reconcile_restored_slots};
use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use uuid::Uuid;

use crate::model::TableName;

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

    pub(super) fn restore_deadlines(&mut self, state: &mut State, cap: u64, marker: u64) {
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(rtdb_value::coord::DatabaseId(self.id));
        self.masked_armings.extend(self.state.erased_armings(&erased));
        let cap_time = self.timed_cut(cap, state).system_time;
        let folded = state.deadlines.iter().filter(|(row, _)| !state.deadline_row_erased(row, &erased))
            .map(|(row, slots)| {
                let armings = slots.folded_armings().filter(|(_, armed)| !self.masked_armings.contains(&armed.event_id))
                    .map(|(role, armed)| (role.to_owned(), armed)).collect();
                (row.clone(), armings)
            }).collect();
        state.deadlines = reconcile_restored_slots(
            folded, &self.state.deadlines, cap_time, marker, cap, self.retention.witnessed_time(),
        );
    }
}

impl State {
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
