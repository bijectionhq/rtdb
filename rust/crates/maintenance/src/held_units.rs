//! What the unit evidence of a file says, held to the rows that a rewrite of the file reads.
#[path = "held_units_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_units_step;

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::RecordedUnits;
use rtdb_format::batch::EventBatch;
use rtdb_value::{id::TableRef, unit_digest::UnitDigest};

use crate::{EvidenceRewrite, MissedUnits};

/// The unit evidence of a file, and what the rows read so far carry that it leaves out.
#[derive(Default)]
pub struct HeldUnits {
    recorded: RecordedUnits,
    rows: u64,
    closed: BTreeSet<UnitDigest>,
    open: BTreeSet<UnitDigest>,
}

impl HeldUnits {
    pub fn of(recorded: RecordedUnits) -> Self { Self { recorded, ..Self::default() } }

    /// Forgets what an earlier attempt read, which the next one reads again.
    pub(crate) fn restart(&mut self) { *self = Self::of(std::mem::take(&mut self.recorded)); }

    pub(crate) fn is_recorded(&self) -> bool { held_units_step::has_evidence(self.recorded.is_empty()) }

    /// Holds the evidence to one row of the file, which carries `units`.
    pub(crate) fn hold_to(&mut self, units: impl IntoIterator<Item = UnitDigest>, closes: impl Fn(&UnitDigest) -> bool) {
        let mut missed = false;
        for unit in units {
            let missing = self.recorded.misses(unit);
            missed = held_units_step::row_missed(missed, missing);
            if !missing { continue; }
            match held_units_step::keep_closed(closes(&unit), self.open.len(), MissedUnits::MOST_OPEN) {
                Some(true) => { self.closed.insert(unit); }
                Some(false) => { self.open.insert(unit); }
                None => {}
            }
        }
        self.rows = held_units_step::finish_row(self.rows, missed);
    }

    /// Holds the evidence to each row of a page whose units can be read. An erase that patches the page must not stop at another.
    pub fn hold_to_page(&mut self, table: &TableRef, page: &RecordBatch, closes: impl Fn(&UnitDigest) -> bool, memory: &Arc<MemoryBudget>) {
        if !self.is_recorded() { return; }
        let Ok(events) = EventBatch::new(page.clone()) else { return };
        for row in 0..events.len() {
            let read = events.borrow_event(row).and_then(|event| rtdb_catalog::erasure_units_of(table, &event, memory));
            if let Some(units) = held_units_step::readable_units(read) {
                self.hold_to(units, &closes);
            }
        }
    }

    /// What the evidence of `file` left out, `None` where it named every unit of the rows read.
    pub fn missed(&self, database: uuid::Uuid, table: &TableRef, file: &ObjectKey, by: EvidenceRewrite) -> Option<MissedUnits> {
        held_units_step::has_misses(self.rows).then(|| MissedUnits {
            database, table: table.clone(), file: file.to_string(), rows: self.rows, by, closed: self.closed.clone(), open: self.open.clone(),
        })
    }
}
