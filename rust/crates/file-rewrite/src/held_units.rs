//! What the unit evidence of a file says, held to the rows that a rewrite of the file reads.
#[path = "held_units_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_units_step;

use std::sync::Arc;

use arrow_array::RecordBatch;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::RecordedUnits;
use rtdb_format::batch::EventBatch;
use rtdb_storage_encoding::key_id::KeyId;
use rtdb_storage_encoding::id::TableRef;

use crate::findings::{EvidenceRewrite, MissedUnits};

/// The unit evidence of a file, and what the rows read so far carry that it leaves out.
pub struct HeldUnits {
    recorded: RecordedUnits,
    misses: held_units_step::Misses<KeyId>,
}

impl Default for HeldUnits {
    fn default() -> Self { Self::of(RecordedUnits::default()) }
}

impl HeldUnits {
    pub fn of(recorded: RecordedUnits) -> Self { Self { recorded, misses: held_units_step::fresh() } }

    /// Forgets what an earlier attempt read, which the next one reads again.
    pub fn restart(&mut self) { held_units_step::reset_misses(&mut self.misses); }

    /// Holds the evidence to one row of the file, which carries `units`.
    pub fn hold_to(&mut self, units: impl IntoIterator<Item = KeyId>, closes: impl Fn(&KeyId) -> bool) {
        let mut missed = false;
        for unit in units {
            let missing = self.recorded.misses(unit);
            missed = held_units_step::row_missed(missed, missing);
            if missing {
                held_units_step::record_miss(&mut self.misses, unit, closes(&unit), MissedUnits::MOST_OPEN);
            }
        }
        self.misses.rows = held_units_step::finish_row(self.misses.rows, missed);
    }

    /// Holds the evidence to each row of a page whose units can be read. An erase that patches the page must not stop at another.
    pub fn hold_to_page(&mut self, table: &TableRef, page: &RecordBatch, closes: impl Fn(&KeyId) -> bool, memory: &Arc<MemoryBudget>) {
        if !held_units_step::has_evidence(self.recorded.is_empty()) { return; }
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
        held_units_step::has_misses(self.misses.rows).then(|| MissedUnits {
            database, table: table.clone(), file: file.to_string(), rows: self.misses.rows, by,
            closed: self.misses.closed.clone(), open: self.misses.sample.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_forgets_all_misses_including_closed_units_beyond_the_sample_limit() {
        let mut held = HeldUnits::default();
        let sampled = KeyId([1; 32]);
        let closed = KeyId([2; 32]);
        held.misses.rows = 1;
        held_units_step::record_miss(&mut held.misses, sampled, false, 1);
        held_units_step::record_miss(&mut held.misses, KeyId([3; 32]), false, 1);
        held_units_step::record_miss(&mut held.misses, closed, true, 1);
        assert_eq!(held.misses.sample, [sampled].into());
        assert_eq!(held.misses.closed, [closed].into());
        assert_eq!(held.misses.rows, 1);

        held.restart();
        assert_eq!(held.misses.rows, 0);
        assert!(held.misses.sample.is_empty());
        assert!(held.misses.closed.is_empty());
    }
}
