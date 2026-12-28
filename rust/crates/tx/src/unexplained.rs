//! What this instance found in the logs that it holds and no operation of the batch explains.
//!
//! A record of an earlier build can hold such a change, and every holder of the log replays it. It is an incident once for
//! each record and instance, however often the database opens again, and each kind of change has a count for the metric.
//! A batch whose commit time lies before its census moment is told in the same way.

use std::{collections::BTreeSet, sync::{Mutex, PoisonError}};

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::timestamp::Timestamp;

#[path = "unexplained_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unexplained_step;
use unexplained_step as step;
pub(crate) use step::Kind;
use step::{Admission, Counts, Kinds};

/// After so many records the first are forgotten, and a replay of one of them reports it again.
const REMEMBERED: usize = 4096;

/// The records that were reported, by database and position.
struct Records(BTreeSet<([u8; 16], u64)>);

impl Records {
    /// Whether this record was not reported yet. It counts as reported from then on.
    fn first(&mut self, database: [u8; 16], position: u64) -> bool {
        let key = (database, position);
        match step::admission(self.0.contains(&key), self.0.len(), REMEMBERED) {
            Admission::Duplicate => return false,
            Admission::Replace => { self.0.pop_first(); }
            Admission::Insert => {}
        }
        self.0.insert(key)
    }
}

struct Reported { records: Records, counts: Counts }

impl Reported {
    const fn new() -> Self {
        Self { records: Records(BTreeSet::new()), counts: Counts { put: 0, erase: 0, drop: 0, remove: 0 } }
    }

    /// Counts the kinds of a record that was not reported yet, and answers whether it is one.
    fn first(&mut self, database: [u8; 16], position: u64, kinds: Kinds) -> bool {
        if !self.records.first(database, position) { return false; }
        self.counts = step::tally(self.counts, kinds);
        true
    }

    fn totals(&self) -> [(&'static str, u64); 4] {
        [("put", self.counts.put), ("erase", self.counts.erase), ("drop", self.counts.drop), ("remove", self.counts.remove)]
    }
}

/// Replay diagnostics shared by the databases of one opener and its metric reader.
pub struct Reports {
    reported: Mutex<Reported>,
    early: Mutex<Records>,
}

impl Default for Reports {
    fn default() -> Self {
        Self { reported: Mutex::new(Reported::new()), early: Mutex::new(Records(BTreeSet::new())) }
    }
}

impl Reports {
    /// Tells the incident of one record of the log, with each change and the table it is of.
    pub(crate) fn report(&self, database: [u8; 16], position: u64, changes: &BTreeSet<(String, Kind)>) {
        let kinds = changes.iter().fold(step::empty(), |kinds, (_, kind)| step::include(kinds, *kind));
        if !step::reportable(kinds) || !self.reported.lock().unwrap_or_else(PoisonError::into_inner).first(database, position, kinds) { return; }
        tracing::error!(target: "rtdb::incident", database = %DatabaseId(database), position, ?changes, code = crate::errors::invalid_record().code.name,
            "No operation of a recorded batch names these changes. The record replays, as it did in the build that wrote it");
    }

    /// Tells the incident of a recorded batch whose commit time lies before its census moment. A census promises that no later batch
    /// is timed below the moment that it answers with, by either time, and a caller may have billed by that.
    pub(crate) fn report_early(&self, database: [u8; 16], position: u64, committed: Timestamp, census: Timestamp) {
        if !self.early.lock().unwrap_or_else(PoisonError::into_inner).first(database, position) { return; }
        tracing::error!(target: "rtdb::incident", database = %DatabaseId(database), position, committed_micros = committed.0,
            census_micros = census.0, code = crate::errors::invalid_record().code.name,
            "The commit time of a recorded batch lies before its census moment. A census that answered with a moment between the two does not hold the batch, so take it again before you bill by it. The record replays");
    }

    /// How many records held an unexplained change, by the kind of the change. No row names a database.
    pub fn totals(&self) -> [(&'static str, u64); 4] { self.reported.lock().unwrap_or_else(PoisonError::into_inner).totals() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separate_instances_report_the_same_record_independently() {
        let first = Reports::default();
        let other = Reports::default();
        let changes = BTreeSet::from([("table".into(), Kind::Put)]);
        first.report([1; 16], 7, &changes);
        first.report([1; 16], 7, &changes);
        assert_eq!(first.totals()[0].1, 1);
        assert_eq!(other.totals()[0].1, 0);
        other.report([1; 16], 7, &changes);
        assert_eq!(other.totals()[0].1, 1);
        assert!(first.early.lock().unwrap().first([1; 16], 7));
        assert!(other.early.lock().unwrap().first([1; 16], 7));
    }

    #[test]
    fn a_record_is_reported_once_and_each_of_its_kinds_is_counted_once() {
        let mut reported = Reported::new();
        let kinds = step::include(step::include(step::empty(), Kind::Put), Kind::Remove);
        assert!(reported.first([1; 16], 7, kinds));
        assert!(!reported.first([1; 16], 7, kinds), "a second replay says nothing");
        assert!(reported.first([2; 16], 7, step::include(step::empty(), Kind::Put)), "another database has records of its own");
        assert_eq!(reported.totals(), [("put", 2), ("erase", 0), ("drop", 0), ("remove", 1)]);
    }

    #[test]
    fn repeated_tables_charge_once_and_saturated_kinds_stay_full() {
        let mut reported = Reported::new();
        reported.counts.erase = u64::MAX;
        let kinds = [Kind::Erase, Kind::Drop, Kind::Drop].into_iter().fold(step::empty(), step::include);
        assert!(reported.first([0; 16], 1, kinds));
        assert_eq!(reported.totals(), [("put", 0), ("erase", u64::MAX), ("drop", 1), ("remove", 0)]);
    }

    #[test]
    fn the_memory_of_reported_records_is_bounded() {
        let mut reported = Reported::new();
        let kinds = step::include(step::empty(), Kind::Drop);
        for position in 0..=REMEMBERED as u64 { assert!(reported.first([1; 16], position, kinds)); }
        assert_eq!(reported.records.0.len(), REMEMBERED);
        assert!(!reported.first([1; 16], REMEMBERED as u64, kinds));
    }
}
