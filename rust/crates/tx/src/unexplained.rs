//! What this process found in the logs that it holds and no operation of the batch explains.
//!
//! A record of an earlier build can hold such a change, and every holder of the log replays it. It is an incident once for
//! each record and process, however often the database opens again, and each kind of change has a count for the metric.
//! A batch whose commit time lies before its census moment is told in the same way.

use std::{collections::BTreeSet, sync::{Mutex, PoisonError}};

use rtdb_value::{coord::DatabaseId, id::Iid, timestamp::Timestamp};

/// The kinds that a replay can report. The others are refused at every occasion (`transact/adapter_resolve/licence.rs`).
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Kind { Put, Erase, Drop, Remove }

/// After so many records the first are forgotten, and a replay of one of them reports it again.
const REMEMBERED: usize = 4096;

/// The records that were reported, by database and position.
struct Records(BTreeSet<([u8; 16], u64)>);

impl Records {
    /// Whether this record was not reported yet. It counts as reported from then on.
    fn first(&mut self, database: [u8; 16], position: u64) -> bool {
        if self.0.contains(&(database, position)) { return false; }
        if self.0.len() >= REMEMBERED { self.0.pop_first(); }
        self.0.insert((database, position))
    }
}

struct Reported { records: Records, put: u64, erase: u64, drop: u64, remove: u64 }

impl Reported {
    const fn new() -> Self { Self { records: Records(BTreeSet::new()), put: 0, erase: 0, drop: 0, remove: 0 } }

    /// Counts the kinds of a record that was not reported yet, and answers whether it is one.
    fn first(&mut self, database: [u8; 16], position: u64, kinds: &BTreeSet<Kind>) -> bool {
        if !self.records.first(database, position) { return false; }
        for kind in kinds {
            let count = match kind {
                Kind::Put => &mut self.put, Kind::Erase => &mut self.erase, Kind::Drop => &mut self.drop, Kind::Remove => &mut self.remove,
            };
            *count = count.saturating_add(1);
        }
        true
    }

    fn totals(&self) -> [(&'static str, u64); 4] {
        [("put", self.put), ("erase", self.erase), ("drop", self.drop), ("remove", self.remove)]
    }
}

static REPORTED: Mutex<Reported> = Mutex::new(Reported::new());
static EARLY: Mutex<Records> = Mutex::new(Records(BTreeSet::new()));
static UNREAD: Mutex<Records> = Mutex::new(Records(BTreeSet::new()));

/// A row of a recorded batch with cells that no reader decodes: its table, its id and the columns of these cells.
pub(crate) type UnreadRow = (String, Iid, Vec<String>);

/// Tells the incident of one record of the log, with each change and the table it is of.
pub(crate) fn report(database: [u8; 16], position: u64, changes: &BTreeSet<(String, Kind)>) {
    let kinds = changes.iter().map(|(_, kind)| *kind).collect();
    if changes.is_empty() || !REPORTED.lock().unwrap_or_else(PoisonError::into_inner).first(database, position, &kinds) { return; }
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(database), position, ?changes, code = crate::errors::invalid_record().code.name,
        "No operation of a recorded batch names these changes. The record replays, as it did in the build that wrote it");
}

/// Tells the incident of a recorded batch whose commit time lies before its census moment. A census promises that no later batch
/// is timed below the moment that it answers with, by either time, and a caller may have billed by that.
pub(crate) fn report_early(database: [u8; 16], position: u64, committed: Timestamp, census: Timestamp) {
    if !EARLY.lock().unwrap_or_else(PoisonError::into_inner).first(database, position) { return; }
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(database), position, committed_micros = committed.0,
        census_micros = census.0, code = crate::errors::invalid_record().code.name,
        "The commit time of a recorded batch lies before its census moment. A census that answered with a moment between the two does not hold the batch, so take it again before you bill by it. The record replays");
}

/// Tells the incident of a recorded batch that holds cells which no reader decodes, with each row and its columns.
pub(crate) fn report_unread(database: [u8; 16], position: u64, rows: &[UnreadRow]) {
    if rows.is_empty() || !UNREAD.lock().unwrap_or_else(PoisonError::into_inner).first(database, position) { return; }
    tracing::error!(target: "rtdb::incident", database = %DatabaseId(database), position, ?rows, code = crate::errors::invalid_record().code.name,
        "A recorded batch holds cells that cannot be decoded. They count as absent and everything else replays. Write these rows again or erase them");
}

/// How many records held an unexplained change, by the kind of the change. No row names a database.
pub fn totals() -> [(&'static str, u64); 4] { REPORTED.lock().unwrap_or_else(PoisonError::into_inner).totals() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_is_reported_once_and_each_of_its_kinds_is_counted_once() {
        let mut reported = Reported::new();
        let kinds = BTreeSet::from([Kind::Put, Kind::Remove]);
        assert!(reported.first([1; 16], 7, &kinds));
        assert!(!reported.first([1; 16], 7, &kinds), "a second replay says nothing");
        assert!(reported.first([2; 16], 7, &BTreeSet::from([Kind::Put])), "another database has records of its own");
        assert_eq!(reported.totals(), [("put", 2), ("erase", 0), ("drop", 0), ("remove", 1)]);
    }

    #[test]
    fn the_memory_of_reported_records_is_bounded() {
        let mut reported = Reported::new();
        let kinds = BTreeSet::from([Kind::Drop]);
        for position in 0..=REMEMBERED as u64 { assert!(reported.first([1; 16], position, &kinds)); }
        assert_eq!(reported.records.0.len(), REMEMBERED);
        assert!(!reported.first([1; 16], REMEMBERED as u64, &kinds));
    }
}
