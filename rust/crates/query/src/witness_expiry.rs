//! When the end of one row by time alone changes an answer that a witness stands for.
//!
//! A row that expires is gone for every reader from that instant on, and its sweep may come much later.
//! The judge of a witness finds the rows, as they stand at the head that it judges, and asks here for each.

use rtdb_typed_model::summary_witness::SummaryWitness;
use rtdb_typed_index::index_projection::{Image, index_targets};
use rtdb_schema::model::{Defined, Row};
use rtdb_index::{derive::signed, projection::VersionId, section::{IndexDelta, Sign}};
use rtdb_index_witness::{footprint::Effect, witness::{DerivedFootprint, DerivedMatcher}};
use rtdb_value::timestamp::Timestamp;

use crate::liveness::{expiry_by_row, witness_held};

/// The expiry of `row`, where the answer can be another one from then on.
/// The caller has checked that the reader sees the row and that the read selects its place and its valid time.
/// `matcher` holds what the judge folded before: a caller that asks in the order of the expiries, with one matcher, also
/// learns when several of them together leave the bounds of a live answer.
/// `at` is the position of the judged head.
pub fn ends_answer(
    footprint: &DerivedFootprint<SummaryWitness>, matcher: &mut DerivedMatcher<SummaryWitness>,
    defined: &Defined, generation: u64, row: Row, at: u64,
) -> Option<Timestamp> {
    let expiry = row.expires?;
    // A row that had ended at the instant of the read is not in the answer.
    let held = |instant: Option<Timestamp>| witness_held(instant.map(|time| time.0), expiry);
    if expiry_by_row(footprint.is_place_selection(), footprint.row_scope().is_some()) {
        return held(footprint.rows_live_at()).then_some(Timestamp(expiry));
    }
    let mut writes = withdrawn(defined, generation, row, at, expiry);
    writes.retain(|section, _| held(footprint.live_at(section)));
    let matched = matcher.commit(&writes, |_, _| true);
    (matched == Effect::Recheck).then_some(Timestamp(expiry))
}

/// The index entries that a version loses at its expiry.
/// Their keys and statistics alone are matched, so the version keeps no identity of its row.
fn withdrawn(defined: &Defined, generation: u64, row: Row, at: u64, time: i64) -> IndexDelta {
    let slice = rtdb_changes::changes::span(row.valid);
    let image = Image { row, version: VersionId { iid: [0; 16], system_from: time, version: 0, ordinal: 0 } };
    index_targets(defined, generation, time).map(|target| {
        let mut entries = Vec::new();
        signed(&target, (at, time), &image, Sign::Minus, &[slice], true, &mut entries);
        (target.key, entries)
    }).collect()
}
