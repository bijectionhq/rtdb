//! Composition of the production decisions at replay, settlement and read boundaries.

use crate::{arrow_answer_step, control_step, drawn_step, missing_step, section_step, series_admission_step};
use vstd::prelude::*;

verus! {

/// When the lower bound is the previous page's last sample, it already counts towards the pair.
fn no_third_present(first: i64, middle: i64, last: i64, now: i64) {
    let left = series_admission_step::follows_sample(
        series_admission_step::SeriesOrder::Around(now), first < middle, true, first, middle,
    );
    let right = series_admission_step::follows_sample(
        series_admission_step::SeriesOrder::Around(now), middle < last, true, middle, last,
    );
    assert(!(left && right));
    let fresh = series_admission_step::follows_sample(
        series_admission_step::SeriesOrder::Around(now), true, false, middle, last,
    );
    assert(fresh);
}

/// The decoded register, the journal header and the live database must agree on one optional witness.
fn register_replay_preserves_the_clock(
    snapshot: Option<i64>, written: Option<i64>, live: Option<i64>, trailing: usize, parent: bool,
) {
    let same = control_step::witnessed_at(written, live);
    let header = control_step::follows(1, 1, parent, same);
    let payload = control_step::register_fits(trailing, snapshot, live);
    let consumed = control_step::read_out(trailing);
    assert((header && payload) == (parent && consumed && snapshot == written && written == live));
}

/// An older checkpoint may need collection. Replaying the same floor again cannot require it.
fn restoring_a_floor_once_is_enough(held: u64, recorded: u64, head: u64, observed: u64) {
    let bounded = control_step::register_floor(held, recorded, head);
    let missing = control_step::raises_floor(held, recorded);
    let reached = control_step::floor_agrees(observed, recorded);
    if bounded && (!missing || reached) {
        let installed = if missing { observed } else { held };
        let again = control_step::register_floor(installed, recorded, head);
        let another = control_step::raises_floor(installed, recorded);
        assert(again && !another && held <= installed && installed == recorded);
    }
}

/// Replaying a stationary change requires the original parent, a changed register and a complete payload.
fn stationary_register_replay(parent: bool, unchanged: bool, trailing: usize, snapshot: Option<i64>, live: Option<i64>) {
    let entry = control_step::stationary_entry(parent, unchanged);
    let complete = control_step::register_fits(trailing, snapshot, live);
    let consumed = control_step::read_out(trailing);
    assert(((entry is Journal) && complete) == (parent && !unchanged && consumed && snapshot == live));
    assert((entry is Unchanged) ==> parent && unchanged);
}

proof fn a_disposed_member_owes_neither_line(issuer: bool, disposed: bool, discharged: bool)
    requires disposed, disposed ==> discharged,
    ensures !missing_step::needs_disposal(disposed), !missing_step::needs_rewrite(issuer, discharged),
{
}

proof fn a_scalar_draw_can_use_one_piece(rows: usize, places: Seq<(usize, usize)>)
    requires drawn_step::scalar(rows) is Some, places.len() == rows,
    ensures drawn_step::uniform(places, places[0].0),
{
    assert forall|i: int| 0 <= i < places.len() implies (#[trigger] places[i]).0 == places[0].0 by {
        assert(i == 0);
    }
}

proof fn scan_and_section_headers_are_distinct(
    index: ([u8; 32], [u8; 8]), incarnation: [u8; 8], scope: [u8; 32], erasures: [u8; 32],
)
    ensures
        section_step::framed(None, incarnation, scope, erasures)
            != section_step::framed(Some(index), incarnation, scope, erasures),
{
    assert(section_step::framed(None, incarnation, scope, erasures).len() == 72);
    assert(section_step::framed(Some(index), incarnation, scope, erasures).len() == 112);
}

proof fn arrow_and_series_accept_the_same_address_width(bytes: usize, max: usize)
    ensures arrow_answer_step::key_size(bytes, max) <==> series_admission_step::key_size(bytes, max),
{
}

proof fn every_selected_instant_has_a_nonempty_window(at: i64, from: i64, end: Option<i64>)
    requires series_admission_step::inside(at, from, end),
    ensures series_admission_step::before_end(from, end),
{
}

proof fn present_is_inside_the_straddling_interval(prior: i64, now: i64, next: i64)
    requires series_admission_step::straddles(prior, now, next),
    ensures series_admission_step::inside(now, prior, Some(next)),
{
}

}
