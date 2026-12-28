//! Arrow answers, missing erasure evidence, volatile draws, section cursors and instant series admission.

use crate::{arrow_answer_step, drawn_step, missing_step, section_step, series_admission_step};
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
