//! Composition laws for the key homes, the site of an embedded database, interest checkpoints, restores in place, slot timers
//! and decoded rows.

use crate::{in_place_w40_step, interest_cuts_w40_step, key_home_w40_step, materialized_w40_step, row_deadlines_w40_step, series_w40_step, site_w40_step};
use vstd::prelude::*;

verus! {

/// A pattern lies in the log's home exactly where its area says so, unless it covers a whole home.
proof fn an_area_lies_in_one_home(keys: key_home_w40_step::Keys)
    requires !(keys is All),
    ensures key_home_w40_step::of_log(keys) <==> key_home_w40_step::area(keys) is Log,
{
}

/// Only a pattern of the keys that are filed by pool can need one.
proof fn only_a_pool_area_needs_a_pool(keys: key_home_w40_step::Keys)
    ensures key_home_w40_step::of_one_pool(keys) ==> key_home_w40_step::area(keys) is Pool,
{
}

/// What stands after two entries.
spec fn after_both(seen: site_w40_step::Seen, first: site_w40_step::Sighting, second: site_w40_step::Sighting) -> Option<site_w40_step::Seen> {
    match site_w40_step::after(seen, first) {
        Some(next) => site_w40_step::after(next, second),
        None => None,
    }
}

/// A directory is listed in no order, so none may matter, except which of two markers came first. Two are refused either way.
proof fn the_order_of_a_listing_does_not_matter(
    seen: site_w40_step::Seen, one: site_w40_step::Sighting, other: site_w40_step::Sighting,
)
    ensures after_both(seen, one, other) == after_both(seen, other, one),
{
}

/// No later entry takes a conflict back, so a listing may end at the first entry that is foreign.
proof fn a_conflict_stays(seen: site_w40_step::Seen, entry: site_w40_step::Sighting)
    requires seen.mark is Some, site_w40_step::conflicts(seen),
    ensures site_w40_step::after(seen, entry) matches Some(next) ==> site_w40_step::conflicts(next),
{
}

/// A path is never both free for a creation and open to one that reads it.
proof fn a_site_is_created_or_opened(
    layout: site_w40_step::Layout, creator: site_w40_step::Profile, reader: site_w40_step::Profile,
)
    ensures !(site_w40_step::claims(layout, creator) is Occupied) ==> site_w40_step::opens(layout, reader) is Absent,
{
}

/// Once it is published, a creation is served to its own kind and to no other.
proof fn a_published_creation_serves_its_own_kind(owner: site_w40_step::Profile, reader: site_w40_step::Profile)
    ensures
        site_w40_step::claims(site_w40_step::Layout::Creating(owner), owner) is Resumes,
        site_w40_step::opens(site_w40_step::Layout::Ready(owner), reader) is Serves <==> owner == reader,
{
}

/// A checkpoint that is taken at one floor can be taken at every later one.
proof fn a_later_floor_keeps_what_is_by_it(cut: Option<interest_cuts_w40_step::Cut>, version: u64, later: u64)
    requires interest_cuts_w40_step::is_by(cut, version), version <= later,
    ensures interest_cuts_w40_step::is_by(cut, later),
{
}

/// A raised cut keeps every row that stood at the lower one.
proof fn a_row_that_stands_goes_on_standing(foreign: bool, position: u64, cut: u64, later: u64)
    requires materialized_w40_step::stands(foreign, position, cut), cut <= later,
    ensures materialized_w40_step::stands(foreign, position, later),
{
}

/// The lookback of a frame reduction ends before the window that it leads up to, so no edit of that instant alone meets the window.
fn a_prior_probe_ends_before_the_window(frames: bool, lo: i64, from: i64) -> (out: Option<(i64, bool)>)
    ensures out matches Some(at) ==> at.0 < from && !at.1,
{
    match series_w40_step::prior_end(frames, lo, from) {
        Some(hi) => Some((hi, series_w40_step::meets_window(from, None, (hi, hi)))),
        None => None,
    }
}

/// A head that the resume goes on to is never judged the one that was refused, if that one was named with its time.
fn a_followed_head_is_another(asked: in_place_w40_step::Head, stands: Option<in_place_w40_step::Head>) -> (out: bool)
    requires asked.1 is Some,
    ensures !out,
{
    match in_place_w40_step::followed(asked, stands) {
        Some(next) => in_place_w40_step::is_judged(next, asked),
        None => false,
    }
}

/// An append that arms a slot and takes it back leaves no timer behind and tells of no end.
fn a_timer_taken_back_was_never_there() -> (out: bool)
    ensures out,
{
    let armed = row_deadlines_w40_step::timer_turn(false, false, true, false);
    let cancelled = row_deadlines_w40_step::timer_turn(false, true, false, armed.arms);
    cancelled.drops && !cancelled.ends && !cancelled.arms
}

}
