#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/erase.rs"]
mod production;

use vstd::prelude::*;

verus! {

fn a_lagging_follower_refuses_touching_reads_at_the_deadline() {
    let withheld = production::should_withhold(9, 8, 9, 500, 500, false);
    assert(withheld);
}

fn inherited_erase_stops_at_the_fork_cut(bound: u64, fork_at: u64, position: u64) {
    let inherited = production::inherited_bound(bound, fork_at);
    assert(position < inherited <==> position <= fork_at && position < bound);
}

fn rearm_never_advances_the_deadline_towards_the_reader(previous: i64, candidate: i64) {
    let updated = production::rearm_due(previous, candidate);
    assert(updated >= previous);
}

fn the_late_cas_does_not_confirm() {
    let accepted = production::arm_timely(501, 500_000_000);
    assert(!accepted);
}

fn stale_and_tainted_publications_are_refused() {
    let stale = production::classify_publication(7, 6, false);
    let tainted = production::classify_publication(7, 7, true);
    assert(stale is Stale);
    assert(tainted is Tainted);
}

fn rotation_precedes_its_receipt() {
    let same_position = production::receipt_is_after_rotation(3, 5, 5);
    assert(!same_position);
    let later = production::receipt_is_after_rotation(3, 5, 6);
    assert(later);
}

}
