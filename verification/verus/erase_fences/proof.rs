#[path = "../../../rust/crates/erase-ledger/src/mark_step.rs"]
mod mark;
#[path = "../../../rust/crates/row-deadlines/src/head_fence.rs"]
mod head;

use vstd::prelude::*;

verus! {

/// `RTDB.Erase.Lifetime.Step.mark` over the production step: a raise to the erase's position covers it, and no later raise,
/// by any publisher and to any position, uncovers it.
fn an_acknowledged_erase_stays_marked(standing: Option<u64>, erase: u64, closed: bool, closed_later: bool, other: Option<u64>) {
    if let Some(marked) = mark::raised(standing, closed, Some(erase)) {
        assert(mark::covers(marked, Some(erase)));
        if let Some(later) = mark::raised(marked, closed_later, other) {
            assert(mark::covers(later, Some(erase)));
        }
    }
}

/// `RTDB.Erase.DeadlineSweep.a_listed_unreached_object_is_never_reached` over the production test: a publication staged at
/// or below the head that was read compares a version the moved head no longer has.
/// The premise is the head's compare and swap: a head's version only grows.
fn a_fenced_publication_never_lands(before: u64, moved: u64, Ghost(staged): Ghost<u64>, Ghost(later): Ghost<u64>)
    requires staged <= before, moved <= later,
{
    if head::fences_publication(before, moved) {
        assert(staged != later);
    }
}

}

fn main() {}
