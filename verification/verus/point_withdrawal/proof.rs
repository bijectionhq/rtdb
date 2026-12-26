#[path = "../../../rust/crates/erasure/src/passes/collection/withdrawal.rs"]
mod production;

use production::Step;
use vstd::prelude::*;

verus! {

fn the_live_database_cannot_release_a_recovery_point(db: u128, reached: bool, root: bool, claimed: bool) {
    let waits = production::superseded(reached, root);
    let released = production::released_by_custody(db);
    let next = production::step(true, waits, released, claimed);
    assert(next == Step::Hold);
    let after_release = production::step(true, waits, true, claimed);
    assert(after_release == Step::Collect <==> !reached && !root && !claimed);
}

fn collection_requires_a_complete_disjoint_listing(whole: bool, overlap: bool, released: bool) {
    let claim = production::may_need(whole, overlap);
    let next = production::step(true, true, released, claim);
    assert(next == Step::Collect <==> released && whole && !overlap);
}

fn no_object_goes_while_a_point_claims_it(late: bool, waits: bool, released: bool) {
    let next = production::step(late, waits, released, true);
    assert(next != Step::Collect);
}

/// A legal hold can cover what waits, so neither a claim nor an object goes before the custodian decided.
fn nothing_goes_without_the_custodian(late: bool, waits: bool, claimed: bool) {
    let next = production::step(late, waits, false, claimed);
    assert(next == Step::Hold);
}

/// The withdrawal changes `claimed` alone. So the same pass goes on with the objects after it, and so does the next pass
/// where that one stopped in between.
fn a_pass_after_a_withdrawal_goes_on(late: bool, waits: bool, released: bool) {
    let first = production::step(late, waits, released, true);
    let second = production::step(late, waits, released, false);
    assert(first == Step::Withdraw ==> second == Step::Collect);
}

fn nothing_goes_before_the_margin(waits: bool, released: bool, claimed: bool) {
    let next = production::step(false, waits, released, claimed);
    assert(next == Step::Hold);
}

/// What goes had left every root from `oldest` on.
fn a_kept_root_covers_what_goes(at: u64, oldest: u64, kept: u64)
    requires
        oldest <= kept,
{
    if production::falls_under(at, oldest) {
        assert(at <= kept);
    }
}

}

fn main() {}
