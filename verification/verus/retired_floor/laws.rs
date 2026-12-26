// What the retirement floor of a family gives to an admission under it (`rtdb_keys` `RetirementTimes`, `check_target`).
use crate::retired_floor::{Retirement, expired, judge_retirement, judge_target, raised};
use vstd::prelude::*;

verus! {

pub fn a_lagging_witness_cannot_reopen_retired_work(lower: i64, floor: Option<i64>, witness: i64, expiry: i64, opened: bool) {
    let through = raised(floor, lower);
    let verdict = judge_target(Some(witness), Some(through), expiry, opened);
    assert(verdict is Admit ==> opened && lower < expiry && witness < expiry);
    assert(verdict is Admit && floor is Some ==> floor->0 < expiry);
}

/// What has passed stays past, whatever bound the keeper witnesses next and however often the floor rises.
pub fn the_past_stays_past(floor: Option<i64>, lower: i64, expiry: i64, later: &[i64], witness: i64) {
    let was = expired(lower, floor, expiry);
    let mut held = raised(floor, lower);
    let mut reached = was;
    let mut at = 0usize;
    while at < later.len()
        invariant
            at <= later@.len(),
            was ==> reached,
            reached <==> expiry <= held,
        decreases later@.len() - at,
    {
        let bound = later[at];
        reached = reached || expiry <= bound;
        held = raised(Some(held), bound);
        at = at + 1;
    }
    let is = expired(witness, Some(held), expiry);
    assert(was ==> is);
    assert(is <==> reached || expiry <= witness);
}

/// A binding that is admitted after a closure retired outlives the retirement, and so all work that the closure could admit.
pub fn an_admitted_binding_outlives_the_retired_work(
    closed_at: i64, allowance: u64, bound: u64, mint: Option<i64>, work: Option<i64>, lower: i64, floor: Option<i64>,
    witness: i64, expiry: i64,
) {
    if let Retirement::Through(through) = judge_retirement(closed_at, allowance, bound, mint, work, lower, floor) {
        let gone = expired(witness, Some(through), expiry);
        assert(!gone ==> closed_at + bound + allowance < expiry);
        assert(!gone && mint is Some ==> mint->0 + bound < expiry);
        assert(!gone && work is Some ==> work->0 < expiry);
    }
}

}
