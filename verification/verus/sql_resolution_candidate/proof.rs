#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/judge/atomic_add.rs"]
mod atomic_add;
use vstd::prelude::*;

verus! {
fn atomic_add_projects(current: i64, delta: i64, minimum: i64, maximum: i64) -> (result: Option<i64>)
    ensures result.is_some() == atomic_add::counter_sum_is_bounded(current, delta, minimum, maximum),
{
    atomic_add::checked(current, delta, minimum, maximum)
}

// A successful read supplies the live value or, for a missing or expired row, zero.
fn a_checked_add_replays(live: Option<i64>, delta: i64, minimum: i64, maximum: i64) {
    let current = match live { Some(value) => value, None => 0 };
    if let Some(next) = atomic_add::checked(current, delta, minimum, maximum) {
        let accepted = atomic_add::may_reach(delta, next, minimum, maximum);
        assert(atomic_add::counter_sum_is_bounded(current, delta, minimum, maximum));
        assert(live is None ==> next == delta);
        assert(accepted);
    } else {
        assert(live is None ==> (delta < minimum || maximum < delta));
    }
}

}
fn main() {}
