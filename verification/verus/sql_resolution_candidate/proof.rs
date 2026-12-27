#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/judge/atomic_add.rs"]
mod atomic_add;
use vstd::prelude::*;

verus! {
fn atomic_add_projects(current: i64, delta: i64, minimum: i64, maximum: i64) -> (result: Option<i64>)
    ensures result.is_some() == atomic_add::counter_sum_is_bounded(current, delta, minimum, maximum),
{
    atomic_add::checked(current, delta, minimum, maximum)
}

// A replay accepts the counter that a refusing add leaves.
fn a_checked_add_replays(current: i64, delta: i64, minimum: i64, maximum: i64) {
    if let Some(next) = atomic_add::checked(current, delta, minimum, maximum) {
        let accepted = atomic_add::may_reach(delta, next, minimum, maximum);
        assert(atomic_add::counter_sum_is_bounded(current, delta, minimum, maximum));
        assert(accepted);
    }
}

}
fn main() {}
