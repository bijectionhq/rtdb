#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/judge/bounded_add.rs"]
mod bounded_add;
use vstd::prelude::*;

verus! {
fn bounded_add_projects(current: i64, delta: i64, minimum: i64, maximum: i64) -> (result: Option<i64>)
    ensures result.is_some() == bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum),
{
    bounded_add::checked(current, delta, minimum, maximum)
}

// The field always emits the checked value. The counter can omit only an unchanged carrier.
fn selected_puts(current: i64, delta: i64, minimum: i64, maximum: i64, carrier_changed: bool, bound: bool)
    -> (out: Option<(i64, bool)>)
    ensures
        match out {
            Some((next, put)) => bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum)
                && next as int == current as int + delta as int
                && put == (delta != 0 || carrier_changed || bound),
            None => !bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum),
        },
{
    match bounded_add::checked(current, delta, minimum, maximum) {
        Some(next) => Some((next, bounded_add::counter_put(current, next, carrier_changed, bound))),
        None => None,
    }
}

// A clamping add moves the counter toward the request and never further than the request.
fn a_clamped_add_moves_toward_the_request(current: i64, requested: i64, minimum: i64, maximum: i64) {
    let (_, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    if requested > 0 {
        assert(0 <= delta && delta <= requested);
    } else {
        assert(requested <= delta && delta <= 0);
    }
}

// A counter within its bounds stays within them.
fn a_clamped_add_never_leaves_its_bounds(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires minimum <= current <= maximum,
{
    let (next, _) = bounded_add::clamped(current, requested, minimum, maximum);
    assert(minimum <= next && next <= maximum);
}

// A clamping add drops part of the request only at the bound it moves toward.
fn a_clamped_add_stops_only_at_a_bound(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires minimum <= current <= maximum,
{
    let (next, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    if delta != requested {
        if requested > 0 {
            assert(next == maximum);
        } else {
            assert(next == minimum);
        }
    }
}

// Where the refusing add would accept the request, the clamping add applies all of it.
fn a_fitting_add_is_not_clamped(current: i64, requested: i64, minimum: i64, maximum: i64)
    requires bounded_add::counter_sum_is_bounded(current, requested, minimum, maximum),
{
    let (next, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    assert(delta == requested);
    assert(next as int == current as int + requested as int);
}

// A replay accepts what a clamping add states of itself, whatever the counter held.
fn a_clamped_add_replays(current: i64, requested: i64, minimum: i64, maximum: i64) {
    let (_, delta) = bounded_add::clamped(current, requested, minimum, maximum);
    let accepted = bounded_add::may_apply(false, requested, delta);
    assert(bounded_add::clamped_delta(current, requested, minimum, maximum) == delta as int);
    assert(accepted);
}

// A replay accepts the counter that a refusing add leaves.
fn a_checked_add_replays(current: i64, delta: i64, minimum: i64, maximum: i64) {
    if let Some(next) = bounded_add::checked(current, delta, minimum, maximum) {
        let stated = bounded_add::may_apply(true, delta, delta);
        let accepted = bounded_add::may_reach(delta, next, minimum, maximum);
        assert(bounded_add::counter_sum_is_bounded(current, delta, minimum, maximum));
        assert(stated && accepted);
    }
}

}

fn main() {}
