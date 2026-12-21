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

}

fn main() {}
