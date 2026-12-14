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

}

fn main() {}
