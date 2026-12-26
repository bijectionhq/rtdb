use crate::pin_step::{count, holding, read_classes, size, write_class};
use vstd::prelude::*;

verus! {

/// M59: all six independently chosen wire counts survive, including over-budget classes.
fn class_table_round_trip(
    tags: (i32, i32, i32),
    budgets: (u32, u32, u32),
    live: (u32, u32, u32),
) -> (out: Option<((usize, usize, usize), (usize, usize, usize))>)
    ensures out == Some((
        (budgets.0 as usize, budgets.1 as usize, budgets.2 as usize),
        (live.0 as usize, live.1 as usize, live.2 as usize),
    )),
{
    let read = write_class(tags.0, size(budgets.0), size(live.0));
    let durable = write_class(tags.1, size(budgets.1), size(live.1));
    let system = write_class(tags.2, size(budgets.2), size(live.2));
    read_classes(read, durable, system, tags)
}

fn wire_round_trip(n: u32) -> (out: u32)
    ensures out == n,
{
    count(size(n))
}

fn register_round_trip(n: usize) -> (out: usize)
    ensures
        n <= u32::MAX ==> out == n,
        n > u32::MAX ==> out == u32::MAX,
{
    size(count(n))
}

fn holding_round_trip(length: usize, pins: usize) -> (out: bool)
    ensures out <==> (length > 0 && pins > 0),
{
    holding(length, register_round_trip(pins))
}

}
