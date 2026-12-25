// What a merge of two shards and a writer with an old map rely on.
use crate::route_step::{closes_route, goes_to_the_head, takes_by_route};
use vstd::prelude::*;

verus! {

/// Once a merge closed a route, a writer that still knows it arms nothing there, and it has to read the map again.
fn a_closed_route_takes_nothing(before: Option<u64>, generation: u64, old: u64)
    requires old <= generation,
{
    let closed = match closes_route(before, generation) {
        Some(closed) => Some(closed),
        None => before,
    };
    let takes = takes_by_route(closed, old);
    assert(!takes);
}

/// A shard that is split again gets a later generation, and its route takes dues although the earlier one is closed.
fn a_later_split_opens_the_shard_again(before: Option<u64>, generation: u64, later: u64)
    requires before.is_some() ==> before.unwrap() < later, generation < later,
{
    let closed = match closes_route(before, generation) {
        Some(closed) => Some(closed),
        None => before,
    };
    let takes = takes_by_route(closed, later);
    assert(takes);
}

/// A due without a route does not wait for one: it goes where the head is.
fn a_due_without_a_route_does_not_wait_for_ever() {
    let goes = goes_to_the_head(None);
    assert(goes);
}

}
