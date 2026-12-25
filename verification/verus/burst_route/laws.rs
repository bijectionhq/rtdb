// What an ordered round promises to a write that is repeated, and to one that waits.
use crate::route_step::{Preparation, Route, Standing, route};
use vstd::prelude::*;

verus! {

/// Two writes of one key are never decided side by side: not while one is staged, refreshes its reads or missed them.
fn one_key_has_one_decision(at: Standing)
    requires at.deciding || at.refreshing || at.blocked,
{
    let to = route(at);
    assert(!(to is Decide));
}

/// Behind a held write nothing is decided and nothing goes to a refresh. A repeat only joins what was decided before.
fn nothing_passes_a_held_write(at: Standing)
    requires at.held,
{
    let to = route(at);
    assert(to is Join || to is Hold);
}

/// A write that keeps missing its reads is pinned after two refreshes, so it cannot go round for ever.
fn a_write_is_refreshed_twice_at_most(at: Preparation, first: bool, second: bool) {
    let once = at.after_refresh(first);
    let twice = once.after_refresh(second);
    assert(twice is Pinned);
}

}
