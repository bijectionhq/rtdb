//! A handle does not end under a request that uses it.

use crate::lease_step::{lapses, presented, released};
use vstd::prelude::*;

verus! {

/// HANDLE-LEASE-1. A handle that a request acquired does not end by its idle time, however long the request runs.
fn an_acquired_handle_stays(users: usize, idle_for_its_limit: bool) -> (ends: bool)
    ensures !ends,
{
    lapses(presented(users, true), idle_for_its_limit)
}

/// HANDLE-LEASE-2. Of two requests that acquired a handle, the end of one leaves it to the other.
fn a_release_leaves_the_other_user(idle_for_its_limit: bool) -> (ends: bool)
    ensures !ends,
{
    match released(presented(presented(0, true), true)) {
        Some(users) => lapses(users, idle_for_its_limit),
        None => true,
    }
}

}
