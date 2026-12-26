//! A handle does not end under a request that uses it.

use crate::lease_step::{expires, lapses, opened, presented, released, renew};
use vstd::prelude::*;

verus! {

/// Looking at a handle takes no hold but resets the clock and switches to the normal idle limit.
fn a_look_renews_until_the_full_idle_limit(first: u128, idle: u128, opened_at: i64, now: i64) -> (ends: bool)
    ensures ends <==> idle == 0,
{
    let mut lease = opened(opened_at, first, idle, false);
    renew(&mut lease, now, false);
    expires(lease.users, lease.since, now, lease.limit)
}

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
