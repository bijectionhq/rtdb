//! A transaction of Flight SQL runs in a native session of its own.

use crate::carried_step::{access_reply, carried, notification};
use vstd::prelude::*;

verus! {

/// A user setting present in both maps may be visited twice.
fn a_second_visit_has_the_same_effect<T: Copy>(stands: Option<T>, now: Option<T>, changed: bool)
    -> (out: Option<T>)
    ensures out == if changed { now } else { stands },
{
    let once = carried(stands, now, changed);
    carried(once, now, changed)
}

/// An access setting never echoes the spelling of a Boolean given by a driver.
fn access_announced<T: Copy>(read_only: bool, on: T, off: T, changed: bool) -> (out: Option<T>)
    ensures out == if changed { Some(if read_only { on } else { off }) } else { None },
{
    notification(access_reply(true, read_only, on, off), changed)
}

/// CARRIED-SETTINGS-1. The session set one setting while a transaction set another: both changes stand after the commit.
fn two_changes_both_stand<T: Copy>(session_set: T, began: T, transaction_set: T) -> (out: (T, T))
    ensures out == (session_set, transaction_set),
{
    (carried(session_set, began, false), carried(began, transaction_set, true))
}

}
