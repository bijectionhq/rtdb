//! A transaction of Flight SQL runs in a native session of its own.

use crate::carried_step::carried;
use vstd::prelude::*;

verus! {

/// CARRIED-SETTINGS-1. The session set one setting while a transaction set another: both changes stand after the commit.
fn two_changes_both_stand<T: Copy>(session_set: T, began: T, transaction_set: T) -> (out: (T, T))
    ensures out == (session_set, transaction_set),
{
    (carried(session_set, began, false), carried(began, transaction_set, true))
}

}
