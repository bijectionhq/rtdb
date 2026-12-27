//! A fresh budget reading can shorten a wait, and cannot revive an expired place.

use crate::admission_w44_step::{delay, wait_for};
use vstd::prelude::*;

verus! {

proof fn waiting_requires_a_live_place<T>(signal: Option<T>, remaining: u128)
    ensures
        (wait_for(signal, remaining) is Some) <==> ((signal is Some) && remaining > 0),
{
    match signal {
        Some(_) => {},
        None => {},
    }
}

proof fn rereading_cannot_lengthen_a_wait<T>(signal: T, before: u128, after: u128)
    requires 0 < after <= before,
    ensures
        wait_for(Some(signal), before) == Some((signal, delay(before))),
        wait_for(Some(signal), after) == Some((signal, delay(after))),
        0 < delay(after) <= delay(before) <= 50_000_000,
{
}

proof fn last_tick_reaches_the_deadline<T>(signal: T, remaining: u128)
    requires 0 < remaining <= 50_000_000,
    ensures
        wait_for(Some(signal), remaining) == Some((signal, remaining as u64)),
        wait_for(Some(signal), 0) == None,
{
}

}
