use vstd::prelude::*;

use crate::watch_step::{watch_command, WatchAsk, WatchBounds, WatchVerdict};

verus! {

/// The id of an open or an ended subscription never opens another one.
pub fn no_id_opens_twice(first: WatchAsk, ask: WatchAsk, id: u64, high: u64, bytes: usize, bounds: WatchBounds) {
    let opened = watch_command(first, id, high, bytes, bounds);
    if let WatchVerdict::Opens = opened {
        let out = watch_command(ask, id, id, bytes, bounds);
        assert(!(out is Opens));
    }
}

/// An unsubscribe of an id that the session has not opened is never acknowledged.
pub fn an_unopened_id_does_not_end(id: u64, high: u64, bytes: usize, bounds: WatchBounds)
    requires id > high,
{
    let out = watch_command(WatchAsk::Unsubscribe, id, high, bytes, bounds);
    assert(!(out is Ends));
}

/// Zero names no subscription.
pub fn zero_is_no_id(ask: WatchAsk, high: u64, bytes: usize, bounds: WatchBounds) {
    let out = watch_command(ask, 0, high, bytes, bounds);
    assert(!(out is Opens) && !(out is Ends));
}

/// No command that acts has more bytes than the bound of any command.
pub fn a_command_that_acts_is_bounded(ask: WatchAsk, id: u64, high: u64, bytes: usize, bounds: WatchBounds) {
    let out = watch_command(ask, id, high, bytes, bounds);
    assert(out is Opens || out is Ends ==> bytes <= bounds.command);
}

}
