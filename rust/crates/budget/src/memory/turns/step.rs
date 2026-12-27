//! Decisions made while the overdraft queue is locked.
//! The queue owns request identities and wakers.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A new request may take an idle turn only if nobody is waiting.
/// A queued replay must be at the front.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !*old(held) && (empty || place == Some(0usize)),
    *final(held) == (*old(held) || out),
))]
pub(super) fn claim(held: &mut bool, empty: bool, place: Option<usize>) -> bool {
    if *held { return false; }
    if !empty && place != Some(0) { return false; }
    *held = true;
    true
}

/// Cancellation passes on the wake only if the cancelled request was next to run.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> place == 0 && !held && remaining > 0,
))]
pub(super) fn pass_wake(place: usize, held: bool, remaining: usize) -> bool {
    place == 0 && !held && remaining != 0
}

/// A released turn is available before its successor is woken.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !*final(held),
    out <==> waiting > 0,
))]
pub(super) fn release(held: &mut bool, waiting: usize) -> bool {
    *held = false;
    waiting != 0
}
