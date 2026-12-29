//! A connector can hand out its authenticated stream at most once.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    closed ==> out == None::<S>,
    !closed ==> out == Some(stream),
))]
pub(super) fn initial_stream<S>(stream: S, closed: bool) -> Option<S> {
    if closed { None } else { Some(stream) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == *old(slot),
    *final(slot) == None::<S>,
))]
pub(super) fn take_stream<S>(slot: &mut Option<S>) -> Option<S> {
    slot.take()
}
