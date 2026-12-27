//! What a held tail wait does next, and which shared read a landing may take out of the map.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the current routes say of a cursor.
pub(super) enum Routed<R> {
    /// Its stream left the view, or its owner left the stream: the next page read hands it off or repairs it.
    Left,
    /// The owner refused on these very routes.
    Refused,
    /// The owner is asked to hold a read on these routes.
    Hold(R),
}

/// What the answer of a held read leads to.
pub(super) enum AfterHold<E> {
    Advanced,
    Elapsed,
    /// The owner is busy. The routes tell whether it moved.
    RouteAgain,
    Refused(E),
}

/// Whether the cursor has nobody to hold a read at. `owned` counts only on a route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !routed || !owned))]
fn is_handed_off(routed: bool, owned: bool) -> bool {
    !(routed && owned)
}

/// The step on `route`, where `owned` says that the owner of the cursor is on it and `again` that a busy owner already
/// refused on the same route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Left <==> route is None || !owned,
    out is Refused <==> route is Some && owned && again,
    out is Hold <==> route is Some && owned && !again,
    out matches Routed::Hold(held) ==> route == Some(held),
))]
pub(super) fn routed<R>(route: Option<R>, owned: bool, again: bool) -> Routed<R> {
    if is_handed_off(route.is_some(), owned) {
        return Routed::Left;
    }
    match route {
        None => Routed::Left,
        Some(held) => if again { Routed::Refused } else { Routed::Hold(held) },
    }
}

/// `answer` says whether the tail advanced, and `busy` that a refusal is the one of a busy owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Advanced <==> answer == Ok::<bool, E>(true),
    out is Elapsed <==> answer == Ok::<bool, E>(false),
    out is RouteAgain <==> answer is Err && busy,
    out matches AfterHold::Refused(refusal) ==> !busy && answer == Err::<bool, E>(refusal),
))]
pub(super) fn after_hold<E>(answer: Result<bool, E>, busy: bool) -> AfterHold<E> {
    match answer {
        Ok(advanced) => if advanced { AfterHold::Advanced } else { AfterHold::Elapsed },
        Err(refusal) => if busy { AfterHold::RouteAgain } else { AfterHold::Refused(refusal) },
    }
}

/// The number of the next shared read, which differs from that of the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out != started,
    started < u64::MAX ==> out == started + 1,
))]
pub(super) fn next_flight(started: u64) -> u64 {
    if started == u64::MAX { 0 } else { started + 1 }
}

/// Whether the read `open` under a key is the one that lands. A later read of the same key stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> open == Some(own)))]
pub(super) fn lands(open: Option<u64>, own: u64) -> bool {
    match open {
        None => false,
        Some(id) => id == own,
    }
}
