//! Rules by which a pin register judges a window, warns of its end and reads its tombstones.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is wrong with the window of a pin.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: pin_register
pub(super) enum Window {
    Fits,
    /// It ends at its cut or before it, so a later end can mend it.
    EndsEarly,
    TooLong,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_register = RTDB.Core.PinRegister.window
pub(super) open spec fn window_result(fits: bool, early: bool) -> Window {
    if fits { Window::Fits } else if early { Window::EndsEarly } else { Window::TooLong }
}

// lean-link: pin_register = RTDB.Core.PinRegister.notice
pub closed spec fn notice_length(counted: Option<u64>, fallback: u64) -> u64 {
    match counted {
        Some(value) => value,
        None => fallback,
    }
}

// lean-link: pin_register = RTDB.Core.PinRegister.closed
pub closed spec fn live_tombstone(entry: Option<bool>) -> bool {
    entry == Some(true)
}

// lean-link: pin_register = RTDB.Core.PinRegister.sameEntry
pub closed spec fn equal_tombstones(names: bool, deadlines: bool) -> bool {
    names && deadlines
}

// lean-link: pin_register = RTDB.Core.PinRegister.fenced
pub closed spec fn refusal_fenced(on_refusal: bool, refused: bool) -> bool {
    on_refusal && refused
}
}

/// `early` says that a pin which does not fit ends too early.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == window_result(fits, early),
        out is Fits <==> fits,
        out is EndsEarly <==> !fits && early,
        out is TooLong <==> !fits && !early,
))]
pub(super) fn window_of(fits: bool, early: bool) -> Window {
    if fits {
        Window::Fits
    } else if early {
        Window::EndsEarly
    } else {
        Window::TooLong
    }
}

/// How long before its end a cursor's window warns: the time that was counted, or `whole` where none could be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == notice_length(counted, whole),
        counted matches Some(micros) ==> out == micros, counted is None ==> out == whole,
))]
pub(super) fn notice_of(counted: Option<u64>, whole: u64) -> u64 {
    match counted {
        Some(micros) => micros,
        None => whole,
    }
}

/// Whether a name is closed. `tombstone` is none where it has no tombstone, and else says whether that one still holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == live_tombstone(tombstone), out <==> tombstone == Some(true),
))]
pub(super) fn is_closed(tombstone: Option<bool>) -> bool {
    match tombstone {
        Some(holds) => holds,
        None => false,
    }
}

/// Whether two entries are one tombstone, so that neither goes before the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == equal_tombstones(same_name, same_end), out <==> same_name && same_end,
))]
pub(super) fn is_one_tombstone(same_name: bool, same_end: bool) -> bool {
    same_name && same_end
}

/// Checks whether a feed-pin acquire must be refused because its refusal-settled request is already fenced.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refusal_fenced(settles_on_refusal, request_refused),
        out <==> (settles_on_refusal && request_refused),
))]
pub fn pin_feed_refused_check(settles_on_refusal: bool, request_refused: bool) -> bool {
    settles_on_refusal && request_refused
}
