//! Rules by which a pin register judges a window, warns of its end and reads its tombstones.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is wrong with the window of a pin.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Window {
    Fits,
    /// It ends at its cut or before it, so a later end can mend it.
    EndsEarly,
    TooLong,
}

/// `early` says that a pin which does not fit ends too early.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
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
    ensures counted matches Some(micros) ==> out == micros, counted is None ==> out == whole,
))]
pub(super) fn notice_of(counted: Option<u64>, whole: u64) -> u64 {
    match counted {
        Some(micros) => micros,
        None => whole,
    }
}

/// Whether a name is closed. `tombstone` is none where it has no tombstone, and else says whether that one still holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tombstone == Some(true)))]
pub(super) fn is_closed(tombstone: Option<bool>) -> bool {
    match tombstone {
        Some(holds) => holds,
        None => false,
    }
}

/// Whether two entries are one tombstone, so that neither goes before the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_name && same_end))]
pub(super) fn is_one_tombstone(same_name: bool, same_end: bool) -> bool {
    same_name && same_end
}

/// Checks whether a feed-pin acquire must be refused because its refusal-settled request is already fenced.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settles_on_refusal && request_refused),
))]
pub fn pin_feed_refused_check(settles_on_refusal: bool, request_refused: bool) -> bool {
    settles_on_refusal && request_refused
}
