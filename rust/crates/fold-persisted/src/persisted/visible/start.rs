//! Which instants before a read's window may still move the start of a row the window shows, and which a version defines for
//! a read since an earlier basis.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: slice_winner = RTDB.Read.VisibleWindow.canShift
pub(super) closed spec fn undecided_spec(from: i64, window: i64, ended: Option<i64>) -> bool {
    match ended { Some(bound) => bound < window, None => from < window }
}

}

/// Only a put crossing the left edge has a visible start to search for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (put && from < window),
))]
// lean-link: slice_winner = RTDB.Read.VisibleWindow.needsProbe
pub(super) fn start_probe(put: bool, from: i64, window: i64) -> bool {
    put && from < window
}

/// A shown version valid from `from` reaches the window at `window`. `ended` is the last end, up to the window, of a
/// newer version read so far. The answer is the first instant a version still unread could cover and so move the start,
/// or `None` when no instant is left before the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ended matches Some(end) ==> from <= end <= window,
    ensures
        out is Some <==> undecided_spec(from, window, ended),
        out is None ==> from >= window || ended == Some(window),
        out matches Some(start) ==> from <= start < window && start == (match ended { Some(end) => end, None => from }),
))]
pub(super) fn undecided(from: i64, window: i64, ended: Option<i64>) -> Option<i64> {
    let start = match ended {
        Some(end) => end,
        None => from,
    };
    if start < window { Some(start) } else { None }
}

/// The instants `[lo, hi)` that a version defines for the count of those that settle a row, and whether it erases the row. A
/// version that did not stand at the basis (`stood`) settles nothing: what it covers now may have shown another row there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stood ==> out == (lo, hi, erases),
    !stood ==> !out.2 && out.1 <= out.0,
))]
pub(super) fn defined(stood: bool, lo: i64, hi: i64, erases: bool) -> (i64, i64, bool) {
    if stood { (lo, hi, erases) } else { (0, 0, false) }
}
