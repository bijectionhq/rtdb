//! Which instants before a read's window may still move the start of a row the window shows.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A shown version valid from `from` reaches the window at `window`. `ended` is the last end, up to the window, of a
/// newer version read so far. The answer is the first instant a version still unread could cover and so move the start,
/// or `None` when no instant is left before the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ended matches Some(end) ==> from <= end <= window,
    ensures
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
