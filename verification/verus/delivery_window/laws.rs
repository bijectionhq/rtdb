//! Laws of a delivery window, beyond the contracts.

use vstd::prelude::*;

use crate::window_step::{Span, time_left};

verus! {

// LAW: a reading of another boot leaves nothing of a window.
pub(crate) fn another_boot_delivers_nothing(span: Span, now: u128)
    requires now < span.from,
{
    let left = span.left(now);
    assert(left is None);
}

// LAW: two windows joined end with the first of them, and never open without a common clock.
pub(crate) fn joined_windows_end_with_the_first(a: Span, b: Span, shared: bool, now: u128) {
    let both = a.overlap(b, shared);
    if let Some(left) = both.left(now) {
        assert(both.open_at(now));
        assert(shared && a.open_at(now) && b.open_at(now));
        assert(left <= a.until - now && left <= b.until - now);
    }
}

// LAW: a host that cannot count its own suspend delivers nothing.
pub(crate) fn an_uncounted_suspend_delivers_nothing(tick: Option<u128>, wall: Option<Option<u128>>) {
    let left = time_left(true, tick, wall, None);
    assert(left is None);
}

}
