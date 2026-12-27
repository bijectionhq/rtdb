//! When a pool still holds segments. Verus area `route_phase`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an empty, complete listing rules out a segment hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> listed == 0 && !has_more,
))]
pub(super) fn holds_any(listed: usize, has_more: bool) -> bool {
    has_more || listed > 0
}

#[cfg(test)]
#[test]
fn only_a_complete_empty_page_clears_the_hold() {
    assert!(!holds_any(0, false));
    assert!(holds_any(0, true));
    assert!(holds_any(1, false));
    assert!(holds_any(1, true));
}
