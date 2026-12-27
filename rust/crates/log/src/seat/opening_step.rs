//! Opening identity and the path across empty predecessor segments.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> segment == other && same_fence))]
pub(super) fn same_opening(segment: u128, other: u128, same_fence: bool) -> bool {
    segment == other && same_fence
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> page != stood && opening == last && base == last + 1))]
pub(super) fn bridges_tail(page: u128, stood: u128, opening: u64, base: u64, last: u64) -> bool {
    page != stood && opening == last && base != 0 && base - 1 == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> segment == stood && end == last && same_chain))]
pub(super) fn reaches_tail(segment: u128, stood: u128, end: u64, last: u64, same_chain: bool) -> bool {
    segment == stood && end == last && same_chain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id == target && base == page && end == last))]
pub(super) fn empty_link(id: u128, target: u128, base: u64, page: u64, end: u64, last: u64) -> bool {
    id == target && base == page && end == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_head && observed >= installed))]
pub(super) fn observes_install(same_head: bool, observed: u64, installed: u64) -> bool {
    same_head && observed >= installed
}

/// A direct link belongs to Tail::advance, including when its digest disagrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> previous != stood))]
pub(super) fn intervening(previous: u128, stood: u128) -> bool {
    previous != stood
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_rolls_cannot_wrap_or_substitute_the_stood_chain() {
        assert!(!intervening(1, 1));
        assert!(intervening(2, 1));
        assert!(bridges_tail(2, 1, 7, 8, 7));
        assert!(!bridges_tail(2, 1, u64::MAX, 0, u64::MAX));
        assert!(!bridges_tail(2, 1, 6, 8, 7));
        assert!(!empty_link(2, 2, 7, 8, 7, 7));
        assert!(!reaches_tail(1, 1, 7, 7, false));
    }
}
