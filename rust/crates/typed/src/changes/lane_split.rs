//! Where the bounds of a lane cut a window of the hash domain. A hash in no part would lose its progress, and one in two would
//! have two.
//!
//! `verification/verus/lane_split` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A range of hashes: its first one and the end behind its last.
pub(super) type Hashes = (u32, u64);

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Split {
    pub below: Option<Hashes>,
    pub inside: Option<Hashes>,
    pub above: Option<Hashes>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn has(part: Option<(u32, u64)>, hash: int) -> bool { part matches Some(range) && range.0 <= hash < range.1 }

pub open spec fn lasts(part: Option<(u32, u64)>) -> bool { part matches Some(range) ==> range.0 < range.1 }

}

/// The parts of `window` below, inside and above `lane`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires window.0 < window.1 <= 0x1_0000_0000, lane.0 < lane.1,
    ensures
        lasts(out.below) && lasts(out.inside) && lasts(out.above),
        forall|hash: int| #![trigger has(Some(window), hash)] #![trigger has(out.inside, hash)] {
            &&& has(out.inside, hash) == (has(Some(window), hash) && has(Some(lane), hash))
            &&& has(out.below, hash) == (has(Some(window), hash) && hash < lane.0)
            &&& has(out.above, hash) == (has(Some(window), hash) && lane.1 <= hash)
        },
))]
#[allow(clippy::cast_possible_truncation, reason = "Verus proves that a cut inside the window is a hash.")]
pub(super) fn split(window: Hashes, lane: Hashes) -> Split {
    let (start, end) = window;
    let (from, to) = (lane.0 as u64, lane.1);
    let below = if start < lane.0 { Some((start, if end < from { end } else { from })) } else { None };
    let above = if to < end { Some((if to > start as u64 { to as u32 } else { start }, end)) } else { None };
    let first = if start < lane.0 { lane.0 } else { start };
    let last = if end < to { end } else { to };
    Split { below, inside: if (first as u64) < last { Some((first, last)) } else { None }, above }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_lane_cuts_a_window_in_three() {
        let end = 1u64 << 32;
        let parts = |window, lane| { let Split { below, inside, above } = split(window, lane); [below, inside, above] };
        assert_eq!(parts((0, end), (16, 32)), [Some((0, 16)), Some((16, 32)), Some((32, end))]);
        assert_eq!(parts((0, 16), (16, 32)), [Some((0, 16)), None, None]);
        assert_eq!(parts((32, end), (16, 32)), [None, None, Some((32, end))]);
        assert_eq!(parts((u32::MAX, end), (0, end)), [None, Some((u32::MAX, end)), None]);
    }
}
