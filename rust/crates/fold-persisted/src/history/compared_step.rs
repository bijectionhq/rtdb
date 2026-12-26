//! How a part of a head that differs from a replay is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// lean-link: head_comparison
pub(crate) enum Told {
    Nothing,
    /// Each hold on history by itself.
    Holds,
    /// The name of the family.
    Family,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: head_comparison = RTDB.Recovery.Image.sectionDifference
pub(crate) open spec fn told_as_spec(cut: bool, same: bool, holds: bool) -> Told {
    if cut || same { Told::Nothing } else if holds { Told::Holds } else { Told::Family }
}
}

/// The section of the cut also holds digests of other sections, which are compared themselves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_as_spec(cut, same, holds)))]
pub(crate) fn told_as(cut: bool, same: bool, holds: bool) -> Told {
    if cut || same {
        Told::Nothing
    } else if holds {
        Told::Holds
    } else {
        Told::Family
    }
}

/// Whether two heads keep superseded versions for different times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (own != other)))]
// lean-link: head_comparison = RTDB.Recovery.Image.windowChanged
pub(crate) fn window_moved(own: u64, other: u64) -> bool {
    own != other
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_reports_both_window_directions_and_only_expands_changed_holds() {
        assert!(window_moved(0, u64::MAX));
        assert!(window_moved(u64::MAX, 0));
        assert!(!window_moved(u64::MAX, u64::MAX));
        assert!(matches!(told_as(false, false, true), Told::Holds));
        assert!(matches!(told_as(false, false, false), Told::Family));
        assert!(matches!(told_as(false, true, true), Told::Nothing));
        assert!(matches!(told_as(true, false, false), Told::Nothing));
    }
}
