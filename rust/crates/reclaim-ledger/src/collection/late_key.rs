//! When the key of something that a cut-off writer stored counts as destroyed.
//!
//! Verus area `late_key`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the two regions of the key home answered for one keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Regions {
    /// Both hold it, and the recovery region holds every puncture of the serving one.
    Live,
    /// Both hold its tombstone.
    Retired,
    /// The recovery region can hold less than the serving one.
    Behind,
    Absent,
}

/// What was destroyed before the regions were asked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cut {
    Nothing,
    /// The object's own leaves in the serving region.
    Object,
    /// The key of the whole family, which wraps every keyring of it.
    Family,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn gone(cut: Cut, regions: Regions) -> bool {
    match cut {
        Cut::Nothing => regions is Retired,
        Cut::Object => regions is Retired || regions is Live,
        Cut::Family => true,
    }
}

}

/// Whether neither region opens the object now or later. A name with no keyring is not enough: a writer that claimed it can
/// still create the keyring, and only the tombstone refuses that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gone(cut, regions)))]
pub(crate) fn is_gone(cut: Cut, regions: Regions) -> bool {
    match (cut, regions) {
        (Cut::Family, _) | (_, Regions::Retired) | (Cut::Object, Regions::Live) => true,
        (Cut::Nothing | Cut::Object, Regions::Behind | Regions::Absent) | (Cut::Nothing, Regions::Live) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_gone_only_with_its_tombstone_its_leaves_or_its_family() {
        for regions in [Regions::Live, Regions::Retired, Regions::Behind, Regions::Absent] {
            assert!(is_gone(Cut::Family, regions));
            assert_eq!(is_gone(Cut::Nothing, regions), regions == Regions::Retired);
            assert_eq!(is_gone(Cut::Object, regions), matches!(regions, Regions::Retired | Regions::Live));
        }
    }
}
