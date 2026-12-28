//! The cut of a read that the history of a series still answers.
//!
//! A compaction folds every retraction at or below its floor into the base mask, which hides its rows at every cut. So a read
//! below the floor misses each row that was retracted after the read opened. [`AdmittedCut`] has private fields and [`admit`]
//! alone makes one, and [`super::SeriesMasks`] shows what is hidden at a cut only for such a value. A floor never falls, so a
//! cut that one manifest admitted is asked of that manifest or of its own copies.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::SlotEnd;
#[cfg(verus_keep_ghost)]
use rtdb_domain::cut_selection::cut_retired_spec;
use {rtdb_storage_encoding::coord::Version, rtdb_domain::cut_selection::cut_retired};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A cut at or above the floor that admitted it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AdmittedCut {
    at: Version,
    floor: Version,
}

#[cfg(verus_keep_ghost)]
verus! {

impl AdmittedCut {
    pub closed spec fn at(self) -> u64 { self.at.0 }

    pub closed spec fn floor(self) -> u64 { self.floor.0 }

    /// What [`admit`] gives.
    pub open spec fn is_admitted(self) -> bool { self.floor() <= self.at() }
}

/// The floor of an admitted cut has folded in nothing that a reader at the cut can see.
pub proof fn an_admitted_cut_misses_no_sample(end: SlotEnd, cut: AdmittedCut)
    requires cut.is_admitted(),
    ensures end.absorbed(cut.floor()).visible(cut.at()) == end.visible(cut.at()),
{
}

/// Below the floor a sample is missing that a reader there has to see, so no read of such a cut may be answered.
pub proof fn a_retired_cut_can_miss_a_sample(floor: Version, cut: u64)
    requires cut < floor.0,
    ensures
        SlotEnd::At(floor).visible(cut),
        !SlotEnd::At(floor).absorbed(floor.0).visible(cut),
{
}

}

/// `cut` for a read of a history that is retained from `floor` on. None for a cut below the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> cut_retired_spec(floor, cut.0),
    out matches Some(admitted) ==> admitted.is_admitted() && admitted.at() == cut.0 && admitted.floor() == floor,
))]
pub(super) fn admit(floor: u64, cut: Version) -> Option<AdmittedCut> {
    if cut_retired(floor, cut.0) { None } else { Some(AdmittedCut { at: cut, floor: Version(floor) }) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AdmittedCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.at()))]
    pub fn version(self) -> Version { self.at }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cut_is_admitted_from_the_floor_on() {
        for (floor, cut) in [(0, 0), (3, 2), (3, 3), (3, 4), (0, u64::MAX), (u64::MAX, u64::MAX - 1), (u64::MAX, u64::MAX)] {
            let at = Version(cut);
            let admitted = admit(floor, at);
            assert_eq!(admitted.map(AdmittedCut::version), (floor <= cut).then_some(at));
            assert_eq!(admitted.map(|held| held.floor), (floor <= cut).then_some(Version(floor)));
            let shared = rtdb_domain::cut_selection::select_cut(floor, u64::MAX, cut);
            assert_eq!(admitted.is_some(), matches!(shared, rtdb_domain::cut_selection::CutSelection::Admitted));
        }
    }
}
