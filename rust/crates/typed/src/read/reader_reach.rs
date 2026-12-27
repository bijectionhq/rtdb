//! What a read opens for its reader, by the table's label and before any row is read.
//!
//! A learned router, the statistics of a text corpus and the work limit of an ordered page follow from every row of the
//! places that are read. They tell of a hidden row unless each row at those places is one that the reader may see. So a
//! place is read whole only then. Everywhere else each version is judged by its own label before anything counts it.
//!
//! The Verus area is `reader_reach`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which rows of a table the reader's scope lets them see.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScopeReach {
    Every,
    /// Those with one of the reader's labels.
    Labelled,
    Nothing,
}

/// How a read takes the rows of the places that it selects.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opens {
    /// Each place, whole.
    Every,
    /// The places whose label the reader has, whole, and no other place.
    AdmittedPlaces,
    /// Each place, and in it the versions whose label the reader has.
    AdmittedVersions,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the reader may see a row, where `labelled` tells that they have its label.
pub(super) open spec fn may_see(reach: ScopeReach, labelled: bool) -> bool {
    reach is Every || reach is Labelled && labelled
}

/// Whether the read takes a row. `place_labelled` tells that the reader has the label which its place would be.
pub(super) open spec fn takes(opens: Opens, place_labelled: bool, labelled: bool) -> bool {
    match opens {
        Opens::Every => true,
        Opens::AdmittedPlaces => place_labelled,
        Opens::AdmittedVersions => labelled,
        Opens::Nothing => false,
    }
}

/// Whether the read takes a place whole, so that its routers, its statistics and its counts say something of each row.
pub(super) open spec fn takes_whole(opens: Opens, place_labelled: bool) -> bool {
    opens is Every || opens is AdmittedPlaces && place_labelled
}

} // verus!

/// `place_is_label` tells that the label of a row is its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // It takes exactly the rows that the reader may see.
        forall|place_labelled: bool, labelled: bool| (place_is_label ==> labelled == place_labelled) ==>
            #[trigger] takes(out, place_labelled, labelled) == may_see(reach, labelled),
        // No place with a row that the reader may not see is taken whole.
        forall|place_labelled: bool, labelled: bool| (place_is_label ==> labelled == place_labelled)
            && #[trigger] takes_whole(out, place_labelled) ==> #[trigger] may_see(reach, labelled),
        // A place is taken whole wherever the label allows it.
        place_is_label && !(reach is Nothing) ==> takes_whole(out, true),
))]
pub(super) fn opens(reach: ScopeReach, place_is_label: bool) -> Opens {
    match reach {
        ScopeReach::Every => Opens::Every,
        ScopeReach::Labelled => if place_is_label { Opens::AdmittedPlaces } else { Opens::AdmittedVersions },
        ScopeReach::Nothing => Opens::Nothing,
    }
}

/// Whether a page in the order of an index can serve the reader. It ends at a limit on the rows that it looks at, so each of
/// them has to be one that they may see. `closed` tells that the request names its places one by one, and `all_labelled` that
/// the reader has the label which each of them would be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // `labelled` stands for a row at one of the places.
        forall|labelled: bool| out && (place_is_label && closed && all_labelled ==> labelled) ==> #[trigger] may_see(reach, labelled),
        reach is Every ==> out,
        reach is Labelled && place_is_label && closed && all_labelled ==> out,
))]
pub(super) fn serves_in_order(reach: ScopeReach, place_is_label: bool, closed: bool, all_labelled: bool) -> bool {
    match reach {
        ScopeReach::Every => true,
        ScopeReach::Labelled => place_is_label && closed && all_labelled,
        ScopeReach::Nothing => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_read_whole_only_where_the_reader_sees_each_of_its_rows() {
        for (reach, place_is_label, expected) in [
            (ScopeReach::Every, false, Opens::Every), (ScopeReach::Every, true, Opens::Every),
            (ScopeReach::Labelled, true, Opens::AdmittedPlaces), (ScopeReach::Labelled, false, Opens::AdmittedVersions),
            (ScopeReach::Nothing, true, Opens::Nothing), (ScopeReach::Nothing, false, Opens::Nothing),
        ] {
            assert_eq!(opens(reach, place_is_label), expected);
        }
        assert!(serves_in_order(ScopeReach::Every, false, false, false) && serves_in_order(ScopeReach::Labelled, true, true, true));
        assert!(!serves_in_order(ScopeReach::Labelled, true, true, false) && !serves_in_order(ScopeReach::Labelled, true, false, true));
        assert!(!serves_in_order(ScopeReach::Labelled, false, true, true) && !serves_in_order(ScopeReach::Nothing, true, true, true));
    }
}
