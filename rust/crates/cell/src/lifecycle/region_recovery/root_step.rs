//! Evidence needed to install a certified regional birth and recognize a retry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_view
pub(super) enum HeadEvidence {
    Created,
    Reopened(bool),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_view = RTDB.System.RegionLoss.rootSource
pub open spec fn source_matches_spec(image: u128, lost: u128) -> bool {
    lost == image
}

// lean-link: loss_view = RTDB.System.RegionLoss.sameBasis
pub open spec fn same_basis_spec(database: bool, version: u64, bound: u64) -> bool {
    version == bound && database
}

// lean-link: loss_view = RTDB.System.RegionLoss.exactCut
pub open spec fn exact_cut(basis: bool, time: i64, certified: i64) -> bool {
    time == certified && basis
}

// lean-link: loss_view = RTDB.System.RegionLoss.wholePoint
pub open spec fn whole_point(cut: bool, filtered: bool) -> bool {
    !filtered && cut
}

// lean-link: loss_view = RTDB.System.RegionLoss.rootAdmitted
pub open spec fn admissible(source: bool, binding: bool, point: bool) -> bool {
    point && binding && source
}

// lean-link: loss_view = RTDB.System.RegionLoss.retryRoot
pub open spec fn retry(matching: bool, empty: bool) -> bool {
    empty && matching
}

// lean-link: loss_view = RTDB.System.RegionLoss.liveReplacement
pub open spec fn may_inherit_spec(disposed: bool) -> bool {
    disposed == false
}

// lean-link: loss_view = RTDB.System.RegionLoss.headStands
pub(super) open spec fn select_head_spec(evidence: HeadEvidence) -> bool {
    match evidence {
        HeadEvidence::Created => true,
        HeadEvidence::Reopened(same) => same,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> source_matches_spec(image, lost), out <==> (image == lost),
))]
pub(super) fn source_matches(image: u128, lost: u128) -> bool {
    image == lost
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_basis_spec(database, version, bound),
        out <==> (database && version == bound),
))]
pub(super) fn same_basis(database: bool, version: u64, bound: u64) -> bool {
    database && version == bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact_cut(basis, time, certified),
))]
pub(super) fn same_cut(basis: bool, time: i64, certified: i64) -> bool {
    basis && time == certified
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == whole_point(cut, filtered),
))]
pub(super) fn whole_image(cut: bool, filtered: bool) -> bool {
    cut && !filtered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admissible(source, binding, point),
))]
pub(super) fn accept_image(source: bool, binding: bool, point: bool) -> bool {
    source && binding && point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retry(matching, empty),
))]
pub(super) fn same_birth(matching: bool, empty: bool) -> bool {
    matching && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (open != 0),
))]
pub(super) fn needs_marks(open: usize) -> bool {
    open > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_inherit_spec(disposed), out <==> !disposed,
))]
pub(super) fn may_inherit(disposed: bool) -> bool {
    !disposed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> select_head_spec(evidence),
        out == if select_head_spec(evidence) { Some((cold, head)) } else { None },
))]
pub(super) fn select_head<C, H>(evidence: HeadEvidence, cold: C, head: H) -> Option<(C, H)> {
    match evidence {
        HeadEvidence::Created => Some((cold, head)),
        HeadEvidence::Reopened(same) => if same { Some((cold, head)) } else { None },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_created_or_exactly_reopened_head_keeps_the_pair() {
        assert_eq!(select_head(HeadEvidence::Created, 3, 5), Some((3, 5)));
        assert_eq!(select_head(HeadEvidence::Reopened(true), 7, 9), Some((7, 9)));
        assert_eq!(select_head(HeadEvidence::Reopened(false), 3, 5), None);
        assert!(same_birth(true, true));
        assert!(!same_birth(true, false));
        assert!(!same_birth(false, true));
        assert!(may_inherit(false));
        assert!(!may_inherit(true));
    }

    #[test]
    fn the_certified_root_is_on_the_whole_source_at_its_bound_version_and_instant() {
        let accepts = |database, version, time, filtered| {
            let basis = same_basis(database, version, u64::MAX);
            let cut = same_cut(basis, time, i64::MIN);
            accept_image(true, true, whole_image(cut, filtered))
        };
        assert!(accepts(true, u64::MAX, i64::MIN, false));
        assert!(!accepts(false, u64::MAX, i64::MIN, false));
        assert!(!accepts(true, 0, i64::MIN, false));
        assert!(!accepts(true, u64::MAX, 0, false));
        assert!(!accepts(true, u64::MAX, i64::MIN, true));
    }
}
