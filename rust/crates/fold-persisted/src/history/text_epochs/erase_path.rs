//! What an erase corrects at one place: the share of one owner, the sources of a whole set, or its numbers alone.
//!
//! A place that more than one owner counts is kept as a share for each. No owner holds the rows of the others, so a correction
//! of the place's labels, which sum every owner's rows, would be taken off one share. The words of an erased row would go on
//! being counted at one owner, and another row's would stop at the other.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ErasePath {
    /// The rows of `owner` leave its own share, and the correction is owed to the place under that owner.
    Share { owner: u32 },
    /// The erased versions leave the sources of the whole set, and its labels are corrected with them.
    Sources,
    /// The set has no sources, and its labels are corrected by the numbers of the evidence.
    Numbers,
    /// The evidence does not fit the way in which the place is kept.
    Unfit,
}

/// Whether a place is kept as shares. One that holds a share is. One that holds only what it published before is where the
/// database is `placed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    shares ==> out,
    out ==> shares || (published && placed),
    placed && published ==> out,
))]
pub(super) fn kept_in_shares(shares: bool, published: bool, placed: bool) -> bool {
    shares || (published && placed)
}

/// What evidence corrects at a place. `sources` says that it names the versions that leave, `labels` that it corrects labels of
/// the place, and `owner` is the one that signs it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unfit <==> in_shares && (!sources || labels || owner is None),
    in_shares ==> !(out is Sources) && !(out is Numbers),
    out matches ErasePath::Share { owner: signs } ==> in_shares && sources && !labels && owner == Some(signs),
    in_shares && sources && !labels && owner is Some ==> out is Share,
    !in_shares ==> out == if sources { ErasePath::Sources } else { ErasePath::Numbers },
))]
pub(super) fn erase_path(in_shares: bool, sources: bool, labels: bool, owner: Option<u32>) -> ErasePath {
    if !in_shares {
        return if sources { ErasePath::Sources } else { ErasePath::Numbers };
    }
    match owner {
        Some(owner) if sources && !labels => ErasePath::Share { owner },
        _ => ErasePath::Unfit,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum InheritedPath {
    /// The rows of `owner` leave its own share, and the correction is owed to the place under that owner.
    Share { owner: u32 },
    /// The erased versions leave the sources of the whole set, and its labels are corrected with them.
    Sources,
}

/// What an inherited lineage mask corrects at one place: never numbers alone, because an inherited mask carries
/// source-backed evidence for every affected place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(InheritedPath::Share { owner: signs }) ==> in_shares && !labels && owner == Some(signs),
    owner matches Some(signer) ==> in_shares && !labels ==> out == Some(InheritedPath::Share { owner: signer }),
    out == Some(InheritedPath::Sources) <==> !in_shares,
    out is None <==> in_shares && (labels || owner is None),
))]
pub(super) fn inherited_erase_path(in_shares: bool, labels: bool, owner: Option<u32>) -> Option<InheritedPath> {
    match erase_path(in_shares, true, labels, owner) {
        ErasePath::Share { owner } => Some(InheritedPath::Share { owner }),
        ErasePath::Sources => Some(InheritedPath::Sources),
        ErasePath::Numbers | ErasePath::Unfit => None,
    }
}

/// Whether an entry belongs to the target table and place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_table && same_bytes))]
pub(super) fn same_place(same_table: bool, same_bytes: bool) -> bool { same_table && same_bytes }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_shared_place_is_corrected_only_in_the_share_of_its_owner() {
        assert_eq!(erase_path(true, true, false, Some(3)), ErasePath::Share { owner: 3 });
        for (sources, labels, owner) in [(false, false, Some(3)), (true, true, Some(3)), (true, false, None)] {
            assert_eq!(erase_path(true, sources, labels, owner), ErasePath::Unfit);
        }
        for owner in [None, Some(3)] {
            assert_eq!(erase_path(false, true, true, owner), ErasePath::Sources);
            assert_eq!(erase_path(false, false, true, owner), ErasePath::Numbers);
        }
    }

    #[test]
    fn a_published_history_is_kept_in_shares_only_in_a_placed_database() {
        assert!(kept_in_shares(true, false, false) && kept_in_shares(false, true, true));
        assert!(!kept_in_shares(false, true, false) && !kept_in_shares(false, false, true));
    }

    #[test]
    fn inherited_erase_path_rejects_numbers_only_and_matches_same_place() {
        assert_eq!(inherited_erase_path(true, false, Some(3)), Some(InheritedPath::Share { owner: 3 }));
        assert_eq!(inherited_erase_path(true, true, Some(3)), None);
        assert_eq!(inherited_erase_path(true, false, None), None);
        assert_eq!(inherited_erase_path(false, true, None), Some(InheritedPath::Sources));
        assert!(same_place(true, true) && !same_place(true, false) && !same_place(false, true));
    }
}
