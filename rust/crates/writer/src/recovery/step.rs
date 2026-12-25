//! What a recovery walk does at the segment it stands on.
//!
//! The walk opens a listed root only when the root reaches the end of the segment's predecessor, so with
//! [`FencedTail`](super::tail::FencedTail) no record lies between the root and the walked segments. It never walks past a
//! genesis that continues a root. The Verus area `recovery_tail` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a genesis continues.
#[derive(Clone, Copy)]
pub(crate) enum Link {
    Segment,
    /// The checkpoint of a parked root at this position.
    Parked(u64),
    /// A birth.
    Birth,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Step {
    /// Open from the listed root.
    Open,
    /// Read the parked root the genesis names. The register can lack one whose writer stopped before its register edit.
    ReadParked,
    WalkOlder,
    /// Nothing the walk may open from reaches this segment.
    Missing,
}

/// What the keepers still hold of the segment that a head names.
#[derive(Clone, Copy)]
pub(crate) enum Hot {
    /// The keepers answer with its genesis, or a quorum holds a record of it, so a seal takes no last copy away.
    Held,
    /// A quorum holds its tombstone, which can be fenced and tells no genesis.
    Lapsed,
    /// A quorum knows nothing of it, so nothing can fence it.
    Forgotten,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Before {
    Seal,
    /// The head holds the last copy of a genesis that the way to uncovered records needs.
    LastCopy,
    NoFence,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The listed root holds every position up to `end`.
pub open spec fn reaches(listed: Option<u64>, end: u64) -> bool {
    listed matches Some(through) && end <= through
}

pub open spec fn within(limit: Option<u64>, at: u64) -> bool {
    limit matches Some(limit) ==> at <= limit
}

}

/// `end` is the last position before the segment, `listed` the last position of the newest root the register supplies,
/// `limit` the last position the caller may open at, and `other` whether the listed root is known not to be the one the
/// genesis names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open ==> reaches(listed, end),
    out is WalkOlder ==> link is Segment && !reaches(listed, end),
    out is ReadParked <==> (link matches Link::Parked(at) && within(limit, at) && (other || !reaches(listed, end))),
    out is Missing ==> !(link is Segment) && !reaches(listed, end),
))]
pub(crate) fn next(end: u64, listed: Option<u64>, link: Link, limit: Option<u64>, other: bool) -> Step {
    let reached = match listed {
        Some(through) => end <= through,
        None => false,
    };
    if let Link::Parked(at) = link {
        let allowed = match limit {
            Some(limit) => at <= limit,
            None => true,
        };
        if allowed && (other || !reached) { return Step::ReadParked; }
    }
    if reached { return Step::Open; }
    match link {
        Link::Segment => Step::WalkOlder,
        Link::Parked(_) | Link::Birth => Step::Missing,
    }
}

/// Whether a seal may replace a head whose segment is `segment`. `covered` says that a root which can be opened holds every
/// record below that segment. After a seal the records below are reached through the genesis at the keepers or not at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Seal <==> (segment is Held || (segment is Lapsed && covered)),
    out is LastCopy <==> (segment is Lapsed && !covered),
))]
pub(crate) fn before_seal(segment: Hot, covered: bool) -> Before {
    match segment {
        Hot::Held => Before::Seal,
        Hot::Lapsed => if covered { Before::Seal } else { Before::LastCopy },
        Hot::Forgotten => Before::NoFence,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seal_takes_a_head_away_only_while_the_records_below_it_stay_in_reach() {
        assert_eq!(before_seal(Hot::Held, false), Before::Seal);
        assert_eq!(before_seal(Hot::Lapsed, true), Before::Seal);
        assert_eq!(before_seal(Hot::Lapsed, false), Before::LastCopy);
        for covered in [false, true] { assert_eq!(before_seal(Hot::Forgotten, covered), Before::NoFence); }
    }

    #[test]
    fn a_walk_opens_only_from_a_root_that_reaches_it() {
        assert_eq!(next(9, Some(9), Link::Segment, None, false), Step::Open);
        assert_eq!(next(9, Some(8), Link::Segment, None, false), Step::WalkOlder);
        assert_eq!(next(9, None, Link::Segment, None, false), Step::WalkOlder);
        assert_eq!(next(0, None, Link::Birth, None, false), Step::Missing);
    }

    #[test]
    fn a_parked_root_is_read_when_the_register_lacks_it() {
        assert_eq!(next(9, None, Link::Parked(9), None, false), Step::ReadParked);
        assert_eq!(next(9, Some(9), Link::Parked(9), None, false), Step::Open);
        assert_eq!(next(9, Some(9), Link::Parked(9), None, true), Step::ReadParked);
        assert_eq!(next(9, None, Link::Parked(9), Some(8), false), Step::Missing);
    }
}
