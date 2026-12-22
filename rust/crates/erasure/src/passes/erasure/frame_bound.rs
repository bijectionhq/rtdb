//! The position that bounds the frames of a member's log that an erase covers.
//!
//! An erase covers a member's frame in one of two ways: the frame committed at or before the erase's time, or it carries
//! a unit the erase closed, whatever its time. A published root bounds the first kind once its time reaches the erase's.
//! It bounds the second only once the member's history had resolved the erase at or below the root, because until then
//! the member can commit a frame that carries the unit at any time. After it, a frame can still answer a request that names
//! the unit, but its record keeps only the arm whose closed units the judge read (`rtdb_tx` `RecordedRequest`), so it
//! carries no content of the unit.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version from which an image at `version` holds nothing the erase covers: `ordered`, the version its history
/// orders the erase at, once the image has reached it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match ordered { Some(at) => if at <= version { Some(at) } else { None }, None => None }),
))]
pub(super) fn reflected(version: u64, ordered: Option<u64>) -> Option<u64> {
    match ordered {
        Some(at) => if at <= version { Some(at) } else { None },
        None => None,
    }
}

/// Whether a root published at `time` over an image at `version` bounds the frames an erase at `erased` covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (erased <= time && match ordered { Some(at) => at <= version, None => false }),
))]
fn bounds_covered(time: i64, erased: i64, version: u64, ordered: Option<u64>) -> bool {
    erased <= time && reflected(version, ordered).is_some()
}

/// A published root past which no frame is covered. Only [`BoundingRoot::judge`] forms it.
pub(super) struct BoundingRoot {
    through: u64,
}

/// Why nothing bounds the covered frames.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unbounded {
    /// No bounding root is published and the log is not closed.
    Unpublished,
    /// No pass has recorded the member's first covered root.
    Unrewritten,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl BoundingRoot {
        pub(super) closed spec fn position(self) -> u64 { self.through }
    }

    pub(super) open spec fn lowest(root: Option<BoundingRoot>, closed: Option<u64>) -> Option<u64> {
        match (root, closed) {
            (Some(root), Some(end)) => Some(if root.position() <= end { root.position() } else { end }),
            (Some(root), None) => Some(root.position()),
            (None, end) => end,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BoundingRoot {
    /// Judges the root published through `through` at `time` against an erase at `erased`. `version` is the version of
    /// the root's image and `ordered` the version that image's history orders the erase at.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (erased <= time && match ordered { Some(at) => at <= version, None => false }),
            out matches Some(root) ==> root.position() == through,
    ))]
    pub(super) fn judge(through: u64, time: i64, erased: i64, version: u64, ordered: Option<u64>) -> Option<Self> {
        if bounds_covered(time, erased, version, ordered) {
            Some(Self { through })
        } else {
            None
        }
    }
}

/// The bound: the lower of the bounding root and the end of a closed log, raised to the first root the erase recorded as
/// covered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == (lowest(root, closed).is_some() && covered.is_some()),
        out matches Ok(through) ==> {
            &&& lowest(root, closed)->0 <= through
            &&& covered->0 <= through
            &&& through == lowest(root, closed)->0 || through == covered->0
        },
        out matches Err(Unbounded::Unpublished) ==> root.is_none() && closed.is_none(),
        out matches Err(Unbounded::Unrewritten) ==> covered.is_none(),
))]
pub(super) fn bound(root: Option<BoundingRoot>, closed: Option<u64>, covered: Option<u64>) -> Result<u64, Unbounded> {
    let low = match (root, closed) {
        (Some(root), Some(end)) => if root.through <= end { root.through } else { end },
        (Some(root), None) => root.through,
        (None, Some(end)) => end,
        (None, None) => return Err(Unbounded::Unpublished),
    };
    match covered {
        Some(first) => Ok(if low <= first { first } else { low }),
        None => Err(Unbounded::Unrewritten),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(through: u64) -> Option<BoundingRoot> { BoundingRoot::judge(through, 20, 10, through, Some(1)) }

    #[test]
    fn a_root_past_the_erase_in_time_alone_bounds_nothing() {
        assert!(BoundingRoot::judge(7, 20, 10, 7, None).is_none(), "the member has not resolved the erase");
        assert!(BoundingRoot::judge(7, 20, 10, 7, Some(8)).is_none(), "the member resolved it after this root");
        assert!(BoundingRoot::judge(7, 9, 10, 7, Some(6)).is_none(), "a lagging clock can still commit at the erase's time");
        assert!(BoundingRoot::judge(7, 10, 10, 7, Some(7)).is_some());
    }

    #[test]
    fn the_bound_is_the_lower_evidence_raised_to_the_first_covered_root() {
        assert_eq!(bound(root(7), Some(9), Some(3)), Ok(7));
        assert_eq!(bound(root(9), Some(7), Some(3)), Ok(7));
        assert_eq!(bound(root(7), None, Some(8)), Ok(8));
        assert_eq!(bound(None, Some(9), Some(3)), Ok(9));
        assert_eq!(bound(None, None, Some(3)), Err(Unbounded::Unpublished));
        assert_eq!(bound(root(7), None, None), Err(Unbounded::Unrewritten));
    }
}
