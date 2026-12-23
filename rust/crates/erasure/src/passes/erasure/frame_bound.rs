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

/// The version that orders an erase at `position` of its issuer's log on another history, once that history has done all it
/// owes for the erase. A history that shares the erase with its issuer has it at `position`.
///
/// Any other history hides the rows it inherited from `mask`, its first record of the issuer's masks. An erase by unit also
/// ends the rows that carry its units in the history's own line, and only a `resolution` ends those. A mask alone says
/// nothing of them, so such an erase (`by_unit`) is ordered where both have happened.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if shared { Some(position) } else if by_unit {
        match mask {
            Some(masked) => match resolution {
                Some(resolved) => Some(if masked <= resolved { resolved } else { masked }),
                None => None,
            },
            None => None,
        }
    } else { mask }),
))]
// lean-link: erase_review = RTDB.Erase.FrameBound.orderedAt
pub(super) fn ordered(shared: bool, position: u64, mask: Option<u64>, by_unit: bool, resolution: Option<u64>) -> Option<u64> {
    if shared { return Some(position); }
    if !by_unit { return mask; }
    match (mask, resolution) {
        (Some(masked), Some(resolved)) => Some(if masked <= resolved { resolved } else { masked }),
        _ => None,
    }
}

/// The version from which an image at `version` holds nothing the erase covers: `ordered`, the version its history
/// orders the erase at, once the image has reached it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match ordered { Some(at) => if at <= version { Some(at) } else { None }, None => None }),
))]
// lean-link: erase_review = RTDB.Erase.FrameBound.reflectedAt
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
// lean-link: erase_review = RTDB.Erase.FrameBound.Root.Bounds
fn bounds_covered(time: i64, erased: i64, version: u64, ordered: Option<u64>) -> bool {
    erased <= time && reflected(version, ordered).is_some()
}

/// Where a member's history orders one erase of its lineage.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: erase_review
pub(super) struct EraseTurn {
    /// The version of the record with which the history first knew of the erase. One record can bring several.
    pub(super) mask: u64,
    /// How many forks lie between the member and the issuer, none for the member itself.
    pub(super) distance: u64,
    /// The position in the issuer's log.
    pub(super) position: u64,
}

/// Whether `other` took its learned models before `erase` could, so that the review of `erase` waits for the ones `other` took.
///
/// A fork takes the models that miss an erase before it knows of the erase, so its own erase has the lower mask. A database
/// below that fork can learn of both from one record, and the erase of the nearer issuer is then the first. Two erases never
/// wait for each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (other.mask < erase.mask || (other.mask == erase.mask
        && (other.distance < erase.distance || (other.distance == erase.distance && other.position < erase.position)))),
))]
// lean-link: erase_review = RTDB.Erase.FrameBound.takesBefore
pub(super) fn takes_before(other: EraseTurn, erase: EraseTurn) -> bool {
    other.mask < erase.mask || (other.mask == erase.mask
        && (other.distance < erase.distance || (other.distance == erase.distance && other.position < erase.position)))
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

    /// A fork that recorded the mask and stopped before it resolved the erase still stores its own row under the unit.
    #[test]
    fn a_mask_without_a_resolution_orders_no_erase_by_unit() {
        assert_eq!(ordered(false, 5, Some(12), true, None), None);
        assert_eq!(ordered(false, 5, None, true, Some(12)), None, "the inherited rows are not masked yet");
        assert_eq!(ordered(false, 5, Some(12), true, Some(14)), Some(14), "a root between the two still holds the row");
        assert_eq!(ordered(false, 5, Some(14), true, Some(12)), Some(14));
        assert_eq!(ordered(false, 5, Some(12), false, None), Some(12), "an erase of rows by name is ordered by the mask alone");
        assert_eq!(ordered(true, 5, None, true, None), Some(5), "a history that shares the erase resolves nothing");
    }

    /// A fork that erases its models before it records the mask has the lower position. A grandchild can learn of both at once.
    #[test]
    fn an_erase_waits_for_the_ones_that_took_the_models_before_it() {
        let turn = |mask, distance, position| EraseTurn { mask, distance, position };
        let inherited = turn(12, 1, 40);
        assert!(takes_before(turn(11, 0, 11), inherited), "the fork's own erase of its models");
        assert!(!takes_before(turn(13, 0, 13), inherited), "a model that was taken later was trained behind the mask");
        assert!(takes_before(turn(12, 1, 7), turn(12, 2, 40)) && !takes_before(turn(12, 2, 40), turn(12, 1, 7)));
        assert!(takes_before(turn(12, 1, 39), inherited) && !takes_before(inherited, inherited));
        assert_eq!(reflected(11, ordered(false, 40, Some(12), false, None)), None, "a root from before the fork knew counts for nothing");
    }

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
