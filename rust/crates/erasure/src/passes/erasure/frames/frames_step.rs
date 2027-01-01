//! What still holds the frames that an erase covers, and what a review has to tell of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What holds a frame, as far as a rule of this file names it.
pub(crate) enum Hold {
    Unpublished,
    Unrewritten,
    OpenSegment,
    Undropped,
    KeyTombstone,
    KeyLease,
}

/// Whether a log that ended at `through` wrote nothing. The first record of a log is at position 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> through == 0,
))]
pub(super) fn ended_empty(through: u64) -> bool {
    through == 0
}

/// Whether a finding is news. `said` is whether the last finding, if there is one, was the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> said != Some(true),
))]
pub(super) fn is_news(said: Option<bool>) -> bool {
    match said {
        Some(same) => !same,
        None => true,
    }
}

/// Whether a log can still take the record of the punctures. `ended` says it of a log that has a head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ended == Some(false),
))]
pub(super) fn takes_record(ended: Option<bool>) -> bool {
    match ended {
        Some(over) => !over,
        None => false,
    }
}

/// Whether a lost marker is written again. No send can land after it once the recovery is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lost && recovery_settled),
))]
pub(super) fn rewrites_marker(lost: bool, recovery_settled: bool) -> bool {
    lost && recovery_settled
}

/// Whether a root can bound the frames of an erase at `erased`: it is published, and it reaches the time of the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (published && erased <= through),
))]
pub(super) fn may_bound(through: i64, erased: i64, published: bool) -> bool {
    published && through >= erased
}

/// What holds a lost log whose loss was released. `given_up` says that a pass gave the log up, so its keys are on their way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeyTombstone <==> given_up,
        out is Undropped <==> !given_up,
))]
pub(super) fn lost_hold(given_up: bool) -> Hold {
    if given_up { Hold::KeyTombstone } else { Hold::Undropped }
}

/// What holds the frame at `at` that nothing gave up. `open_from` is the first position of the segment that the writer appends
/// to, where the log has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OpenSegment <==> (open_from matches Some(base) && base <= at),
        out is OpenSegment || out is Undropped,
))]
pub(super) fn kept_segment(open_from: Option<u64>, at: u64) -> Hold {
    match open_from {
        Some(base) if base <= at => Hold::OpenSegment,
        _ => Hold::Undropped,
    }
}

/// What an erase waits for while nothing bounds its frames. `bounded` says that a root or a closed log does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unrewritten <==> bounded,
        out is Unpublished <==> !bounded,
))]
pub(super) fn unbounded_hold(bounded: bool) -> Hold {
    if bounded { Hold::Unrewritten } else { Hold::Unpublished }
}

/// What holds the frames where the evidence shows nothing yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeyLease <==> leased,
        out is Undropped <==> !leased,
))]
pub(super) fn kept_hold(leased: bool) -> Hold {
    if leased { Hold::KeyLease } else { Hold::Undropped }
}

/// Project a hold to the corresponding progress value without merging any two reasons.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        hold is Unpublished ==> out == unpublished,
        hold is Unrewritten ==> out == unrewritten,
        hold is OpenSegment ==> out == open_segment,
        hold is Undropped ==> out == undropped,
        hold is KeyTombstone ==> out == tombstone,
        hold is KeyLease ==> out == lease,
))]
pub(super) fn project_hold<T>(hold: Hold, unpublished: T, unrewritten: T, open_segment: T, undropped: T, tombstone: T, lease: T) -> T {
    match hold {
        Hold::Unpublished => unpublished,
        Hold::Unrewritten => unrewritten,
        Hold::OpenSegment => open_segment,
        Hold::Undropped => undropped,
        Hold::KeyTombstone => tombstone,
        Hold::KeyLease => lease,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn leases_and_tombstones_are_distinct_holds() {
    assert_eq!(project_hold(Hold::KeyLease, 1, 2, 3, 4, 5, 6), 6);
    assert_eq!(project_hold(Hold::KeyTombstone, 1, 2, 3, 4, 5, 6), 5);
}
