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
    HistoryUnread,
    KeyTombstone,
    KeyLease,
}

/// What the log says of the segment that holds the first undestroyed frame.
pub(crate) enum Segment {
    Open,
    Sealed,
    Undescribed,
}

/// Whether a log that ended wrote nothing: it ended before a first record, over a root without records of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!wrote && blank_root),
))]
pub(super) fn ended_empty(wrote: bool, blank_root: bool) -> bool {
    !wrote && blank_root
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < pending@.len() && #[trigger] pending@[i],
))]
fn any_pending(pending: &[bool]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pending@.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] pending@[i]),
        decreases pending@.len() - at,
    ))]
    while at < pending.len() {
        if pending[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(pending@[at as int]); }
            return true;
        }
        at += 1;
    }
    false
}

/// What holds a lost log whose release is admitted. `pending` tells of each drop whether it was sent and is not confirmed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeyTombstone <==> exists|i: int| 0 <= i < pending@.len() && #[trigger] pending@[i],
        out is KeyTombstone || out is Undropped,
))]
pub(super) fn lost_hold(pending: &[bool]) -> Hold {
    if any_pending(pending) { Hold::KeyTombstone } else { Hold::Undropped }
}

/// What holds a frame for which no drop accounts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OpenSegment <==> segment is Open,
        out is Undropped <==> segment is Sealed,
        out is HistoryUnread <==> segment is Undescribed,
))]
pub(super) fn segment_hold(segment: Segment) -> Hold {
    match segment {
        Segment::Open => Hold::OpenSegment,
        Segment::Sealed => Hold::Undropped,
        Segment::Undescribed => Hold::HistoryUnread,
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
