//! Family hold admission, stream settlement and capture of the intervals that a restore undid.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head read after the lease and the keeper cut obtained after that head.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: hold_capture
pub(super) enum CutPair {
    Cold(u64, u64),
    Hot(Option<u128>, u128),
    Changed,
}

/// Where the next restore is read from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageSource {
    Current,
    /// The page that the root of the last restore kept.
    Older,
    /// A link is left, and no page holds its restore.
    Missing,
}

/// What a restored root that could not be read says of the capture.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Missed {
    /// The collector took the root below the floor, and all older ones before it.
    Collected,
    /// A root at or above the floor is gone, so the capture is not whole.
    Fenced,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: hold_capture = RTDB.Writer.HoldCapture.children
pub(super) open spec fn capture_children_spec<T>(indexed: T, coverage: Option<bool>) -> Option<T> {
    if coverage == Some(true) { Some(indexed) } else { None }
}

// lean-link: hold_capture = RTDB.Writer.HoldCapture.probeIssuer
pub(super) open spec fn probe_issuer_spec(foreign: bool, first: bool) -> bool {
    first && foreign
}

// lean-link: hold_capture = RTDB.Writer.HoldCapture.restoreFailure
pub(super) open spec fn restore_failure_spec<E>(contended: bool, refusal: E) -> Option<E> {
    if contended { None } else { Some(refusal) }
}

// lean-link: hold_capture
pub(super) open spec fn superseded(lease: Option<u64>, epoch: u64) -> bool {
    match lease { Some(old_epoch) => old_epoch < epoch, None => false }
}

// lean-link: hold_capture = RTDB.Writer.HoldCapture.streamSettles
pub(super) open spec fn stream_settles_spec(
    pair: CutPair, scoped: bool, lease: Option<u64>, epoch: u64, covered: bool,
) -> bool {
    match pair {
        CutPair::Cold(stored, through) => stored == through,
        CutPair::Hot(observed, segment) => observed == Some(segment)
            && (covered || (scoped && superseded(lease, epoch))),
        CutPair::Changed => false,
    }
}

pub(crate) open spec fn in_undone(restored: u64, version: u64, at: u64) -> bool { restored < version && version < at }
pub(crate) open spec fn covers(same_through: bool, same_root: bool, frontier: u64, at: u64) -> bool {
    same_through && same_root && frontier < at
}
}

/// No child traversal during a pending edit, or with an unparseable or missing child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capture_children_spec(indexed, coverage)))]
pub(super) fn capture_children<T>(indexed: T, coverage: Option<bool>) -> Option<T> {
    match coverage {
        Some(true) => Some(indexed),
        Some(false) | None => None,
    }
}

/// Ask each foreign issuer at most once in this opening attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == probe_issuer_spec(foreign, first)))]
pub(super) fn probe_issuer(foreign: bool, first: bool) -> bool {
    foreign && first
}

/// Only contention may keep the restore waiting in the family queue.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == restore_failure_spec(contended, refusal)))]
pub(super) fn restore_failure<E>(contended: bool, refusal: E) -> Option<E> {
    if !contended { Some(refusal) } else { None }
}

/// An opening lease can only be bypassed at a matching parked cut or by a scoped successor.
/// The takeover timer never provides settlement evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stream_settles_spec(pair, scoped, lease, epoch, covered),
))]
pub(super) fn stream_settles(pair: CutPair, scoped: bool, lease: Option<u64>, epoch: u64, covered: bool) -> bool {
    match pair {
        CutPair::Cold(stored, through) => through == stored,
        CutPair::Hot(Some(own), fresh) => {
            let successor = match lease {
                Some(held) => scoped && held < epoch,
                None => false,
            };
            own == fresh && (successor || covered)
        }
        CutPair::Hot(None, _) | CutPair::Changed => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Current <==> page > 0,
        out is Older <==> (page == 0 && older > 0),
        out is Missing <==> (page == 0 && older == 0),
))]
pub(super) fn page_source(page: usize, older: usize) -> PageSource {
    if page > 0 {
        PageSource::Current
    } else if older > 0 {
        PageSource::Older
    } else {
        PageSource::Missing
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Collected <==> (missing && below_floor),
        out is Fenced <==> (missing && !below_floor),
        out is Failed <==> !missing,
))]
pub(super) fn missed(missing: bool, below_floor: bool) -> Missed {
    if !missing {
        Missed::Failed
    } else if below_floor {
        Missed::Collected
    } else {
        Missed::Fenced
    }
}

/// Whether a root is the one that the restore at `at` went back over: it is named by the restore and lies before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(same_through, same_root, frontier, at),
))]
pub(super) fn went_back_over(same_through: bool, same_root: bool, frontier: u64, at: u64) -> bool {
    same_through && same_root && frontier < at
}

/// Whether the newest marker of the root before is the one that the restore names as its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == named,
))]
pub(super) fn follows_marker(found: Option<u64>, named: Option<u64>) -> bool {
    match (found, named) {
        (Some(found), Some(named)) => found == named,
        (None, None) => true,
        _ => false,
    }
}

/// Whether a restore undid a version. One at or below the rewind cut belongs to the surviving incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_undone(restored, version, at),
))]
pub(super) fn undone(restored: u64, version: u64, at: u64) -> bool {
    restored < version && version < at
}

#[test]
fn a_hold_requires_complete_children_and_each_foreign_issuer_is_asked_once() {
    assert_eq!(capture_children(7, None), None);
    assert_eq!(capture_children(7, Some(false)), None);
    assert_eq!(capture_children(7, Some(true)), Some(7));
    assert!(probe_issuer(true, true));
    assert!(!probe_issuer(false, true) && !probe_issuer(true, false));
    assert_eq!(restore_failure(false, 37), Some(37));
    assert_eq!(restore_failure(true, 37), None);
}

#[test]
fn a_lease_requires_the_same_cut_and_a_covered_or_superseded_tenure() {
    let hot = || CutPair::Hot(Some(3), 3);
    assert!(!stream_settles(hot(), true, Some(4), 4, false));
    assert!(!stream_settles(hot(), false, Some(4), 5, false));
    assert!(stream_settles(hot(), true, Some(4), 5, false));
    assert!(stream_settles(hot(), false, Some(4), 4, true));
    assert!(stream_settles(CutPair::Cold(7, 7), false, Some(4), 4, false));
    for changed in [CutPair::Cold(7, 8), CutPair::Hot(Some(3), 4), CutPair::Hot(None, 3), CutPair::Changed] {
        assert!(!stream_settles(changed, true, Some(4), 5, true));
    }
}
