//! Where the delivery of one left window resumes, what it asks for next, and where an accepted prefix ends.
//!
//! `verification/verus/w20_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the reply to a run does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RunReply {
    /// It held no row, and the run goes on behind it.
    Empty,
    /// Its rows were emitted before, and only prove the prefix.
    Replay,
    /// Its rows are pairs to offer.
    Offer,
}

#[cfg(verus_keep_ghost)]
verus! {
/// An anchor names a slot, replays no more than was emitted or than a page holds, and carries the evidence of what it replays.
pub open spec fn anchored(at: (usize, usize), skip: usize, emitted: usize, limit: usize, has_run: bool, chains: (bool, bool)) -> bool {
    &&& at.0 < at.1
    &&& skip <= emitted
    &&& skip <= limit
    &&& has_run || skip == emitted
    &&& emitted == skip ==> chains.0
    &&& skip == 0 ==> chains.1
}

pub open spec fn limit_of(skip: usize, existence: bool, room: usize) -> usize {
    if skip != 0 { skip } else if existence { 1 } else { room }
}
}

/// Whether a position may be resumed. `at` is its slot and the count of slots. `chains`: the evidence of the replay is that of no
/// row, and it is that of the whole prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> anchored(at, skip, emitted, limit, has_run, chains),
))]
pub(crate) fn is_anchored(at: (usize, usize), skip: usize, emitted: usize, limit: usize, has_run: bool, chains: (bool, bool)) -> bool {
    at.0 < at.1 && skip <= emitted && skip <= limit
        && (has_run || skip == emitted)
        && (emitted != skip || chains.0)
        && (skip != 0 || chains.1)
}

/// Whether a position lies inside the run of its slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_run || emitted > 0),
))]
pub(crate) fn is_resuming(has_run: bool, emitted: usize) -> bool {
    has_run || emitted != 0
}

/// Whether a window of `left` slots opens for `limit` pairs. A resumed slot has a key, and rows were emitted only by a mode that
/// shows the right side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left <= most && 1 <= limit && limit <= most && (resuming ==> keyed) && (emitted > 0 ==> shows_right)),
))]
pub(crate) fn opens(left: usize, limit: usize, most: usize, resuming: bool, keyed: bool, emitted: usize, shows_right: bool) -> bool {
    left <= most && limit >= 1 && limit <= most && (!resuming || keyed) && (emitted == 0 || shows_right)
}

/// The most rows that a run may answer: those to replay, one witness, or the room that is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limit_of(skip, existence, room), room > 0 ==> out > 0,
))]
pub(crate) fn run_limit(skip: usize, existence: bool, room: usize) -> usize {
    if skip != 0 { skip } else if existence { 1 } else { room }
}

/// Whether a batch may be asked for. After the first one a slot must be fresh and its key open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first || (emitted == 0 && admitted)),
))]
pub(crate) fn may_batch(first: bool, emitted: usize, admitted: bool) -> bool {
    first || (emitted == 0 && admitted)
}

/// The place of the next batched window: the first one stays for the whole request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 2, out == 0 <==> first,
))]
pub(crate) fn window_slot(first: bool) -> usize {
    if first { 0 } else { 1 }
}

/// Whether the reply to a run is refused: it is longer than was asked, or its cursor did not move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > limit || stands_still),
))]
pub(crate) fn refuses_run(count: usize, limit: usize, stands_still: bool) -> bool {
    count > limit || stands_still
}

/// What a reply of `count` rows does. An empty one that ends the run is offered, for the slot may owe its miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> count == 0 && goes_on,
        out is Replay <==> skip > 0 && !(count == 0 && goes_on),
        out is Offer <==> skip == 0 && !(count == 0 && goes_on),
))]
pub(crate) fn run_reply(count: usize, goes_on: bool, skip: usize) -> RunReply {
    if count == 0 && goes_on { RunReply::Empty } else if skip > 0 { RunReply::Replay } else { RunReply::Offer }
}

/// Whether a request ends after `empty` replies without a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (empty >= most),
))]
pub(crate) fn gives_up(empty: usize, most: usize) -> bool {
    empty >= most
}

/// The rows still to replay after `count` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= skip,
    ensures out + count == skip,
))]
pub(crate) fn still_skipped(skip: usize, count: usize) -> usize {
    skip - count
}

/// The pairs that a reply offers, where `shown` is what the mode shows of its rows. The end of a slot that already emitted is no
/// miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 && emitted > 0 { 0 } else { shown },
))]
pub(crate) fn offered_pairs(count: usize, emitted: usize, shown: usize) -> usize {
    if count == 0 && emitted > 0 { 0 } else { shown }
}

/// The slot at which an accepted prefix ends: that of the first pair left out, else where the batch resumes, else this one while its
/// run goes on, else the next.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < usize::MAX,
    ensures
        stop matches Some(left) ==> out == left,
        stop is None && resume is Some ==> Some(out) == resume,
        stop is None && resume is None ==> out == if stays { start as int } else { start + 1 },
))]
pub(crate) fn accepted_end(stop: Option<usize>, resume: Option<usize>, stays: bool, start: usize) -> usize {
    match (stop, resume) {
        (Some(left), _) => left,
        (None, Some(left)) => left,
        (None, None) => if stays { start } else { start + 1 },
    }
}

/// Whether existence is decided: the scan is done, or a witness was admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (done || (existence && rows > 0)),
))]
pub(crate) fn is_settled(existence: bool, rows: usize, done: bool) -> bool {
    done || (existence && rows != 0)
}
