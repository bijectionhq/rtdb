//! Append admission, sealed span checks and writer refresh decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn can_offload(parallel: bool, frames: usize) -> bool {
    parallel && frames >= 4
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ends_bound && begins_seed),
))]
pub(crate) fn both_markers(ends_bound: bool, begins_seed: bool) -> bool {
    ends_bound && begins_seed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (seen.0 || put_end),
        out.1 <==> (seen.1 || put_seed),
))]
pub(crate) fn accumulate_markers(seen: (bool, bool), put_end: bool, put_seed: bool) -> (bool, bool) {
    (seen.0 || put_end, seen.1 || put_seed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        decision matches Some(body) ==> out == body,
        decision is None ==> out == entry,
))]
pub(crate) fn sections<'a, T>(decision: Option<&'a T>, entry: &'a T) -> &'a T {
    match decision {
        Some(body) => body,
        None => entry,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (turn || pin),
))]
pub(crate) fn client_command(turn: bool, pin: bool) -> bool {
    turn || pin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (at == last),
))]
pub(crate) fn tail_frame(at: u64, last: u64) -> bool {
    at == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (actual == expected),
))]
pub(crate) fn span_complete(expected: usize, actual: usize) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        last is None ==> out is None,
        last matches Some(tail) ==> out == tail,
))]
pub(crate) fn tail_digest(last: Option<Option<[u8; 32]>>) -> Option<[u8; 32]> {
    match last {
        Some(tail) => tail,
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (captured == write),
))]
pub(crate) fn capture_matches(captured: u64, write: u64) -> bool {
    captured == write
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (frames == 0),
))]
pub(crate) fn empty_group(frames: usize) -> bool {
    frames == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (can_offload(parallel, frames)),
))]
pub(crate) fn offload(parallel: bool, frames: usize) -> bool {
    parallel && frames >= 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        witness matches Some(time) ==> out == time,
        witness is None ==> out == floor,
))]
pub(crate) fn safe_lower(witness: Option<i64>, floor: i64) -> i64 {
    match witness {
        Some(time) => time,
        None => floor,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (observed == current),
))]
pub(crate) fn same_epoch(current: u64, observed: u64) -> bool {
    observed == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forward && covers_witness),
))]
pub(super) fn durable_publication(forward: bool, covers_witness: bool) -> bool {
    forward && covers_witness
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AnchoredRows {
    Rebase,
    Retain,
    Missing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Rebase <==> same_cut,
        out is Retain <==> (!same_cut && holds_rows),
        out is Missing <==> (!same_cut && !holds_rows),
))]
pub(super) fn anchored_rows(same_cut: bool, holds_rows: bool) -> AnchoredRows {
    if same_cut { AnchoredRows::Rebase }
    else if holds_rows { AnchoredRows::Retain }
    else { AnchoredRows::Missing }
}

pub(super) enum FrameWork {
    Consumed,
    Promoted,
    Apply,
}

/// A promoted frame still binds its exact digest. A frame the prefix already consumed is not applied
/// again, and the caller compares its digest with the one the prefix holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Promoted <==> promoted,
    out is Consumed <==> !promoted && at <= head,
    out is Apply <==> !promoted && at > head,
))]
pub(super) fn frame_work(promoted: bool, at: u64, head: u64) -> FrameWork {
    if promoted { FrameWork::Promoted } else if at <= head { FrameWork::Consumed } else { FrameWork::Apply }
}
