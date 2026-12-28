//! Pure decisions shared by the embedded fold, its local journal and checkpoint images.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= position))]
pub(crate) fn retained(position: u64, floor: u64) -> bool {
    position >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (sequence == expected && ordinal == slot)))]
pub(crate) fn image_tip(sequence: u64, ordinal: u32, expected: u64, slot: u32) -> bool {
    sequence == expected && ordinal == slot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && at == expected)))]
pub(crate) fn matches_cut(same_database: bool, at: u64, expected: u64) -> bool {
    same_database && at == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!orphaned && match last { Some(at) => at == version, None => version == 0 })))]
pub(crate) fn complete_batches(orphaned: bool, last: Option<u64>, version: u64) -> bool {
    !orphaned && match last { Some(at) => at == version, None => version == 0 }
}

pub(crate) enum Stamp { Head, Genesis, Batch }

pub(crate) enum SubmitRoute { Foreign, Expired, Prepare }

pub(crate) enum Witness { Unasked, Inline, Recorded }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> at > head,
    (out == Some(Stamp::Head)) <==> at == head,
    (out == Some(Stamp::Genesis)) <==> (at == 0 && head > 0),
    (out == Some(Stamp::Batch)) <==> (0 < at && at < head),
))]
pub(crate) fn stamp_source(at: u64, head: u64) -> Option<Stamp> {
    if at > head { None } else if at == head { Some(Stamp::Head) }
    else if at == 0 { Some(Stamp::Genesis) } else { Some(Stamp::Batch) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> !local,
    out is Expired <==> (local && expired),
    out is Prepare <==> (local && !expired),
))]
pub(crate) fn submit_route(local: bool, expired: bool) -> SubmitRoute {
    if !local { SubmitRoute::Foreign } else if expired { SubmitRoute::Expired } else { SubmitRoute::Prepare }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0 <==> witness is Recorded), (out.1 <==> !(witness is Unasked))))]
pub(crate) fn witness_work(witness: Witness) -> (bool, bool) {
    match witness {
        Witness::Unasked => (false, false),
        Witness::Inline => (false, true),
        Witness::Recorded => (true, true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> number == generation))]
pub(crate) fn generation_matches(number: u64, generation: u64) -> bool {
    number == generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor < at))]
pub(crate) fn advances(at: u64, floor: u64) -> bool {
    at > floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> budget < shared))]
pub(crate) fn scan_isolated(budget: usize, shared: usize) -> bool {
    budget < shared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == 0))]
pub(crate) fn is_genesis(position: u64) -> bool {
    position == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is None <==> position == u64::MAX), out matches Some(next) ==> next as int == position + 1))]
pub(crate) fn successor(position: u64) -> Option<u64> {
    position.checked_add(1)
}
