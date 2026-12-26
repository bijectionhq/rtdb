//! Frontier and root decisions for waking the writer and certifying collection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(raised: u64, active: u64) -> u64 {
    if raised <= active { raised } else { active }
}

pub open spec fn owes(required: u64, collected: u64) -> bool { collected < required }

pub open spec fn complete(missing: usize, damaged: usize) -> bool { missing == 0 && damaged == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (active == collected),
))]
pub(crate) fn caught_up(active: u64, collected: u64) -> bool {
    active == collected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(raised, active),
))]
pub(crate) fn required_position(raised: u64, active: u64) -> u64 {
    if raised < active { raised } else { active }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, collected),
))]
pub(crate) fn needs_collection(required: u64, collected: u64) -> bool {
    required > collected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!serves || fork),
))]
pub(crate) fn writer_must_prune(serves: bool, fork: bool) -> bool {
    !serves || fork
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !complete(missing, damaged),
))]
pub(crate) fn inventory_incomplete(missing: usize, damaged: usize) -> bool {
    missing != 0 || damaged != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, writer_floor),
))]
pub(crate) fn older_copy_blocks(writer_floor: u64, required: u64) -> bool {
    writer_floor < required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !holds_none_below,
))]
pub(crate) fn archive_blocks(holds_none_below: bool) -> bool {
    !holds_none_below
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, settled),
))]
pub(crate) fn still_owed(settled: u64, required: u64) -> bool {
    settled < required
}
