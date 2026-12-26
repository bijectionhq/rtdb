//! Fork starts, signer turns and bounds of keyed history queries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fork_start(signed: bool, at: u64) -> Option<(u64, u64)> {
    if signed { Some((at, 0u64)) } else { None }
}

pub open spec fn retained(through: u64, floor: u64) -> bool { floor <= through }

pub open spec fn searches(after: u64, through: u64, row_id: bool) -> bool {
    after < through && !row_id
}

pub open spec fn unnamed(version: u64, named: bool) -> Option<u64> {
    if !named { Some(version) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fork_start(signed, birth),
))]
pub(super) fn fork_line(signed: bool, birth: u64) -> Option<(u64, u64)> {
    if signed { Some((birth, 0)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (possible != Some(false)),
))]
pub(super) fn can_continue(possible: Option<bool>) -> bool {
    match possible {
        Some(valid) => valid,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed && advances),
))]
pub(super) fn add_turn(signed: bool, advances: bool) -> bool {
    signed && advances
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained(through, floor)),
))]
pub(super) fn keep_turn(through: u64, floor: u64) -> bool {
    through >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (searches(after, through, row_id)),
))]
pub(super) fn search_erases(after: u64, through: u64, row_id: bool) -> bool {
    !row_id && after < through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!retired),
))]
pub(super) fn can_wake(retired: bool) -> bool {
    !retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unnamed(version, named),
))]
pub(super) fn unnamed_erase(version: u64, named: bool) -> Option<u64> {
    if named { None } else { Some(version) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 32 ==> #[trigger] out[i] == u8::MAX,
))]
pub(super) fn last_receipt() -> [u8; 32] {
    [u8::MAX; 32]
}
