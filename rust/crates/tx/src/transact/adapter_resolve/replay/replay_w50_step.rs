#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn requires_frame_spec(receipt: bool, settlement: bool, release: bool, fences: bool, globals: bool, counter: bool, lineage: bool) -> bool {
    receipt || (settlement && !release) || fences || globals || counter || lineage
}

pub(super) open spec fn ordinals_complete_spec(extra_add: bool, remaining_erases: usize) -> bool {
    !(extra_add || remaining_erases > 0)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == requires_frame_spec(receipt, settlement, release, fences, globals, counter, lineage),
))]
pub(super) fn requires_frame(receipt: bool, settlement: bool, release: bool, fences: bool, globals: bool, counter: bool, lineage: bool) -> bool {
    receipt || fences || globals || counter || lineage || (settlement && !release)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinals_complete_spec(extra_add, remaining_erases),
))]
pub(super) fn ordinals_complete(extra_add: bool, remaining_erases: usize) -> bool {
    !extra_add && remaining_erases == 0
}
