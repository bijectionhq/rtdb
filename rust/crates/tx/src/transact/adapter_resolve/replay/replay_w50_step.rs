#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn requires_frame_spec(receipt: bool, settlement: bool, release: bool, fences: bool, globals: bool, counter: bool) -> bool {
    receipt || (settlement && !release) || fences || globals || counter
}

pub(super) open spec fn ordinals_complete_spec(extra_add: bool, remaining_erases: usize) -> bool {
    !(extra_add || remaining_erases > 0)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == requires_frame_spec(receipt, settlement, release, fences, globals, counter),
))]
pub(super) fn requires_frame(receipt: bool, settlement: bool, release: bool, fences: bool, globals: bool, counter: bool) -> bool {
    receipt || fences || globals || counter || (settlement && !release)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinals_complete_spec(extra_add, remaining_erases),
))]
pub(super) fn ordinals_complete(extra_add: bool, remaining_erases: usize) -> bool {
    !extra_add && remaining_erases == 0
}

#[cfg(test)]
#[test]
fn an_erasure_release_excuses_only_the_staging_settlement() {
    assert!(!requires_frame(false, false, false, false, false, false));
    assert!(requires_frame(false, true, false, false, false, false));
    assert!(!requires_frame(false, true, true, false, false, false));
    assert!(requires_frame(true, true, true, false, false, false));
    assert!(requires_frame(false, true, true, true, false, false));
    assert!(requires_frame(false, true, true, false, true, false));
    assert!(requires_frame(false, true, true, false, false, true));
}
