#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn read_sketch_spec(may_puncture: bool, seen: bool) -> bool {
    if seen { false } else { may_puncture }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> read_sketch_spec(may_puncture, seen)))]
pub(super) fn read_sketch(may_puncture: bool, seen: bool) -> bool {
    may_puncture && !seen
}
