//! Only a miss on the oldest retention page proves that a child is absent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Visit {
    Found,
    Absent,
    Previous,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn search(found: bool, ordinal: u64) -> Visit {
    if found { Visit::Found } else if ordinal == 0 { Visit::Absent } else { Visit::Previous }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == search(found, ordinal),
        out is Previous <==> !found && ordinal > 0,
        out is Absent <==> !found && ordinal == 0,
))]
pub(super) fn visit(found: bool, ordinal: u64) -> Visit {
    if found { return Visit::Found; }
    if ordinal == 0 { Visit::Absent } else { Visit::Previous }
}
