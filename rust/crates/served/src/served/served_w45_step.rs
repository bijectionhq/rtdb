//! Identity of a revoked claim when a served log is replayed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Database, segment, served position and loss frontier.
pub(super) type Incident = (u128, u128, u64, u64);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn distinct(left: Incident, right: Incident) -> bool {
    left != right
}

pub(super) open spec fn untold(told: Seq<Incident>, candidate: Incident) -> bool {
    forall|i: int| 0 <= i < told.len() ==> distinct(#[trigger] told[i], candidate)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == distinct(previous, candidate)))]
pub(super) fn differs(previous: Incident, candidate: Incident) -> bool {
    previous.0 != candidate.0 || previous.1 != candidate.1
        || previous.2 != candidate.2 || previous.3 != candidate.3
}
