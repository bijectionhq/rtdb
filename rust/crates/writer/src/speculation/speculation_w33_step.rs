//! Which heads and retained histories a speculative decision may stand on.
//!
//! `verification/verus/w33_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a router decision reads the head that its caller holds, and only at the cut of the last decision.
pub open spec fn resident_serves(router: bool, at_last_cut: bool) -> bool {
    router && at_last_cut
}

/// A decision moves over what was decided since its snapshot. Where nothing was, its reads are those of the predecessor itself.
pub open spec fn history_carries(decided_since: nat, reads_predecessor: bool, leaves_home: bool) -> bool {
    (decided_since > 0 || reads_predecessor) && !leaves_home
}

}

/// Whether a decision may read the head `resident`. `None` stands for a caller that holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at_last_cut is None || resident_serves(router, at_last_cut == Some(true))),
))]
pub fn resident_stands(router: bool, at_last_cut: Option<bool>) -> bool {
    match at_last_cut {
        None => true,
        Some(same) => router && same,
    }
}

/// Whether the decisions since a snapshot can be judged by their footprints. One that left its home is in no footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> history_carries(decided_since as nat, reads_predecessor, leaves_home),
))]
pub fn history_stands(decided_since: usize, reads_predecessor: bool, leaves_home: bool) -> bool {
    (decided_since != 0 || reads_predecessor) && !leaves_home
}
