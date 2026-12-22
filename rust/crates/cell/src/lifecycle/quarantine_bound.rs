//! The quarantine path's bound on a held recovery seal.
//!
//! `recover_hot_at` cuts the quarantined segment at the held seal, so a seal ending before an acknowledged append would cut
//! it away. The withdrawn writer reports a held seal only when everything it acknowledged ends at or before the predecessor
//! end of the batch it sent (`writer/src/pipeline/quarantine/bound.rs` `bounds`), and this check admits the held seal only
//! when it ends at or after that predecessor end (Logkeeper `SuccessorCut.RtdbContract.heldBound`, RTDB
//! `System.SuccessorCut.heldBound`).
//!
//! `verification/verus/quarantine_bound` mounts this file; the link area `quarantine_bound` proves `reaches_acknowledged`
//! equal to Lean `RTDB.System.SuccessorCut.reachesAcknowledged`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a held seal ending at `held_last` keeps every append the withdrawn writer may have acknowledged, all of which
/// end at or before `sent_previous_last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sent_previous_last <= held_last),
))]
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.reachesAcknowledged
pub fn reaches_acknowledged(held_last: u64, sent_previous_last: u64) -> bool {
    sent_previous_last <= held_last
}

#[test]
fn a_held_seal_reaches_the_sent_predecessor_or_is_refused() {
    assert!(reaches_acknowledged(7, 7));
    assert!(reaches_acknowledged(9, 7));
    assert!(!reaches_acknowledged(6, 7));
}
