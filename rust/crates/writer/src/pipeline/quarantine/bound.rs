//! The held seal a withdrawn writer reports for a quarantine successor.
//!
//! `recover_hot_at` cuts the quarantined segment at the held seal the writer reports, and the cell admits that seal only
//! when it ends at or after the sent batch's predecessor end (`cell/src/lifecycle/quarantine_bound.rs`
//! `reaches_acknowledged`). That bound keeps every acknowledged append only if the writer acknowledged nothing past the
//! sent batch's predecessor end. The writer decides it here, from the end it had acknowledged when it withdrew: the
//! acknowledgement path needs a serving writer and a publish `OwnedNow` token of that writer
//! (`writer/stages/publish_order.rs` `owned`), so a withdrawn writer acknowledges nothing more.
//!
//! `verification/verus/quarantine_bound` mounts this file; the link area `quarantine_bound` proves `bounds` equal to
//! Lean `RTDB.System.SuccessorCut.reportsHeld`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the writer may report the keeper's held seal for a recovery successor: it had acknowledged an end, and that end
/// lies at or before `sent_previous_last`, the predecessor end of the batch the keeper answered as equivocation. A writer
/// with no acknowledged end, or one past that bound, reports no held seal, so the quarantine admits no recovery successor
/// and waits for the operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match acknowledged { Some(end) => end <= sent_previous_last, None => false },
))]
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.reportsHeld
pub(crate) fn bounds(acknowledged: Option<u64>, sent_previous_last: u64) -> bool {
    match acknowledged {
        Some(end) => end <= sent_previous_last,
        None => false,
    }
}

#[test]
fn a_writer_reports_its_held_seal_only_below_the_sent_predecessor() {
    assert!(bounds(Some(7), 7));
    assert!(bounds(Some(0), 7));
    assert!(!bounds(Some(8), 7));
    assert!(!bounds(None, 7));
}
