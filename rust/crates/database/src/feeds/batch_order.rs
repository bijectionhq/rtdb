//! Which write of a batch reports an instant of valid time.
//!
//! A batch may write one entity several times over the same valid time. Only the last write that covers an instant is ever read
//! there, so only it closes the previous image and opens its own.
//!
//! `verification/verus/batch_order` mounts this file; the link area `batch_order` proves `covers` equal to that of Lean
//! `RTDB.Read.BatchOrder`, whose `reports_give_the_state_after` is what a mirror relies on.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The valid time of one write, its end excluded.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    pub from: i64,
    pub to: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: batch_order = RTDB.Read.BatchOrder.covers
pub open spec fn covers(from: i64, to: i64, at: i64) -> bool { from <= at && at < to }

// lean-link: batch_order = RTDB.Read.BatchOrder.closes
pub open spec fn closes_spec(previous: bool, current: bool) -> bool { previous || !current }

pub(crate) open spec fn superseded_by(later: Seq<Span>, at: i64) -> bool {
    exists|i: int| 0 <= i < later.len() && covers((#[trigger] later[i]).from, later[i].to, at)
}

}

/// Whether a write the same batch made later covers the instant `at`, so that the instant is that write's to report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == superseded_by(later@, at),
))]
pub(super) fn superseded(later: &[Span], at: i64) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= later@.len(),
            forall|k: int| 0 <= k < i ==> !covers((#[trigger] later@[k]).from, later@[k].to, at),
        decreases later@.len() - i,
    ))]
    while i < later.len() {
        let span = later[i];
        if span.from <= at && at < span.to {
            return true;
        }
        i += 1;
    }
    false
}

/// A replacement closes its predecessor. A removal always closes, even without a visible predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closes_spec(previous, current)))]
pub(super) fn closes(previous: bool, current: bool) -> bool {
    if current { previous } else { true }
}
