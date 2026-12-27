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

// lean-link: batch_order = RTDB.Read.BatchOrder.checkBefore
pub open spec fn check_before(previous: bool, requested: bool) -> bool {
    previous && requested
}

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

/// A close without a disclosed image still tells the mirror to clear its copy.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Close<T> {
    Omit,
    Clear,
    CheckExpiry(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Omit <==> !closes_spec(previous is Some, current),
    out is CheckExpiry <==> check_before(previous is Some, requested),
    out matches Close::CheckExpiry(value) ==> previous == Some(value),
))]
pub(super) fn close_plan<T>(previous: Option<T>, current: bool, requested: bool) -> Close<T> {
    if !closes(previous.is_some(), current) { return Close::Omit; }
    match previous {
        Some(value) if requested => Close::CheckExpiry(value),
        Some(_) | None => Close::Clear,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn withholding_an_image_still_closes_the_previous_row() {
        assert!(matches!(close_plan(None::<u8>, true, true), Close::Omit));
        assert!(matches!(close_plan(None::<u8>, false, true), Close::Clear));
        assert!(matches!(close_plan(Some(3), true, false), Close::Clear));
        assert!(matches!(close_plan(Some(3), false, false), Close::Clear));
        assert!(matches!(close_plan(Some(3), true, true), Close::CheckExpiry(3)));
        assert!(matches!(close_plan(Some(3), false, true), Close::CheckExpiry(3)));
    }
}
