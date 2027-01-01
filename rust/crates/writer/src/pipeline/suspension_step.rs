//! The suspension visible at a seat and the log positions eligible for seal evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Suspension<F> {
    Serving,
    Pending,
    Decided(F),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn suspended<F>(state: Suspension<F>) -> bool { !(state is Serving) }

pub open spec fn readable(head: u64, floor: u64) -> bool { head > 0 && head >= floor }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Serving,
))]
pub(crate) fn serving<F>() -> Suspension<F> {
    Suspension::Serving
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Pending,
))]
pub(crate) fn pending<F>() -> Suspension<F> {
    Suspension::Pending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Suspension::Decided(fence),
))]
pub(crate) fn decided<F>(fence: F) -> Suspension<F> {
    Suspension::Decided(fence)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fence { Some(at) => Suspension::Decided(at), None => Suspension::Pending },
))]
pub(crate) fn under_suspension<F>(fence: Option<F>) -> Suspension<F> {
    match fence { Some(at) => decided(at), None => pending() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (suspended(state)),
))]
pub(crate) fn is_suspended<F>(state: Suspension<F>) -> bool {
    match state {
        Suspension::Serving => false,
        Suspension::Pending | Suspension::Decided(_) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match state {
        Suspension::Decided(at) => Some(at),
        Suspension::Serving | Suspension::Pending => None,
    },
))]
pub(crate) fn fence<F>(state: Suspension<F>) -> Option<F> {
    match state {
        Suspension::Decided(at) => Some(at),
        Suspension::Serving | Suspension::Pending => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head != 0),
))]
pub(crate) fn has_record(head: u64) -> bool {
    head != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head >= floor),
))]
pub(crate) fn retained(head: u64, floor: u64) -> bool {
    head >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (readable(head, floor)),
))]
pub(crate) fn can_read(head: u64, floor: u64) -> bool {
    has_record(head) && retained(head, floor)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if readable(head, floor) { Some(head) } else { None },
))]
pub(crate) fn frame_position(head: u64, floor: u64) -> Option<u64> {
    if can_read(head, floor) { Some(head) } else { None }
}

/// A version before this stream has no predecessor record in the local log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior { Some(at) => at, None => 0 },
))]
pub(super) fn scan_predecessor(prior: Option<u64>) -> u64 {
    match prior { Some(at) => at, None => 0 }
}

/// What a scan of a suspended log found.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Scanned<P> {
    Erasure,
    Commits(P),
    Lacks,
}

/// Whether the scan of the log ends at the record at `place`. `commits` says whether the record commits more than erasure, or
/// nothing where its key is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> commits == Some(false),
    out matches Some(Scanned::Commits(found)) ==> found == place && commits == Some(true),
    out matches Some(Scanned::Lacks) ==> commits is None,
    !(out matches Some(Scanned::Erasure)),
))]
pub(super) fn scanned_record<P>(commits: Option<bool>, place: P) -> Option<Scanned<P>> {
    match commits {
        None => Some(Scanned::Lacks),
        Some(true) => Some(Scanned::Commits(place)),
        Some(false) => None,
    }
}

/// The stream must have supplied the inclusive last frame before it ran out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Erasure <==> next > head,
    out is Lacks <==> next <= head,
))]
pub(super) fn scan_end_step<P>(next: u64, head: u64) -> Scanned<P> {
    if next > head { Scanned::Erasure } else { Scanned::Lacks }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scan_goes_on_only_past_a_record_that_is_erasure() {
        assert!(scanned_record(Some(false), 7).is_none());
        assert!(matches!(scanned_record(Some(true), 7), Some(Scanned::Commits(7))));
        assert!(matches!(scanned_record(None, 7), Some(Scanned::Lacks)));
    }

    #[test]
    fn exhausting_the_stream_before_the_last_frame_leaves_a_gap() {
        assert!(matches!(scan_end_step::<u64>(7, 7), Scanned::Lacks));
        assert!(matches!(scan_end_step::<u64>(8, 7), Scanned::Erasure));
    }
}
