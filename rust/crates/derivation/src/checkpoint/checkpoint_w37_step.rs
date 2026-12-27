//! What one window of a journal may select and disclose, and what proves that its checkpoint landed.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far one window went. `D` is the destination that the journal selected.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Selection<D> {
    Reading,
    Attempted,
    Selected(D),
}

/// What the answer of a journal says of the checkpoint that it was given.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Landed {
    /// The receipt names the birth of this journal.
    pub(super) same_birth: bool,
    /// The receipt names a checkpoint.
    pub(super) at_checkpoint: bool,
    pub(super) same_destination: bool,
    /// The journal now holds the image that was sent.
    pub(super) same_image: bool,
    pub(super) generation: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The destination that a disclosure has to find unchanged. After an attempt with no known end there is none.
pub(super) open spec fn expected<D>(state: Selection<D>, prior: D) -> Option<D> {
    match state {
        Selection::Reading => Some(prior),
        Selection::Attempted => None,
        Selection::Selected(next) => Some(next),
    }
}

/// Whether what a journal holds is the image that was sent, at the generation `next`.
pub(super) open spec fn landed(seen: Landed, next: u64) -> bool {
    seen.same_birth && seen.at_checkpoint && seen.same_destination && seen.same_image && seen.generation == next
}

}

/// The destination that a disclosure of this window has to find.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == expected(state, prior)))]
pub(super) fn disclosed<D>(state: Selection<D>, prior: D) -> Option<D> {
    match state {
        Selection::Reading => Some(prior),
        Selection::Attempted => None,
        Selection::Selected(next) => Some(next),
    }
}

/// Whether a window that sent nothing yet may send an image: the destination is the admitted one, and the image is not empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_prior && !empty)))]
pub(super) fn may_send(same_prior: bool, empty: bool) -> bool {
    same_prior && !empty
}

/// The generation that a checkpoint over generation `held` gets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held < u64::MAX,
    out matches Some(next) ==> next == held + 1,
))]
pub(super) fn next_generation(held: u64) -> Option<u64> {
    if held < u64::MAX { Some(held + 1) } else { None }
}

/// Whether the journal selected the image. Anything less leaves the outcome unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> landed(seen, next)))]
pub(super) fn has_landed(seen: Landed, next: u64) -> bool {
    seen.same_birth && seen.at_checkpoint && seen.same_destination && seen.same_image && seen.generation == next
}

/// Whether a reconciled checkpoint retires: its source closed at least one of its dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> closed > 0))]
pub(super) fn retires_after(closed: usize) -> bool {
    closed > 0
}
