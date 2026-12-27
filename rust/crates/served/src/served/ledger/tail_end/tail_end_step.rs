//! Whether a record on the lineage ends the segment that a reader served from, and which claims its end keeps.
//!
//! `verification/verus/w38_c07_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which evidence to consult before walking back from a declared loss.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LossSource<T> {
    Frontier,
    InspectSeal(T),
    Walk,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A record speaks of the served segment only where it names it. Any other name sends the walk further back.
pub(super) open spec fn ends(named: u128, served: u128) -> bool {
    named == served
}

/// An end keeps the claims at or below it.
pub(super) open spec fn kept(claim: u64, end: u64) -> bool {
    claim <= end
}

}

/// Whether the record that names `named` ends the segment `served`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends(named, served)))]
pub(super) fn names_served(named: u128, served: u128) -> bool {
    named == served
}

/// Whether an end recorded without a loss keeps a claim at `claim`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(claim, end)))]
pub(super) fn covers(claim: u64, end: u64) -> bool {
    claim <= end
}

/// A loss of the served segment takes precedence over any checkpoint.
/// For another segment only a seal can establish the predecessor's end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Frontier <==> ends(lost, served),
        match checkpoint {
            Some((true, cp)) => !ends(lost, served) ==> out == LossSource::InspectSeal(cp),
            Some((false, _)) | None => !ends(lost, served) ==> out is Walk,
        },
))]
pub(super) fn loss_source<T>(lost: u128, served: u128, checkpoint: Option<(bool, T)>) -> LossSource<T> {
    if names_served(lost, served) {
        return LossSource::Frontier;
    }
    match checkpoint {
        Some((true, cp)) => LossSource::InspectSeal(cp),
        Some((false, _)) | None => LossSource::Walk,
    }
}

#[cfg(test)]
mod tests {
    use super::{LossSource, loss_source};

    #[test]
    fn only_a_different_segments_loss_can_consult_a_seal() {
        assert!(matches!(loss_source(7, 7, Some((true, 42))), LossSource::Frontier));
        assert!(matches!(loss_source(8, 7, Some((true, 42))), LossSource::InspectSeal(42)));
        assert!(matches!(loss_source(8, 7, Some((false, 42))), LossSource::Walk));
        assert!(matches!(loss_source::<u64>(8, 7, None), LossSource::Walk));
    }
}
