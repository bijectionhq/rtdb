//! What a union does with one canonical leaf of an input, and what is left of a leaf once a row takes its contribution back.
//!
//! `verification/verus/w29_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::{contributions::Contributions, union_step};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a leaf that one input brings.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LeafStage {
    /// The input brought the same leaf before.
    Held,
    /// The union has no room for one more.
    Refused,
    /// It is new and there is room.
    Fresh,
}

/// What a retraction leaves of a retained leaf.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retraction {
    /// No row contributes the leaf.
    Missing,
    /// The last contributor leaves, and the leaf with it.
    Last,
    /// These contributors stay.
    Rest(Contributions),
}

/// A leaf that is held already needs no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Held <==> held,
    out is Refused <==> !held && retained + 2 > limit,
    out is Fresh <==> !held && retained + 2 <= limit,
))]
pub(super) fn leaf_stage(held: bool, retained: usize, limit: usize) -> LeafStage {
    if held {
        LeafStage::Held
    } else if union_step::leaf_fits(retained, limit) {
        LeafStage::Fresh
    } else {
        LeafStage::Refused
    }
}

/// Takes one contribution back from what is retained of a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> retained is None,
    retained matches Some(before) ==> {
        &&& before.count() >= 1
        &&& (out is Last) == (before.count() == 1)
        &&& (out matches Retraction::Rest(rest) ==> rest.count() + 1 == before.count())
    },
))]
pub(super) fn retraction(retained: Option<Contributions>) -> Retraction {
    match retained {
        None => Retraction::Missing,
        Some(before) => match before.retracted() {
            None => Retraction::Last,
            Some(rest) => Retraction::Rest(rest),
        },
    }
}
