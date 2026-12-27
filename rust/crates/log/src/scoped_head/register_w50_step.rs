//! Admission of a public replacement, a held End and an attached private birth.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Replacement {
    Lost,
    Busy,
    Proceed,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn replacement_for(hidden: bool, named: Option<bool>) -> Replacement {
    match named {
        Some(exact) => if hidden && exact { Replacement::Proceed } else { Replacement::Lost },
        None => if hidden { Replacement::Busy } else { Replacement::Proceed },
    }
}

pub(super) open spec fn accepts_held(same_genesis: bool, matches_batch: bool) -> bool {
    same_genesis && matches_batch
}

pub(super) open spec fn accepts_attachment(private: bool, prior: Option<bool>) -> bool {
    private && prior != Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replacement_for(hidden, named),
))]
pub(super) fn replacement(hidden: bool, named: Option<bool>) -> Replacement {
    match named {
        Some(exact) => if !hidden || !exact { Replacement::Lost } else { Replacement::Proceed },
        None => if hidden { Replacement::Busy } else { Replacement::Proceed },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_held(same_genesis, matches_batch),
))]
pub(super) fn held_end(same_genesis: bool, matches_batch: bool) -> bool {
    matches_batch && same_genesis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_attachment(private, prior),
))]
pub(super) fn attached_birth(private: bool, prior: Option<bool>) -> bool {
    private && match prior {
        None => true,
        Some(same) => same,
    }
}
