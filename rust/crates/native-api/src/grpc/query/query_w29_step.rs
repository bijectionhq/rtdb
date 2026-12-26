//! Which proof of a ranked read a native query asks for, and which one is refused first.
//!
//! `verification/verus/w29_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The proof of a ranked read that a query does not get.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RankRefusal {
    ClearInput,
    Artefacts,
    Ivf,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn asks(clear_input: bool, artefacts: bool, ivf: bool) -> bool { clear_input || artefacts || ivf }

/// The first refusal in the order in which a client hears them.
pub open spec fn first_refusal(clear_input: bool, artefacts: bool, ivf: bool) -> Option<RankRefusal> {
    if clear_input {
        Some(RankRefusal::ClearInput)
    } else if artefacts {
        Some(RankRefusal::Artefacts)
    } else if ivf {
        Some(RankRefusal::Ivf)
    } else {
        None
    }
}

}

/// Whether a query asks for any proof of a ranked read. An exact replica gives none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asks(clear_input, artefacts, ivf)))]
pub(super) fn asks_rank_proof(clear_input: bool, artefacts: bool, ivf: bool) -> bool {
    clear_input || artefacts || ivf
}

/// What a query is refused for. `lacks_input` says that it asks for a clear rank input which its read cannot show.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_refusal(lacks_input, artefacts, ivf)))]
pub(super) fn rank_refusal(lacks_input: bool, artefacts: bool, ivf: bool) -> Option<RankRefusal> {
    if lacks_input {
        Some(RankRefusal::ClearInput)
    } else if artefacts {
        Some(RankRefusal::Artefacts)
    } else if ivf {
        Some(RankRefusal::Ivf)
    } else {
        None
    }
}
