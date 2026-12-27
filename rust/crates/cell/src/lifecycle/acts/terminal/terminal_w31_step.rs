//! What a drop finds at the head, which errors leave a terminal seal in doubt, and whose the reservation of a fork is.
//!
//! `verification/verus/w31_c03_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a drop finds at the head that it read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DropFound {
    Dropped,
    /// Another end. An ended database is in no quarantine, so the check refuses the drop.
    Over,
    /// `observed` says whether the order names the scope that the head shows.
    Open { observed: bool },
}

/// Whose timer judges an id with a birth record that no name binds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reserved {
    /// No fork reserved it.
    Nowhere,
    Here,
    Elsewhere,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    dropped ==> out is Dropped,
    !dropped && ended ==> out is Over,
    !dropped && !ended ==> out == (DropFound::Open { observed }),
))]
pub(super) fn drop_found(dropped: bool, ended: bool, observed: bool) -> DropFound {
    if dropped {
        DropFound::Dropped
    } else if ended {
        DropFound::Over
    } else {
        DropFound::Open { observed }
    }
}

/// Whether the operator's evidence of lost keepers is itself refused, whatever hid the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> insufficient || refuted))]
pub(super) fn refuses_evidence(insufficient: bool, refuted: bool) -> bool {
    insufficient || refuted
}

/// Whether the head has to say what became of a terminal seal that failed. Any other error is the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !gone && !moved && !unknown && !other_standing))]
pub(super) fn asks_the_head(gone: bool, moved: bool, unknown: bool, other_standing: bool) -> bool {
    gone || moved || unknown || other_standing
}

/// `here` says whether the pool that reserved the id is the one of the timer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nowhere <==> here is None,
    out is Here <==> here == Some(true),
    out is Elsewhere <==> here == Some(false),
))]
pub(super) fn reserved(here: Option<bool>) -> Reserved {
    match here {
        None => Reserved::Nowhere,
        Some(true) => Reserved::Here,
        Some(false) => Reserved::Elsewhere,
    }
}
