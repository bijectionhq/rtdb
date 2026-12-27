//! How a refusal names an operation of the request on the wire, whose ordinals have 32 bits.
//!
//! `verification/verus/w24_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a refusal says instead where the ordinal of its operation does not fit.
pub(super) enum Unnamed {
    History,
    Request,
}

/// How a refusal that must name its operation goes out.
pub(super) enum Named {
    At(u32),
    History,
    Request,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The ordinal of an operation, unless it does not fit.
pub(super) open spec fn told(index: int) -> Option<u32> {
    if 0 <= index <= u32::MAX { Some(index as u32) } else { None }
}
}

/// The ordinal of an operation or a guard. One that does not fit is left out, never cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(index as int)))]
pub(super) fn ordinal(index: usize) -> Option<u32> {
    if index <= u32::MAX as usize { Some(index as u32) } else { None }
}

/// How a refusal goes out that says nothing without its operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    told(index as int) matches Some(at) ==> out == Named::At(at),
    told(index as int) is None && unnamed is History ==> out is History,
    told(index as int) is None && unnamed is Request ==> out is Request,
))]
pub(super) fn named(index: usize, unnamed: Unnamed) -> Named {
    match (ordinal(index), unnamed) {
        (Some(at), _) => Named::At(at),
        (None, Unnamed::History) => Named::History,
        (None, Unnamed::Request) => Named::Request,
    }
}

/// What prevented the resolver from establishing a decision.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Gap {
    DeferredReservation,
    InvalidKey,
    MissingEvidence,
    Bound,
    Unique,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Report {
    Unavailable,
    IncompleteHistory,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unavailable <==> gap is DeferredReservation,
    out is IncompleteHistory <==> !(gap is DeferredReservation),
))]
pub(super) fn report(gap: Gap) -> Report {
    match gap {
        Gap::DeferredReservation => Report::Unavailable,
        Gap::InvalidKey | Gap::MissingEvidence | Gap::Bound | Gap::Unique => Report::IncompleteHistory,
    }
}
