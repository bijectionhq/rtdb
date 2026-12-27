//! Whether a typed submission has a wire form at all.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a submission is to the request that is to carry it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Binding {
    Carried,
    /// It binds the log of another database.
    Foreign,
    /// It binds a fence, and the wire has no field for one.
    Fenced,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn bound_as(same_log: bool, fenced: bool) -> Binding {
    if same_log && !fenced { Binding::Carried }
    else if same_log { Binding::Fenced }
    else { Binding::Foreign }
}

}

/// A submission of another log is refused for that, whatever else it binds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bound_as(same_log, fenced)))]
pub(super) fn binding(same_log: bool, fenced: bool) -> Binding {
    if !same_log {
        return Binding::Foreign;
    }
    if fenced { Binding::Fenced } else { Binding::Carried }
}
