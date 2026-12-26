//! Which side-index plug-ins a registry takes, and which of them serve a scan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to a plug-in that asks to be registered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Registration {
    Admitted,
    /// Its kind is one that the database derives itself.
    Reserved,
    /// Its ports report different kinds.
    Mismatched,
    /// Its kind is registered already.
    Duplicate,
}

/// What a statement may take from side indexes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Acceleration {
    /// Its answer decides a write, so it reads no index whose completeness is not proved.
    Decisions,
    Off,
}

/// Whether all ports of a plug-in are of the kind that its spec states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (claims && reader)))]
pub(crate) fn ports_agree(claims: bool, reader: bool) -> bool {
    claims && reader
}

/// The first reason to refuse a plug-in, in the order in which they are told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reserved <==> intrinsic,
        out is Mismatched <==> !intrinsic && !agree,
        out is Duplicate <==> !intrinsic && agree && registered,
        out is Admitted <==> !intrinsic && agree && !registered,
))]
pub(crate) fn registration(intrinsic: bool, agree: bool, registered: bool) -> Registration {
    if intrinsic {
        Registration::Reserved
    } else if !agree {
        Registration::Mismatched
    } else if registered {
        Registration::Duplicate
    } else {
        Registration::Admitted
    }
}

/// Whether the index of a kind may serve a scan. Only the bounds of the spatial one are not proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (use_of is Decisions && !spatial),
))]
pub(crate) fn serves_scan(use_of: Acceleration, spatial: bool) -> bool {
    match use_of {
        Acceleration::Decisions => !spatial,
        Acceleration::Off => false,
    }
}
