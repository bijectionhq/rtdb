//! Which ports an egress policy lets a destination use.
//!
//! `verification/verus/w38_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A policy that lists no port restricts none.
pub(super) open spec fn permitted(lists_none: bool, listed: bool) -> bool { lists_none || listed }

}

/// Whether a resolved address may be contacted at its port.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> permitted(lists_none, listed)))]
pub(super) fn admits_port(lists_none: bool, listed: bool) -> bool {
    lists_none || listed
}

/// The port that a URL names, by itself or by its scheme. Port zero names no destination.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> named is None || named == Some(0u16),
    out is Some ==> out == named,
))]
pub(super) fn usable_port(named: Option<u16>) -> Option<u16> {
    match named {
        Some(port) => if port == 0 { None } else { Some(port) },
        None => None,
    }
}
