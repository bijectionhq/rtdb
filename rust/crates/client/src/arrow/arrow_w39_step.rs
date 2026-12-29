//! What a refused page of a scan tells its reader.
//!
//! `verification/verus/w39_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Told {
    /// The refusal itself breaks the protocol.
    Malformed,
    /// The page was larger than asked, so the scan goes on with fewer rows.
    TooLarge,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn told_as(malformed: bool, too_large: bool) -> Told {
    if malformed { Told::Malformed } else if too_large { Told::TooLarge } else { Told::Refused }
}

}

/// What the scan does with a refusal. One that breaks the protocol is believed in nothing, not in its size either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_as(malformed, too_large)))]
pub(super) fn told(malformed: bool, too_large: bool) -> Told {
    if malformed {
        Told::Malformed
    } else if too_large {
        Told::TooLarge
    } else {
        Told::Refused
    }
}
