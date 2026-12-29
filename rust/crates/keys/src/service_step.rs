//! The identities of key services.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn following(identity: u64) -> Option<u64> {
    if identity < u64::MAX { Some((identity + 1) as u64) } else { None }
}

}

/// The identity after this one. There is none after the greatest, so that no identity is given twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(identity)))]
pub(crate) fn next_identity(identity: u64) -> Option<u64> {
    if identity < u64::MAX { Some(identity + 1) } else { None }
}

/// Whether two handles reach one key service.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(crate) fn same_service(one: u64, other: u64) -> bool { one == other }
