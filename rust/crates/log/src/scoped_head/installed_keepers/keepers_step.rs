//! When an entry of the installed keepers can be asked, and when a handover has to write the record again.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an entry names a keeper to ask. No segment is installed without members, so an entry without them is damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> members > 0))]
pub(super) fn names_keepers(members: usize) -> bool {
    members > 0
}

/// Whether the record lost an entry. Forgetting adds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires after <= before,
    ensures out <==> after < before,
))]
pub(super) fn let_go(before: usize, after: usize) -> bool {
    after != before
}

/// Whether nobody took over an entry, so that the record stands as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owed == 0))]
pub(super) fn keeps_all(owed: usize) -> bool {
    owed == 0
}
