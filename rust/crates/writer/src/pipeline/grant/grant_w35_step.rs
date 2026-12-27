//! Whether the acting cell still has to record an equivocation.
//!
//! `verification/verus/w35_c01_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn owed(recorded: bool) -> bool { !recorded }
}

/// Whether the acting cell owes the record of a reported incident. One that is `recorded` is never recorded again, since an
/// operator may have resolved it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owed(recorded)))]
pub(crate) fn owes_record(recorded: bool) -> bool {
    !recorded
}
