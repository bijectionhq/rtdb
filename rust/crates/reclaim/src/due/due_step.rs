//! Which ending still owes a disposal.
//!
//! `verification/verus/w38_c07_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A database that has not ended owes nothing, and neither does one that is gone.
pub(super) open spec fn owed<T>(ending: Option<T>, remaining: bool) -> Option<T> {
    if remaining { ending } else { None }
}

}

/// The ending whose disposal has not reached `Gone`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed(ending, remaining)))]
pub(super) fn undisposed<T: Copy>(ending: Option<T>, remaining: bool) -> Option<T> {
    if remaining { ending } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= held, out <= incoming, out == held || out == incoming,
))]
pub(crate) fn earliest_due(held: i64, incoming: i64) -> i64 {
    if held <= incoming { held } else { incoming }
}
