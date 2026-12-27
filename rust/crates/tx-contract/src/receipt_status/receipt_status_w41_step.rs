//! When two receipts of one key record the same decision.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/tx-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether two receipts record one decision. `place` says that they agree on the key, the basis and the time, `answer` on the
/// outcome and its evidence, and each of the others on the part that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> place && answer && erasure && deadlines && commitment))]
pub(super) fn same_decision(place: bool, answer: bool, erasure: bool, deadlines: bool, commitment: bool) -> bool {
    place && answer && erasure && deadlines && commitment
}
