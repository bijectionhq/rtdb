//! Where a sealed record stands among the rows of one send.
//!
//! `verification/verus/w26_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of a send that has one record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == seq![(at, record)]))]
pub(super) fn one<P, T>(at: P, record: T) -> Vec<(P, T)> {
    let mut rows = Vec::new();
    rows.push((at, record));
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows@ =~= seq![(at, record)]); }
    rows
}

/// A later record goes behind the rows, and every earlier row keeps its position and its record.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(rows)@ == old(rows)@.push((at, record)),
))]
pub(super) fn push<P, T>(rows: &mut Vec<(P, T)>, at: P, record: T) {
    rows.push((at, record))
}
