//! What the stored version of one table says to a decoder.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a decoder takes the entry of a table.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stored {
    /// No commit wrote the table, so it has no version to store.
    Unwritten,
    /// An earlier entry has the same table.
    Repeated,
    Kept,
}

/// Judges one entry. An entry without a commit is told as that, also where it repeats a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unwritten <==> !written,
    out is Repeated <==> written && repeated,
    out is Kept <==> written && !repeated,
))]
pub(super) fn stored(written: bool, repeated: bool) -> Stored {
    if !written {
        Stored::Unwritten
    } else if repeated {
        Stored::Repeated
    } else {
        Stored::Kept
    }
}
