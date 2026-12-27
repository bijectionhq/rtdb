//! What a complete listing says of a pool that the charter named before, and how a commissioned pool ranks.
//!
//! `verification/verus/w38_c03_steps` mounts this file and `rust/crates/domain` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A pool of the charter that a listing leaves out is lost once. After that the charter only keeps its removal.
pub(super) open spec fn missed(listed: bool, live: bool) -> Absence {
    if listed { Absence::Listed } else if live { Absence::Lost } else { Absence::Kept }
}

}

/// What becomes of an entry of the charter at the end of a complete listing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Absence {
    /// The listing names the pool.
    Listed,
    /// The listing leaves out a pool that had a live row, so its routes end.
    Lost,
    /// The pool was removed before, and stays removed.
    Kept,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == missed(listed, live)))]
pub(super) fn absence(listed: bool, live: bool) -> Absence {
    if listed { return Absence::Listed; }
    if live { Absence::Lost } else { Absence::Kept }
}

/// Whether a commissioned pool is open to a birth, and its sequence. It is open, and no ordered pool is older.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0, out.1 == 0))]
pub(super) fn commissioned_rank() -> (bool, u64) {
    (true, 0)
}
