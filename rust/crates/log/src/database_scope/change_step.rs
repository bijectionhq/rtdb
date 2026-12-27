//! What may follow a head that moved while a seal was prepared over it.
//!
//! `verification/verus/moved_head` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the head at `version`, last sealed at `last_seal`, is the one that a writer saw at `expected`, changed since then
/// at most in its annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last_seal <= expected <= version)))]
pub(super) fn same_seal(expected: u64, last_seal: u64, version: u64) -> bool {
    last_seal <= expected && expected <= version
}

/// A head beside the one that a seal was prepared over.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub version: u64,
    pub same_pool: bool,
    /// It differs from the prepared one in the annex and the version alone.
    pub annex_only: bool,
}

/// Whether the head that refused the seal at version `prepared` differs from it only by a later annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found.version > prepared && found.same_pool && found.annex_only)))]
pub(super) fn annex_moved(prepared: u64, found: Found) -> bool {
    found.version > prepared && found.same_pool && found.annex_only
}

/// Whether the seal may be prepared again over the head that was read after a refusal at version `refused`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found.version >= refused && found.same_pool && found.annex_only && sealed_at == prepared_seal),
))]
pub(super) fn prepares_again(refused: u64, prepared_seal: u64, sealed_at: u64, found: Found) -> bool {
    sealed_at == prepared_seal && found.version >= refused && found.same_pool && found.annex_only
}
