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

/// Follow annex edits only within the observed seal's version interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if last_seal <= expected <= version { version } else { expected },
    last_seal <= version ==> ((out == version) <==> last_seal <= expected <= version),
))]
pub(super) fn predecessor_version(expected: u64, last_seal: u64, version: u64) -> u64 {
    if same_seal(expected, last_seal, version) { version } else { expected }
}

/// A scoped register rejects a seal after the head leaves its pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (scoped ==> holds_pool)))]
pub(super) fn seal_scope(holds_pool: bool, scoped: bool) -> bool {
    holds_pool || !scoped
}

pub(super) enum EndEvidence {
    Loss,
    Terminal,
    Unscoped,
}

/// A declared loss requires its segment even when there is no scoped register.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Loss <==> lost,
    out is Terminal <==> !lost && scoped,
    out is Unscoped <==> !lost && !scoped,
))]
pub(super) fn end_evidence(lost: bool, scoped: bool) -> EndEvidence {
    if lost { EndEvidence::Loss } else if scoped { EndEvidence::Terminal } else { EndEvidence::Unscoped }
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
