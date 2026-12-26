//! What a node's head port reads from a birth slot, a refusal and a rebuild before it passes a call on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the evidence of a rebuild is about the database that is rebuilt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> source == database,
))]
pub(super) fn is_about(source: u128, database: u128) -> bool {
    source == database
}

/// Whether a slot shows that no birth was ever signed under its id: it is free, or was fenced before one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (free || fenced),
))]
pub(super) fn never_signed(free: bool, fenced: bool) -> bool {
    free || fenced
}

/// Whether a head that could not be read is looked up at the basis of a restore. Only a busy register, which `refused` tells
/// of the refusal, asks for that. A read that passed answers for itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> refused == Some(true),
))]
pub(super) fn reads_basis(refused: Option<bool>) -> bool {
    match refused {
        Some(busy) => busy,
        None => false,
    }
}
