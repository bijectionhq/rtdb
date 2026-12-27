//! The field sizes that a batch proof and a start proof must have before anyone reads them.
//!
//! `verification/verus/w45_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A batch proof names a segment by a whole id and carries a genesis within the limit.
pub(crate) open spec fn batch_shape(id_bytes: int, genesis_bytes: int, limit: int) -> bool {
    id_bytes == 16 && 0 < genesis_bytes <= limit
}

/// A start proof names a segment by a whole id and carries a whole chain digest.
pub(crate) open spec fn start_shape(id_bytes: int, chain_bytes: int) -> bool {
    id_bytes == 16 && chain_bytes == 32
}

}

/// Whether the fields of a batch proof have sizes that a reader takes. The seal has no rule here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == batch_shape(id as int, genesis as int, max_genesis as int),
))]
pub(crate) fn batch_fits(id: usize, genesis: usize, max_genesis: usize) -> bool {
    id == 16 && genesis > 0 && genesis <= max_genesis
}

/// Whether the fields of a start proof have the sizes of an id and a chain digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == start_shape(id as int, chain as int),
))]
pub(crate) fn start_fits(id: usize, chain: usize) -> bool {
    id == 16 && chain == 32
}
