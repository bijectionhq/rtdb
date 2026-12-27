//! Which verb the fingerprint of a request gives to a write of Arrow documents.
//!
//! `verification/verus/w41_c01_steps` mounts this file and `rust/crates/tx-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The verb of a write: an insert has its own and so has a patch, and any other write puts its documents.
pub open spec fn verb<V>(insert: bool, patch: bool, put: V, inserted: V, patched: V) -> V {
    if insert { inserted } else if patch { patched } else { put }
}

}

/// The verb of a write, out of the three that a write of documents can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verb(insert, patch, put, inserted, patched)))]
pub(super) fn verb_of<V>(insert: bool, patch: bool, put: V, inserted: V, patched: V) -> V {
    if insert {
        inserted
    } else if patch {
        patched
    } else {
        put
    }
}
