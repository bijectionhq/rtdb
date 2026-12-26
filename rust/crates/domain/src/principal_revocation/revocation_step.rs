//! What an observed revocation adds to the rows that are known.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An observed row beside the known rows.
#[derive(Clone, Copy)]
// lean-link: revocation_delta
pub(super) enum News {
    /// Its principal has no row yet.
    New,
    Known,
    /// Its principal has another row, and a revocation never changes.
    Conflicting,
}

/// What an observed row is, where `known` says whether the row that its principal has is the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known == Some(false) { News::Conflicting }
        else if known == Some(true) { News::Known }
        else { News::New },
))]
// lean-link: revocation_delta = RTDB.Read.RevocationDelta.addition
pub(super) fn news(known: Option<bool>) -> News {
    match known {
        None => News::New,
        Some(same) => if same { News::Known } else { News::Conflicting },
    }
}
