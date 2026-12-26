//! What an observed revocation adds to the rows that are known.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An observed row beside the known rows.
#[derive(Clone, Copy)]
pub(super) enum News {
    /// Its principal has no row yet.
    New,
    Known,
    /// Its principal has another row, and a revocation never changes.
    Conflicting,
}

/// What an observed row is, where `known` says whether the row that its principal has is the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is New <==> known is None,
        out is Known <==> known == Some(true),
        out is Conflicting <==> known == Some(false),
))]
pub(super) fn news(known: Option<bool>) -> News {
    match known {
        None => News::New,
        Some(same) => if same { News::Known } else { News::Conflicting },
    }
}
