//! Which of two interest checkpoints a read takes.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/row-deadline-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version of a checkpoint, and the slot root that stood under it.
pub(super) type Cut = (u64, Option<[u8; 32]>);

#[cfg(verus_keep_ghost)]
verus! {

/// `cut` is at `version` or before it.
pub(super) open spec fn is_by(cut: Option<(u64, Option<[u8; 32]>)>, version: u64) -> bool {
    cut matches Some(found) ==> found.0 <= version
}

}

/// The newer one of the checkpoint that the root descriptor names and the one that the directory holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == inline || out == stored,
    out is None <==> inline is None && stored is None,
    out matches Some(newest) ==> is_by(inline, newest.0) && is_by(stored, newest.0),
))]
pub(super) fn newest(inline: Option<Cut>, stored: Option<Cut>) -> Option<Cut> {
    match (inline, stored) {
        (Some(named), Some(held)) => if held.0 < named.0 { Some(named) } else { Some(held) },
        (Some(named), None) => Some(named),
        (None, held) => held,
    }
}
