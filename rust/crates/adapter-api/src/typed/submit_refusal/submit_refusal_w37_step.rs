//! What the fields of a refusal on the wire say together, before the refusal is built from them.
//!
//! `verification/verus/w37_c01_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The state of a fence that a refusal reports.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Raised<V> {
    /// The judge read no state.
    Unread,
    /// The fence stood at the value since the version.
    At(V, u64),
    /// One of the two is there without the other.
    Torn,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The state that a value and the version that raised it make together.
pub(super) open spec fn together<V>(value: Option<V>, at: Option<u64>) -> Raised<V> {
    match (value, at) {
        (None, None) => Raised::Unread,
        (Some(held), Some(since)) => Raised::At(held, since),
        _ => Raised::Torn,
    }
}

}

/// The state of a fence from its value and the version that raised it. Neither says anything without the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == together(value, at),
    out is Unread <==> (value is None && at is None),
    out is Torn <==> ((value is Some) != (at is Some)),
    out matches Raised::At(held, since) ==> value == Some(held) && at == Some(since),
))]
pub(super) fn raised<V>(value: Option<V>, at: Option<u64>) -> Raised<V> {
    match (value, at) {
        (None, None) => Raised::Unread,
        (Some(held), Some(since)) => Raised::At(held, since),
        (Some(_), None) | (None, Some(_)) => Raised::Torn,
    }
}

/// The index of an operation, a guard or a reference from its ordinal on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ordinal as int))]
pub(super) fn index(ordinal: u32) -> usize {
    ordinal as usize
}

/// Whether a capacity refusal is about a full pin register, which is no bound of a submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (class == 0 && unaccounted)))]
pub(super) fn is_pin_register(class: i32, unaccounted: bool) -> bool {
    class != 0 || !unaccounted
}
