//! Which versions show the backfill of a column, and the type that a side without a column gives.
//!
//! `verification/verus/w24_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A version that names no position predates every definition.
pub(super) open spec fn predates(written: Option<u64>, added: u64) -> bool { written is None || written->0 < added }

/// A required column shows its backfill for a cell without a value, any other one for a version older than its definition.
pub(super) open spec fn filled(required: bool, empty: bool, written: Option<u64>, added: u64) -> bool {
    if required { empty } else { predates(written, added) }
}
}

/// Whether a version has no value of the column, by whether the cell that it stores, if any, is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null != Some(false)))]
pub(super) fn is_empty(null: Option<bool>) -> bool {
    match null {
        Some(null) => null,
        None => true,
    }
}

/// Whether a version was written before the definition at `added`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> predates(written, added)))]
pub(super) fn is_older(written: Option<u64>, added: u64) -> bool {
    match written {
        Some(written) => written < added,
        None => true,
    }
}

/// Whether a version shows the backfill.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> filled(required, null != Some(false), written, added),
))]
pub(super) fn is_filled(required: bool, null: Option<bool>, written: Option<u64>, added: u64) -> bool {
    if required { is_empty(null) } else { is_older(written, added) }
}

/// The type that a side gives a column: its own, or what a side without the column gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    own matches Some(own) ==> out == own,
    own is None ==> out == absent,
))]
pub(super) fn given<'a, T>(own: Option<&'a T>, absent: &'a T) -> &'a T {
    match own {
        Some(own) => own,
        None => absent,
    }
}

/// A first declaration keeps its encoding. Later declarations join in arrival order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous matches Some(held) ==> call_requires(join, (held, incoming)),
    ensures
        previous is None ==> cloned(*incoming, out),
        previous matches Some(held) ==> call_ensures(join, (held, incoming), out),
))]
pub(super) fn merge_declaration<T: Clone, F: FnOnce(&T, &T) -> T>(previous: Option<&T>, incoming: &T, join: F) -> T {
    match previous {
        None => incoming.clone(),
        Some(held) => join(held, incoming),
    }
}
